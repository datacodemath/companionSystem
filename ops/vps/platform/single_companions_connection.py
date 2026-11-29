"""Install and operate the reversible single-address staging queue cutover.

Run on the VPS in its existing maintenance session. Secrets are generated and
stored on the VPS. The install payload contains only application source.
"""
from base64 import b64decode, b64encode
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time


PLATFORM = Path("/var/lib/platform")
PROD = Path("/etc/platform/services/companions")
STAGING = Path("/etc/platform/services/companions-canary")
CADDY = Path("/etc/caddy/Caddyfile")
IPC = PLATFORM / "companions-staging-ipc"
SOCKET = IPC / "mcp.sock"
CONTROL = PROD / "staging-control"
MODE = CONTROL / "mode"
OVERLAY = PROD / "single-connection-overlay"
PROD_DROPIN = Path("/etc/containers/systemd/users/1004/companions-mcp.container.d/80-staging-queue.conf")
OLD_STAGING_OAUTH = Path(
    "/etc/containers/systemd/users/1003/companions-canary-mcp.container.d/80-chatgpt-oauth.conf"
)
PROD_SOURCE_SHA = "7f4eec43a39be0bce18f815b819f48858ca3c7571e7f528fa5f376a7a1017b77"
STATE = PLATFORM / "companions/oauth-state"
STAGING_DB = PLATFORM / "companions-canary/oauth-state/canary-queue.sqlite3"
FRONT_ENV = PROD / "staging-connection.env"
QUEUE_CONFIG = STAGING / "queue.env"
POLICY = STAGING / "policy.json"
BACKUP = PROD / "single-connection-backup"
PRIVATE_HOST = "companions-staging.internal"


def cmd(*args, **kwargs):
    return subprocess.check_output(args, cwd="/tmp", **kwargs)


def service(uid, *args):
    name = "svc-companions" if uid == 1004 else "svc-companions-canary"
    return cmd("runuser", "-u", name, "--", "env", f"XDG_RUNTIME_DIR=/run/user/{uid}",
               f"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{uid}/bus", *args)


def atomic(path, content, mode, uid=0, gid=0):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
        try:
            os.fchown(f.fileno(), uid, gid)
            os.fchmod(f.fileno(), mode)
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def replace(path, content):
    info = path.stat()
    atomic(path, content, stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid)


def env_value(path, key):
    pairs = (line.split("=", 1) for line in path.read_text().splitlines()
             if "=" in line and not line.startswith("#"))
    return next(value for candidate, value in pairs if candidate == key)


def heartbeat():
    with sqlite3.connect(f"file:{STAGING_DB}?mode=ro", uri=True) as db:
        row = db.execute(
            "SELECT worker_id, worker_state, observed_at FROM relay_heartbeats WHERE route=?",
            ("yoga-staging",),
        ).fetchone()
    if not row or row[0] != "yoga-canary-staging" or row[1] not in {"idle", "running"}:
        raise RuntimeError("Staging worker is unavailable")
    age = time.time() - row[2]
    if not 0 <= age <= 60:
        raise RuntimeError("Staging worker heartbeat is stale")
    return {"worker": row[0], "state": row[1], "age_seconds": round(age, 1)}


def http_status(port, path):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", path, headers={"Host": "rumbo.datacodemath.com"})
        return connection.getresponse().status
    finally:
        connection.close()


def wait_for(port):
    for _ in range(25):
        try:
            if http_status(port, "/health") == 200 and http_status(port, "/mcp") == 401:
                return
        except OSError:
            pass
        time.sleep(1)
    raise RuntimeError(f"MCP health or auth challenge failed on local port {port}")


def restart_mcp(uid):
    unit = "companions-mcp.service" if uid == 1004 else "companions-canary-mcp.service"
    service(uid, "systemctl", "--user", "daemon-reload")
    service(uid, "systemctl", "--user", "restart", unit)
    wait_for(8080 if uid == 1004 else 18080)


def verify_private_transport():
    code = """
import json, os, httpx
socket = os.environ['MCP_STAGING_QUEUE_SOCKET']
token = os.environ['MCP_STAGING_QUEUE_BEARER']
with httpx.Client(transport=httpx.HTTPTransport(uds=socket), timeout=5, trust_env=False) as client:
    response = client.post('http://companions-staging.internal/mcp',
        headers={'Authorization': 'Bearer ' + token, 'MCP-Protocol-Version': '2025-11-25'},
        json={'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'})
    response.raise_for_status()
    tools = {tool['name']: tool for tool in response.json()['result']['tools']}
    assert tools['queue_task']['inputSchema']['properties']['environment']['enum'] == ['development']
"""
    service(1004, "podman", "exec", "companions-mcp", "python", "-c", code)


def caddy_config(old):
    before = b"\thandle_path /_canary/companions/* {\n\t\treverse_proxy 127.0.0.1:18080\n\t}\n"
    if old.count(before) != 1:
        raise RuntimeError("Caddy baseline differs from the reviewed staging route")
    public = b"""\thandle /_canary/companions/queue/worker/* {
\t\turi strip_prefix /_canary/companions
\t\treverse_proxy 127.0.0.1:18080
\t}
\thandle /_canary/companions/* {
\t\trespond 404
\t}
"""
    private = f"""
http://{PRIVATE_HOST} {{
\tbind unix/{SOCKET}|0222
\thandle /mcp {{
\t\treverse_proxy 127.0.0.1:18080
\t}}
\thandle {{
\t\trespond 404
\t}}
}}
""".encode()
    return old.replace(before, public) + private


def install(payload, client_id):
    heartbeat()
    if BACKUP.exists() or PROD_DROPIN.exists() or any(path.exists() for path in (OVERLAY, CONTROL, IPC, FRONT_ENV)):
        raise RuntimeError("Cutover files already exist; inspect before retrying")
    if not re.fullmatch(r"posc_[A-Za-z0-9_-]+", client_id):
        raise ValueError("Expected the verified existing OAuth client ID")
    registrations = json.loads((STATE / "clients.json").read_text())
    client = registrations[client_id]
    if not any(uri.startswith("https://chatgpt.com/") for uri in client["redirect_uris"]):
        raise RuntimeError("Registered client has no ChatGPT callback")
    current_source = service(1004, "podman", "exec", "companions-mcp", "cat",
                             "/app/profile_os/mcp_server.py")
    if hashlib.sha256(current_source).hexdigest() != PROD_SOURCE_SHA:
        raise RuntimeError("Running production MCP source differs from the pinned baseline")
    owner = env_value(PROD / "config.env", "MCP_QUEUE_OAUTH_OWNER")
    with sqlite3.connect(f"file:{STATE}/queue-relay.sqlite3?mode=ro", uri=True) as db:
        if db.execute("SELECT 1 FROM relay_requests WHERE request_id LIKE 'development:%' LIMIT 1").fetchone():
            raise RuntimeError("Reserved development request_id prefix already exists in production")
    caddy = caddy_config(CADDY.read_bytes())
    token = secrets.token_urlsafe(48)
    queue_text = QUEUE_CONFIG.read_text()
    queue_key = "MCP_QUEUE_CALLERS_JSON="
    old_bindings = env_value(QUEUE_CONFIG, queue_key[:-1])
    bindings = json.loads(old_bindings)
    bindings.append({"token": token, "owner": "single-connection-chatgpt",
                     "label": "single-connection-chatgpt", "route": "yoga-staging"})
    queue_text = queue_text.replace(queue_key + old_bindings,
                                    queue_key + json.dumps(bindings, separators=(",", ":")), 1)
    policy = json.loads(POLICY.read_text())
    policy.update(live_health_url="http://127.0.0.1:18080/health",
                  live_mcp_url="http://127.0.0.1:18080/mcp")
    BACKUP.mkdir(mode=0o700)
    originals = {
        CADDY: "Caddyfile", QUEUE_CONFIG: "canary-queue.env", POLICY: "canary-policy.json",
        OLD_STAGING_OAUTH: "canary-chatgpt-oauth.conf",
    }
    for path, backup in originals.items():
        atomic(BACKUP / backup, path.read_bytes(), 0o600)

    prod_gid = pwd.getpwnam("svc-companions").pw_gid
    caddy_user = pwd.getpwnam("caddy")
    try:
        for path, mode in ((OVERLAY, 0o755), (CONTROL, 0o755), (IPC, 0o751)):
            path.mkdir()
            path.chmod(mode)
        os.chown(IPC, caddy_user.pw_uid, caddy_user.pw_gid)
        atomic(MODE, b"production\n", 0o644)
        for name in ("mcp_server.py", "staging_queue.py"):
            atomic(OVERLAY / name, b64decode(payload[name], validate=True), 0o644)
        atomic(FRONT_ENV, (
            "MCP_STAGING_QUEUE_SOCKET=/app/staging-ipc/mcp.sock\n"
            f"MCP_STAGING_QUEUE_BEARER={token}\n"
            f"MCP_STAGING_QUEUE_OAUTH_CLIENT={client_id}\n"
            f"MCP_STAGING_QUEUE_OAUTH_OWNER={owner}\n"
            "MCP_STAGING_QUEUE_MODE_FILE=/app/staging-control/mode\n"
        ).encode(), 0o640, gid=prod_gid)
        if not PROD_DROPIN.parent.exists():
            PROD_DROPIN.parent.mkdir()
            PROD_DROPIN.parent.chmod(0o755)
        atomic(PROD_DROPIN, (
            "[Container]\n"
            f"EnvironmentFile={FRONT_ENV}\n"
            f"Volume={OVERLAY}/mcp_server.py:/app/profile_os/mcp_server.py:ro\n"
            f"Volume={OVERLAY}/staging_queue.py:/app/profile_os/staging_queue.py:ro\n"
            f"Volume={IPC}:/app/staging-ipc:ro\n"
            f"Volume={CONTROL}:/app/staging-control:ro\n"
        ).encode(), 0o644)
        replace(QUEUE_CONFIG, queue_text.encode())
        replace(POLICY, (json.dumps(policy, indent=2) + "\n").encode())
        OLD_STAGING_OAUTH.unlink()
        restart_mcp(1003)
        service(1003, "systemctl", "--user", "restart", "companions-canary-deployer.service")
        candidate = BACKUP / "Caddyfile.candidate"
        atomic(candidate, caddy, 0o600)
        cmd("caddy", "validate", "--config", str(candidate), "--adapter", "caddyfile",
            stderr=subprocess.STDOUT)
        replace(CADDY, caddy)
        cmd("systemctl", "reload", "caddy.service")
        restart_mcp(1004)
        verify_private_transport()
    except Exception as error:
        print(f"Cutover failed during installation ({type(error).__name__}); restoring prior runtime",
              file=sys.stderr, flush=True)
        PROD_DROPIN.unlink(missing_ok=True)
        for path, backup in originals.items():
            content = (BACKUP / backup).read_bytes()
            if path.exists():
                replace(path, content)
            else:
                atomic(path, content, 0o644)
        cmd("systemctl", "reload", "caddy.service")
        restart_mcp(1003)
        service(1003, "systemctl", "--user", "restart", "companions-canary-deployer.service")
        restart_mcp(1004)
        if isinstance(error, subprocess.CalledProcessError) and error.cmd[0] == "caddy":
            print(error.output.decode(errors="replace"), file=sys.stderr)
        raise SystemExit("Prior runtime restored. Protected backups retained.")
    print("Single connection installed in production mode; private staging transport verified.")
    print(json.dumps(heartbeat()))


def change_mode(mode):
    if mode == "development":
        print(json.dumps(heartbeat()))
        verify_private_transport()
    elif mode != "production":
        raise ValueError("Choose production or development")
    if not PROD_DROPIN.is_file() or not MODE.is_file():
        raise RuntimeError("Single-connection controls are not installed")
    before = MODE.read_text().strip()
    atomic(MODE, (mode + "\n").encode(), 0o644)
    cmd("logger", "-t", "companions-stage-switch", "--", f"previous={before} mode={mode}")
    print(f"previous={before} mode={mode}")


def package():
    operator = Path(__file__).resolve()
    repo = operator.parents[3]
    base = cmd("git", "-C", str(repo), "show", "0a6a613:profile_os/mcp_server.py")
    if hashlib.sha256(base).hexdigest() != PROD_SOURCE_SHA:
        raise RuntimeError("Recovered production source does not match the pinned baseline")
    source = (repo / "profile_os/mcp_server.py").read_text()
    endpoint = source.index("async def mcp_endpoint")
    start = source.index("        staging = app.state.staging_queue\n", endpoint)
    stop = source.index("        if initializing:\n", start)
    hooks = {
        "from .bridge import ToolBridge, ToolBridgeError\n":
            "from .bridge import ToolBridge, ToolBridgeError\nfrom .staging_queue import StagingQueue\n",
        "    app.state.settings = settings\n":
            "    app.state.settings = settings\n    app.state.staging_queue = StagingQueue.from_env()\n",
        "        response = _handle_rpc(message, app, caller)\n": source[start:stop],
    }
    overlay = base.decode()
    for old, new in hooks.items():
        if overlay.count(old) != 1:
            raise RuntimeError("Production overlay hook differs from the reviewed baseline")
        overlay = overlay.replace(old, new)
    compile(overlay, "mcp_server.py", "exec")
    payload = {
        "mcp_server.py": b64encode(overlay.encode()).decode(),
        "staging_queue.py": b64encode((repo / "profile_os/staging_queue.py").read_bytes()).decode(),
    }
    print(f"SOURCE_OVERLAY = {payload!r}")
    print(operator.read_text(), end="")


if __name__ == "__main__":
    if sys.argv[1] == "package":
        package()
        sys.exit(0)
    os.umask(0o077)
    os.chdir("/tmp")
    with open(PLATFORM / ".single-companions-connection.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if sys.argv[1] == "install":
            install(SOURCE_OVERLAY, sys.argv[2])
        elif sys.argv[1] == "status":
            print(f"mode={MODE.read_text().strip()}")
            print(json.dumps(heartbeat()))
            verify_private_transport()
            print("private staging transport verified")
        else:
            change_mode(sys.argv[1])
