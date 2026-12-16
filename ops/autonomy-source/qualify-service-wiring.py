"""Render pinned Autonomy unit sources into a disposable offline fixture."""

import argparse
import json
import os
import re
import shlex
import socket
import ssl
import stat
import subprocess
import sys
import threading
from collections import defaultdict
from pathlib import Path


def replace_directives(unit, **changes):
    for key, value in changes.items():
        pattern = rf"^{key}=.*\n"
        if not re.search(pattern, unit, re.M):
            raise ValueError(f"template lacks {key}")
        unit = re.sub(pattern, "", unit, flags=re.M)
        unit = unit.replace("[Service]\n", f"[Service]\n{key}={value}\n", 1)
    return unit


def render(template, **values):
    return re.sub(r"@([A-Z_]+)@", lambda match: str(values[match[1]]), template)


def directives(path):
    result = defaultdict(list)
    for line in path.read_text().splitlines():
        if line and not line.startswith(("#", "[")):
            key, value = line.split("=", 1)
            result[key].append(value)
    return result


def option(unit, flag):
    argv = shlex.split(unit["ExecStart"][0])
    return argv[argv.index(flag) + 1]


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def check(units, root, app, worker, executor, vps):
    gateway = directives(units / "autonomy-v1-gateway.service")
    agent = directives(units / "autonomy-v1-agent.service")
    coordinator = directives(units / "autonomy-v1-coordinator.service")
    codex = directives(units / "codex-executor-trusted.service")
    agy = directives(units / "agy-executor-trusted.service")
    hlb = directives(units / "host-lease-broker.service")
    broker = directives(units / "autonomy-v1-turn-broker.socket")
    proxy = directives(units / "autonomy-v1-turn-broker.service")
    require(gateway["WorkingDirectory"] == [str(app)] and
            f"AUTONOMY_EXECUTOR_SOURCE={vps}" in gateway["Environment"], "VPS source wiring")
    require(agent["WorkingDirectory"] == coordinator["WorkingDirectory"] == [str(worker)],
            "worker source wiring")
    require(agent["ExecStart"][0].endswith("--role agent") and
            coordinator["ExecStart"][0].endswith("--role coordinator"), "worker role wiring")
    require("codex-executor-trusted.service" in agent["Requires"] and
            "codex-executor-trusted.service" not in coordinator["Requires"], "worker dependencies")
    require(codex["WorkingDirectory"] == [str(executor)] and
            shlex.split(codex["ExecStart"][0])[1] == str(executor / "codex_executor_service.py"),
            "split executor source wiring")
    require(agy["WorkingDirectory"] == [str(worker)] and option(agy, "--egress-mode") == "offline"
            and "--provider-allowlist" not in agy["ExecStart"][0], "AGY egress must remain offline")
    require(option(codex, "--socket") == str(root / "run/autonomy-v1/codex/api.sock") and
            option(agy, "--socket") == str(root / "run/autonomy-v1/agy/api.sock"), "executor socket routing")
    require(option(codex, "--host-lease-state") == option(agy, "--host-lease-state") ==
            option(hlb, "--state") == str(root / "state/hlb"), "shared host-lease state wiring")
    require(shlex.split(hlb["ExecStart"][0])[1] == str(vps / "host_lease_service.py"),
            "host-lease source wiring")
    require(broker["SocketMode"] == ["0600"] and broker["DirectoryMode"] == ["0700"] and
            broker["RemoveOnStop"] == ["yes"], "private broker socket lifecycle settings")
    require("autonomy-v1-turn-broker.socket" in codex["Requires"] and
            f"AUTONOMY_PRIVATE_BROKER_SOCKET={broker['ListenStream'][0]}" in codex["Environment"] and
            f"AUTONOMY_PRIVATE_BROKER_CA_BUNDLE={root / 'ca.pem'}" in codex["Environment"],
            "trusted private broker socket and CA wiring")
    require(proxy["Requires"] == ["autonomy-v1-gateway-tunnel.service"] and
            proxy["ExecStart"][0].endswith("127.0.0.1:30889") and
            "AUTONOMY_PILOT_PORT=30889" in (root / "gateway.env").read_text(),
            "private proxy and gateway port wiring")
    env = (root / "worker.env").read_text().splitlines()
    require(f"AUTONOMY_EXECUTOR_SOCKET={option(codex, '--socket')}" in env and
            not any(line.startswith("AUTONOMY_AGY_EXECUTOR_SOCKET=") for line in env),
            "worker defaults to the Codex socket and leaves AGY unrouted")
    return Path(broker["ListenStream"][0])


def socket_fixture(path, root):
    key, cert = root / "synthetic.pem", root / "ca.pem"
    subprocess.run(["openssl", "req", "-new", "-x509", "-nodes", "-newkey", "rsa:2048",
                    "-subj", "/CN=offline-broker", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-days", "1", "-keyout", key, "-out", cert],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(cert, key)
    client_context = ssl.create_default_context(cafile=str(cert))
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    path.parent.chmod(0o700)

    def serve_once(listener):
        connection, _ = listener.accept()
        with connection:
            connection.settimeout(3)
            try:
                with server_context.wrap_socket(connection, server_side=True) as peer:
                    if peer.recv(4) == b"ping":
                        peer.sendall(b"pong")
            except ssl.SSLError:
                pass  # The negative hostname check aborts the handshake.

    try:
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(path))
            path.chmod(0o600)
            listener.listen()
            listener.settimeout(3)
            require(stat.S_IMODE(path.stat().st_mode) == 0o600, "private socket permissions")
            for identity in ("127.0.0.1", "wrong.invalid"):
                thread = threading.Thread(target=serve_once, args=(listener,))
                thread.start()
                try:
                    with socket.socket(socket.AF_UNIX) as client:
                        client.settimeout(3)
                        client.connect(str(path))
                        try:
                            with client_context.wrap_socket(client, server_hostname=identity) as peer:
                                peer.sendall(b"ping")
                                require(peer.recv(4) == b"pong", "broker fixture exchange")
                            require(identity == "127.0.0.1", "wrong TLS peer accepted")
                        except ssl.SSLCertVerificationError:
                            require(identity == "wrong.invalid", "expected TLS peer rejected")
                finally:
                    thread.join()
    finally:
        path.unlink(missing_ok=True)
    with socket.socket(socket.AF_UNIX) as client:
        try:
            client.connect(str(path))
        except FileNotFoundError:
            return
        raise ValueError("private socket survived fixture cleanup")


def private_json(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n")
    path.chmod(0o600)


def use_pinned_python(source, body, *args, extra_env=None):
    env = {"PATH": "/usr/bin:/bin", "HOME": "/nonexistent",
           "PYTHONPATH": f"{source}:{source / 'vendor/task-system-executor'}",
           "PYTHONDONTWRITEBYTECODE": "1"}
    if extra_env:
        env.update(extra_env)
    subprocess.run([sys.executable, "-c", body, *args], cwd=source, env=env, check=True)


def validate_runtime(root, app, worker, executor, vps):
    use_pinned_python(app, """
import inspect
import sys
from pathlib import Path
from profile_os.autonomy_pilot import _canonical_models
assert all(Path(inspect.getfile(model)) == Path(sys.argv[1]) / 'io_models.py'
           for model in _canonical_models())
""", vps, extra_env={"AUTONOMY_EXECUTOR_SOURCE": str(vps)})
    use_pinned_python(worker, """
import os
import sys
from pathlib import Path
from autonomy_worker_runtime import LiveExecutorSettings, WorkerConfigurationError
from codex_executor_remote import RemoteSettings
config, socket_path, broker = sys.argv[1:]
assert LiveExecutorSettings.load(config, expected_broker_url=broker).read_only_qualification
assert RemoteSettings.from_env().socket_path == Path(socket_path)
assert RemoteSettings.agy_from_env() is None
os.environ['AUTONOMY_AGY_EXECUTOR_SOCKET'] = 'relative.sock'
try:
    RemoteSettings.agy_from_env()
except ValueError:
    pass
else:
    raise AssertionError('relative AGY socket accepted')
try:
    LiveExecutorSettings.load(config, expected_broker_url='https://wrong.invalid')
except WorkerConfigurationError:
    pass
else:
    raise AssertionError('inconsistent broker URL accepted')
""", root / "worker.json", root / "run/autonomy-v1/codex/api.sock",
        "https://127.0.0.1:30889/broker/mcp",
        extra_env=dict(line.split("=", 1) for line in (root / "worker.env").read_text().splitlines()))
    use_pinned_python(executor, """
import json
import sys
from pathlib import Path
from codex_container_execution import ContainerRuntime
root = Path(sys.argv[1])
runtime = ContainerRuntime(json.loads((root / 'synthetic-config.json').read_text()),
                           root / 'state/codex', root / 'state/workspaces')
assert runtime.config['provider'] == 'fake' and runtime.auth is None
""", root)
    use_pinned_python(vps, """
import stat
import sys
import threading
from host_lease_broker import Broker
from host_lease_client import call
from host_lease_service import Server
with Server(Broker(sys.argv[1])) as server:
    path = server.path
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert call(path, {'api_version': '1', 'operation': 'readiness'})['ok']
        assert call(path, {'api_version': '0', 'operation': 'readiness'})['error']['code'] == 'invalid_request'
    finally:
        server.shutdown()
        thread.join()
assert not path.exists()
""", root / "state/hlb")
    print("Pinned gateway models, worker settings, fake Codex config and HLB Unix API validated")


def qualify(root, app, worker, executor, vps):
    root.mkdir(mode=0o700)
    units = root / "units"
    units.mkdir()
    source = app / "ops/autonomy-source/yoga/units"
    runtime, state = root / "run", root / "state"
    python = sys.executable
    gateway_env, worker_env = root / "gateway.env", root / "worker.env"
    gateway_env.write_text(f"AUTONOMY_PILOT_BIND=127.0.0.1\nAUTONOMY_PILOT_PORT=30889\n"
                           f"AUTONOMY_PILOT_TLS_CERT={root / 'ca.pem'}\n"
                           f"AUTONOMY_PILOT_TLS_KEY={root / 'synthetic.pem'}\n")
    broker_url = "https://127.0.0.1:30889/broker/mcp"
    worker_env.write_text(f"AUTONOMY_EXECUTOR_SOCKET={runtime / 'autonomy-v1/codex/api.sock'}\n"
                          f"AUTONOMY_LIVE_EXECUTOR_CONFIG_FILE={root / 'worker.json'}\n"
                          f"AUTONOMY_TURN_BROKER_URL={broker_url}\n")
    for directory in (state / "codex", state / "workspaces", state / "receipts", root / "auth",
                      root / "standalone/codex-resources", root / "task-source"):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in ("bin/codex", "bin/codex-code-mode-host", "bin/codex-exec-server", "codex-path/rg"):
        stub = root / "standalone" / name
        stub.parent.mkdir(exist_ok=True)
        stub.write_text("#!/bin/sh\nexit 1\n")
        stub.chmod(0o700)
    private_json(root / "standalone/codex-package.json", {})
    private_json(root / "auth/auth.json", {})
    subprocess.run(["git", "init", "-q", "--bare", root / "task-source"], check=True)
    private_json(root / "worker.json", {
        "workspaces_root": str(state / "workspaces"), "receipts_root": str(state / "receipts"),
        "sources": {"fixture/task-system": {"main": str(root / "task-source")}},
        "executable": "/usr/bin/false", "authentication_home": str(root / "auth"),
        "broker_url": broker_url, "read_only_qualification": True,
    })
    config = root / "synthetic-config.json"
    private_json(config, {
        "version": 1, "image": "sha256:" + "0" * 64, "release_dir": str(root / "standalone"),
        "provider": "fake", "auth_source": None,
    })
    updates = {
        "autonomy-v1-gateway.service": replace_directives(
            (app / "ops/autonomy-pilot/autonomy-v1-gateway.service").read_text(),
            User="release-fixture", Group="release-fixture", WorkingDirectory=app,
            EnvironmentFile=gateway_env,
            Environment=f"AUTONOMY_EXECUTOR_SOURCE={vps}",
            ExecStart=f"{python} -m profile_os.autonomy_pilot serve",
            ReadWritePaths=state,
        ),
        "host-lease-broker.service": render(
            (worker / "deploy/yoga-stack/host-lease-broker.service.in").read_text(),
            PYTHON=python, REPO_ROOT=vps, STATE_DIR=state,
        ),
        "codex-executor-trusted.service": render(
            (executor / "deploy/codex-executor/trusted-service.service.in").read_text(),
            SOURCE=executor, PYTHON=python, SOCKET=runtime / "autonomy-v1/codex/api.sock",
            STATE=state / "codex", WORKSPACES=state / "workspaces", CONFIG=config,
            HOST_LEASE_STATE=state / "hlb", RUN_DIR=runtime, STATE_DIR=state,
        ),
        "agy-executor-trusted.service": render(
            (worker / "deploy/codex-executor/agy-executor-trusted.service.in").read_text(),
            RUNTIME_DIR=worker, PYTHON_BIN=python, AGY_BINARY="/usr/bin/false",
            WORKSPACE_ROOT=state / "workspaces",
        ).replace("/run/user/%U", str(runtime)).replace("%h/.local/state/yoga-stack", str(state))
         .replace("%h/.local/state/autonomy-v1", str(state)),
        "executors.slice": (worker / "deploy/yoga-stack/executors.slice").read_text(),
    }
    # Keep the broker dependency, private socket and CA from the installed reference
    # without inheriting the older checkout or runtime paths in its other drop-in.
    historical = (source / "codex-executor-trusted.service.d/60-autonomy-engineering.conf").read_text()
    broker_dropin = historical[historical.index("[Unit]"):]
    broker_dropin = broker_dropin.replace("%t", str(runtime))
    broker_dropin = re.sub(r"(?m)^(Environment=AUTONOMY_PRIVATE_BROKER_CA_BUNDLE=).*",
                          lambda match: match[1] + str(root / "ca.pem"), broker_dropin)
    updates["codex-executor-trusted.service"] += "\n" + broker_dropin
    for role in ("agent", "coordinator"):
        name = f"autonomy-v1-{role}.service"
        updates[name] = replace_directives(
            (source / name).read_text(), WorkingDirectory=worker, EnvironmentFile=worker_env,
            ExecStart=f"{python} -m autonomy_worker_runtime --role {role}",
        )
    for extension in ("socket", "service"):
        name = f"autonomy-v1-turn-broker.{extension}"
        updates[name] = (executor / "systemd" / name).read_text().replace("%t", str(runtime))
    for tunnel in ("autonomy-v1-tunnel.service", "autonomy-v1-gateway-tunnel.service"):
        updates[tunnel] = "[Unit]\nDescription=Offline dependency stub\n[Service]\nExecStart=/usr/bin/false\n"
    for name, body in updates.items():
        (units / name).write_text(body)
    socket_path = check(units, root, app, worker, executor, vps)
    socket_fixture(socket_path, root)
    validate_runtime(root, app, worker, executor, vps)
    print("Rendered gateway, agent, coordinator, split executor, HLB, broker and offline AGY units")
    print("Private TLS Unix fixture accepted the correct identity, rejected the wrong identity and removed the listener")

    for name, old, new, detail in (
        ("autonomy-v1-turn-broker.socket", "SocketMode=0600", "SocketMode=0666", "socket lifecycle"),
        ("agy-executor-trusted.service", "--egress-mode offline", "--egress-mode scoped_proxy", "AGY egress"),
        ("autonomy-v1-gateway.service", f"AUTONOMY_EXECUTOR_SOURCE={vps}",
         f"AUTONOMY_EXECUTOR_SOURCE={worker}", "VPS source"),
    ):
        path = units / name
        original = path.read_text()
        require(old in original, f"negative fixture cannot replace {old}")
        try:
            path.write_text(original.replace(old, new))
            try:
                check(units, root, app, worker, executor, vps)
            except ValueError as error:
                require(detail in str(error), f"unexpected negative result: {error}")
            else:
                raise RuntimeError(f"malformed unit accepted: {name}")
        finally:
            path.write_text(original)
    print("Rejected unsafe broker permissions, AGY egress drift and VPS role substitution")
    subprocess.run(["systemd-analyze", "--generators=no", "verify", *sorted(units.iterdir())],
                   env={**os.environ, "SYSTEMD_UNIT_PATH": f"{units}:"}, check=True)
    print("systemd-analyze verify passed without activation")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "app", "worker", "executor", "vps"):
        parser.add_argument(name, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    qualify(args.fixture, args.app, args.worker, args.executor, args.vps)
