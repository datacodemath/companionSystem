#!/usr/bin/env python3
"""Unprivileged per-service rootless Podman/Quadlet deployer.

Runs strictly as the service's own unprivileged OS user (e.g.
`svc-companions-canary`), with ZERO root, ZERO sudo, ZERO Docker socket, and
ZERO ability to modify its root-owned Quadlet units or secrets.

Listens on a service-private Unix domain socket and accepts ONLY:
    {"release_id": "...", "service": "<policy.service>", "image": "<allowed_repo>@sha256:<64hex>"}

Workflow:
1. Re-verify service + immutable digest against root-owned policy.json.
2. Pull exact immutable image digest via rootless Podman + root-owned read-only authfile.
3. Inspect pulled image and confirm exact RepoDigests match.
4. Run an ephemeral synthetic canary stack (backend + mcp) with fresh temp data
   and locked container security flags; verify backend /health, MCP /health,
   JSON-RPC initialize, notifications/initialized, tools/list, unauth 401, and
   bad-origin 403. Always clean up ephemeral resources.
5. Tag verified image ID as `localhost/platform-<service>:active` and restart
   the root-owned Quadlet user units via `systemctl --user`.
6. Run live verification through the configured HTTPS/MCP endpoints.
7. On live verification failure, automatically roll back the `:active` tag to
   the saved previous known-good image ID, restart Quadlet units, and re-verify.
8. Return a structured auditable receipt.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")


@dataclass(frozen=True)
class ServiceDeployPolicy:
    service: str
    allowed_repo: str
    socket_path: Path
    state_file: Path
    authfile: Path
    secrets_env_file: Path
    identity_file: Path
    active_tag: str
    backend_unit: str
    mcp_unit: str
    canary_backend_port: int
    canary_mcp_port: int
    live_health_url: str
    live_mcp_url: str
    startup_timeout_seconds: int = 45

    @classmethod
    def from_file(cls, path: Path) -> "ServiceDeployPolicy":
        d = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            service=d["service"],
            allowed_repo=d["allowed_repo"],
            socket_path=Path(d["socket_path"]),
            state_file=Path(d["state_file"]),
            authfile=Path(d["authfile"]),
            secrets_env_file=Path(d["secrets_env_file"]),
            identity_file=Path(d["identity_file"]),
            active_tag=d["active_tag"],
            backend_unit=d["backend_unit"],
            mcp_unit=d["mcp_unit"],
            canary_backend_port=int(d.get("canary_backend_port", 18100)),
            canary_mcp_port=int(d.get("canary_mcp_port", 18180)),
            live_health_url=d["live_health_url"],
            live_mcp_url=d["live_mcp_url"],
            startup_timeout_seconds=int(d.get("startup_timeout_seconds", 45)),
        )


def parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip().strip('"').strip("'")
    return values


def _http_call(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    payload: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict[str, str], bytes]:
    req_headers = dict(headers or {})
    data = None
    if payload is not None:
        req_headers.setdefault("Content-Type", "application/json")
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, method=method, headers=req_headers, data=data)
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        resp = exc
    with resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        return int(resp.status), resp_headers, resp.read()


def wait_for_health(url: str, timeout_seconds: int = 45) -> tuple[bool, str]:
    deadline = time.monotonic() + timeout_seconds
    last_err = "no response"
    while time.monotonic() < deadline:
        try:
            status, _, body = _http_call("GET", url, timeout=3.0)
            if status == 200:
                return True, body.decode("utf-8", errors="replace").strip()[:200]
            last_err = f"HTTP {status}"
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.75)
    return False, f"Timed out waiting for {url}: {last_err}"


def verify_mcp_endpoint(
    *,
    health_url: str,
    mcp_url: str,
    bearer_token: str,
    http_call: Callable[..., tuple[int, dict[str, str], bytes]] = _http_call,
) -> tuple[bool, dict[str, Any]]:
    """Run protocol + auth boundary verification against a Companions MCP endpoint."""
    details: dict[str, Any] = {}
    status, _, body = http_call("GET", health_url, timeout=10.0)
    if status != 200:
        return False, {"failed_check": "health", "status": status}
    details["health_status"] = status

    # Unauthenticated access MUST be rejected with 401.
    unauth_status, _, _ = http_call(
        "POST",
        mcp_url,
        headers={"MCP-Protocol-Version": "2025-11-25", "Accept": "application/json"},
        payload={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        timeout=10.0,
    )
    if unauth_status != 401:
        return False, {"failed_check": "unauth_rejected", "status": unauth_status}
    details["unauth_status"] = unauth_status

    # Disallowed Origin MUST be rejected with 403.
    origin_status, _, _ = http_call(
        "POST",
        mcp_url,
        headers={
            "Authorization": f"Bearer {bearer_token}",
            "Origin": "https://evil.example",
            "MCP-Protocol-Version": "2025-11-25",
            "Accept": "application/json",
        },
        payload={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        timeout=10.0,
    )
    if origin_status != 403:
        return False, {"failed_check": "bad_origin_rejected", "status": origin_status}
    details["bad_origin_status"] = origin_status

    base_headers = {
        "Authorization": f"Bearer {bearer_token}",
        "MCP-Protocol-Version": "2025-11-25",
        "Accept": "application/json, text/event-stream",
    }

    def rpc(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        st, _, raw = http_call(
            "POST",
            mcp_url,
            headers=base_headers,
            payload={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
            timeout=15.0,
        )
        if st != 200:
            raise RuntimeError(f"RPC {method} returned HTTP {st}")
        if raw.startswith(b"event:"):
            raw = next(line[6:] for line in raw.splitlines() if line.startswith(b"data: "))
        parsed = json.loads(raw.decode("utf-8"))
        if "error" in parsed:
            raise RuntimeError(f"RPC {method} error: {parsed['error']}")
        return parsed["result"]

    init_res = rpc(
        "initialize",
        {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "platform-canary", "version": "1"}},
    )
    if init_res.get("protocolVersion") != "2025-11-25":
        return False, {"failed_check": "initialize_protocol", "got": init_res.get("protocolVersion")}

    notif_status, _, _ = http_call(
        "POST",
        mcp_url,
        headers=base_headers,
        payload={"jsonrpc": "2.0", "method": "notifications/initialized"},
        timeout=10.0,
    )
    if notif_status != 202:
        return False, {"failed_check": "notifications_initialized", "status": notif_status}

    tools_res = rpc("tools/list")
    tool_names = [t.get("name") for t in tools_res.get("tools", [])]
    if "summon_companion" not in tool_names:
        return False, {"failed_check": "tools_list", "tool_count": len(tool_names)}
    details["tool_count"] = len(tool_names)
    return True, details


class RuntimeOps:
    """Thin abstraction over podman + systemctl --user so unit tests can mock it cleanly."""

    def __init__(self, policy: ServiceDeployPolicy) -> None:
        self.policy = policy

    def _run(self, cmd: list[str], *, check: bool = True, timeout: int = 180) -> subprocess.CompletedProcess[str]:
        return subprocess.run(cmd, check=check, capture_output=True, text=True, timeout=timeout)

    def pull_and_verify_digest(self, image_ref: str) -> str:
        cmd = ["podman", "pull"]
        if self.policy.authfile.is_file():
            cmd += ["--authfile", str(self.policy.authfile)]
        cmd.append(image_ref)
        proc = self._run(cmd, check=False, timeout=300)
        if proc.returncode != 0:
            raise RuntimeError(f"podman pull failed ({proc.returncode}): {proc.stderr.strip()[:400]}")

        insp = self._run(["podman", "image", "inspect", image_ref], check=False, timeout=30)
        if insp.returncode != 0:
            raise RuntimeError(f"podman image inspect failed: {insp.stderr.strip()[:300]}")
        entries = json.loads(insp.stdout)
        if not entries:
            raise RuntimeError("podman image inspect returned empty list")
        entry = entries[0]
        repo_digests = entry.get("RepoDigests") or []
        if image_ref not in repo_digests:
            raise RuntimeError(
                f"Pulled image RepoDigests {repo_digests!r} does not contain requested {image_ref!r}"
            )
        image_id = entry.get("Id")
        if not isinstance(image_id, str) or len(image_id) < 12:
            raise RuntimeError("Invalid image Id from podman inspect")
        return image_id

    def run_synthetic_canary(self, release_id: str, image_id: str) -> tuple[bool, dict[str, Any]]:
        safe_suffix = re.sub(r"[^a-z0-9]", "", release_id.lower())[-16:]
        net_name = f"canary-syn-{safe_suffix}"
        backend_name = f"canary-syn-be-{safe_suffix}"
        mcp_name = f"canary-syn-mcp-{safe_suffix}"
        syn_bridge_bearer = secrets.token_urlsafe(32)
        syn_connector_token = secrets.token_urlsafe(32)
        syn_oauth_key = secrets.token_urlsafe(32)
        syn_closeout_key = secrets.token_urlsafe(32)

        tmpdir = Path(tempfile.mkdtemp(prefix=f"canary-{safe_suffix}-"))
        data_dir = tmpdir / "data"
        oauth_dir = tmpdir / "oauth-state"
        data_dir.mkdir(mode=0o700)
        oauth_dir.mkdir(mode=0o700)
        identity_path = tmpdir / "identity.md"
        identity_path.write_text("# Synthetic Canary Identity\nNot production data.\n", encoding="utf-8")

        try:
            self._run(["podman", "network", "create", net_name], check=True, timeout=30)

            backend_cmd = [
                "podman", "run", "-d",
                "--name", backend_name,
                "--network", net_name,
                "--userns=keep-id",
                "--read-only",
                "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=128",
                "--memory=512m",
                "--cpus=1.0",
                "-p", f"127.0.0.1:{self.policy.canary_backend_port}:8000",
                "-v", f"{data_dir}:/app/data:rw",
                "-v", f"{identity_path}:/app/identity.md:ro",
                "-e", "PYTHONDONTWRITEBYTECODE=1",
                "-e", "PROFILE_OS_DATA_DIR=/app/data",
                "-e", "PROFILE_OS_AUTH_ENABLED=1",
                "-e", "PROFILE_OS_READ_ONLY=0",
                "-e", "PROFILE_OS_SEED_DEMO_PROFILES=1",
                "-e", "PROFILE_OS_MCP_BACKEND_PROFILES=*",
                "-e", f"PROFILE_OS_MCP_BACKEND_BEARER={syn_bridge_bearer}",
                "-e", "PROFILE_OS_IDENTITY_FILE=/app/identity.md",
                image_id,
                "/bin/sh", "-c",
                'python -m profile_os.bootstrap_bridge --data-dir /app/data --secret "$PROFILE_OS_MCP_BACKEND_BEARER" --profiles "*" && uvicorn profile_os.api:app --host 0.0.0.0 --port 8000',
            ]
            proc = self._run(backend_cmd, check=False, timeout=60)
            if proc.returncode != 0:
                return False, {"stage": "start_backend", "stderr": proc.stderr.strip()[:400]}

            ok, detail = wait_for_health(
                f"http://127.0.0.1:{self.policy.canary_backend_port}/health",
                timeout_seconds=self.policy.startup_timeout_seconds,
            )
            if not ok:
                logs = self._run(["podman", "logs", "--tail", "30", backend_name], check=False).stderr
                return False, {"stage": "backend_health", "detail": detail, "logs": logs[-400:]}

            mcp_cmd = [
                "podman", "run", "-d",
                "--name", mcp_name,
                "--network", net_name,
                "--userns=keep-id",
                "--read-only",
                "--tmpfs", "/tmp:rw,noexec,nosuid,size=64m",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=128",
                "--memory=512m",
                "--cpus=1.0",
                "-p", f"127.0.0.1:{self.policy.canary_mcp_port}:8080",
                "-v", f"{oauth_dir}:/app/oauth-state:rw",
                "-e", "PYTHONDONTWRITEBYTECODE=1",
                "-e", f"PROFILE_OS_BRIDGE_BASE_URL=http://{backend_name}:8000",
                "-e", f"PROFILE_OS_BRIDGE_BEARER={syn_bridge_bearer}",
                "-e", f"MCP_PUBLIC_BASE_URL=http://127.0.0.1:{self.policy.canary_mcp_port}",
                "-e", "MCP_ALLOWED_ORIGINS=https://claude.ai,https://*.claude.ai",
                "-e", "MCP_OAUTH_ALLOWED_REDIRECT_HOSTS=claude.ai,*.claude.ai",
                "-e", f"MCP_CONNECTOR_TOKEN={syn_connector_token}",
                "-e", f"MCP_CONNECTOR_TOKENS={syn_connector_token}",
                "-e", f"MCP_OAUTH_SIGNING_KEY={syn_oauth_key}",
                "-e", f"MCP_CLOSEOUT_SIGNING_KEY={syn_closeout_key}",
                "-e", "MCP_AUTH_REQUIRED=1",
                "-e", "MCP_OMIT_OUTPUT_SCHEMAS=1",
                "-e", "MCP_OAUTH_STATE_FILE=/app/oauth-state/clients.json",
                "-e", "MCP_CLOSEOUT_CODE_STATE_FILE=/app/oauth-state/closeout-codes.sqlite3",
                image_id,
                "uvicorn", "profile_os.mcp_server:app", "--host", "0.0.0.0", "--port", "8080",
            ]
            proc = self._run(mcp_cmd, check=False, timeout=60)
            if proc.returncode != 0:
                return False, {"stage": "start_mcp", "stderr": proc.stderr.strip()[:400]}

            ok, detail = wait_for_health(
                f"http://127.0.0.1:{self.policy.canary_mcp_port}/health",
                timeout_seconds=self.policy.startup_timeout_seconds,
            )
            if not ok:
                logs = self._run(["podman", "logs", "--tail", "30", mcp_name], check=False).stderr
                return False, {"stage": "mcp_health", "detail": detail, "logs": logs[-400:]}

            return verify_mcp_endpoint(
                health_url=f"http://127.0.0.1:{self.policy.canary_mcp_port}/health",
                mcp_url=f"http://127.0.0.1:{self.policy.canary_mcp_port}/mcp",
                bearer_token=syn_connector_token,
            )
        finally:
            self._run(["podman", "rm", "-f", mcp_name, backend_name], check=False, timeout=30)
            self._run(["podman", "network", "rm", "-f", net_name], check=False, timeout=30)
            shutil.rmtree(tmpdir, ignore_errors=True)

    def promote_image(self, image_id: str) -> None:
        self._run(["podman", "tag", image_id, self.policy.active_tag], check=True, timeout=30)
        self._run(["systemctl", "--user", "restart", self.policy.backend_unit], check=True, timeout=60)
        self._run(["systemctl", "--user", "restart", self.policy.mcp_unit], check=True, timeout=60)

    def verify_live(self) -> tuple[bool, dict[str, Any]]:
        env_vals = parse_env_file(self.policy.secrets_env_file)
        token = env_vals.get("MCP_CONNECTOR_TOKEN") or env_vals.get("MCP_CONNECTOR_TOKENS", "").split(",")[0].strip()
        if not token:
            return False, {"stage": "live_config", "detail": "Missing canary MCP_CONNECTOR_TOKEN"}
        ok, detail = wait_for_health(
            self.policy.live_health_url,
            timeout_seconds=self.policy.startup_timeout_seconds,
        )
        if not ok:
            return False, {"stage": "live_health", "detail": detail}
        return verify_mcp_endpoint(
            health_url=self.policy.live_health_url,
            mcp_url=self.policy.live_mcp_url,
            bearer_token=token,
        )


class ServiceDeployer:
    def __init__(self, policy: ServiceDeployPolicy, ops: RuntimeOps | None = None) -> None:
        self.policy = policy
        self.ops = ops or RuntimeOps(policy)

    def _load_state(self) -> dict[str, Any]:
        if not self.policy.state_file.is_file():
            return {}
        return json.loads(self.policy.state_file.read_text(encoding="utf-8"))

    def _save_state(self, state: dict[str, Any]) -> None:
        self.policy.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.policy.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(self.policy.state_file)

    def validate_request(self, req: Any) -> tuple[str | None, str | None, str | None]:
        if not isinstance(req, dict):
            return None, None, "Request must be a JSON object."
        extra = set(req.keys()) - {"release_id", "service", "image"}
        if extra:
            return None, None, f"Forbidden fields at deployer boundary: {sorted(extra)}"
        release_id = req.get("release_id")
        service = req.get("service")
        image = req.get("image")
        if not isinstance(release_id, str) or not RELEASE_ID_RE.fullmatch(release_id):
            return None, None, "Invalid release_id."
        if service != self.policy.service:
            return None, None, f"Service mismatch: expected {self.policy.service!r}, got {service!r}"
        if not isinstance(image, str) or "@" not in image:
            return None, None, "Image must be pinned to @sha256:<64-hex>."
        repo, digest = image.split("@", 1)
        if repo != self.policy.allowed_repo or not DIGEST_RE.fullmatch(digest):
            return None, None, f"Image {image!r} does not match allowlisted repo + sha256 digest."
        return release_id, image, None

    def execute_release(self, req: Any) -> dict[str, Any]:
        timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        release_id, image_ref, err = self.validate_request(req)
        if err or not release_id or not image_ref:
            return {
                "release_id": req.get("release_id") if isinstance(req, dict) else "invalid",
                "timestamp": timestamp,
                "service": self.policy.service,
                "requested_image": req.get("image") if isinstance(req, dict) else None,
                "status": "denied",
                "error": err,
                "steps": [{"step": "deployer_validate", "ok": False, "detail": err}],
            }

        prev = self._load_state()
        prev_image = prev.get("active_image")
        prev_image_id = prev.get("active_image_id")
        steps: list[dict[str, Any]] = []

        # 1. Pull & verify immutable digest
        try:
            verified_id = self.ops.pull_and_verify_digest(image_ref)
            steps.append({"step": "pull_and_verify_digest", "ok": True, "image_id": verified_id})
        except Exception as exc:
            steps.append({"step": "pull_and_verify_digest", "ok": False, "detail": str(exc)})
            return {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": self.policy.service,
                "requested_image": image_ref,
                "previous_image": prev_image,
                "previous_image_id": prev_image_id,
                "active_image": prev_image,
                "active_image_id": prev_image_id,
                "status": "failed_pull",
                "error": str(exc),
                "steps": steps,
            }

        # 2. Synthetic canary against exact pulled image ID
        syn_ok, syn_detail = self.ops.run_synthetic_canary(release_id, verified_id)
        steps.append({"step": "synthetic_canary", "ok": syn_ok, "detail": syn_detail})
        if not syn_ok:
            return {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": self.policy.service,
                "requested_image": image_ref,
                "verified_image_id": verified_id,
                "previous_image": prev_image,
                "previous_image_id": prev_image_id,
                "active_image": prev_image,
                "active_image_id": prev_image_id,
                "status": "failed_canary",
                "error": "Synthetic canary failed; live service was not modified.",
                "steps": steps,
            }

        # 3. Promote active tag & restart root-owned Quadlet units
        try:
            self.ops.promote_image(verified_id)
            steps.append({"step": "promote_quadlet", "ok": True, "active_tag": self.policy.active_tag})
        except Exception as exc:
            steps.append({"step": "promote_quadlet", "ok": False, "detail": str(exc)})
            return self._rollback(
                release_id=release_id,
                timestamp=timestamp,
                image_ref=image_ref,
                verified_id=verified_id,
                prev_image=prev_image,
                prev_image_id=prev_image_id,
                steps=steps,
                reason=f"Promotion failed: {exc}",
            )

        # 4. Live HTTPS/MCP verification
        live_ok, live_detail = self.ops.verify_live()
        steps.append({"step": "live_verify", "ok": live_ok, "detail": live_detail})
        if not live_ok:
            return self._rollback(
                release_id=release_id,
                timestamp=timestamp,
                image_ref=image_ref,
                verified_id=verified_id,
                prev_image=prev_image,
                prev_image_id=prev_image_id,
                steps=steps,
                reason="Live HTTPS/MCP verification failed after promotion.",
            )

        self._save_state(
            {
                "active_image": image_ref,
                "active_image_id": verified_id,
                "last_release_id": release_id,
                "updated_at": timestamp,
            }
        )
        return {
            "release_id": release_id,
            "timestamp": timestamp,
            "service": self.policy.service,
            "requested_image": image_ref,
            "verified_image_id": verified_id,
            "previous_image": prev_image,
            "previous_image_id": prev_image_id,
            "active_image": image_ref,
            "active_image_id": verified_id,
            "status": "promoted",
            "steps": steps,
        }

    def _rollback(
        self,
        *,
        release_id: str,
        timestamp: str,
        image_ref: str,
        verified_id: str,
        prev_image: str | None,
        prev_image_id: str | None,
        steps: list[dict[str, Any]],
        reason: str,
    ) -> dict[str, Any]:
        if not prev_image_id:
            steps.append({"step": "rollback", "ok": False, "detail": "No previous known-good image to roll back to."})
            return {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": self.policy.service,
                "requested_image": image_ref,
                "verified_image_id": verified_id,
                "previous_image": None,
                "previous_image_id": None,
                "active_image": None,
                "active_image_id": None,
                "status": "failed_no_rollback_target",
                "error": reason,
                "steps": steps,
            }

        try:
            self.ops.promote_image(prev_image_id)
            rb_ok, rb_detail = self.ops.verify_live()
            steps.append(
                {
                    "step": "rollback",
                    "ok": rb_ok,
                    "restored_image": prev_image,
                    "restored_image_id": prev_image_id,
                    "live_verify": rb_detail,
                }
            )
            status = "rolled_back" if rb_ok else "rollback_failed"
        except Exception as exc:
            steps.append({"step": "rollback", "ok": False, "detail": str(exc)})
            status = "rollback_failed"

        return {
            "release_id": release_id,
            "timestamp": timestamp,
            "service": self.policy.service,
            "requested_image": image_ref,
            "verified_image_id": verified_id,
            "previous_image": prev_image,
            "previous_image_id": prev_image_id,
            "active_image": prev_image if status == "rolled_back" else None,
            "active_image_id": prev_image_id if status == "rolled_back" else None,
            "status": status,
            "error": reason,
            "steps": steps,
        }


def serve_unix_socket(deployer: ServiceDeployer) -> int:
    sock_path = deployer.policy.socket_path
    sock_path.parent.mkdir(parents=True, exist_ok=True)
    if sock_path.exists():
        sock_path.unlink()

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as srv:
        srv.bind(str(sock_path))
        os.chmod(sock_path, 0o660)
        srv.listen(4)
        sys.stderr.write(
            f"[service-deployer:{deployer.policy.service}] listening on {sock_path}\n"
        )
        while True:
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(15.0)
                chunks: list[bytes] = []
                total = 0
                while True:
                    data = conn.recv(4096)
                    if not data:
                        break
                    total += len(data)
                    if total > 16384:
                        break
                    chunks.append(data)
                try:
                    req = json.loads(b"".join(chunks).decode("utf-8"))
                except Exception:
                    req = None
                receipt = deployer.execute_release(req)
                conn.sendall((json.dumps(receipt, sort_keys=True) + "\n").encode("utf-8"))


def main() -> int:
    policy_path = Path(
        os.environ.get(
            "PLATFORM_SERVICE_POLICY",
            "/etc/platform/services/companions-canary/policy.json",
        )
    )
    policy = ServiceDeployPolicy.from_file(policy_path)
    deployer = ServiceDeployer(policy)
    return serve_unix_socket(deployer)


if __name__ == "__main__":
    raise SystemExit(main())
