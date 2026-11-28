#!/usr/bin/env python3
"""Locked image-only release API for the VPS platform.

Runs as unprivileged user `platform-api` on loopback (behind Caddy TLS).
Accepts ONLY `{service, image}` matching the root-owned policy allowlist and
an immutable `@sha256:<64hex>` digest. Every decision (promoted, failed_canary,
rolled_back, denied) writes a durable auditable receipt.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import socket
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

ALLOWED_REQUEST_KEYS = frozenset({"service", "image"})
SERVICE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,48}$")
DIGEST_SUFFIX_RE = re.compile(r"@sha256:[0-9a-f]{64}$")
MAX_BODY_BYTES = 8192


@dataclass(frozen=True)
class ServicePolicy:
    service: str
    allowed_repo: str
    socket_path: str


@dataclass(frozen=True)
class ApiPolicy:
    services: dict[str, ServicePolicy]

    @classmethod
    def from_file(cls, path: Path) -> "ApiPolicy":
        raw = json.loads(path.read_text(encoding="utf-8"))
        services: dict[str, ServicePolicy] = {}
        for name, cfg in raw.get("services", {}).items():
            if not isinstance(name, str) or not SERVICE_NAME_RE.fullmatch(name):
                raise ValueError(f"Invalid service name in policy: {name!r}")
            repo = cfg["allowed_repo"]
            sock = cfg["socket_path"]
            if not isinstance(repo, str) or not repo or "@" in repo or ":" in repo.split("/")[-1]:
                raise ValueError(f"Invalid allowed_repo in policy for {name}: {repo!r}")
            services[name] = ServicePolicy(service=name, allowed_repo=repo, socket_path=sock)
        return cls(services=services)


def validate_release_payload(
    payload: Any, policy: ApiPolicy
) -> tuple[ServicePolicy | None, str | None, str | None, str | None]:
    """Validate incoming release request strictly.

    Returns `(service_policy, image, error_code, error_message)`.
    """
    if not isinstance(payload, dict):
        return None, None, "invalid_body", "Request body must be a JSON object."

    keys = set(payload.keys())
    extra = sorted(keys - ALLOWED_REQUEST_KEYS)
    if extra:
        return (
            None,
            None,
            "forbidden_fields",
            f"Only 'service' and 'image' are accepted; forbidden fields: {', '.join(extra)}",
        )
    missing = sorted(ALLOWED_REQUEST_KEYS - keys)
    if missing:
        return (
            None,
            None,
            "missing_fields",
            f"Missing required fields: {', '.join(missing)}",
        )

    service = payload["service"]
    image = payload["image"]
    if not isinstance(service, str) or not SERVICE_NAME_RE.fullmatch(service):
        return None, None, "invalid_service", "Service name is invalid."

    svc_policy = policy.services.get(service)
    if svc_policy is None:
        return (
            None,
            None,
            "service_not_allowlisted",
            f"Service {service!r} is not allowlisted for deployment.",
        )

    if not isinstance(image, str) or not image.strip() or any(c.isspace() for c in image):
        return None, None, "invalid_image", "Image must be a non-empty digest-pinned reference."

    if not DIGEST_SUFFIX_RE.search(image):
        return (
            None,
            None,
            "mutable_image_rejected",
            "Image must be pinned to an immutable @sha256:<64-hex> digest (tags are rejected).",
        )

    repo_part, digest_part = image.split("@", 1)
    if repo_part != svc_policy.allowed_repo:
        return (
            None,
            None,
            "repo_not_allowlisted",
            f"Repository {repo_part!r} is not allowlisted for service {service!r}.",
        )
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest_part):
        return None, None, "invalid_digest", "Digest format is invalid."

    return svc_policy, image, None, None


class ReceiptStore:
    def __init__(self, receipts_dir: Path) -> None:
        self.receipts_dir = receipts_dir
        self.receipts_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def write(self, receipt: dict[str, Any]) -> Path:
        release_id = receipt["release_id"]
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", release_id):
            raise ValueError(f"Unsafe release_id: {release_id!r}")
        target = self.receipts_dir / f"{release_id}.json"
        tmp = self.receipts_dir / f".{release_id}.tmp"
        encoded = json.dumps(receipt, indent=2, sort_keys=True) + "\n"
        with self._lock:
            tmp.write_text(encoded, encoding="utf-8")
            os.chmod(tmp, 0o640)
            tmp.replace(target)
        return target

    def read(self, release_id: str) -> dict[str, Any] | None:
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", release_id):
            return None
        target = self.receipts_dir / f"{release_id}.json"
        if not target.is_file():
            return None
        return json.loads(target.read_text(encoding="utf-8"))

    def list_recent(self, limit: int = 20) -> list[dict[str, Any]]:
        files = sorted(
            self.receipts_dir.glob("*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[: max(1, min(limit, 100))]
        items = []
        for path in files:
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                items.append(
                    {
                        "release_id": data.get("release_id"),
                        "timestamp": data.get("timestamp"),
                        "service": data.get("service"),
                        "requested_image": data.get("requested_image"),
                        "status": data.get("status"),
                    }
                )
            except Exception:
                continue
        return items


def unix_socket_dispatch(socket_path: str, request: dict[str, Any], timeout: float = 300.0) -> dict[str, Any]:
    raw = (json.dumps(request, separators=(",", ":")) + "\n").encode("utf-8")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(socket_path)
        sock.sendall(raw)
        sock.shutdown(socket.SHUT_WR)
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > 1024 * 1024:
                raise RuntimeError("Deployer response exceeded 1 MiB limit")
            chunks.append(chunk)
    body = b"".join(chunks).decode("utf-8").strip()
    if not body:
        raise RuntimeError("Empty response from service deployer")
    return json.loads(body)


class ReleaseController:
    def __init__(
        self,
        *,
        policy: ApiPolicy,
        auth_token: str,
        receipts: ReceiptStore,
        dispatcher: Callable[[str, dict[str, Any]], dict[str, Any]] = unix_socket_dispatch,
    ) -> None:
        if not auth_token or len(auth_token) < 24:
            raise ValueError("auth_token must be at least 24 characters")
        self.policy = policy
        self._auth_token = auth_token
        self.receipts = receipts
        self._dispatcher = dispatcher
        self._service_locks: dict[str, threading.Lock] = {
            name: threading.Lock() for name in policy.services
        }

    def check_auth(self, authorization_header: str | None) -> bool:
        if not authorization_header or not authorization_header.startswith("Bearer "):
            return False
        presented = authorization_header[7:].strip()
        return hmac.compare_digest(presented, self._auth_token)

    def handle_release(self, payload: Any) -> tuple[int, dict[str, Any]]:
        release_id = f"rel-{int(time.time())}-{uuid.uuid4().hex[:12]}"
        timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        svc_policy, image, err_code, err_msg = validate_release_payload(payload, self.policy)
        if err_code is not None or svc_policy is None or image is None:
            status_code = (
                HTTPStatus.FORBIDDEN
                if err_code in ("service_not_allowlisted", "repo_not_allowlisted", "forbidden_fields")
                else HTTPStatus.BAD_REQUEST
            )
            receipt = {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": payload.get("service") if isinstance(payload, dict) else None,
                "requested_image": payload.get("image") if isinstance(payload, dict) else None,
                "status": "denied",
                "error_code": err_code,
                "error": err_msg,
                "steps": [{"step": "policy_validate", "ok": False, "detail": err_msg}],
            }
            self.receipts.write(receipt)
            return int(status_code), receipt

        lock = self._service_locks[svc_policy.service]
        if not lock.acquire(blocking=False):
            receipt = {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": svc_policy.service,
                "requested_image": image,
                "status": "rejected_busy",
                "error_code": "deploy_in_progress",
                "error": f"Another deployment is already running for {svc_policy.service}.",
                "steps": [],
            }
            self.receipts.write(receipt)
            return int(HTTPStatus.CONFLICT), receipt

        try:
            deployer_req = {
                "release_id": release_id,
                "service": svc_policy.service,
                "image": image,
            }
            result = self._dispatcher(svc_policy.socket_path, deployer_req)
            result.setdefault("release_id", release_id)
            result.setdefault("timestamp", timestamp)
            result.setdefault("service", svc_policy.service)
            result.setdefault("requested_image", image)
            self.receipts.write(result)
            final_status = result.get("status")
            if final_status == "promoted":
                http_code = int(HTTPStatus.OK)
            elif final_status == "denied":
                http_code = int(HTTPStatus.FORBIDDEN)
            else:
                http_code = int(HTTPStatus.UNPROCESSABLE_ENTITY)
            return http_code, result
        except Exception as exc:
            receipt = {
                "release_id": release_id,
                "timestamp": timestamp,
                "service": svc_policy.service,
                "requested_image": image,
                "status": "deployer_error",
                "error_code": "deployer_unreachable",
                "error": str(exc),
                "steps": [{"step": "dispatch", "ok": False, "detail": str(exc)}],
            }
            self.receipts.write(receipt)
            return int(HTTPStatus.BAD_GATEWAY), receipt
        finally:
            lock.release()


def make_handler(controller: ReleaseController) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "platform-release-api/1"

        def log_message(self, fmt: str, *args: Any) -> None:
            sys.stderr.write(f"[platform-api] {self.address_string()} {fmt % args}\n")

        def _send_json(self, code: int, body: dict[str, Any]) -> None:
            raw = (json.dumps(body, sort_keys=True) + "\n").encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _require_auth(self) -> bool:
            if not controller.check_auth(self.headers.get("Authorization")):
                self._send_json(
                    int(HTTPStatus.UNAUTHORIZED),
                    {"error_code": "unauthorized", "error": "Valid Bearer token required."},
                )
                return False
            return True

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/v1/health":
                self._send_json(int(HTTPStatus.OK), {"ok": True, "service": "platform-release-api"})
                return
            if not self._require_auth():
                return
            if path == "/v1/releases":
                self._send_json(
                    int(HTTPStatus.OK),
                    {"releases": controller.receipts.list_recent(25)},
                )
                return
            if path.startswith("/v1/releases/"):
                release_id = path[len("/v1/releases/") :]
                receipt = controller.receipts.read(release_id)
                if receipt is None:
                    self._send_json(
                        int(HTTPStatus.NOT_FOUND),
                        {"error_code": "not_found", "error": "Receipt not found."},
                    )
                    return
                self._send_json(int(HTTPStatus.OK), receipt)
                return
            self._send_json(
                int(HTTPStatus.NOT_FOUND),
                {"error_code": "not_found", "error": "Unknown endpoint."},
            )

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if not self._require_auth():
                return
            if path != "/v1/releases":
                self._send_json(
                    int(HTTPStatus.NOT_FOUND),
                    {"error_code": "not_found", "error": "Unknown endpoint."},
                )
                return
            try:
                content_length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send_json(
                    int(HTTPStatus.BAD_REQUEST),
                    {"error_code": "invalid_length", "error": "Invalid Content-Length."},
                )
                return
            if content_length <= 0 or content_length > MAX_BODY_BYTES:
                self._send_json(
                    int(HTTPStatus.REQUEST_ENTITY_TOO_LARGE if content_length > MAX_BODY_BYTES else HTTPStatus.BAD_REQUEST),
                    {"error_code": "invalid_body_size", "error": f"Body must be 1..{MAX_BODY_BYTES} bytes."},
                )
                return
            raw = self.rfile.read(content_length)
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                self._send_json(
                    int(HTTPStatus.BAD_REQUEST),
                    {"error_code": "invalid_json", "error": "Request body must be valid JSON."},
                )
                return
            code, receipt = controller.handle_release(payload)
            self._send_json(code, receipt)

    return Handler


def main() -> int:
    host = os.environ.get("PLATFORM_API_HOST", "127.0.0.1")
    port = int(os.environ.get("PLATFORM_API_PORT", "18443"))
    policy_path = Path(os.environ.get("PLATFORM_POLICY_PATH", "/etc/platform/api/policy.json"))
    receipts_dir = Path(os.environ.get("PLATFORM_RECEIPTS_DIR", "/var/lib/platform/receipts"))
    auth_token = os.environ.get("PLATFORM_DEPLOY_TOKEN", "").strip()

    policy = ApiPolicy.from_file(policy_path)
    store = ReceiptStore(receipts_dir)
    controller = ReleaseController(policy=policy, auth_token=auth_token, receipts=store)

    server = ThreadingHTTPServer((host, port), make_handler(controller))
    sys.stderr.write(f"[platform-api] listening on http://{host}:{port} services={sorted(policy.services)}\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
