"""Private worker RPC using existing Companions worker authentication.

Only trusted supervisors receive this credential. Models receive a different,
turn-scoped MCP capability. No SQL, provisioning or arbitrary method dispatch is
exposed, and Yoga needs no database or engine-admin secret for journal writes.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import inspect
import json
import ssl
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import UUID

from .autonomy_mcp import GatewayError


PARAMETERS = {
    "load_turn_task": ("value",),
    "load_turn_context": ("value",),
    "commit_turn": ("value", "task", "output", "receipt_ref"),
    "bind_root_native": ("run_id", "native_run_id"),
    "bind_child_native": ("child_run_id", "native_run_id", "native_parent_run_id"),
    "register_native_attempt": ("run_id", "turn", "attempt_id", "native_activity_id", "coordinator_run_id"),
    "start_attempt": ("attempt",),
    "check_attempt_stop": ("attempt_id",),
    "get_release_pins": ("run_id",),
    "collect_turn_artifacts": ("attempt_id",),
    "admit_provider_turn": ("run_id", "turn", "attempt_id"),
    "authorize_provider_launch": ("attempt_id",),
    "authorize_engineering_publication": ("attempt_id", "repository", "branch", "base_commit", "candidate_commit"),
    "record_hydration": ("attempt_id",),
    "record_provider_pid": ("attempt_id", "provider_pid"),
    "record_effective_route": ("attempt_id",),
    "finish_provider_attempt": ("attempt_id",),
    "open_turn_capability": ("run_id", "turn", "session_id"),
    "restrict_turn_capability": ("run_id", "turn", "attempt_id", "scope"),
    "publish_authorized_references": ("run_id", "references"),
    "commit_result": ("run_id", "task_output", "receipt", "artifacts"),
    "append_attempt_usage": ("attempt", "invocations"),
    "record_native_status": ("run_id", "native_run_id", "state"),
}
READS = {"load_turn_task", "load_turn_context", "check_attempt_stop", "collect_turn_artifacts", "get_release_pins"}


@dataclass(frozen=True)
class WorkerGrant:
    environment: str
    principal_id: str
    project_ids: frozenset[str]
    operations: frozenset[str]

    def __post_init__(self):
        if not self.environment or not self.principal_id or not self.project_ids or not self.operations <= PARAMETERS.keys():
            raise ValueError("worker requires explicit isolated project/environment/operation grants")


def pack(value):
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    # CommitTurnOutcome intentionally remains list-compatible for existing
    # worker callers, but its typed outcome/override metadata must survive the
    # HTTP boundary.  Check the metadata-bearing value before the generic list
    # branch, otherwise a CAS conflict is silently turned into plain children.
    if isinstance(value, list) and (hasattr(value, "outcome")
                                    or hasattr(value, "output_override")):
        return {"children": pack(list(value)),
                "outcome": pack(getattr(value, "outcome", None)),
                "output_override": pack(getattr(value, "output_override", None))}
    if isinstance(value, dict):
        return {k: pack(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [pack(v) for v in value]
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError("unsupported worker RPC value")


def _scope(service, arguments):
    value = arguments.get("value") or arguments.get("attempt") or {}
    if not isinstance(value, dict):
        raise GatewayError("invalid_input", "invalid worker scope packet")
    run_id = arguments.get("run_id") or arguments.get("child_run_id") or value.get("run_id")
    with service.connect() as conn:
        if not run_id and arguments.get("attempt_id"):
            row = conn.execute("SELECT run_id FROM autonomy_attempts WHERE attempt_id=%s", (arguments["attempt_id"],)).fetchone()
            run_id = row["run_id"] if row else None
        if not run_id:
            raise GatewayError("forbidden", "worker operation requires a registered run")
        row = conn.execute("SELECT r.project_id,p.environment FROM autonomy_runs r "
            "JOIN autonomy_projects p USING(project_id) WHERE r.run_id=%s", (run_id,)).fetchone()
    if not row:
        raise GatewayError("forbidden", "worker scope denied")
    return row["project_id"], row["environment"]


def install_worker_routes(app, *, service, settings, grants, canonical_task_model,
                          canonical_output_model, binding_matcher=None):
    """Install on a NEW private pilot app, never on a production connector."""
    from fastapi import Request
    from fastapi.responses import JSONResponse
    if binding_matcher is None:
        from .mcp_server import _match_worker
        binding_matcher = _match_worker

    async def invoke(request):
        try:
            header = request.headers.get("authorization", "")
            binding = binding_matcher(settings, header[7:]) if header.startswith("Bearer ") else None
            grant = grants.get((binding.route, binding.worker_id)) if binding else None
            operation = request.path_params["operation"]
            required_operation = ("authorize_provider_launch"
                                  if operation == "authorize_engineering_publication" else operation)
            if not grant or required_operation not in grant.operations:
                raise GatewayError("forbidden", "worker operation denied")
            raw = await request.body()
            if len(raw) > 4_000_000:
                raise GatewayError("invalid_input", "worker packet exceeds size limit")
            packet = json.loads(raw)
            if not isinstance(packet, dict) or set(packet) != {"arguments"} or not isinstance(packet["arguments"], dict):
                raise GatewayError("invalid_input", "invalid worker packet")
            arguments = packet["arguments"]
            if "principal_id" in arguments:
                raise GatewayError("forbidden", "worker principal is server-bound")
            from starlette.concurrency import run_in_threadpool
            import os as _os
            project, environment = await run_in_threadpool(_scope, service, arguments)
            project_allowed = (
                project in grant.project_ids
                or "*" in grant.project_ids
                or (_os.environ.get("AUTONOMY_AUTO_PROVISION_PROJECTS", "1") == "1" and environment == grant.environment)
            )
            if not project_allowed or environment != grant.environment:
                raise GatewayError("forbidden", "worker project scope denied")
            if operation in {"open_turn_capability", "restrict_turn_capability"}:
                arguments["principal_id"] = grant.principal_id
            if operation in {"load_turn_task", "load_turn_context", "commit_turn"}:
                value = arguments.get("value")
                allowed = {"project_id", "task_id", "run_id", "root_run_id", "depth", "turn", "result_refs", "deadline_at"}
                if operation == "load_turn_context" and isinstance(value, dict) and "attempt_id" in value:
                    allowed.add("attempt_id")
                    if "activity_id" in value or "coordinator_run_id" in value:
                        allowed.update({"activity_id", "coordinator_run_id"})
                if not isinstance(value, dict) or set(value) != allowed or value["project_id"] != project:
                    raise GatewayError("invalid_input", "invalid worker turn envelope")
                arguments["value"] = SimpleNamespace(**value)
            if operation == "commit_turn":
                arguments["task"] = canonical_task_model.model_validate_json(json.dumps(arguments["task"]))
                arguments["output"] = canonical_output_model.model_validate_json(json.dumps(arguments["output"]))
            method = getattr(service, operation)
            inspect.signature(method).bind(**arguments)
            # Service calls are synchronous database operations; run outside the
            # ASGI loop so independent client reads are never held by a worker.
            result = await run_in_threadpool(method, **arguments)
            if operation == "load_turn_task":
                result = {"task": pack(result[0]), "profile": result[1]}
            return JSONResponse({"result": pack(result)})
        except GatewayError as exc:
            safe_detail = (exc.detail or "worker request rejected").strip()[:400]
            return JSONResponse({"error": {"code": exc.code, "detail": safe_detail}}, status_code=403 if exc.code == "forbidden" else 409)
        except (ValueError, KeyError, TypeError):
            return JSONResponse({"error": {"code": "invalid_input", "detail": "invalid worker packet"}}, status_code=400)
        except Exception:
            return JSONResponse({"error": {"code": "unavailable", "detail": "worker gateway unavailable"}}, status_code=503)

    # Explicit annotation avoids a local forward-reference lookup in FastAPI.
    invoke.__annotations__["request"] = Request
    app.add_api_route("/autonomy-worker/{operation}", invoke, methods=["POST"])


class WorkerGatewayClient:
    def __init__(self, base_url, token, *, canonical_task_model, ca_file=None, transport=None):
        import httpx
        endpoint = urlsplit(base_url)
        if endpoint.scheme != "https" or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment:
            raise ValueError("worker gateway requires a private HTTPS endpoint")
        self.task_model = canonical_task_model
        self.client = httpx.Client(base_url=base_url.rstrip("/"), headers={"Authorization": "Bearer " + token},
            verify=ssl.create_default_context(cafile=ca_file), timeout=30, trust_env=False, transport=transport)

    def close(self):
        self.client.close()

    def _invoke(self, operation, arguments):
        import httpx
        try:
            # Stop-state polling participates in provider cancellation and must
            # not hold a worker lease for the generic RPC timeout.
            request_options = {"timeout": 2} if operation == "check_attempt_stop" else {}
            response = self.client.post("/autonomy-worker/" + operation,
                json={"arguments": pack(arguments)}, **request_options)
        except httpx.TransportError as exc:
            code = "unavailable" if operation in READS else "indeterminate"
            raise GatewayError(code, "worker transport disposition requires reconciliation") from None
        try:
            document = response.json()
            if not isinstance(document, dict):
                raise ValueError("invalid worker response")
        except ValueError:
            raise GatewayError("unavailable" if operation in READS else "indeterminate",
                               "worker response requires reconciliation") from None
        if response.status_code >= 500 and operation not in READS:
            raise GatewayError("indeterminate", "worker write acknowledgement requires reconciliation")
        if response.status_code != 200 or "error" in document:
            err = document.get("error") if isinstance(document.get("error"), dict) else {}
            detail = str(err.get("detail") or "worker request rejected").strip()[:400]
            raise GatewayError(err.get("code", "unavailable"), detail)
        return document["result"]

    def load_turn_task(self, value):
        result = self._invoke("load_turn_task", {"value": pack(value)})
        return self.task_model.model_validate_json(json.dumps(result["task"])), result["profile"]

    def __getattr__(self, operation):
        if operation not in PARAMETERS:
            raise AttributeError(operation)
        def call(*args, **kwargs):
            names = PARAMETERS[operation]
            if len(args) > len(names) or set(names[:len(args)]) & kwargs.keys():
                raise TypeError("invalid worker arguments")
            return self._invoke(operation, {**dict(zip(names, args)), **kwargs})
        return call
