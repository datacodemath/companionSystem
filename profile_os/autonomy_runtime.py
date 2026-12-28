"""Isolated Autonomy MCP process wiring and durable native-trigger outbox runner.

Provision autonomy_app and AUTONOMY_TURN_CAPABILITY_KEY before startup. Apply
the versioned DDL once with AUTONOMY_DB_OWNER_URL; the request process uses only
AUTONOMY_DB_APP_URL. OAuth caller resolution remains the Companions MCP server's
existing implementation, while autonomy_project_grants are the explicit bridge.
"""
from __future__ import annotations

import argparse
import html
import json
import logging
import os
import threading
import uuid
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from starlette.concurrency import run_in_threadpool

from .autonomy_mcp import (
    AUTONOMY_TOOLS,
    AUTONOMY_TOOL_NAMES,
    BROKER_TOOLS,
    BROKER_TOOL_NAMES,
    AutonomyMCPGateway,
    GatewayError,
    build_autonomy_gateway,
    build_turn_broker_gateway,
)
from .autonomy_native_hatchet import PinnedHatchetAdapter
from .autonomy_store import PostgresAutonomyService

_LOGGER = logging.getLogger(__name__)


def _is_db_error(exc: BaseException) -> bool:
    return type(exc).__module__.startswith("psycopg")


def _create_autonomy_mcp_app(
    *,
    gateway: AutonomyMCPGateway,
    settings: Any = None,
    oauth_state: Any = None,
    broker_only: bool = False,
) -> FastAPI:
    """Build a standalone FastAPI app for isolated Autonomy MCP or turn-broker MCP.

    This keeps autonomy MCP completely decoupled from `profile_os.mcp_server`'s
    31 companion-native tools while reusing its OAuth/bearer caller resolution
    and exposing `POST /mcp/autonomy` for Toolbox MCP's `autonomy_api` backend.
    """
    from .mcp_server import (
        AuthenticatedCaller,
        MCP_PROTOCOL_VERSION,
        MCPSettings,
        OAuthState,
        SERVER_VERSION,
        SUPPORTED_PROTOCOL_VERSIONS,
        _authenticate_mcp_caller,
        _rpc_error,
        _rpc_result,
        _tool_result,
    )

    resolved_settings = settings or MCPSettings.from_env()
    app = FastAPI(
        title="Autonomy Turn Broker MCP" if broker_only else "Autonomy Operator MCP",
        version=SERVER_VERSION,
    )
    app.state.settings = resolved_settings
    app.state.oauth = oauth_state or OAuthState(
        state_file=os.environ.get("MCP_OAUTH_STATE_FILE")
    )
    app.state.autonomy_gateway = gateway
    app.state.autonomy_only = not broker_only
    app.state.autonomy_broker_only = broker_only

    if not broker_only:
        from profile_os.mcp_server import create_mcp_app as _create_oauth_host
        _oauth_host = _create_oauth_host(settings=resolved_settings, oauth_state=app.state.oauth)
        for _route in _oauth_host.routes:
            _path = getattr(_route, "path", "")
            if _path.startswith("/.well-known/") or _path.startswith("/oauth/"):
                app.router.routes.append(_route)

    @app.get("/health", name="health")
    async def health():
        return {"status": "ok", "service": "autonomy-broker" if broker_only else "autonomy-mcp"}

    def _handle_autonomy_rpc(message: dict[str, Any], caller: AuthenticatedCaller) -> dict[str, Any] | None:
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            return _rpc_error(None, -32600, "invalid JSON-RPC 2.0 request")
        method = message.get("method")
        request_id = message.get("id")
        params = message.get("params") or {}
        if not isinstance(method, str):
            return _rpc_error(request_id, -32600, "missing method")

        if method == "notifications/initialized":
            return None
        if method == "ping":
            return _rpc_result(request_id, {})
        if method == "initialize":
            requested = params.get("protocolVersion") if isinstance(params, dict) else None
            version = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else MCP_PROTOCOL_VERSION
            return _rpc_result(
                request_id,
                {
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": "autonomy-broker-mcp" if broker_only else "autonomy-mcp",
                        "version": SERVER_VERSION,
                    },
                },
            )
        if method == "tools/list":
            tools = list(BROKER_TOOLS) if broker_only else list(AUTONOMY_TOOLS)
            return _rpc_result(request_id, {"tools": tools})

        if broker_only and method in {"resources/list", "resources/templates/list"}:
            return _rpc_result(
                request_id,
                {"resources": []} if method == "resources/list" else {"resourceTemplates": []},
            )
        if broker_only and method in {"resources/read", "resources/subscribe"}:
            return _rpc_error(request_id, -32003, "turn capabilities cannot access MCP resources")

        if method == "tools/call":
            if not isinstance(params, dict):
                return _rpc_error(request_id, -32602, "tools/call params must be an object")
            name = params.get("name")
            arguments = params.get("arguments") or {}
            allowed = BROKER_TOOL_NAMES if broker_only else AUTONOMY_TOOL_NAMES
            if name not in allowed:
                return _rpc_error(request_id, -32602, f"unknown tool {name!r}")
            if not isinstance(arguments, dict):
                return _rpc_error(request_id, -32602, "tool arguments must be an object")
            try:
                value = gateway.call(
                    caller.principal_id,
                    name,
                    arguments,
                    caller.session_id,
                    caller.autonomy_run_id,
                    caller.autonomy_turn_id,
                    caller.autonomy_capability_id,
                )
                return _rpc_result(request_id, _tool_result(value))
            except GatewayError as exc:
                content = exc.detail
                if exc.routing and exc.routing.get("fallback_hint"):
                    content += "\nFallback hint: " + json.dumps(exc.routing["fallback_hint"])
                return _rpc_result(
                    request_id,
                    {
                        "content": [{"type": "text", "text": content}],
                        "isError": True,
                        "structuredContent": {"error": exc.to_dict()},
                    },
                )
            except (KeyError, TypeError, ValueError) as exc:
                return _rpc_result(
                    request_id,
                    {
                        "content": [{"type": "text", "text": str(exc)}],
                        "isError": True,
                        "structuredContent": {"error": {"code": "invalid_input", "detail": str(exc)}},
                    },
                )
            except Exception as exc:
                error_id = uuid.uuid4().hex[:12]
                _LOGGER.exception(
                    "autonomy_rpc_internal_error error_id=%s tool=%s exc_type=%s",
                    error_id,
                    name,
                    type(exc).__name__,
                )
                detail = (
                    f"internal database error (ref: {error_id})"
                    if _is_db_error(exc)
                    else f"internal error (ref: {error_id})"
                )
                return _rpc_result(
                    request_id,
                    {
                        "content": [{"type": "text", "text": detail}],
                        "isError": True,
                        "structuredContent": {
                            "error": {
                                "code": "internal_error",
                                "detail": detail,
                                "error_id": error_id,
                            }
                        },
                    },
                )
        return _rpc_error(request_id, -32601, f"method not found: {method}")

    async def _authenticate(request: Request) -> tuple[Response | None, AuthenticatedCaller | None]:
        if broker_only:
            header = request.headers.get("authorization", "")
            token = header[7:] if header.startswith("Bearer ") else ""
            identity = (
                await run_in_threadpool(gateway.service.authenticate_turn_token, token)
                if token
                else None
            )
            if identity:
                return None, AuthenticatedCaller(
                    principal_id=identity["principal_id"],
                    auth_method="turn_capability",
                    session_id=identity["session_id"],
                    autonomy_run_id=identity["run_id"],
                    autonomy_turn_id=identity["turn"],
                    autonomy_capability_id=identity["capability_id"],
                )
            return JSONResponse({"error": "unauthorized"}, status_code=401), None
        return _authenticate_mcp_caller(resolved_settings, request)

    @app.api_route("/mcp", methods=["GET", "POST"], name="mcp_endpoint")
    async def mcp_endpoint(request: Request):
        auth_error, caller = await _authenticate(request)
        if auth_error is not None or caller is None:
            return auth_error or JSONResponse({"error": "unauthorized"}, status_code=401)
        if request.method == "GET":
            return JSONResponse({"status": "ok", "protocolVersion": MCP_PROTOCOL_VERSION})
        try:
            body = await request.json()
        except Exception:
            return JSONResponse(_rpc_error(None, -32700, "parse error"), status_code=400)
        response = await run_in_threadpool(_handle_autonomy_rpc, body, caller)
        if response is None:
            return Response(status_code=202)
        return JSONResponse(response)

    if not broker_only:
        @app.post("/mcp/autonomy", name="toolbox_autonomy_backend")
        async def toolbox_autonomy_backend(request: Request):
            """Internal HTTP backend contract for Toolbox MCP `autonomy_api`."""
            auth_error, caller = await _authenticate(request)
            if auth_error is not None or caller is None:
                return auth_error or JSONResponse({"error": "unauthorized"}, status_code=401)
            try:
                payload = await request.json()
            except Exception:
                return JSONResponse(
                    {"error": {"code": "invalid_json", "detail": "request body must be valid JSON"}},
                    status_code=400,
                )
            if not isinstance(payload, dict):
                return JSONResponse(
                    {"error": {"code": "invalid_input", "detail": "request body must be a JSON object"}},
                    status_code=400,
                )
            tool_name = payload.get("tool")
            if not isinstance(tool_name, str) or tool_name not in AUTONOMY_TOOL_NAMES:
                return JSONResponse(
                    {"error": {"code": "unknown_tool", "detail": f"unknown autonomy tool {tool_name!r}"}},
                    status_code=404,
                )
            arguments = {k: v for k, v in payload.items() if k != "tool"}
            try:
                result = await run_in_threadpool(
                    gateway.call,
                    caller.principal_id,
                    tool_name,
                    arguments,
                    caller.session_id,
                    caller.autonomy_run_id,
                    caller.autonomy_turn_id,
                    caller.autonomy_capability_id,
                )
                return JSONResponse(result, status_code=200)
            except GatewayError as exc:
                status_map = {
                    "forbidden": 403,
                    "not_found": 404,
                    "conflict": 409,
                    "invalid_input": 400,
                    "route_unavailable": 409,
                }
                status = status_map.get(exc.code, 400)
                if exc.routing and "text/html" in request.headers.get("accept", ""):
                    hint = exc.routing.get("fallback_hint")
                    alternative = ""
                    if hint:
                        candidate = hint["candidate"]
                        model = html.escape(candidate["model"])
                        effort = html.escape(candidate["effort"])
                        alternative = (
                            f"<p>Eligible equivalent: <strong>{model} / {effort}</strong>. "
                            "To allow substitution, retry with equivalent routing.</p>"
                        )
                    payload = html.escape(json.dumps(exc.to_dict(), indent=2))
                    return HTMLResponse(
                        '<!doctype html><html lang="en"><meta charset="utf-8">'
                        '<title>Autonomy route unavailable</title>'
                        f"<h1>Autonomy route unavailable</h1><p>{html.escape(exc.detail)}</p>"
                        f"{alternative}<details><summary>Routing details</summary><pre>{payload}</pre></details>",
                        status_code=status,
                        headers={"Cache-Control": "no-store", "Vary": "Accept",
                                 "Content-Security-Policy": "default-src 'none'; frame-ancestors 'none'"},
                    )
                return JSONResponse({"error": exc.to_dict()}, status_code=status)
            except (KeyError, TypeError, ValueError) as exc:
                return JSONResponse(
                    {"error": {"code": "invalid_input", "detail": str(exc)}},
                    status_code=400,
                )

    return app


def build_runtime(*, hatchet: Any, coordinator: Any, coordinator_input_model: Any,
                  schedule_entry_name: str, canonical_task_model: Any,
                  canonical_output_model: Any = None,
                  cleanup_verifier: Any = None,broker_route_refresher:Any=None) -> tuple[PostgresAutonomyService, Any]:
    native=PinnedHatchetAdapter(hatchet,coordinator,coordinator_input_model,
        schedule_entry_name=schedule_entry_name,cleanup_verifier=cleanup_verifier)
    service=PostgresAutonomyService.from_env(native_adapter=native,
        canonical_task_model=canonical_task_model,canonical_output_model=canonical_output_model,
        broker_route_refresher=broker_route_refresher)
    return service,build_autonomy_gateway(service,canonical_task_model)


def create_isolated_mcp_app(*, hatchet: Any, coordinator: Any,
        coordinator_input_model: Any, schedule_entry_name: str,
        canonical_task_model: Any, canonical_output_model: Any = None, cleanup_verifier: Any = None,
        settings: Any = None, oauth_state: Any = None,broker_route_refresher:Any=None):
    """Return a separate authenticated MCP app that advertises only autonomy tools."""
    service,gateway=build_runtime(hatchet=hatchet,coordinator=coordinator,
        coordinator_input_model=coordinator_input_model,
        schedule_entry_name=schedule_entry_name,canonical_task_model=canonical_task_model,
        canonical_output_model=canonical_output_model,
        cleanup_verifier=cleanup_verifier,broker_route_refresher=broker_route_refresher)
    app=_create_autonomy_mcp_app(gateway=gateway,settings=settings,
        oauth_state=oauth_state,broker_only=False)
    app.state.autonomy_service=service
    return app


def create_turn_broker_mcp_app(*, hatchet: Any, coordinator: Any,
        coordinator_input_model: Any, schedule_entry_name: str,
        canonical_task_model: Any, canonical_output_model: Any = None, cleanup_verifier: Any = None,
        settings: Any = None, oauth_state: Any = None,broker_route_refresher:Any=None):
    """Build the per-turn MCP endpoint; it accepts only a persisted bearer capability."""
    native=PinnedHatchetAdapter(hatchet,coordinator,coordinator_input_model,
        schedule_entry_name=schedule_entry_name,cleanup_verifier=cleanup_verifier)
    service=PostgresAutonomyService.from_env(native_adapter=native,
        canonical_task_model=canonical_task_model,canonical_output_model=canonical_output_model,
        broker_route_refresher=broker_route_refresher)
    gateway=build_turn_broker_gateway(service,canonical_task_model)
    app=_create_autonomy_mcp_app(gateway=gateway,settings=settings,
        oauth_state=oauth_state,broker_only=True)
    app.state.autonomy_service=service
    return app


def create_isolated_gateway_app(*, service: PostgresAutonomyService,
        canonical_task_model: Any, canonical_output_model: Any,
        settings: Any, worker_grants: dict, oauth_state: Any = None,
        worker_binding_matcher: Any = None, start_outbox_dispatcher: bool = True):
    """Assemble operator MCP, turn broker MCP and worker RPC over one service.

    Mounting the broker beneath `/broker` keeps its bearer-only auth policy
    distinct from the operator's Companions OAuth policy. Worker RPC remains
    on the private app and uses the existing Companions worker matcher.
    """
    from .autonomy_approvals_ui import install_approvals_ui_routes
    from .autonomy_worker_http import install_worker_routes

    operator_gateway=build_autonomy_gateway(service,canonical_task_model)
    operator=_create_autonomy_mcp_app(gateway=operator_gateway,settings=settings,
        oauth_state=oauth_state,broker_only=False)
    broker=_create_autonomy_mcp_app(
        gateway=build_turn_broker_gateway(service,canonical_task_model),
        settings=settings,oauth_state=oauth_state,broker_only=True)
    operator.mount("/broker",broker)
    install_worker_routes(operator,service=service,settings=settings,grants=worker_grants,
        canonical_task_model=canonical_task_model,canonical_output_model=canonical_output_model,
        binding_matcher=worker_binding_matcher)
    owner_principal=(os.environ.get("AUTONOMY_PILOT_ADMIN_PRINCIPAL") or "autonomy-v1-commissioner").strip() or "autonomy-v1-commissioner"
    install_approvals_ui_routes(operator,service=service,owner_principal=owner_principal)
    operator.state.autonomy_service=service
    operator.state.autonomy_broker_app=broker

    if start_outbox_dispatcher:
        @operator.on_event("startup")
        def start_autonomy_outbox():
            stop=threading.Event()
            worker=AutonomyOutboxWorker(service)
            thread=threading.Thread(target=worker.run,args=(stop,),name="autonomy-outbox",daemon=True)
            operator.state.autonomy_outbox_stop=stop
            operator.state.autonomy_outbox_thread=thread
            thread.start()

        @operator.on_event("shutdown")
        def stop_autonomy_outbox():
            stop=getattr(operator.state,"autonomy_outbox_stop",None)
            thread=getattr(operator.state,"autonomy_outbox_thread",None)
            if stop is not None: stop.set()
            if thread is not None: thread.join(timeout=5)
    return operator


class AutonomyOutboxWorker:
    """Dedicated non-provider dispatcher for accepted root and native schedule intents."""
    def __init__(self, service: PostgresAutonomyService, *, poll_seconds: float = 0.5):
        if poll_seconds < 0.05 or poll_seconds > 30:
            raise ValueError("outbox polling interval out of bounds")
        self.service=service
        self.poll_seconds=poll_seconds

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                dispatched=self.service.dispatch_outbox_once()
            except Exception:
                # Outbox service records uncertain engine disposition; leave
                # process alive for new commands and operator reconciliation.
                stop.wait(self.poll_seconds)
                continue
            if not dispatched:
                stop.wait(self.poll_seconds)


def _main() -> None:
    parser=argparse.ArgumentParser(description="Bootstrap the isolated Autonomy PostgreSQL ledger")
    parser.add_argument("--bootstrap",action="store_true",required=True)
    parser.parse_args()
    PostgresAutonomyService.bootstrap_from_owner_env()


if __name__=="__main__":
    _main()
