"""Internal HTTP backend routes for the task queue relay service.

Reconciles ownership of the queue backend surface:
- `POST /mcp/queue`: Internal HTTP backend contract for Toolbox MCP's
  `task_queue_api` (`queue_task`, `get_task`, `list_jobs`, `queue_control`).
- `POST /queue/worker/{control,claim,ack,status,heartbeat,uncertain,reconcile}`:
  Worker polling and status relay routes (mounted on `mcp_server` for backward
  compatibility or run standalone via `create_queue_backend_app`).
"""
from __future__ import annotations

import logging
import time
from typing import Any, Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .queue_relay import Conflict as QueueConflict, QueueRelayStore

LOGGER = logging.getLogger("profile_os.queue_http")

QUEUE_BACKEND_TOOL_NAMES = frozenset({"queue_task", "get_task", "list_jobs", "queue_control"})


def install_toolbox_queue_route(app: FastAPI, *, settings: Any) -> None:
    """Register `POST /mcp/queue` for Toolbox MCP `task_queue_api` calls."""
    from .mcp_server import _authenticate_mcp_caller, _select_queue_route

    @app.post("/mcp/queue", name="toolbox_queue_backend")
    async def toolbox_queue_backend(request: Request):
        started = time.time()
        auth_error, verified_caller = _authenticate_mcp_caller(settings, request)
        if auth_error is not None or verified_caller is None:
            return auth_error or JSONResponse({"error": "unauthorized"}, status_code=401)

        queue_store: QueueRelayStore | None = getattr(app.state, "queue_store", None)
        if (
            queue_store is None
            or not verified_caller.queue_authorized
            or not verified_caller.queue_route
        ):
            elapsed_ms = int((time.time() - started) * 1000)
            LOGGER.warning(
                "toolbox_queue_call principal=%s session=%s outcome=forbidden elapsed_ms=%s",
                verified_caller.principal_id,
                verified_caller.session_id or "-",
                elapsed_ms,
            )
            return JSONResponse(
                {"error": {"code": "forbidden", "detail": "caller is not authorized for queue access"}},
                status_code=403,
            )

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
        name = payload.get("tool")
        if not isinstance(name, str) or name not in QUEUE_BACKEND_TOOL_NAMES:
            return JSONResponse(
                {"error": {"code": "unknown_tool", "detail": f"unknown queue tool {name!r}"}},
                status_code=404,
            )
        arguments = {key: value for key, value in payload.items() if key != "tool"}

        try:
            selected_route = _select_queue_route(settings, verified_caller, name, arguments)
        except PermissionError as exc:
            LOGGER.warning(
                "toolbox_queue_call name=%s principal=%s session=%s outcome=route_forbidden",
                name,
                verified_caller.principal_id,
                verified_caller.session_id or "-",
            )
            return JSONResponse(
                {"error": {"code": "forbidden", "detail": str(exc)}},
                status_code=403,
            )

        store_arguments = arguments
        if name in {"list_jobs", "queue_control"}:
            store_arguments = {key: value for key, value in arguments.items() if key != "environment"}
        list_routes = (
            (selected_route,)
            if arguments.get("environment") is not None
            else tuple(dict.fromkeys((selected_route, *verified_caller.queue_routes)))
        )

        try:
            value = queue_store.principal(
                verified_caller.principal_id,
                selected_route,
                name,
                store_arguments,
                list_routes=list_routes,
                route_operator=verified_caller.queue_operator,
                route_controls_enabled=selected_route in settings.queue_control_routes,
            )
            return JSONResponse(value, status_code=200)
        except PermissionError as exc:
            return JSONResponse({"error": {"code": "forbidden", "detail": str(exc)}}, status_code=403)
        except QueueConflict as exc:
            return JSONResponse({"error": {"code": "conflict", "detail": str(exc)}}, status_code=409)
        except LookupError as exc:
            return JSONResponse({"error": {"code": "not_found", "detail": str(exc)}}, status_code=404)
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": {"code": "invalid_input", "detail": str(exc)}}, status_code=400)


def create_queue_backend_app(
    *,
    settings: Any = None,
    queue_store: QueueRelayStore | None = None,
    queue_clock: Callable[[], float] | None = None,
) -> FastAPI:
    """Create a standalone FastAPI app hosting `/mcp/queue` and `/health`."""
    from .mcp_server import MCPSettings, SERVER_VERSION, _validate_queue_credentials

    resolved_settings = settings or MCPSettings.from_env()
    _validate_queue_credentials(resolved_settings)
    app = FastAPI(title="Profile OS Queue Backend", version=SERVER_VERSION)
    app.state.settings = resolved_settings
    if queue_store is not None:
        app.state.queue_store = queue_store
    elif resolved_settings.queue_db_path:
        app.state.queue_store = QueueRelayStore(
            resolved_settings.queue_db_path,
            clock=queue_clock or time.time,
        )
    else:
        app.state.queue_store = None

    @app.get("/health", name="health")
    async def health():
        return {"status": "ok", "service": "queue-backend"}

    install_toolbox_queue_route(app, settings=resolved_settings)
    return app
