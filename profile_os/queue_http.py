"""Internal HTTP backend routes for the task queue relay service.

Reconciles ownership of the queue backend surface:
- `POST /mcp/queue`: Internal HTTP backend contract for Toolbox MCP's
  `task_queue_api` (`queue_task`, `get_task`, `list_jobs`, `queue_control`).
- `POST /queue/worker/{control,claim,ack,status,heartbeat,uncertain,reconcile}`:
  Worker polling and status relay routes (mounted on `mcp_server` for backward
  compatibility or run standalone via `create_queue_backend_app`).
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from starlette.concurrency import run_in_threadpool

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


def install_queue_worker_routes(app: FastAPI, *, settings: Any, bridge: Any = None) -> None:
    """Install the retained relay protocol; optionally sync terminal task memories.

    Standalone queue deployments persist receipts but have no companion bridge.
    The companion host supplies its bridge for the existing best-effort sync.
    """
    from .mcp_server import (
        _origin_error, _authenticate_worker, _rate_limited,
        QUEUE_MAX_BODY, QUEUE_TERMINAL_STATES, _sync_relay_task_memories,
    )

    _worker_hits: dict[tuple[str, str, bool], list[float]] = {}

    async def _handle_worker_request(request: Request, operation: str) -> Response:
        origin_error = _origin_error(settings, request)
        if origin_error:
            return origin_error
        auth_error, worker = _authenticate_worker(settings, request)
        if auth_error:
            return auth_error
        assert worker is not None
        queue_store_instance: QueueRelayStore | None = app.state.queue_store
        if queue_store_instance is None:
            return JSONResponse({"error": "queue_unavailable"}, status_code=503)
        # Delivery and snapshot traffic must leave capacity for an operator stop.
        rate_key = (worker.route, worker.worker_id, operation == "control")
        if _rate_limited(
            _worker_hits,
            rate_key,
            limit=settings.queue_worker_rate_limit_per_minute,
            window=60,
        ):
            LOGGER.warning(
                "queue_worker operation=%s route=%s worker_id=%s outcome=rate_limited",
                operation, worker.route, worker.worker_id,
            )
            return JSONResponse({"error": "rate_limited"}, status_code=429)
        raw_body = await request.body()
        if len(raw_body) > QUEUE_MAX_BODY:
            return JSONResponse(
                {"error": "request_too_large", "max_request_bytes": QUEUE_MAX_BODY},
                status_code=413,
            )
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        if not isinstance(payload, dict):
            return JSONResponse({"error": "invalid_request"}, status_code=400)

        started = time.time()
        try:
            result = await run_in_threadpool(
                lambda: queue_store_instance.worker(
                    worker.route, operation, payload, worker_id=worker.worker_id,
                )
            )
        except QueueConflict as e:
            elapsed_ms = int((time.time() - started) * 1000)
            LOGGER.warning(
                "queue_worker operation=%s route=%s worker_id=%s bridge_id=%s outcome=conflict elapsed_ms=%s",
                operation, worker.route, worker.worker_id,
                str(payload.get("bridge_id") or "-")[:128], elapsed_ms,
            )
            return JSONResponse({"error": str(e)}, status_code=409)
        except LookupError as e:
            elapsed_ms = int((time.time() - started) * 1000)
            LOGGER.warning(
                "queue_worker operation=%s route=%s worker_id=%s bridge_id=%s outcome=not_found elapsed_ms=%s",
                operation, worker.route, worker.worker_id,
                str(payload.get("bridge_id") or "-")[:128], elapsed_ms,
            )
            return JSONResponse({"error": str(e)}, status_code=404)
        except ValueError as e:
            elapsed_ms = int((time.time() - started) * 1000)
            LOGGER.warning(
                "queue_worker operation=%s route=%s worker_id=%s outcome=bad_request elapsed_ms=%s",
                operation, worker.route, worker.worker_id, elapsed_ms,
            )
            return JSONResponse({"error": str(e)}, status_code=400)

        if bridge is not None and operation == "status" and isinstance(payload.get("snapshot"), dict):
            snap_state = payload["snapshot"].get("state")
            if snap_state in QUEUE_TERMINAL_STATES:
                try:
                    await run_in_threadpool(
                        lambda: _sync_relay_task_memories(
                            bridge,
                            queue_store_instance,
                            worker.route,
                            str(payload["bridge_id"]),
                        )
                    )
                except Exception:
                    LOGGER.warning(
                        "queue_worker task_memory_sync failed route=%s bridge_id=%s",
                        worker.route,
                        str(payload.get("bridge_id") or "-")[:128],
                        exc_info=True,
                    )

        encoded = json.dumps(result, allow_nan=False).encode("utf-8")
        if len(encoded) > QUEUE_MAX_BODY:
            LOGGER.error(
                "queue_worker operation=%s route=%s worker_id=%s outcome=response_too_large",
                operation, worker.route, worker.worker_id,
            )
            return JSONResponse({"error": "response_too_large"}, status_code=500)

        elapsed_ms = int((time.time() - started) * 1000)
        if operation == "claim":
            LOGGER.info(
                "queue_worker operation=claim route=%s worker_id=%s claims=%s bindings=%s outcome=ok elapsed_ms=%s",
                worker.route, worker.worker_id,
                len(result.get("claims", [])), len(result.get("bindings", [])), elapsed_ms,
            )
        elif operation == "heartbeat":
            LOGGER.info(
                "queue_worker operation=heartbeat route=%s worker_id=%s worker_state=%s outcome=ok elapsed_ms=%s",
                worker.route, worker.worker_id,
                str(payload.get("worker_state") or "-"), elapsed_ms,
            )
        else:
            snapshot_state = "-"
            if bridge is not None and operation == "status" and isinstance(payload.get("snapshot"), dict):
                snapshot_state = str(payload["snapshot"].get("state") or "-")
            LOGGER.info(
                "queue_worker operation=%s route=%s worker_id=%s bridge_id=%s worker_job_id=%s state=%s outcome=ok elapsed_ms=%s",
                operation, worker.route, worker.worker_id,
                str(payload.get("bridge_id") or "-")[:128],
                payload.get("job_id"),
                snapshot_state,
                elapsed_ms,
            )
        return Response(content=encoded, status_code=200, media_type="application/json")

    @app.post("/queue/worker/control")
    async def queue_worker_control(request: Request):
        return await _handle_worker_request(request, "control")

    @app.post("/queue/worker/claim")
    async def queue_worker_claim(request: Request):
        return await _handle_worker_request(request, "claim")

    @app.post("/queue/worker/ack")
    async def queue_worker_ack(request: Request):
        return await _handle_worker_request(request, "ack")

    @app.post("/queue/worker/status")
    async def queue_worker_status(request: Request):
        return await _handle_worker_request(request, "status")

    @app.post("/queue/worker/heartbeat")
    async def queue_worker_heartbeat(request: Request):
        return await _handle_worker_request(request, "heartbeat")

    @app.post("/queue/worker/uncertain")
    async def queue_worker_uncertain(request: Request):
        return await _handle_worker_request(request, "uncertain")

    @app.post("/queue/worker/reconcile")
    async def queue_worker_reconcile(request: Request):
        return await _handle_worker_request(request, "reconcile")


def create_queue_backend_app(
    *,
    settings: Any = None,
    queue_store: QueueRelayStore | None = None,
    queue_clock: Callable[[], float] | None = None,
) -> FastAPI:
    """Host `/mcp/queue`, all seven `/queue/worker/*` routes and `/health`.

    Use the authoritative VPS queue DB (or inject its store), never a second
    queue database. Deployment/routing is owned by Commission D. Companion
    memory synchronization is available through the existing companion host.
    """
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
            lease_seconds=resolved_settings.queue_lease_seconds,
            stale_seconds=resolved_settings.queue_stale_seconds,
            clock=queue_clock or time.time,
        )
    else:
        app.state.queue_store = None

    @app.get("/health", name="health")
    async def health():
        return {"status": "ok", "service": "queue-backend"}

    install_toolbox_queue_route(app, settings=resolved_settings)
    install_queue_worker_routes(app, settings=resolved_settings)
    return app
