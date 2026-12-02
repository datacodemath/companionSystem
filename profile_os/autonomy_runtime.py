"""Isolated Autonomy MCP process wiring and durable native-trigger outbox runner.

Provision autonomy_app and AUTONOMY_TURN_CAPABILITY_KEY before startup. Apply
the versioned DDL once with AUTONOMY_DB_OWNER_URL; the request process uses only
AUTONOMY_DB_APP_URL. OAuth caller resolution remains the Companions MCP server's
existing implementation, while autonomy_project_grants are the explicit bridge.
"""
from __future__ import annotations

import argparse
import threading
from typing import Any

from .autonomy_mcp import build_autonomy_gateway, build_turn_broker_gateway
from .autonomy_native_hatchet import PinnedHatchetAdapter
from .autonomy_store import PostgresAutonomyService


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
    from .mcp_server import create_mcp_app
    service,gateway=build_runtime(hatchet=hatchet,coordinator=coordinator,
        coordinator_input_model=coordinator_input_model,
        schedule_entry_name=schedule_entry_name,canonical_task_model=canonical_task_model,
        canonical_output_model=canonical_output_model,
        cleanup_verifier=cleanup_verifier,broker_route_refresher=broker_route_refresher)
    app=create_mcp_app(settings=settings,oauth_state=oauth_state,
        autonomy_gateway=gateway,autonomy_only=True)
    app.state.autonomy_service=service
    return app


def create_turn_broker_mcp_app(*, hatchet: Any, coordinator: Any,
        coordinator_input_model: Any, schedule_entry_name: str,
        canonical_task_model: Any, canonical_output_model: Any = None, cleanup_verifier: Any = None,
        settings: Any = None, oauth_state: Any = None,broker_route_refresher:Any=None):
    """Build the per-turn MCP endpoint; it accepts only a persisted bearer capability."""
    from .mcp_server import create_mcp_app
    native=PinnedHatchetAdapter(hatchet,coordinator,coordinator_input_model,
        schedule_entry_name=schedule_entry_name,cleanup_verifier=cleanup_verifier)
    service=PostgresAutonomyService.from_env(native_adapter=native,
        canonical_task_model=canonical_task_model,canonical_output_model=canonical_output_model,
        broker_route_refresher=broker_route_refresher)
    gateway=build_turn_broker_gateway(service,canonical_task_model)
    app=create_mcp_app(settings=settings,oauth_state=oauth_state,
        autonomy_gateway=gateway,autonomy_broker_only=True)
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
    from .mcp_server import create_mcp_app
    from .autonomy_worker_http import install_worker_routes

    operator_gateway=build_autonomy_gateway(service,canonical_task_model)
    operator=create_mcp_app(settings=settings,oauth_state=oauth_state,
        autonomy_gateway=operator_gateway,autonomy_only=True)
    broker=create_mcp_app(settings=settings,oauth_state=oauth_state,
        autonomy_gateway=build_turn_broker_gateway(service,canonical_task_model),
        autonomy_broker_only=True)
    operator.mount("/broker",broker)
    install_worker_routes(operator,service=service,settings=settings,grants=worker_grants,
        canonical_task_model=canonical_task_model,canonical_output_model=canonical_output_model,
        binding_matcher=worker_binding_matcher)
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
