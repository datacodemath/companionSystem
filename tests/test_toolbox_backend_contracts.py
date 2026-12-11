"""Regression tests for Commission D Toolbox MCP HTTP backend contracts and H1/H2 isolation."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from profile_os.autonomy_mcp import AUTONOMY_TOOL_NAMES, BROKER_TOOL_NAMES
from profile_os.autonomy_runtime import create_isolated_gateway_app
from profile_os.mcp_server import (
    MCPSettings,
    QueueCallerBinding,
    QueueWorkerBinding,
    create_mcp_app,
)
from profile_os.queue_http import create_queue_backend_app
from profile_os.queue_relay import QueueRelayStore


def _queue_settings(tmp_path: Path) -> MCPSettings:
    return MCPSettings(
        public_base_url="http://testserver",
        connector_tokens=["queue-caller-token"],
        queue_db_path=str(tmp_path / "queue.db"),
        queue_default_route="yoga-primary",
        queue_callers=[
            QueueCallerBinding(
                token="queue-caller-token",
                owner="toolbox-owner",
                route="yoga-primary",
                routes=("yoga-primary",),
            )
        ],
        queue_workers=[
            QueueWorkerBinding(
                token="worker-token",
                worker_id="worker-1",
                route="yoga-primary",
            )
        ],
        queue_control_routes=["yoga-primary"],
    )


def test_toolbox_queue_backend_http_contract_standalone(tmp_path: Path) -> None:
    settings = _queue_settings(tmp_path)
    store = QueueRelayStore(str(tmp_path / "queue.db"))
    app = create_queue_backend_app(settings=settings, queue_store=store)
    headers = {"Authorization": "Bearer queue-caller-token", "X-Client": "toolbox-mcp"}

    with TestClient(app) as client:
        assert client.get("/health").status_code == 200

        # Unauthorized without bearer token
        unauth = client.post("/mcp/queue", json={"tool": "list_jobs"})
        assert unauth.status_code == 401

        # Unknown tool rejected with 404
        unknown = client.post("/mcp/queue", json={"tool": "nope"}, headers=headers)
        assert unknown.status_code == 404

        # Enqueue a task via Toolbox contract
        queued = client.post(
            "/mcp/queue",
            json={
                "tool": "queue_task",
                "request_id": "req-toolbox-1",
                "task": "Verify Toolbox queue backend",
                "backend": "codex",
            },
            headers=headers,
        )
        assert queued.status_code == 200, queued.text
        job = queued.json()
        assert job["request_id"] == "req-toolbox-1"
        assert job["delivery_state"] == "pending"

        # Get task via Toolbox contract
        fetched = client.post(
            "/mcp/queue",
            json={"tool": "get_task", "job_id": job["job_id"]},
            headers=headers,
        )
        assert fetched.status_code == 200
        assert fetched.json()["job_id"] == job["job_id"]

        # List jobs via Toolbox contract
        listed = client.post(
            "/mcp/queue",
            json={"tool": "list_jobs", "limit": 10},
            headers=headers,
        )
        assert listed.status_code == 200
        assert any(item["job_id"] == job["job_id"] for item in listed.json()["items"])


def test_mcp_app_preserves_queue_worker_routes_and_toolbox_endpoint(tmp_path: Path) -> None:
    settings = _queue_settings(tmp_path)
    store = QueueRelayStore(str(tmp_path / "queue.db"))
    app = create_mcp_app(settings=settings, queue_store=store)
    caller_headers = {"Authorization": "Bearer queue-caller-token"}
    worker_headers = {"Authorization": "Bearer worker-token"}

    with TestClient(app) as client:
        # Enqueue via /mcp/queue
        queued = client.post(
            "/mcp/queue",
            json={
                "tool": "queue_task",
                "request_id": "req-worker-1",
                "task": "Worker claim check",
            },
            headers=caller_headers,
        )
        assert queued.status_code == 200

        # Worker claims via /queue/worker/claim
        claim = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 5},
            headers=worker_headers,
        )
        assert claim.status_code == 200, claim.text
        assert len(claim.json()["claims"]) == 1


def test_isolated_gateway_app_toolbox_autonomy_and_broker_separation() -> None:
    class FakeAutonomyService:
        def authenticate_turn_token(self, token: str):
            if token == "turn-cap-token":
                return {
                    "principal_id": "turn-principal",
                    "session_id": "sess-1",
                    "run_id": "run-1",
                    "turn": 1,
                    "capability_id": "cap-1",
                }
            return None

        def authorize(self, principal_id: str, project_id: str, action: str):
            return None

        def list_runs(self, principal_id: str, *, project_id: str, **kwargs):
            return {"project_id": project_id, "items": []}

    settings = MCPSettings(
        public_base_url="http://testserver",
        connector_tokens=["operator-token"],
    )
    app = create_isolated_gateway_app(
        service=FakeAutonomyService(),
        canonical_task_model=SimpleNamespace(model_validate=lambda x: x),
        canonical_output_model=SimpleNamespace(model_validate=lambda x: x),
        settings=settings,
        worker_grants={},
        start_outbox_dispatcher=False,
    )
    op_headers = {"Authorization": "Bearer operator-token", "X-Client": "toolbox-mcp"}
    broker_headers = {"Authorization": "Bearer turn-cap-token"}

    with TestClient(app) as client:
        # Operator /mcp advertises autonomy tools
        listed = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers=op_headers,
        )
        assert listed.status_code == 200
        assert {t["name"] for t in listed.json()["result"]["tools"]} == AUTONOMY_TOOL_NAMES

        # Toolbox /mcp/autonomy backend contract
        unknown = client.post("/mcp/autonomy", json={"tool": "nope"}, headers=op_headers)
        assert unknown.status_code == 404

        runs = client.post(
            "/mcp/autonomy",
            json={"tool": "list_runs", "project_id": "proj-1"},
            headers=op_headers,
        )
        assert runs.status_code == 200, runs.text
        assert runs.json() == {"project_id": "proj-1", "items": []}

        # Turn broker /broker/mcp rejects operator token and accepts turn capability token
        rejected = client.post(
            "/broker/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers=op_headers,
        )
        assert rejected.status_code == 401

        broker_list = client.post(
            "/broker/mcp",
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            headers=broker_headers,
        )
        assert broker_list.status_code == 200
        assert {t["name"] for t in broker_list.json()["result"]["tools"]} == BROKER_TOOL_NAMES
