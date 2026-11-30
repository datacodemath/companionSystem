"""Cross-repository protocol check for task-system's real relay client."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest
from fastapi.testclient import TestClient

from profile_os.mcp_server import (
    MCPSettings,
    QueueCallerBinding,
    QueueWorkerBinding,
    create_mcp_app,
)
from test_mcp_server import FakeBridge, ORIGIN, PUBLIC_BASE, _rpc


TASK_SYSTEM = Path(os.environ.get("TASK_SYSTEM_CHECKOUT", "/home/agent/tasks"))
OWNER_TOKEN = "task-system-integration-owner"
WORKER_TOKEN = "task-system-integration-worker"


def _load_task_system_relay(module_name="relay_worker"):
    """Load task-system modules without leaving its local queue.py shadowing stdlib."""
    if not (TASK_SYSTEM / "relay_worker.py").is_file():
        pytest.skip("task-system checkout is unavailable")
    sys.path.insert(0, str(TASK_SYSTEM))
    try:
        for dependency in ("io_models", "task_executor"):
            if dependency not in sys.modules:
                spec = importlib.util.spec_from_file_location(
                    dependency, TASK_SYSTEM / f"{dependency}.py"
                )
                module = importlib.util.module_from_spec(spec)
                sys.modules[dependency] = module
                assert spec.loader is not None
                spec.loader.exec_module(module)

        prior_queue = sys.modules.get("queue")
        queue_spec = importlib.util.spec_from_file_location("queue", TASK_SYSTEM / "queue.py")
        task_queue = importlib.util.module_from_spec(queue_spec)
        sys.modules["queue"] = task_queue
        assert queue_spec.loader is not None
        queue_spec.loader.exec_module(task_queue)
        try:
            relay_spec = importlib.util.spec_from_file_location(
                f"task_system_{module_name}", TASK_SYSTEM / f"{module_name}.py"
            )
            relay = importlib.util.module_from_spec(relay_spec)
            sys.modules[relay_spec.name] = relay
            assert relay_spec.loader is not None
            relay_spec.loader.exec_module(relay)
        finally:
            if prior_queue is None:
                sys.modules.pop("queue", None)
            else:
                sys.modules["queue"] = prior_queue
        return relay, task_queue
    finally:
        sys.path.remove(str(TASK_SYSTEM))


def test_task_system_relay_round_trip_against_companions_app(tmp_path):
    settings = MCPSettings(
        auth_required=True,
        connector_tokens=[],
        allowed_origins=[ORIGIN],
        public_base_url=PUBLIC_BASE,
        oauth_issuer=PUBLIC_BASE,
        oauth_signing_key="task-system-integration-signing-key",
        closeout_code_state_file=str(tmp_path / "closeout.sqlite3"),
        queue_db_path=str(tmp_path / "companions.sqlite3"),
        queue_default_route="yoga-primary",
        queue_callers=[QueueCallerBinding(
            token=OWNER_TOKEN, owner="andres", route="yoga-primary", label="integration",
        )],
        queue_workers=[QueueWorkerBinding(
            token=WORKER_TOKEN, route="yoga-primary", worker_id="task-system",
        )],
    )
    app = create_mcp_app(bridge=FakeBridge(), settings=settings)
    with TestClient(app) as http:
        relay_module, task_queue = _load_task_system_relay()
        submit = http.post(
            "/mcp",
            json=_rpc("tools/call", {"name": "queue_task", "arguments": {
                "request_id": "task-system-round-trip-1",
                "task": "Return a verified task-system relay receipt",
                "backend": "codex",
                "requester": "siro",
                "executor": "limo",
            }}, 11),
            headers={"Authorization": f"Bearer {OWNER_TOKEN}", "Origin": ORIGIN},
        ).json()["result"]["structuredContent"]

        def asgi_transport(host, port, path, headers, body, timeout):
            assert (host, port) == ("companions.local", 443)
            response = http.post(path, content=body, headers=headers)
            assert response.status_code == 200, response.text
            return response.content

        with tempfile.TemporaryDirectory() as local_state:
            db = Path(local_state) / "task-system.sqlite3"
            client = relay_module.RelayClient(
                "https://companions.local", WORKER_TOKEN, db,
                repository=local_state, companion_id="fallback", transport=asgi_transport,
            )
            assert client.poll_once() == {"delivered": 1, "published": 0, "rejected": 0}
            # The server-issued bridge ID is durable in the local binding table.
            binding_db = task_queue._connect(task_queue._database_path(db))
            try:
                bridge_id, relay_job_id = binding_db.execute(
                    "SELECT bridge_id, relay_job_id FROM relay_bindings"
                ).fetchone()
            finally:
                binding_db.close()
            assert relay_job_id == relay_module.RELAY_JOB_ID_BASE + 1
            task = task_queue.get_task(db, request_id=bridge_id)
            assert task["state"] == "queued"

            def execute(task_input, companion, result_path):
                assert companion == "limo"
                from io_models import Evidence, TaskOutput, TaskStatus
                return TaskOutput(
                    task_id=task_input.task_id,
                    status=TaskStatus.DONE,
                    summary="Relay integration verified",
                    evidence=[Evidence(description="Round trip", reference="test", verified=True)],
                )

            assert task_queue.work(db, executor=execute) == (1, 0)
            assert client.poll_once() == {"delivered": 0, "published": 1, "rejected": 0}

        receipt = http.post(
            "/mcp",
            json=_rpc("tools/call", {"name": "get_task", "arguments": {
                "job_id": submit["job_id"],
            }}, 12),
            headers={"Authorization": f"Bearer {OWNER_TOKEN}", "Origin": ORIGIN},
        ).json()["result"]["structuredContent"]
        assert receipt["delivery_state"] == "delivered"
        assert receipt["state"] == "done"
        assert receipt["worker_job_id"] == relay_job_id
        assert receipt["receipt"]["summary"] == "Relay integration verified"



def test_development_partial_snapshot_round_trip_against_companions_app(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(TASK_SYSTEM / "vendor/task-system-executor"))
    development, task_queue = _load_task_system_relay("development_worker")
    from executor_slice_01.contracts import ExecutionOutput
    from test_queue_relay import _call_tool, _make_client, CHAT1_TOKEN, WORKER_YOGA_TOKEN

    checkout = tmp_path / "workspace"
    checkout.mkdir()
    git = ["git", "-C", str(checkout)]
    for args in (
        ["init", "-b", "staging"],
        ["remote", "add", "origin", "https://github.com/datacodemath/task-system.git"],
        ["-c", "user.name=Test", "-c", "user.email=test@example.invalid",
         "commit", "--allow-empty", "-m", "fixture"],
    ):
        subprocess.run(git + args, check=True, capture_output=True)
    mapping = json.dumps({"datacodemath/task-system": {"staging": str(checkout)}})
    monkeypatch.setenv("TASK_REPOSITORY_WORKTREES", mapping)

    with _make_client(
        tmp_path, queue_default_route="yoga-staging",
        queue_environment_routes={"development": "yoga-staging"},
        queue_callers=[QueueCallerBinding(token=CHAT1_TOKEN, owner="andres", route="yoga-staging")],
        queue_workers=[QueueWorkerBinding(token=WORKER_YOGA_TOKEN, route="yoga-staging", worker_id="staging")],
    ) as http:
        request = {"request_id": "development:a04-integration", "task": "Review fixture",
                   "environment": "development", "companion": "limo"}
        submitted = _call_tool(http, CHAT1_TOKEN, "queue_task", request).json()["result"]
        assert not submitted["isError"]
        job_id = submitted["structuredContent"]["job_id"]

        def transport(host, port, path, headers, body, timeout):
            response = http.post(path.removeprefix(development.DevelopmentRelay.endpoint_prefix),
                                 content=body, headers=headers)
            assert response.status_code == 200, response.text
            return response.content

        database = tmp_path / "worker.sqlite3"
        relay = development.DevelopmentRelay(
            "https://companions.local" + development.DevelopmentRelay.endpoint_prefix, WORKER_YOGA_TOKEN, database,
            resolver=development.WorktreeResolver(tmp_path, mapping),
            repository="datacodemath/task-system", branch="staging", companion_id="limo",
            transport=transport,
        )
        relay.initialize()
        assert relay.poll_once() == {"delivered": 1, "published": 0, "rejected": 0}

        def execute(payload, **_):
            assert payload["development_target"]["repository"] == "datacodemath/task-system"
            return ExecutionOutput(
                status="completed", session_id=None,
                result=json.dumps({"task_outcome": "partial", "remaining_work": "Finish the review"}),
                error=None, execution_metadata={"domain_state": "partial", "result_partial": True},
            )

        task_queue.work(database, execution_executor=execute, require_acknowledgment=True)
        relay.flush_completed()
        fetched = _call_tool(http, CHAT1_TOKEN, "get_task", {"job_id": job_id}).json()["result"]
        receipt = fetched["structuredContent"]["receipt"]
        assert fetched["structuredContent"]["state"] == "partial"
        assert receipt["status"] == "completed" and receipt["task_outcome"] == "partial"
        assert receipt["result_is_partial"] is True
