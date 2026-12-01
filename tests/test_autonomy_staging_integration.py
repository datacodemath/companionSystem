"""Offline R01 rehearsal across both MCP apps and the development worker."""
import json
import os
import subprocess

import httpx
import pytest
from fastapi.testclient import TestClient

from profile_os.mcp_server import QueueCallerBinding, QueueWorkerBinding, create_mcp_app
from profile_os.staging_queue import StagingQueue
from test_mcp_server import FakeBridge
from test_queue_relay import (
    CHAT1_TOKEN,
    WORKER_YOGA_TOKEN,
    _call_tool,
    _make_client,
    _make_settings,
    _oauth_mint_token,
)
from test_task_system_relay_integration import _load_task_system_relay


def test_development_control_round_trip_from_public_oauth(tmp_path, monkeypatch):
    if not os.environ.get("R01_TASK_SYSTEM_ROOT"):
        pytest.skip("Set R01_TASK_SYSTEM_ROOT to the review candidate")
    development, task_queue = _load_task_system_relay("development_worker")
    monkeypatch.setenv("TASK_AGENT_ARBITRATION_LOCK", str(tmp_path / "arbitration.lock"))
    workspace = tmp_path / "workspaces" / "task-system"
    workspace.mkdir(parents=True)
    repository, branch = "datacodemath/task-system", "staging"
    for arguments in (
        ["init", "-b", branch],
        ["remote", "add", "origin", f"https://github.com/{repository}.git"],
        ["-c", "user.name=Test", "-c", "user.email=test@example.invalid",
         "commit", "--allow-empty", "-m", "staging fixture"],
    ):
        subprocess.run(["git", "-C", str(workspace), *arguments], capture_output=True, check=True)

    mapping = json.dumps({repository: {branch: str(workspace)}})

    async def verify_test_admin(secret, totp_code):
        return secret == "root-secret" and totp_code == "123456"

    mode = tmp_path / "mode"
    mode.write_text("development\n")
    private_path, public_path = tmp_path / "private", tmp_path / "public"
    private_path.mkdir()
    public_path.mkdir()
    private_client = _make_client(
        private_path, queue_default_route="yoga-staging",
        queue_environment_routes={"development": "yoga-staging"},
        queue_callers=[QueueCallerBinding(CHAT1_TOKEN, "internal-stage", "yoga-staging")],
        queue_workers=[QueueWorkerBinding(WORKER_YOGA_TOKEN, "yoga-staging")],
        queue_operator_owners=["internal-stage"], queue_control_routes=["yoga-staging"],
    )
    public_settings = _make_settings(
        public_path, queue_oauth_owner="andres", queue_operator_owners=["andres"],
        queue_control_routes=["yoga-staging"],
    )
    public_app = create_mcp_app(
        bridge=FakeBridge(), settings=public_settings, admin_verify=verify_test_admin,
    )

    with private_client as receiver, TestClient(public_app) as gateway:
        client_id, oauth_token = _oauth_mint_token(gateway, "Staging fixture")
        for key, value in {
            "MCP_STAGING_QUEUE_SOCKET": "/fixture/staging.sock",
            "MCP_STAGING_QUEUE_BEARER": CHAT1_TOKEN,
            "MCP_STAGING_QUEUE_OAUTH_CLIENT": client_id,
            "MCP_STAGING_QUEUE_OAUTH_OWNER": "andres",
            "MCP_STAGING_QUEUE_MODE_FILE": str(mode),
            "MCP_QUEUE_CONTROL_ROUTES": "yoga-staging",
        }.items():
            monkeypatch.setenv(key, value)
        public_app.state.staging_queue = StagingQueue.from_env()

        def forward(request):
            assert request.url == "http://companions-staging.internal/mcp"
            assert request.headers["authorization"] == f"Bearer {CHAT1_TOKEN}"
            assert oauth_token not in request.content.decode()
            return receiver.post(request.url.path, content=request.content, headers=request.headers)

        monkeypatch.setattr("profile_os.staging_queue.httpx.HTTPTransport",
                            lambda **_: httpx.MockTransport(forward))

        def worker_transport(host, port, path, headers, body, timeout):
            assert (host, port) == ("companions.local", 443)
            response = receiver.post(path.removeprefix(development.DevelopmentRelay.endpoint_prefix),
                                     content=body, headers=headers)
            assert response.status_code == 200, response.text
            return response.content

        def tool(name, *, expected_error=None, **arguments):
            rpc = _call_tool(gateway, oauth_token, name, arguments).json()["result"]
            value = rpc["structuredContent"]
            if expected_error is not None:
                assert rpc["isError"] and value["error"]["status"] == expected_error
            else:
                assert not rpc["isError"], rpc
            return value

        database = tmp_path / "worker.sqlite3"
        relay = development.DevelopmentRelay(
            "https://companions.local" + development.DevelopmentRelay.endpoint_prefix,
            WORKER_YOGA_TOKEN, database,
            resolver=development.WorktreeResolver(workspace.parent, mapping),
            repository=repository, branch=branch, companion_id="limo", transport=worker_transport,
        )
        relay.initialize()
        pause = {"action": "pause", "request_id": "development:pause"}
        pause_receipt = tool("queue_control", **pause)
        assert pause_receipt["state"] == "pending"
        assert pause_receipt["queue_route"] == "yoga-staging"
        assert relay.poll_control()
        applied_pause = tool("queue_control", **pause)
        assert applied_pause["control_id"] == pause_receipt["control_id"]
        assert applied_pause["outcome"] == "paused"

        job = tool("queue_task", request_id="development:skip-fixture", task="Fixture", companion="limo")
        assert relay.poll_once() == {"delivered": 1, "published": 0, "rejected": 0}
        assert task_queue.work(
            database, execution_executor=lambda *_: pytest.fail("paused worker launched an attempt"),
            require_acknowledgment=True,
        ) == (0, 0)
        listed = tool("list_jobs", environment="development")
        assert [item["job_id"] for item in listed["items"]] == [job["job_id"]]
        assert tool("list_jobs")["items"] == []
        primary = tool("queue_task", request_id="primary-fixture", task="Fixture", companion="limo")
        tool("queue_control", expected_error=403, action="skip", request_id="primary-disabled",
             job_id=primary["job_id"])
        assert tool("get_task", job_id=primary["job_id"])["delivery_state"] == "pending"

        skip = {"action": "skip", "request_id": "development:skip-control", "job_id": job["job_id"]}
        assert tool("queue_control", **skip)["state"] == "pending"
        assert relay.poll_control()
        assert tool("queue_control", **skip)["outcome"] == "skipped"
        relay.flush_completed()
        resume = {"action": "resume", "request_id": "development:resume"}
        assert tool("queue_control", **resume)["state"] == "pending"
        assert relay.poll_control()
        assert tool("queue_control", **resume)["outcome"] == "resumed"

        mode.write_text("production\n")
        tool("queue_control", expected_error=403, action="pause", request_id="development:closed")
        receipt = tool("get_task", job_id=job["job_id"])
        assert receipt["snapshot"]["attempts"] == 0
        assert receipt["receipt"]["error"]["code"] == "queue_skipped"
        assert tool("list_jobs", environment="development")["items"][0]["job_id"] == job["job_id"]
