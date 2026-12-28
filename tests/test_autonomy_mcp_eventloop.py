"""Concurrency regressions for isolated autonomy MCP dispatch."""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

import profile_os.mcp_server as mcp_server
from profile_os.autonomy_mcp import AutonomyMCPGateway
from profile_os.autonomy_runtime import _create_autonomy_mcp_app
from profile_os.mcp_server import AuthenticatedCaller, MCPSettings


def rpc(method, params=None):
    message = {"jsonrpc": "2.0", "id": 1, "method": method}
    if params is not None:
        message["params"] = params
    return message


def assert_health_served_while_call_waits(client, started, release, request, headers):
    with ThreadPoolExecutor(max_workers=2) as callers:
        mcp_response = callers.submit(client.post, "/mcp", json=request, headers=headers)
        try:
            assert started.wait(2), "blocking autonomy operation was not entered"
            health_response = callers.submit(client.get, "/health").result(timeout=1)
            assert health_response.status_code == 200
        finally:
            release.set()
        response = mcp_response.result(timeout=2)
    assert response.status_code == 200
    assert response.json()["result"]["isError"] is False


@pytest.mark.parametrize("mode", ["autonomy_only", "autonomy_broker_only"])
def test_isolated_autonomy_rpc_does_not_starve_health_request(tmp_path, mode, monkeypatch):
    started = threading.Event()
    release = threading.Event()

    class BlockingService:
        def get_run_status(self, _principal_id, _run_id):
            started.set()
            if not release.wait(5):
                raise RuntimeError("synthetic blocking service was not released")
            return {"run_id": "fixture-run", "state": "running"}

        def broker_context(self, *_args):
            return {"broker_scope": "own_status", "run_id": "fixture-run",
                "project_id": "fixture-project", "profile_mode": "workbench"}

        def assert_broker_run(self, *_args, **_kwargs):
            return None

        def authenticate_turn_token(self, _token):
            return {"principal_id": "fixture-owner", "session_id": "fixture-session",
                "run_id": "fixture-run", "turn": 0, "capability_id": "fixture-capability"}

    app = _create_autonomy_mcp_app(
        settings=MCPSettings(auth_required=mode == "autonomy_broker_only",
            oauth_signing_key="synthetic-test-key",
            closeout_code_state_file=str(tmp_path / "closeout.sqlite3")),
        gateway=AutonomyMCPGateway(service=BlockingService(),
            broker_only=mode == "autonomy_broker_only"),
        broker_only=mode == "autonomy_broker_only",
    )
    if mode == "autonomy_broker_only":
        caller = AuthenticatedCaller(principal_id="fixture-owner", auth_method="test",
            session_id="fixture-session", autonomy_run_id="fixture-run", autonomy_turn_id=0,
            autonomy_capability_id="fixture-capability")
        monkeypatch.setattr(mcp_server, "_authenticate_mcp_caller", lambda *_args: (None, caller))
    request = rpc("tools/call", {"name": "get_run_status", "arguments": {"run_id": "fixture-run"}})
    with TestClient(app) as client:
        assert_health_served_while_call_waits(
            client, started, release, request,
            {"Authorization": "Bearer synthetic-turn-token", "Accept": "application/json"})


def test_turn_token_auth_lookup_does_not_starve_health_request(tmp_path, monkeypatch):
    started = threading.Event()
    release = threading.Event()

    class BlockingService:
        def authenticate_turn_token(self, _token):
            started.set()
            if not release.wait(5):
                raise RuntimeError("synthetic token lookup was not released")
            return {"principal_id": "fixture-owner", "session_id": "fixture-session",
                "run_id": "fixture-run", "turn": 0, "capability_id": "fixture-capability"}

    class Gateway:
        service = BlockingService()

        def call(self, *_args):
            return {"run_id": "fixture-run", "state": "running"}

    monkeypatch.setattr(mcp_server, "_authenticate_mcp_caller",
        lambda *_args: (JSONResponse({"error": "unauthorized"}, status_code=401), None))
    app = _create_autonomy_mcp_app(
        settings=MCPSettings(auth_required=True, oauth_signing_key="synthetic-test-key",
            closeout_code_state_file=str(tmp_path / "closeout.sqlite3")),
        gateway=Gateway(), broker_only=True,
    )
    request = rpc("tools/call", {"name": "get_run_status", "arguments": {"run_id": "fixture-run"}})
    with TestClient(app) as client:
        assert_health_served_while_call_waits(
            client, started, release, request,
            {"Authorization": "Bearer synthetic-turn-token", "Accept": "application/json"})


def test_route_error_exposes_same_hint_to_browser_and_model(tmp_path, monkeypatch):
    from profile_os.autonomy_mcp import GatewayError

    hint = {"routing": {"mode": "equivalent"},
            "candidate": {"model": "gemini-helium", "effort": "low"},
            "reason": "equivalent_substitution"}
    route_error = GatewayError("route_unavailable", "Exact route unavailable",
                               routing={"mode": "exact", "blocked": True, "fallback_hint": hint})

    class Gateway:
        def call(self, *_args):
            raise route_error

    caller = AuthenticatedCaller(principal_id="fixture-owner", auth_method="test")
    monkeypatch.setattr(mcp_server, "_authenticate_mcp_caller", lambda *_args: (None, caller))
    app = _create_autonomy_mcp_app(
        settings=MCPSettings(auth_required=True, oauth_signing_key="synthetic-test-key",
                             closeout_code_state_file=str(tmp_path / "closeout.sqlite3")),
        gateway=Gateway(),
    )
    with TestClient(app) as client:
        request = rpc("tools/call", {"name": "submit_task", "arguments": {}})
        result = client.post("/mcp", json=request).json()["result"]
        assert result["isError"]
        assert result["structuredContent"]["error"]["routing"]["fallback_hint"] == hint
        assert "gemini-helium" in result["content"][0]["text"]

        payload = {"tool": "submit_task"}
        api = client.post("/mcp/autonomy", json=payload)
        assert api.status_code == 409
        assert api.json()["error"]["routing"]["fallback_hint"] == hint
        browser = client.post("/mcp/autonomy", json=payload, headers={"Accept": "text/html"})
        assert browser.status_code == 409
        assert "gemini-helium / low" in browser.text
        assert "<details>" in browser.text
