import pytest
from starlette.requests import Request

from profile_os.mcp_server import (
    _authenticate_mcp_caller,
    _advertised_tools,
    _parse_queue_callers_env,
    AuthenticatedCaller,
    MCPSettings,
    QUEUE_MCP_TOOLS,
    QueueWorkerBinding,
    _select_queue_route,
)
from profile_os.queue_relay import Conflict, QueueRelayStore


def test_model_schema_and_authenticated_route_selection():
    tool = next(tool for tool in QUEUE_MCP_TOOLS if tool["name"] == "queue_task")
    assert tool["inputSchema"]["properties"]["environment"]["enum"] == [
        "development", "production",
    ]
    scoped_tool = next(tool for tool in _advertised_tools(
        include_queue_tools=True, environment_choices=["development"]
    ) if tool["name"] == "queue_task")
    assert scoped_tool["inputSchema"]["properties"]["environment"]["enum"] == ["development"]
    unscoped_tool = next(tool for tool in _advertised_tools(
        include_queue_tools=True, environment_choices=[]
    ) if tool["name"] == "queue_task")
    assert "environment" not in unscoped_tool["inputSchema"]["properties"]
    callers = _parse_queue_callers_env('[{"token":"caller-token","owner":"owner",'
                                       '"route":"yoga-primary","routes":["yoga-development"]}]')
    settings = MCPSettings(queue_environment_routes={
        "development": "yoga-development", "production": "yoga-production",
    }, queue_workers=[QueueWorkerBinding("dev-worker", "yoga-development"),
                      QueueWorkerBinding("prod-worker", "yoga-production")],
       queue_callers=callers)
    request = Request({"type": "http", "method": "POST", "path": "/mcp", "scheme": "https",
                       "headers": [(b"authorization", b"Bearer caller-token")],
                       "query_string": b"", "server": ("example.invalid", 443),
                       "client": ("127.0.0.1", 1234)})
    auth_error, token_caller = _authenticate_mcp_caller(settings, request)
    assert auth_error is None
    assert token_caller.queue_routes == ("yoga-primary", "yoga-development")
    legacy = AuthenticatedCaller("owner", "caller", queue_authorized=True,
                                 queue_route="yoga-primary")
    scoped = AuthenticatedCaller("owner", "caller", queue_authorized=True,
                                 queue_route="yoga-primary",
                                 queue_routes=("yoga-primary", "yoga-development"))

    assert _select_queue_route(settings, legacy, "queue_task", {"task": "x"}) == "yoga-primary"
    assert _select_queue_route(settings, scoped, "queue_task", {
        "task": "x", "environment": "development",
    }) == "yoga-development"
    with pytest.raises(PermissionError):
        _select_queue_route(settings, legacy, "queue_task", {
            "task": "x", "environment": "development",
        })
    with pytest.raises(PermissionError):
        _select_queue_route(settings, scoped, "queue_task", {
            "task": "x", "environment": ["development"],
        })


def test_route_is_durable_visible_and_claims_do_not_cross_routes(tmp_path):
    path = tmp_path / "relay.sqlite3"
    store = QueueRelayStore(path)
    created = store.principal("owner", "yoga-development", "queue_task", {
        "request_id": "route-dev-1", "task": "run in dev", "environment": "development",
        "model": "gpt-6.2-sol", "effort": "high",
    })
    assert created["routing"] == {
        "backend": "codex", "model": "gpt-6.2-sol", "effort": "high",
        "priority": 0, "delegation_mode": "queue_only", "queue_route": "yoga-development",
        "environment": "development",
    }

    assert store.worker("yoga-production", "claim", {"version": 1, "limit": 5})["claims"] == []
    claim = store.worker("yoga-development", "claim", {"version": 1, "limit": 5})["claims"][0]
    assert claim["route"] == "yoga-development"
    assert claim["request"]["environment"] == "development"
    store.worker("yoga-development", "ack", {
        "version": 1, "bridge_id": claim["bridge_id"], "lease_id": claim["lease_id"],
        "job_id": 9001,
    })
    store.worker("yoga-development", "status", {
        "version": 1, "bridge_id": claim["bridge_id"], "job_id": 9001,
        "snapshot": {"id": 9001, "priority": 0, "state": "running", "attempts": 1,
                     "result": None, "finished": None},
    })

    restarted = QueueRelayStore(path)
    recovered = restarted.principal("owner", "yoga-primary", "get_task", {
        "job_id": created["job_id"],
    })
    assert recovered["routing"]["queue_route"] == "yoga-development"
    assert recovered["routing"]["environment"] == "development"
    assert recovered["state"] == "running"
    with pytest.raises(Conflict):
        restarted.principal("owner", "yoga-production", "queue_task", {
            "request_id": "route-dev-1", "task": "run in dev", "environment": "development",
            "model": "gpt-6.2-sol", "effort": "high",
        })


def test_invalid_explicit_environment_is_rejected():
    store = QueueRelayStore(":memory:")
    with pytest.raises(ValueError, match="Invalid environment"):
        store.principal("owner", "yoga-primary", "queue_task", {
            "request_id": "bad-env", "task": "run", "environment": "staging",
        })


def test_oauth_and_connector_callers_require_explicit_route_allowlist():
    settings_default = MCPSettings(
        connector_tokens=["conn-token"],
        queue_default_route="yoga-primary",
        queue_connector_owner="owner",
        queue_environment_routes={"development": "yoga-staging"},
        queue_workers=[
            QueueWorkerBinding("primary-worker", "yoga-primary"),
            QueueWorkerBinding("staging-worker", "yoga-staging"),
        ],
    )
    request = Request({
        "type": "http", "method": "POST", "path": "/mcp", "scheme": "https",
        "headers": [(b"authorization", b"Bearer conn-token")],
        "query_string": b"", "server": ("example.invalid", 443), "client": ("127.0.0.1", 1234),
    })
    err, caller = _authenticate_mcp_caller(settings_default, request)
    assert err is None and caller is not None
    assert caller.queue_routes == ("yoga-primary",)
    with pytest.raises(PermissionError):
        _select_queue_route(settings_default, caller, "queue_task", {
            "task": "dev repair", "environment": "development",
        })

    settings_allowed = MCPSettings(
        connector_tokens=["conn-token"],
        queue_default_route="yoga-primary",
        queue_connector_owner="owner",
        queue_connector_allowed_routes=["yoga-staging"],
        queue_environment_routes={"development": "yoga-staging"},
        queue_workers=[
            QueueWorkerBinding("primary-worker", "yoga-primary"),
            QueueWorkerBinding("staging-worker", "yoga-staging"),
        ],
    )
    err2, caller2 = _authenticate_mcp_caller(settings_allowed, request)
    assert err2 is None and caller2 is not None
    assert caller2.queue_routes == ("yoga-primary", "yoga-staging")
    assert _select_queue_route(settings_allowed, caller2, "queue_task", {
        "task": "dev repair", "environment": "development",
    }) == "yoga-staging"
    assert _select_queue_route(settings_allowed, caller2, "queue_task", {
        "task": "default task",
    }) == "yoga-primary"
    with pytest.raises(PermissionError):
        _select_queue_route(settings_allowed, caller2, "queue_task", {
            "task": "prod task", "environment": "production",
        })


def test_http_mcp_rpc_tools_list_and_queue_task_selects_development_route(tmp_path):
    from fastapi.testclient import TestClient
    from profile_os.mcp_server import create_mcp_app

    settings = MCPSettings(
        auth_required=True,
        connector_tokens=["rpc-conn-token"],
        queue_db_path=str(tmp_path / "rpc-relay.sqlite3"),
        queue_default_route="yoga-primary",
        queue_connector_owner="owner",
        queue_connector_allowed_routes=["yoga-staging"],
        queue_environment_routes={"development": "yoga-staging"},
        queue_workers=[
            QueueWorkerBinding("primary-worker", "yoga-primary"),
            QueueWorkerBinding("staging-worker", "yoga-staging"),
        ],
    )
    app = create_mcp_app(settings=settings)
    headers = {"Authorization": "Bearer rpc-conn-token", "Content-Type": "application/json"}
    with TestClient(app) as client:
        listed = client.post("/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert listed.status_code == 200
        qtool = next(t for t in listed.json()["result"]["tools"] if t["name"] == "queue_task")
        assert qtool["inputSchema"]["properties"]["environment"]["enum"] == ["development"]

        queued = client.post("/mcp", headers=headers, json={
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "queue_task", "arguments": {
                "request_id": "rpc-dev-1", "task": "hello dev", "environment": "development",
            }},
        })
        assert queued.status_code == 200
        import json as _json
        payload = _json.loads(queued.json()["result"]["content"][0]["text"])
        assert payload["routing"]["queue_route"] == "yoga-staging"
        assert payload["routing"]["environment"] == "development"
