import json
from types import SimpleNamespace

import httpx

from profile_os.staging_queue import StagingQueue


def test_staging_gate_preserves_legacy_routing_and_receipts(tmp_path, monkeypatch):
    mode = tmp_path / "mode"
    bridge = StagingQueue("/test/mcp.sock", "test-only", "registered", "andres", mode,
                          queue_control_routes=("yoga-staging",))
    owner = SimpleNamespace(queue_authorized=True, auth_method="oauth",
                            session_id="registered", principal_id="andres")
    other = SimpleNamespace(queue_authorized=True, auth_method="oauth",
                            session_id="different", principal_id="andres")
    ordinary = {"result": {"structuredContent": {"routing": {"queue_route": "yoga-primary"}}}}
    not_found = {"result": {"structuredContent": {"error": {"status": 404}}}}
    calls = []

    def rpc(name, arguments, caller=owner, production=ordinary):
        message = {"id": "requested-id", "method": "tools/call",
                   "params": {"name": name, "arguments": arguments}}
        return bridge.dispatch(message, caller, lambda: production)

    def do_request(request):
        assert request.url == "http://companions-staging.internal/mcp"
        assert request.headers["authorization"] == "Bearer test-only"
        calls.append(json.loads(request.content)["params"])
        return httpx.Response(200, json={"id": 1, "result": {"structuredContent": {
            "routing": {"environment": "development", "queue_route": "yoga-staging"},
        }}})

    monkeypatch.setattr("profile_os.staging_queue.httpx.HTTPTransport",
                        lambda **_: httpx.MockTransport(do_request))
    selector = {"request_id": "development:stable", "task": "Synthetic work"}
    assert rpc("queue_task", {"request_id": "ordinary"}) == ordinary
    assert rpc("queue_task", selector)["result"]["structuredContent"]["error"]["status"] == 403
    assert not calls
    mode.write_text("development\n")
    assert rpc("queue_task", selector, other)["result"]["structuredContent"]["error"]["status"] == 403
    assert rpc("queue_task", {"request_id": "ordinary", "environment": "development"})[
        "result"]["structuredContent"]["error"]["status"] == 400
    assert rpc("queue_task", selector)["id"] == "requested-id"
    assert calls == [{"name": "queue_task", "arguments": {**selector, "environment": "development"}}]
    assert rpc("queue_task", {"request_id": "ordinary"}) == ordinary

    mode.write_text("production\n")
    assert rpc("queue_task", selector)["result"]["structuredContent"]["error"]["status"] == 403
    rpc("get_task", {"request_id": "development:stable"})
    rpc("get_task", {"job_id": "qjob_example"}, production=not_found)
    assert [call["name"] for call in calls] == ["queue_task", "get_task", "get_task"]
    assert rpc("get_task", {"job_id": "qjob_example"}, other, not_found) == not_found


def test_staging_discovery_updates_one_tool_for_one_oauth_client(tmp_path):
    mode = tmp_path / "mode"
    mode.write_text("development\n")
    bridge = StagingQueue("/test/mcp.sock", "test-only", "registered", "andres", mode)
    owner = SimpleNamespace(queue_authorized=True, auth_method="oauth",
                            session_id="registered", principal_id="andres")
    tool = {"name": "queue_task", "inputSchema": {"properties": {"request_id": {"type": "string"}}}}

    def production():
        return {"result": {"tools": [tool, {"name": "summon_companion"}]}}

    message = {"id": 1, "method": "tools/list"}
    tools = bridge.dispatch(message, owner, production)["result"]["tools"]
    assert [entry["name"] for entry in tools] == ["queue_task", "summon_companion"]
    assert tools[0]["inputSchema"]["properties"]["environment"]["enum"] == ["development"]
    assert "environment" not in tool["inputSchema"]["properties"]
    owner.auth_method = "connector_token"
    assert bridge.dispatch(message, owner, production) == production()


def test_development_control_and_listing_pass_existing_oauth_gate(tmp_path, monkeypatch):
    mode = tmp_path / "mode"
    mode.write_text("development\n")
    bridge = StagingQueue("/test/mcp.sock", "test-only", "registered", "andres", mode,
                          queue_control_routes=("yoga-staging",))
    owner = SimpleNamespace(queue_authorized=True, auth_method="oauth", queue_operator=False,
                            session_id="registered", principal_id="andres")
    calls = []

    def transport(request):
        params = json.loads(request.content)["params"]
        calls.append(params)
        if params["name"] == "queue_control":
            result = {"queue_route": "yoga-staging", "state": "pending"}
        else:
            result = {"items": [{"routing": {"environment": "development", "queue_route": "yoga-staging"}}]}
        return httpx.Response(200, json={"id": 1, "result": {"structuredContent": result}})

    monkeypatch.setattr("profile_os.staging_queue.httpx.HTTPTransport",
                        lambda **_: httpx.MockTransport(transport))

    def rpc(name, **arguments):
        message = {"id": 2, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        return bridge.dispatch(message, owner, lambda: {"production": True})

    def value(response):
        return response["result"]["structuredContent"]

    pause = {"action": "pause", "request_id": "development:pause"}
    assert value(rpc("queue_control", **pause))["error"]["status"] == 403
    assert not calls
    owner.queue_operator = True
    assert value(rpc("queue_control", **pause))["queue_route"] == "yoga-staging"
    assert calls[-1]["arguments"]["environment"] == "development"
    assert value(rpc("queue_control", action="pause", request_id="plain",
                     environment="development"))["error"]["status"] == 400
    assert len(value(rpc("list_jobs", environment="development"))["items"]) == 1
    assert rpc("list_jobs") == {"production": True}
    mode.write_text("production\n")
    assert len(value(rpc("list_jobs", environment="development"))["items"]) == 1
    assert value(rpc("queue_control", **pause))["error"]["status"] == 403
    owner.session_id = "other"
    assert value(rpc("list_jobs", environment="development"))["error"]["status"] == 403
    assert value(rpc("queue_control", **pause))["error"]["status"] == 403
    assert len(calls) == 3


def test_disabled_staging_controls_do_not_fall_through_but_reads_remain(tmp_path, monkeypatch):
    mode = tmp_path / "mode"
    mode.write_text("development\n")
    bridge = StagingQueue("/test/mcp.sock", "test-only", "registered", "andres", mode)
    owner = SimpleNamespace(queue_authorized=True, auth_method="oauth", queue_operator=True,
                            session_id="registered", principal_id="andres")
    discovery = {"result": {"tools": [
        {"name": "queue_task", "inputSchema": {"properties": {}}},
        {"name": "queue_control", "inputSchema": {"properties": {
            "environment": {"type": "string", "enum": ["production", "development"]},
        }}},
        {"name": "list_jobs", "inputSchema": {"properties": {}}},
    ]}}
    tools = bridge.dispatch(
        {"id": 2, "method": "tools/list"}, owner, lambda: discovery,
    )["result"]["tools"]
    assert [tool["name"] for tool in tools] == ["queue_task", "queue_control", "list_jobs"]
    assert tools[1]["inputSchema"]["properties"]["environment"]["enum"] == ["production"]
    calls = []

    def transport(request):
        params = json.loads(request.content)["params"]
        calls.append(params)
        name = params["name"]
        if name == "queue_control":
            value = {"queue_route": "yoga-staging", "state": "pending"}
        elif name == "list_jobs":
            value = {"items": [{"routing": {"environment": "development", "queue_route": "yoga-staging"}}]}
        else:
            value = {"routing": {"environment": "development", "queue_route": "yoga-staging"}}
        return httpx.Response(200, json={"id": 1, "result": {"structuredContent": value}})

    monkeypatch.setattr("profile_os.staging_queue.httpx.HTTPTransport",
                        lambda **_: httpx.MockTransport(transport))

    def rpc(name, **arguments):
        message = {"id": 3, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        return bridge.dispatch(message, owner, lambda: {"production": True})

    denied = rpc("queue_control", action="cancel", request_id="development:cancel", job_id="job-1")
    assert denied["result"]["structuredContent"]["error"]["status"] == 403
    assert calls == []
    listed = rpc("list_jobs", environment="development")
    assert listed["result"]["structuredContent"]["items"]
    receipt = rpc("get_task", request_id="development:accepted-job")
    assert receipt["result"]["structuredContent"]["routing"]["queue_route"] == "yoga-staging"
    assert [call["name"] for call in calls] == ["list_jobs", "get_task"]
