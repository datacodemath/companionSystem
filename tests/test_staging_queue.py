import json
from types import SimpleNamespace

import httpx

from profile_os.staging_queue import StagingQueue


def test_staging_gate_preserves_legacy_routing_and_receipts(tmp_path, monkeypatch):
    mode = tmp_path / "mode"
    bridge = StagingQueue("/test/mcp.sock", "test-only", "registered", "andres", mode)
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
