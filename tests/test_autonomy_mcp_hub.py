"""Unit tests for profile_os.autonomy_mcp_hub."""
from profile_os.autonomy_mcp_hub import MCPHubRouter, UpstreamMCP


def test_hub_aggregates_tools_and_routes_calls_without_collisions():
    seen = []

    def fake_transport(upstream: UpstreamMCP, msg: dict):
        seen.append((upstream.namespace, msg))
        if msg["method"] == "tools/list":
            if upstream.namespace == "autonomy":
                return {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "closeout"}, {"name": "list_runs"}]}}
            if upstream.namespace == "companions":
                return {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "closeout"}, {"name": "summon_companion"}]}}
            if upstream.namespace == "vesper":
                return {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "search_tracks"}]}}
        if msg["method"] == "tools/call":
            return {"jsonrpc": "2.0", "id": msg["id"], "result": {"echo": [upstream.namespace, msg["params"]["name"], msg["params"]["arguments"]]}}
        return {}

    hub = MCPHubRouter(
        [
            UpstreamMCP("autonomy", "https://127.0.0.1:30889/mcp"),
            UpstreamMCP("companions", "http://127.0.0.1:8080/mcp"),
            UpstreamMCP("vesper", "http://127.0.0.1:8090/mcp"),
        ],
        transport=fake_transport,
    )

    init = hub.handle_jsonrpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert init["result"]["serverInfo"]["name"] == "datacodemath-mcp-hub"

    listed = hub.handle_jsonrpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    names = [t["name"] for t in listed["result"]["tools"]]
    assert names == [
        "autonomy__closeout",
        "autonomy__list_runs",
        "companions__closeout",
        "companions__summon_companion",
        "vesper__search_tracks",
    ]

    res = hub.handle_jsonrpc({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "vesper__search_tracks", "arguments": {"q": "ambient"}},
    })
    assert res["result"]["echo"] == ["vesper", "search_tracks", {"q": "ambient"}]

    bad = hub.handle_jsonrpc({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": {"name": "unknown__foo", "arguments": {}},
    })
    assert bad["error"]["code"] == -32602


def test_hub_skips_unreachable_upstream_during_tools_list():
    def partial_transport(upstream: UpstreamMCP, msg: dict):
        if upstream.namespace == "vesper":
            raise OSError("connection refused")
        return {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "ping"}]}}

    hub = MCPHubRouter(
        [
            UpstreamMCP("autonomy", "https://127.0.0.1:30889/mcp"),
            UpstreamMCP("vesper", "http://127.0.0.1:8090/mcp"),
        ],
        transport=partial_transport,
    )
    listed = hub.handle_jsonrpc({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert [t["name"] for t in listed["result"]["tools"]] == ["autonomy__ping"]
