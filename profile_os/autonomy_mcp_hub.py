"""Zero-logic MCP JSON-RPC 2.0 Aggregator/Facade for Autonomy, Companions, and Vesper.

Solves single-custom-MCP client limits (e.g. Claude Free) by exposing all three
loopback MCP servers behind one endpoint with `<namespace>__<tool>` routing.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import ssl
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


@dataclass(frozen=True)
class UpstreamMCP:
    namespace: str
    url: str
    bearer_token: str | None = None
    ca_file: str | None = None
    timeout: float = 20.0


def _parse_mcp_http_body(raw: bytes) -> dict[str, Any]:
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return {}
    if text.startswith("{"):
        return json.loads(text)
    # Handle Streamable HTTP SSE (`event: message\ndata: {...}`)
    last_obj: dict[str, Any] | None = None
    for line in text.splitlines():
        if line.startswith("data:"):
            payload = line[5:].strip()
            if payload.startswith("{"):
                last_obj = json.loads(payload)
    if last_obj is not None:
        return last_obj
    raise ValueError("Unparseable MCP upstream response")


def default_mcp_post(upstream: UpstreamMCP, message: dict[str, Any]) -> dict[str, Any]:
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if upstream.bearer_token:
        headers["Authorization"] = f"Bearer {upstream.bearer_token}"
    ctx = None
    if upstream.url.startswith("https://"):
        ctx = ssl.create_default_context(cafile=upstream.ca_file) if upstream.ca_file else ssl.create_default_context()
    req = Request(upstream.url, data=json.dumps(message).encode("utf-8"), headers=headers, method="POST")
    with urlopen(req, timeout=upstream.timeout, context=ctx) as resp:
        return _parse_mcp_http_body(resp.read())


class MCPHubRouter:
    """Stateless JSON-RPC 2.0 router across named upstream MCP servers."""

    def __init__(
        self,
        upstreams: list[UpstreamMCP],
        *,
        transport: Callable[[UpstreamMCP, dict[str, Any]], dict[str, Any]] = default_mcp_post,
    ):
        self.upstreams: dict[str, UpstreamMCP] = {u.namespace: u for u in upstreams}
        self.transport = transport

    def handle_jsonrpc(self, message: dict[str, Any]) -> dict[str, Any] | None:
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid JSON-RPC request"}}
        req_id = message.get("id")
        method = message.get("method")
        params = message.get("params") or {}

        if method == "notifications/initialized":
            return None
        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}
        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": str(params.get("protocolVersion") or "2024-11-05"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "datacodemath-mcp-hub", "version": "1.0.0"},
                },
            }
        if method == "tools/list":
            merged: list[dict[str, Any]] = []
            for ns, up in self.upstreams.items():
                try:
                    resp = self.transport(up, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
                    tools = ((resp or {}).get("result") or {}).get("tools") or []
                    for tool in tools:
                        if isinstance(tool, dict) and isinstance(tool.get("name"), str):
                            cloned = dict(tool)
                            cloned["name"] = f"{ns}__{tool['name']}"
                            merged.append(cloned)
                except (HTTPError, URLError, OSError, ValueError):
                    # Skip temporarily unreachable upstream without breaking the other two.
                    continue
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": merged}}

        if method == "tools/call":
            full_name = params.get("name")
            if not isinstance(full_name, str) or "__" not in full_name:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Tool name must be prefixed with <namespace>__<tool>"},
                }
            ns, raw_name = full_name.split("__", 1)
            up = self.upstreams.get(ns)
            if up is None or not raw_name:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": f"Unknown MCP namespace: {ns}"},
                }
            forwarded = {
                "jsonrpc": "2.0",
                "id": req_id if req_id is not None else 1,
                "method": "tools/call",
                "params": {"name": raw_name, "arguments": params.get("arguments") or {}},
            }
            try:
                upstream_resp = self.transport(up, forwarded)
            except (HTTPError, URLError, OSError, ValueError) as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": f"Upstream {ns} unavailable: {exc}"},
                }
            if "error" in upstream_resp:
                return {"jsonrpc": "2.0", "id": req_id, "error": upstream_resp["error"]}
            return {"jsonrpc": "2.0", "id": req_id, "result": upstream_resp.get("result", {})}

        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
