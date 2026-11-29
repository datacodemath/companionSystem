"""Route opted-in queue calls from the existing MCP connection to staging."""

from dataclasses import dataclass
import logging
import os
from pathlib import Path
from typing import Any, Callable

import httpx


LOGGER = logging.getLogger(__name__)
REQUEST_PREFIX = "development:"
STAGING_URL = "http://companions-staging.internal/mcp"


def _error(rpc_id: Any, status: int, message: str) -> dict:
    return {
        "jsonrpc": "2.0", "id": rpc_id,
        "result": {
            "isError": True,
            "content": [{"type": "text", "text": message}],
            "structuredContent": {"error": {"status": status, "message": message}},
        },
    }


@dataclass(frozen=True)
class StagingQueue:
    socket: str
    token: str
    oauth_client: str
    owner: str
    mode_path: Path

    @classmethod
    def from_env(cls) -> "StagingQueue | None":
        socket = os.environ.get("MCP_STAGING_QUEUE_SOCKET")
        if not socket:
            return None
        return cls(
            socket, os.environ["MCP_STAGING_QUEUE_BEARER"],
            os.environ["MCP_STAGING_QUEUE_OAUTH_CLIENT"],
            os.environ["MCP_STAGING_QUEUE_OAUTH_OWNER"],
            Path(os.environ["MCP_STAGING_QUEUE_MODE_FILE"]),
        )

    def allows(self, caller: Any) -> bool:
        return bool(caller and caller.queue_authorized and caller.auth_method == "oauth"
                    and caller.session_id == self.oauth_client and caller.principal_id == self.owner)

    def enabled(self) -> bool:
        try:
            return self.mode_path.read_text(encoding="ascii").strip() == "development"
        except (OSError, UnicodeError):
            return False

    def _forward(self, message: dict, name: str, arguments: dict) -> dict:
        rpc_id = message.get("id")
        try:
            transport = httpx.HTTPTransport(uds=self.socket, retries=0)
            with httpx.Client(transport=transport, timeout=5, trust_env=False) as client:
                response = client.post(
                    STAGING_URL,
                    headers={"Authorization": "Bearer " + self.token,
                             "Accept": "application/json", "MCP-Protocol-Version": "2025-11-25"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                          "params": {"name": name, "arguments": arguments}},
                )
                response.raise_for_status()
                payload = response.json()
            result = payload["result"]
            if payload.get("id") != 1 or not isinstance(result, dict):
                raise ValueError("Unexpected staging MCP response")
            if not result.get("isError"):
                routing = result["structuredContent"]["routing"]
                if (routing.get("environment"), routing.get("queue_route")) != (
                    "development", "yoga-staging"
                ):
                    raise ValueError("Unexpected staging queue route")
        except (httpx.HTTPError, KeyError, TypeError, ValueError, AttributeError):
            LOGGER.warning("staging_queue tool=%s outcome=unavailable", name)
            return _error(rpc_id, 503, "Development queue unavailable. Retry with the same request_id.")
        LOGGER.info("staging_queue tool=%s route=yoga-staging outcome=%s", name,
                    "error" if result.get("isError") else "ok")
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def dispatch(self, message: dict, caller: Any, production: Callable[[], dict]) -> dict:
        method = message.get("method")
        permitted = self.allows(caller)
        if method == "tools/list":
            result = production()
            if permitted and self.enabled():
                tools = result.get("result", {}).get("tools", [])
                for index, tool in enumerate(tools):
                    if tool["name"] != "queue_task":
                        continue
                    schema = tool["inputSchema"]
                    description = (
                        "Select the isolated development queue. Use a stable request_id starting with "
                        f"{REQUEST_PREFIX} (also works with cached tool schemas)."
                    )
                    properties = {**schema["properties"], "environment": {
                        "type": "string", "enum": ["development"], "description": description,
                    }}
                    tools[index] = {**tool, "inputSchema": {**schema, "properties": properties}}
                    break
            return result

        params = message.get("params")
        if method != "tools/call" or not isinstance(params, dict):
            return production()
        name, arguments = params.get("name"), params.get("arguments")
        if name not in ("queue_task", "get_task") or not isinstance(arguments, dict):
            return production()
        request_id = arguments.get("request_id")
        prefixed = isinstance(request_id, str) and request_id.startswith(REQUEST_PREFIX)
        rpc_id = message.get("id")
        if name == "queue_task":
            environment = arguments.get("environment")
            if not prefixed and environment is None:
                return production()
            if not permitted or not self.enabled() or environment not in (None, "development"):
                return _error(rpc_id, 403, "Development queue submission is disabled for this caller.")
            if not prefixed:
                return _error(rpc_id, 400, f"Development request_id must begin with {REQUEST_PREFIX}")
            return self._forward(message, name, {**arguments, "environment": "development"})

        if prefixed:
            if not permitted:
                return _error(rpc_id, 404, "Task was not found")
            return self._forward(message, name, arguments)
        result = production()
        error = result.get("result", {}).get("structuredContent", {}).get("error", {})
        if permitted and arguments.get("job_id") and not request_id and error.get("status") == 404:
            return self._forward(message, name, arguments)
        return result
