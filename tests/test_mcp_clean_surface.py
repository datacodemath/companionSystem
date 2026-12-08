from __future__ import annotations

import inspect
import pytest

from profile_os import mcp_server
from profile_os.mcp_server import MCP_TOOL_NAMES
from test_mcp_server import _bearer, _mcp_client, _rpc


EXPECTED_COMPANION_TOOLS = {
    "discover_companions",
    "summon_companion",
    "propose_prompt_edit",
    "remember",
    "search_memories",
    "search_context",
    "get_closeout",
    "update_memory",
    "forget",
    "send_message",
    "read_inbox",
    "set_messages_read_status",
    "create_shared_file",
    "list_shared_files",
    "read_shared_file",
    "write_file",
    "list_files",
    "read_file",
    "delete_file",
    "get_ironsworn_resource",
    "update_ironsworn_sheet",
    "closeout",
    "list_stores",
    "propose_store",
    "query_records",
    "exam_attempt",
    "exam_review",
    "get_record",
    "update_record",
    "delete_record",
    "add_records",
}

REMOVED_NON_COMPANION_TOOLS = {
    "queue_task",
    "get_task",
    "list_jobs",
    "queue_control",
    "submit_task",
    "spawn_subtask",
    "get_run_status",
    "list_runs",
    "get_result",
    "schedule_task",
    "get_metrics",
    "cancel_run",
    "disable_schedule",
    "get_project",
    "checkpoint_project",
    "read_reference",
    "publish_artifact",
}


def test_mcp_tool_surface_contains_only_31_companion_native_tools() -> None:
    assert MCP_TOOL_NAMES == EXPECTED_COMPANION_TOOLS
    assert len(MCP_TOOL_NAMES) == 31
    assert MCP_TOOL_NAMES.isdisjoint(REMOVED_NON_COMPANION_TOOLS)
    assert not hasattr(mcp_server, "QUEUE_MCP_TOOLS")
    assert not hasattr(mcp_server, "QUEUE_MCP_TOOL_NAMES")
    assert "autonomy_mcp" not in inspect.getsource(mcp_server)


def test_tools_list_advertises_only_companion_native_tools() -> None:
    with _mcp_client() as client:
        headers = {**_bearer(), "MCP-Protocol-Version": "2025-06-18"}
        resp = client.post("/mcp", json=_rpc("tools/list"), headers=headers)
        assert resp.status_code == 200
        names = {t["name"] for t in resp.json()["result"]["tools"]}
        assert names == EXPECTED_COMPANION_TOOLS
        assert names.isdisjoint(REMOVED_NON_COMPANION_TOOLS)


@pytest.mark.parametrize("removed_tool", sorted(REMOVED_NON_COMPANION_TOOLS))
def test_removed_tools_are_rejected_as_unknown(removed_tool: str) -> None:
    with _mcp_client() as client:
        headers = {**_bearer(), "MCP-Protocol-Version": "2025-06-18"}
        resp = client.post(
            "/mcp",
            json=_rpc("tools/call", {"name": removed_tool, "arguments": {}}),
            headers=headers,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["error"]["code"] == -32602
        assert "unknown tool" in body["error"]["message"]
