from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import httpx
import pytest


DRIVER_PATH = Path(__file__).parents[1] / "ops" / "autonomy-pilot" / "q1_mcp_fixture.py"
SPEC = importlib.util.spec_from_file_location("q1_mcp_fixture_driver", DRIVER_PATH)
driver = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(driver)


class _ReplyTransport:
    def __init__(self):
        self.calls = 0

    def handle_request(self, request):
        self.calls += 1
        return httpx.Response(200, content=b'{"jsonrpc":"2.0","result":{"ok":true}}',
                              request=request)

    def close(self):
        pass


def test_ack_loss_discards_first_completed_submit_response_then_allows_replay():
    transport = driver.DropFirstSubmitAck(True)
    inner = _ReplyTransport()
    transport.inner = inner
    request = httpx.Request("POST", "https://127.0.0.1/mcp", headers={
        "content-type": "application/json"}, content=json.dumps({
        "jsonrpc": "2.0", "id": "first", "method": "tools/call",
        "params": {"name": "submit_task", "arguments": {"request_key": "stable"}},
    }).encode())

    with pytest.raises(httpx.ReadError, match="deliberately discarded"):
        transport.handle_request(request)
    replay_response = transport.handle_request(request)

    assert transport.dropped is True
    assert inner.calls == 2
    assert replay_response.status_code == 200
    assert replay_response.json()["result"]["ok"] is True


def test_claim_export_requires_exact_isolated_root_and_one_row_per_turn(tmp_path):
    path = tmp_path / "claims.json"
    root = "root-run"
    project = "fixture-project"
    rows = [{"run_id": "root-run", "turn": 0, "attempt_id": "attempt-0",
        "state": "complete", "turn_counted": True, "provider_observed": True,
        "receipt_hash": "a" * 64, "provider_kind": "fixture"}]
    path.write_text(json.dumps({"schema": "q1_turn_claim_export_v1",
        "project_id": project, "root_run_id": root, "rows": rows}))

    driver._verify_claim_rows(path, project_id=project, root_id=root,
        expected={root: {0: ("complete", "a" * 64)}})

    with pytest.raises(RuntimeError, match="outside this exact Q1 root"):
        driver._read_claim_export(path, project_id=project, root_id="other-root")
    with pytest.raises(RuntimeError, match="duplicate or missing"):
        driver._verify_claim_rows(path, project_id=project, root_id=root,
            expected={root: {0: ("complete", "a" * 64), 1: ("complete", "b" * 64)}})


def test_rpc_posts_exact_mcp_endpoint_without_directory_redirect():
    observed=[]
    def respond(request):
        observed.append(request.url.path)
        return httpx.Response(200,json={'jsonrpc':'2.0','id':1,'result':{'tools':[]}})
    with httpx.Client(base_url='https://example.invalid/mcp',transport=httpx.MockTransport(respond)) as client:
        assert driver._rpc(client,'tools/list')=={'tools':[]}
    assert observed==['/mcp']
