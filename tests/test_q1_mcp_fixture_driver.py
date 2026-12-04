from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from datetime import datetime, timezone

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
        return httpx.Response(200, content=b'{"jsonrpc":"2.0","result":{"structuredContent":{"run_id":"run-1","project_id":"project-1","task_id":"task-1"}}}',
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
        "params": {"name": "submit_task", "arguments": {"request_key": "stable", "project_id":"project-1", "task":{"task_id":"task-1"}}},
    }).encode())

    with pytest.raises(httpx.ReadError, match="deliberately discarded"):
        transport.handle_request(request)
    replay_response = transport.handle_request(request)

    assert transport.dropped is True
    assert inner.calls == 2
    assert replay_response.status_code == 200
    assert transport.dropped_run_id == "run-1"
    assert replay_response.json()["result"]["structuredContent"]["run_id"] == "run-1"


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


def test_ack_loss_does_not_discard_failed_submission():
    class FailureTransport(_ReplyTransport):
        def handle_request(self,request):
            return httpx.Response(200,json={'result':{'isError':True,'structuredContent':{'error':{'code':'forbidden'}}}},request=request)
    transport=driver.DropFirstSubmitAck(True);transport.inner=FailureTransport()
    request=httpx.Request('POST','https://example.invalid/mcp',json={'method':'tools/call','params':{'name':'submit_task','arguments':{'project_id':'p','task':{'task_id':'t'}}}})
    response=transport.handle_request(request)
    assert response.json()['result']['isError'] is True
    assert transport.dropped is False and transport.dropped_run_id is None


def test_restart_uses_only_user_manager_and_fixed_coordinator(monkeypatch):
    observed=[]
    def run(args,**kwargs):
        observed.append((args,kwargs));return type('Result',(),{'returncode':0})()
    monkeypatch.setattr(driver.subprocess,'run',run)
    driver._call_restart_hook('autonomy-q1-fixture-coordinator.service')
    assert observed[0][0]==['systemctl','--user','restart','autonomy-q1-fixture-coordinator.service']
    assert observed[0][1]['timeout'] >= 60
    with pytest.raises(RuntimeError):driver._call_restart_hook('task-system-worker.service')


def test_root_task_id_optional_environment_contract_is_canonical_uuid():
    fixed = "12345678-1234-4234-8234-123456789abc"
    assert driver._canonical_task_id(fixed) == fixed
    assert len(driver._canonical_task_id(None)) == 36
    for invalid in ("", "not-a-uuid", fixed.upper(), "{" + fixed + "}"):
        if invalid == "":
            continue  # Empty/unset environment value intentionally selects uuid4.
        with pytest.raises(RuntimeError, match="canonical"):
            driver._canonical_task_id(invalid)


def test_inflight_worker_snapshot_requires_exact_slots_and_two_evictions(tmp_path):
    root = "root-run"
    baseline = {"workers": [
        {"name": "autonomy-coordinator", "evicted_durable_task_count": None},
        {"name": "autonomy-agent", "evicted_durable_task_count": 0}]}
    workers = [
        {"name": "autonomy-agent", "status": "ACTIVE",
         "slot_config": {"default": {"available": 1, "limit": 1},
                         "durable": {"available": 0, "limit": 0}},
         "evicted_durable_task_count": 0},
        {"name": "autonomy-coordinator", "status": "ACTIVE",
         "slot_config": {"default": {"available": 0, "limit": 1},
                         "durable": {"available": 1, "limit": 1}},
         "evicted_durable_task_count": None},
    ]
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"schema": "q1_worker_slot_observation_v1",
        "source": "hatchet_sdk.workers.list", "phase": "inflight",
        "project_id": "p", "root_run_id": root, "request_id": "req",
        "captured_at": datetime.now(timezone.utc).isoformat(), "workers": workers,
        "worker_processes": {"coordinator": {"MainPID": "123", "InvocationID": "c"*32},
                             "agent": {"MainPID": "124", "InvocationID": "a"*32}},
        "native_waits": {"A": {"is_evicted_task_count": 1,
            "durable_evicted_event_count": 1, "running_task_count": 0},
            "B": {"is_evicted_task_count": 1, "durable_evicted_event_count": 1,
                  "running_task_count": 0},
            "C": {"is_evicted_task_count": 0, "durable_evicted_event_count": 0,
                  "running_task_count": 1}}}))
    proof = driver._verify_slot_snapshot(path, project_id="p", root_id=root,
        request_id="req", baseline=baseline)
    assert proof["coordinator_durable_eviction_delta"] is None
    assert proof["native_waits"]["A"]["durable_evicted_event_count"] == 1
    # Exercise the actual validated projection, not a separately constructed
    # dictionary: losing these fields previously broke the live restart gate.
    assert proof["worker_processes"]["coordinator"]["MainPID"] == "123"
    driver._assert_selective_restart(proof["worker_processes"], {
        "coordinator": {"MainPID": "125", "InvocationID": "d"*32},
        "agent": {"MainPID": "124", "InvocationID": "a"*32}})
    document = json.loads(path.read_text())
    document["workers"][1]["evicted_durable_task_count"] = 1
    path.write_text(json.dumps(document))
    with pytest.raises(RuntimeError, match="count did not reach two"):
        driver._verify_slot_snapshot(path, project_id="p", root_id=root,
            request_id="req", baseline=baseline)
    document["workers"][1]["evicted_durable_task_count"] = 2
    path.write_text(json.dumps(document))
    assert driver._verify_slot_snapshot(path, project_id="p", root_id=root,
        request_id="req", baseline=baseline)["coordinator_durable_eviction_delta"] == 2
    workers[1]["slot_config"]["durable"]["limit"] = 2
    document = json.loads(path.read_text())
    document["workers"] = workers
    path.write_text(json.dumps(document))
    with pytest.raises(RuntimeError, match="slot limits"):
        driver._verify_slot_snapshot(path, project_id="p", root_id=root,
            request_id="req", baseline=baseline)


def test_baseline_must_prove_exact_active_worker_slots_before_commissioning(tmp_path):
    rows = [
        {"name": "autonomy-coordinator", "status": "ACTIVE",
         "slot_config": {"default": {"available": 1, "limit": 1},
                         "durable": {"available": 1, "limit": 1}},
         "evicted_durable_task_count": None},
        {"name": "autonomy-agent", "status": "ACTIVE",
         "slot_config": {"default": {"available": 1, "limit": 1},
                         "durable": {"available": 0, "limit": 0}},
         "evicted_durable_task_count": None},
    ]
    path = tmp_path / "baseline.json"
    path.write_text(json.dumps({"schema": "q1_worker_slot_observation_v1",
        "source": "hatchet_sdk.workers.list", "phase": "baseline",
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "project_id": "p", "workers": rows}))
    assert driver._read_worker_baseline(path, project_id="p")["workers"] == rows
    rows.pop()
    path.write_text(json.dumps({"schema": "q1_worker_slot_observation_v1",
        "source": "hatchet_sdk.workers.list", "phase": "baseline",
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "project_id": "p", "workers": rows}))
    with pytest.raises(RuntimeError, match="exactly the fixed"):
        driver._read_worker_baseline(path, project_id="p")


@pytest.mark.parametrize("receipt_metadata", [False, True])
def test_receipt_reader_accepts_exact_digest_artifact_and_turn_shapes(receipt_metadata):
    import base64, hashlib
    raw = b'{"execution_metadata":{"provider_kind":"fixture"}}'
    digest = hashlib.sha256(raw).hexdigest()
    result = {"digest":digest,"body_b64":base64.b64encode(raw).decode(),"media_type":"application/json"}
    if receipt_metadata:
        result.update(receipt_hash=digest,turn=0)
    def respond(request):
        return httpx.Response(200,json={"result":{"structuredContent":result}})
    with httpx.Client(base_url="https://example.invalid/mcp",transport=httpx.MockTransport(respond)) as client:
        assert driver._receipt_for_attempt(client,"root",digest)["execution_metadata"]["provider_kind"] == "fixture"
        result["receipt_hash"] = "0" * 64
        with pytest.raises(RuntimeError,match="incomplete"):
            driver._receipt_for_attempt(client,"root",digest)


def _replay_case():
    nodes = {}; rows = []; claims = []; links = []
    for label, parent, turns in [('A', None, [0, 1]), ('B', 'A', [0, 1]), ('C', 'B', [0])]:
        native = 'n' + label
        nodes[label] = {'run_id': label, 'native_run_id': native, 'parent_run_id': parent,
                        'native_parent_run_id': 'n' + parent if parent else None}
        rows.append({'run_id': label, 'native_run_id': native, 'workflow_name': 'autonomy-coordinator-v1',
                     'parent_run_id': parent, 'parent_task_external_id': 'n' + parent if parent else None, 'status': 'COMPLETED'})
        rows.append({'run_id': label, 'native_run_id': 'bind' + label, 'workflow_name': 'autonomy-bind-native-run-v1',
                     'parent_task_external_id': native, 'status': 'COMPLETED'})
        for turn in turns:
            activity = label + str(turn)
            row = {'run_id': label, 'turn': turn, 'attempt_id': 'attempt' + activity, 'receipt_hash': 'a'*64}
            claims.append(row); links.append({**row, 'native_activity_id': activity})
            rows.append({'run_id': label, 'native_run_id': activity, 'workflow_name': 'autonomy-agent-turn-v1',
                         'parent_task_external_id': native, 'turn': turn, 'status': 'COMPLETED', 'failure_code': None})
    return nodes, claims, {'project_id': 'project', 'root_run_id': 'A', 'native_runs': rows,
                          'claims': claims, 'native_claim_bindings': links, 'replay_observation_seconds': 5}


@pytest.mark.parametrize('defect', [None, 'orphan', 'extra_claim', 'swapped_mapping', 'extra_activity',
    'missing_binding', 'failed_native', 'wrong_parent', 'deferred', 'bad_deferred_turn', 'unsettled'])
def test_completed_replay_requires_exact_native_pairings_claims_and_activity_inventory(defect):
    import copy
    nodes, claims, before = _replay_case()
    after = copy.deepcopy(before)
    if defect == 'orphan': after['native_runs'].append({'run_id': 'hidden', 'native_run_id': 'orphan'})
    if defect == 'extra_claim': after['claims'].append({'run_id': 'A', 'turn': 2, 'attempt_id': 'extra'})
    if defect == 'swapped_mapping':
        for inv in [before, after]:
            for row in inv['native_runs']:
                if row.get('workflow_name') == 'autonomy-coordinator-v1' and row['run_id'] in {'A', 'B'}:
                    row['native_run_id'] = 'nB' if row['run_id'] == 'A' else 'nA'
    if defect in {'extra_activity', 'deferred', 'bad_deferred_turn'}:
        extra = {'run_id': 'A', 'native_run_id': 'extra', 'workflow_name': 'autonomy-agent-turn-v1',
                 'parent_task_external_id': 'nA', 'turn': 99 if defect == 'bad_deferred_turn' else 0,
                 'status': 'COMPLETED', 'failure_code': None if defect == 'extra_activity' else 'technical_deferred:host_slot_busy'}
        before['native_runs'].append(extra); after['native_runs'].append(dict(extra))
    if defect == 'missing_binding':
        for inv in [before, after]: inv['native_runs'] = [r for r in inv['native_runs'] if r['native_run_id'] != 'bindC']
    if defect == 'failed_native':
        for inv in [before, after]: inv['native_runs'][0]['status'] = 'FAILED'
    if defect == 'wrong_parent':
        for inv in [before, after]: inv['native_runs'][0]['parent_task_external_id'] = 'wrong'
    if defect == 'unsettled': after['replay_observation_seconds'] = 0
    if defect not in {None, 'deferred'}:
        with pytest.raises(RuntimeError): driver._assert_replay_unchanged(before, after, nodes, claims)
    else:
        driver._assert_replay_unchanged(before, after, nodes, claims)


@pytest.mark.parametrize('defect', [None, 'same_coordinator', 'agent_restarted', 'missing'])
def test_selective_restart_requires_both_process_and_invocation_identity(defect):
    before = {'coordinator': {'MainPID': '1', 'InvocationID': 'c1'}, 'agent': {'MainPID': '2', 'InvocationID': 'a1'}}
    after = {'coordinator': {'MainPID': '3', 'InvocationID': 'c2'}, 'agent': dict(before['agent'])}
    if defect == 'same_coordinator': after['coordinator'] = dict(before['coordinator'])
    if defect == 'agent_restarted': after['agent']['InvocationID'] = 'another'
    if defect == 'missing': after.pop('agent')
    if defect:
        with pytest.raises(RuntimeError): driver._assert_selective_restart(before, after)
    else:
        driver._assert_selective_restart(before, after)
