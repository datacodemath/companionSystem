"""Exercise actual Q1 producer receipts against the persisted gateway usage seam."""
import base64
import json
from datetime import datetime, timezone
from uuid import uuid4

from test_autonomy_store import service, admit
from tests.fixtures.runtime import q1_fixture_factory as factory
from tests.fixtures.runtime.test_q1_fixture_factory import _case, _events, _speed_up_fixture_process


def test_q1_fixture_receipt_is_ingestible_by_gateway(service, monkeypatch):
    svc, connect, _ = service
    monkeypatch.setenv("AUTONOMY_Q1_FIXTURE_ONLY", "1")
    _speed_up_fixture_process(monkeypatch)
    monkeypatch.setattr(factory, "_broker_spawn", lambda *args: None)
    value, task, context = _case(0, "Q1 fixture node A")
    context.requested_route = {"model": "gpt-5.6-luna", "reasoning_effort": "medium"}
    events, lifecycle = _events()
    factory.build_q1_fixture_turn(value, task, context, lifecycle)
    receipt_event = next(facts for event, facts in events if event == "receipt_persisted")
    raw = base64.b64decode(receipt_event["receipt_body_b64"], validate=True)
    receipt = json.loads(raw)
    run = admit(svc, "q1-producer-usage")
    aid = str(uuid4()); now = datetime.now(timezone.utc)
    svc.start_attempt({"attempt_id": aid, "run_id": run["run_id"], "turn": 0, "attempt_no": 1,
        "observed_profile": "trace", "hydration_mode": "conversation", "sandbox_id": "q1-contract",
        "provider_session_id": receipt["session_id"], "started_at": now,
        "provider_kind": "fixture", "provider_started": True, "effective_route_verified": True,
        "effective_route": "gpt-5.6-luna/medium", "cleanup_state": "clean"})
    svc.finish_attempt(aid, finished_at=now, cleanup_state="clean", receipt_hash=receipt_event["receipt_hash"], domain_status="partial")
    binding = {**{key: run[key] for key in ("run_id", "task_id", "project_id")}, "attempt_id": aid}
    usage = receipt["execution_metadata"]["autonomy_usage"]
    svc.append_attempt_usage(binding, usage, receipt_hash=receipt_event["receipt_hash"], receipt_body_b64=receipt_event["receipt_body_b64"])
    result = svc.get_metrics("owner", project_id="garden", run_id=run["run_id"])
    persisted = result["runs"][0]["attempts"][0]["usage"]
    assert len(persisted) == 1
    assert persisted[0]["tokens_in"]["reason"] == "not_applicable"
    assert persisted[0]["tokens_out"]["reason"] == "not_applicable"
    assert persisted[0]["quota"][0]["consumed"]["reason"] == "not_applicable"
    assert usage[0]["source"] == "q1_fixture"


def test_committed_turn_keeps_exact_receipt_bytes_available(service):
    from types import SimpleNamespace
    from test_autonomy_store import bound_usage_receipt, CanonicalTaskInput, task, _MODULE
    svc, connect, _ = service
    run = admit(svc, "turn-receipt-readback")
    aid = str(uuid4()); now = datetime.now(timezone.utc)
    _document, raw, digest = bound_usage_receipt([], "turn-session")
    svc.start_attempt({"attempt_id": aid, "run_id": run["run_id"], "turn": 0, "attempt_no": 1,
        "observed_profile": "trace", "profile_mode": "conversation", "hydration_mode": "conversation",
        "sandbox_id": "receipt-readback", "started_at": now, "cleanup_state": "prepared"})
    with connect() as conn:
        conn.execute("INSERT INTO autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) VALUES(%s,%s,%s,%s)", (aid,run["run_id"],digest,raw))
    canonical = CanonicalTaskInput.model_validate(task())
    output = _MODULE.TaskOutput(task_id=canonical.task_id,status=_MODULE.TaskStatus.DONE,
        summary="Recorded fixture output",evidence=[{"description":"receipt","reference":digest,"verified":True}])
    value = SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",task_id=canonical.task_id,depth=0,turn=0)
    svc.commit_turn(value, canonical, output, digest)
    readback = svc.get_result("owner",run["run_id"],digest)
    assert base64.b64decode(readback["body_b64"],validate=True) == raw
    assert readback["receipt_hash"] == digest and readback["task_output"]["status"] == "done"
