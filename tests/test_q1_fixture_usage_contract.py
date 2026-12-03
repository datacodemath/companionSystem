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
