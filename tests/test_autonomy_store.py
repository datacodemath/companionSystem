"""PostgreSQL integration tests; configure AUTONOMY_TEST_DATABASE_URL to run."""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import os
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pytest
psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row
import pytest
from fastapi.testclient import TestClient

from profile_os.autonomy_mcp import GatewayError, build_turn_broker_gateway
from profile_os.autonomy_store import (AUTONOMY_REQUIRED_GUIDES, PostgresAutonomyService,
    _validate_stage_detail)

_MODEL_PATH=os.environ.get("AUTONOMY_TASK_MODELS", "/home/agent/work/task-system-autonomy-executor/io_models.py")
_SPEC=importlib.util.spec_from_file_location("autonomy_canonical_io_models",_MODEL_PATH)
_MODULE=importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
CanonicalTaskInput=_MODULE.TaskInput

_GUIDE_SNAPSHOT=json.loads((Path(__file__).parent/"fixtures"/"at_trace_guide_snapshot.json").read_text())
assert AUTONOMY_REQUIRED_GUIDES==_GUIDE_SNAPSHOT["guides"]


def test_one_shot_owner_bootstrap_grants_app_role_without_runtime_owner_access(monkeypatch):
    statements=[]
    class Connection:
        def __enter__(self): return self
        def __exit__(self,*args): return None
        def execute(self,statement): statements.append(statement)
    monkeypatch.setenv("AUTONOMY_DB_OWNER_URL","postgresql://one-shot-owner-only")
    monkeypatch.setattr(PostgresAutonomyService,"bootstrap",lambda self, *, restrict_runtime_role: None)
    monkeypatch.setattr(psycopg,"connect",lambda dsn: Connection())
    PostgresAutonomyService.bootstrap_from_owner_env()
    assert statements==[
        "GRANT USAGE ON SCHEMA public TO autonomy_app",
        "GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO autonomy_app",
        "GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO autonomy_app",
        "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL PRIVILEGES ON TABLES TO autonomy_app",
        "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL PRIVILEGES ON SEQUENCES TO autonomy_app",
        "REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON autonomy_maintenance FROM autonomy_app",
    ]


@pytest.fixture
def service():
    dsn=os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    schema="autonomy_test_"+uuid.uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')
    def connect():
        conn=psycopg.connect(dsn,row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn
    svc=PostgresAutonomyService(connect,
        canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        fixture_receipts_allowed=True,
        turn_capability_verifier=lambda principal,parent,cap: {
            "capability_id":"cap-1","turn_id":1} if (principal,parent,cap)==("owner","parent","valid") else None)
    svc.bootstrap(); svc.bootstrap()
    route={"default_model":"gpt-5.6-luna","default_reasoning_effort":"medium",
           "allowed_routes":[{"model":"gpt-5.6-luna","reasoning_effort":"medium"}],
           "profile_modes":{"trace":"conversation","aster":"actor"}}
    svc.seed_project("garden","isolated","Write a scene",{"goal":"write"},route_policy=route)
    svc.grant_project("owner","garden",["submit","spawn","read","metrics","checkpoint","schedule","cancel"],["trace","actor","editor","aster"])
    try:
        yield svc, connect, schema
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


def task(task_id="root", parent_id=None):
    return {"task_id":task_id,"parent_id":parent_id,"objective":"write","repository":"https://example.test/repo",
            "branch":"main","deliverable":"script","acceptance_criteria":["complete"]}


@pytest.mark.parametrize("publication_order", [
    "queued_child", "revoked_first", "revocation_races_admission", "admitted_first",
])
def test_signed_commission_reuses_root_budget_launch_fence_and_subtree_cancel(
    service, monkeypatch, publication_order,
):
    from types import SimpleNamespace

    from test_autonomy_commission import child_of, example, signed

    svc, connect, _ = service
    _, policy, data, key = example()
    root = CanonicalTaskInput.model_validate(data["root_task"])
    with connect() as conn:
        conn.execute("UPDATE autonomy_projects SET route_policy=%s WHERE project_id='garden'",
                     (json.dumps(policy),))
    svc.grant_project("owner", "garden", ["submit", "spawn", "read", "cancel", "checkpoint"],
                      ["coordinator", "builder"])
    with pytest.raises(GatewayError, match="owner-signed"):
        svc.submit_task("owner", "garden", "coordinator", root, "unsigned", 1)
    approval = signed(data, key)
    accepted = svc.submit_task("owner", "garden", "coordinator", root, "signed", 1, approval=approval)
    assert svc.submit_task("owner", "garden", "coordinator", root, "signed", 1, approval=approval) == accepted
    with pytest.raises(GatewayError, match="already been used"):
        svc.submit_task("owner", "garden", "coordinator", root, "new-request-key", 1, approval=approval)
    root_id = accepted["run_id"]
    with connect() as conn:
        budget = conn.execute("SELECT * FROM autonomy_root_budgets WHERE root_run_id=%s", (root_id,)).fetchone()
        assert budget["commission"] == approval
        assert budget["max_tasks"] == budget["max_provider_turns"] == 2
        assert budget["deadline_at"] == datetime.fromisoformat(data["deadline_utc"])
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (root_id,))
    assert svc.checkpoint_project("owner", "garden", 1, {"goal": "new"}, [], "", "active",
                                  [], "advance-checkpoint")["version"] == 2
    hydrated, _ = svc.load_turn_task(SimpleNamespace(run_id=root_id, root_run_id=root_id,
        project_id="garden", task_id=root.task_id, depth=0, turn=0, result_refs=[]),
        profile_mode="workbench")
    assert any('"version":1' in entry.replace(" ", "") for entry in hydrated.context)
    monkeypatch.setattr("profile_os.autonomy_store.load_public_companion_catalog", lambda: {
        "items": [{"id": role, "display_name": role, "lane": "test"} for role in policy["profile_modes"]],
    })
    envelope = svc.load_turn_context({
        "run_id": root_id, "root_run_id": root_id, "project_id": "garden", "task_id": root.task_id,
        "depth": 0, "turn": 0, "result_refs": [], "deadline_at": data["deadline_utc"],
    })
    packet = envelope["authorized_packet"]
    assert envelope["admitted"] and envelope["project_version_read"] == 1
    assert packet["commission"]["engineering"] is False
    assert packet["commission"]["child_routes"]["builder"]["model"] == "gpt-6-luna"
    assert [item["profile_id"] for item in packet["available_personas"]] == ["builder"]
    svc.verify_turn_capability = lambda *_: {"capability_id": "cap-1", "turn_id": 0}
    child_task = CanonicalTaskInput.model_validate(child_of(root).model_dump(mode="json"))
    with pytest.raises(GatewayError, match="target"):
        svc.spawn_subtask("owner", root_id, "builder", child_task.model_copy(update={"branch": "main"}),
                          [], "wrong-branch", "test-token")
    child = svc.spawn_subtask("owner", root_id, "builder", child_task, [], "in-scope", "test-token")
    with pytest.raises(GatewayError, match="task ceiling"):
        svc.spawn_subtask("owner", root_id, "builder", child_task.model_copy(update={"task_id": "extra"}),
                          [], "over-budget", "test-token")
    def prepare(run_id, persona, model):
        attempt = str(uuid.uuid4())
        svc.start_attempt({"attempt_id": attempt, "run_id": run_id, "turn": 0, "attempt_no": 1,
            "observed_profile": persona, "profile_mode": "workbench", "hydration_mode": "workbench",
            "sandbox_id": f"commission-{persona}", "requested_route": f"{model}/low",
            "started_at": datetime.now(timezone.utc), "cleanup_state": "prepared"})
        assert svc.admit_provider_turn(run_id, 0, attempt)["new"]
        return attempt

    root_attempt = prepare(root_id, "coordinator", "gpt-6-sol")
    svc.authorize_provider_launch(root_attempt)
    child_attempt = prepare(child["run_id"], "builder", "gpt-6-luna")
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "fixture-key-does-not-leave-this-test")
    token = svc.open_turn_capability("owner", root_id, 0, "test-session", attempt_id=root_attempt)
    assert svc.authenticate_turn_token(token)["run_id"] == root_id
    candidate = "b" * 40
    target = (child_task.repository, child_task.branch, child_task.base_commit, candidate)
    if publication_order != "queued_child":
        with connect() as conn:
            conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (child["run_id"],))
        svc.authorize_provider_launch(child_attempt)
        for attempt, route in ((root_attempt, root.model), (child_attempt, child_task.model)):
            svc.record_provider_pid(attempt, 123, supervised=True)
            svc.record_effective_route(attempt, session_id=attempt, model=route, reasoning_effort="low",
                proof={"runtime_routes": [{"model": route, "reasoning_effort": "low"}]})
        with pytest.raises(GatewayError, match="engineering grant"):
            svc.authorize_engineering_publication(root_attempt, *target)
        with pytest.raises(GatewayError, match="engineering grant"):
            svc.authorize_engineering_publication(child_attempt, child_task.repository,
                                                  "other-branch", child_task.base_commit, candidate)
    if publication_order == "admitted_first":
        assert svc.authorize_engineering_publication(child_attempt, *target) == {"admitted": True}
        for proposed in (candidate, "c" * 40):
            with pytest.raises(GatewayError, match="already used"):
                svc.authorize_engineering_publication(child_attempt, *target[:3], proposed)

    # No stop delivery precedes the second transaction. Admission must see
    # the committed root cancellation even with a still-live executor.
    if publication_order == "revocation_races_admission":
        from profile_os.autonomy_budgets import RootBudgetGuard

        cancel_locked, publication_waiting, release = (threading.Event() for _ in range(3))
        original_lock = RootBudgetGuard.lock_root

        def hold_revoke_lock(conn, run_id):
            thread = threading.current_thread().name
            if thread.startswith("c3-publish"):
                publication_waiting.set()
            result = original_lock(conn, run_id)
            if thread.startswith("c3-revoke"):
                cancel_locked.set()
                assert release.wait(10)
            return result

        monkeypatch.setattr(RootBudgetGuard, "lock_root", staticmethod(hold_revoke_lock))
        with (ThreadPoolExecutor(max_workers=1, thread_name_prefix="c3-revoke") as revoker,
              ThreadPoolExecutor(max_workers=1, thread_name_prefix="c3-publish") as publisher):
            revocation = revoker.submit(svc.cancel_run, "owner", root_id, "revoke")
            try:
                assert cancel_locked.wait(10)
                publication = publisher.submit(svc.authorize_engineering_publication, child_attempt, *target)
                assert publication_waiting.wait(10)
                assert not publication.done()
            finally:
                release.set()
            cancel = revocation.result(timeout=10)
            with pytest.raises(GatewayError, match="fenced"):
                publication.result(timeout=10)
    else:
        cancel = svc.cancel_run("owner", root_id, "revoke")
        with pytest.raises(GatewayError, match="fenced"):
            svc.authorize_engineering_publication(child_attempt, *target)
    assert cancel["applied_at"] is None
    assert svc.authenticate_turn_token(token) is None
    assert svc.check_attempt_stop(root_attempt)["reason"] == "cancellation"
    with pytest.raises(GatewayError, match="fenced"):
        svc.authorize_provider_launch(child_attempt)
    with connect() as conn:
        for run_id in (root_id, child["run_id"]):
            assert conn.execute("SELECT admission_closed FROM autonomy_runs WHERE run_id=%s",
                                (run_id,)).fetchone()["admission_closed"]
        assert conn.execute("SELECT turns_used FROM autonomy_root_budgets WHERE root_run_id=%s",
                            (root_id,)).fetchone()["turns_used"] == (1 if publication_order == "queued_child" else 2)
        admission = conn.execute("SELECT candidate_commit FROM autonomy_engineering_publication_admissions "
                                 "WHERE attempt_id=%s", (child_attempt,)).fetchone()
        assert admission == ({"candidate_commit": candidate} if publication_order == "admitted_first" else None)
    assert svc.get_project("owner", "garden", 1)["version"] == 1


def admit(svc, key="key", task_id="root", objective="write"):
    parsed=CanonicalTaskInput.model_validate({**task(task_id),"objective":objective})
    return svc.submit_task("owner","garden","trace",parsed,key,1)


def bound_usage_receipt(calls,session_id="session"):
    fields=("invocation_id","provider","model","observed_at","tokens_in","tokens_out",
            "cost_usd","quota","evidence_hash","source","price_version")
    rows=[{key:call[key] for key in fields} for call in calls]
    evidence={call["evidence_hash"]:call["evidence"] for call in calls}
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
        "status":"completed","session_id":session_id,"result":"finished","structured_result":None,
        "task_outcome":"done","result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
        "result_is_partial":False,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,
            "autonomy_usage":rows,"usage_evidence":evidence},
        "requested_session_id":session_id,"observed_session_id":session_id}
    raw=json.dumps(receipt,ensure_ascii=False).encode()
    return receipt,raw,hashlib.sha256(raw).hexdigest()


def add_usage_evidence(call,session_id="session",index=0):
    evidence={"session_id":session_id,"index":index,"source":"fixture_usage"}
    body=json.dumps(evidence,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    return {**call,"evidence":evidence,"evidence_hash":hashlib.sha256(body).hexdigest()}


def test_stage_evidence_requires_trusted_role_and_exact_stage_fields():
    base={"observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation"}
    digest="a"*64
    detail={"guides":_GUIDE_SNAPSHOT["guides"],"calibration_source_ref":digest,
        "tension_check":"A choice has a cost."}
    assert _validate_stage_detail("direction",detail,[digest,*_GUIDE_SNAPSHOT["guides"].values()],
        attempt=base,digest="b"*64)==detail
    with pytest.raises(GatewayError,match="approved guide"):
        _validate_stage_detail("direction",detail,[digest],attempt=base,digest="b"*64)
    with pytest.raises(GatewayError,match="stage evidence schema"):
        _validate_stage_detail("direction",{**detail,"profile":"trace"},
            [digest,*_GUIDE_SNAPSHOT["guides"].values()],attempt=base,digest="b"*64)
    with pytest.raises(GatewayError,match="trusted Trace"):
        _validate_stage_detail("draft",{"assembly_note":"assembled"},[],
            attempt={**base,"observed_profile":"cobre"},digest="b"*64)
    with pytest.raises(GatewayError,match="actor-mode"):
        _validate_stage_detail("actor",{"choice":"I hide the letter","closeout_id":"real-id"},[],
            attempt=base,digest="b"*64)
    evaluation={"verdict":"sufficient","locations":[{"location":"p1","finding":"clear turn","suggestion":"keep"}],
        "whole_work_hash":digest}
    with pytest.raises(GatewayError,match="complete input work"):
        _validate_stage_detail("evaluation",evaluation,[],
            attempt={"observed_profile":"cobre","profile_mode":"editor","hydration_mode":"editor"},
            digest="b"*64)


def test_artifact_evidence_projection_uses_attempt_identity_and_exact_artifact_bytes(service):
    svc,connect,_=service
    run=admit(svc)
    attempt_id=str(uuid.uuid4())
    body="A verified treatment.".encode()
    digest=hashlib.sha256(body).hexdigest()
    svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"sandbox-1","provider_session_id":"session-1","requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"finished","provider_started":True,
        "effective_route_verified":True})
    detail={"playable_setup":"A witness returns before dawn."}
    with connect() as conn:
        conn.execute("insert into autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata) values('garden',%s,%s,'text/plain',%s,'{}')",
            (digest,run["run_id"],body))
        conn.execute("insert into autonomy_stage_evidence(run_id,attempt_id,stage,digest,inputs,detail) values(%s,%s,'treatment',%s,'[]',%s)",
            (run["run_id"],attempt_id,digest,json.dumps(detail)))
    evidence=svc._artifact_evidence(run["run_id"])
    assert evidence==[{"stage":"treatment","profile":"trace","mode":"conversation",
        "run_id":run["run_id"],"attempt_id":attempt_id,"session_id":"session-1","sandbox_id":"sandbox-1",
        "digest":digest,"inputs":[],"detail":detail}]
    assert svc.collect_turn_artifacts(attempt_id)==[{"run_id":run["run_id"],"attempt_id":attempt_id,
        "stage":"treatment","digest":digest}]
    with connect() as conn:
        conn.execute("update autonomy_artifacts set body=%s where run_id=%s and digest=%s",(b"altered",run["run_id"],digest))
    assert svc._artifact_evidence(run["run_id"])==[]


def test_committed_partial_turn_delivers_only_explicit_handoff_artifacts(service):
    from types import SimpleNamespace
    svc,connect,_=service
    root=admit(svc)
    svc.verify_turn_capability=lambda principal,parent,token:{"capability_id":"cap-1","turn_id":1} \
        if (principal,parent,token)==("owner",root["run_id"],"valid") else None
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":1,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"parent-sandbox","provider_session_id":"parent-session","requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"active","provider_started":True,
        "effective_route_verified":True})
    artifact=b"Only the authorized excerpt is handed to the scene lead."
    digest=hashlib.sha256(artifact).hexdigest()
    with connect() as conn:
        conn.execute("insert into autonomy_turn_capabilities(capability_hash,principal_id,run_id,turn,session_id,attempt_id,expires_at) values('cap-1','owner',%s,1,'session',%s,now()+interval '1 hour')",
            (root["run_id"],attempt_id))
        conn.execute("insert into autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata) values('garden',%s,%s,'text/plain',%s,'{}')",
            (digest,root["run_id"],artifact))
        conn.execute("insert into autonomy_stage_evidence(run_id,attempt_id,stage,digest,inputs,detail) values(%s,%s,'treatment',%s,'[]',%s)",
            (root["run_id"],attempt_id,digest,json.dumps({"playable_setup":"A lead returns to the pier."})))
    child_task=CanonicalTaskInput.model_validate({**task("child",root["task_id"]),"objective":"react to the excerpt"})
    child=svc.spawn_subtask("owner",root["run_id"],"actor",child_task,[],"handoff-child","valid",
        caller_session_id="session",handoff_refs=[digest])
    with connect() as conn:
        parent_task=conn.execute("select canonical_input from autonomy_tasks where task_id=%s",(root["task_id"],)).fetchone()["canonical_input"]
    parsed_parent=CanonicalTaskInput.model_validate(parent_task)
    output=_MODULE.TaskOutput(task_id=root["task_id"],status=_MODULE.TaskStatus.PARTIAL,
        summary="The directing turn committed its private excerpt and child intent.",
        remaining_work="Continue with the joined scene lead result.",
        evidence=[{"description":"treatment artifact","reference":digest,"verified":True}])
    children=svc.commit_turn(SimpleNamespace(run_id=root["run_id"],root_run_id=root["run_id"],
        project_id="garden",task_id=root["task_id"],depth=0,turn=1),parsed_parent,output,"c"*64)
    child_ref=next(item for item in children if item["run_id"]==child["run_id"])
    status=svc.get_run_status("owner",root["run_id"])
    assert status["state"]=="waiting" and status["waiting_reason"]=="children"
    assert child_ref["result_refs"]==[{"run_id":root["run_id"],"digest":digest}]
    envelope=SimpleNamespace(project_id="garden",task_id=child["task_id"],run_id=child["run_id"],
        root_run_id=root["run_id"],depth=1,turn=0,result_refs=child_ref["result_refs"])
    loaded,_=svc.load_turn_task(envelope,profile_mode="actor")
    continuity=json.loads(next(item.split("\n",1)[1] for item in loaded.context
        if item.startswith("Trusted autonomy continuity:\n")))
    assert continuity["project_checkpoint"] is None and continuity["previous_partial_turn"] is None
    assert continuity["joined_results"][0]["artifacts"]==[{"digest":digest,"media_type":"text/plain",
        "content":artifact.decode()}]


def test_actor_closeout_uses_server_operation_and_stores_only_canonical_receipt(service):
    svc,connect,_=service
    run=admit(svc)
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"actor","profile_mode":"actor","hydration_mode":"actor",
        "sandbox_id":"actor-sandbox","provider_session_id":"actor-session","requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"active","provider_started":True,
        "effective_route_verified":True})
    svc.broker_context=lambda *_args,**_kwargs:{"run_id":run["run_id"],"persona":"actor",
        "profile_mode":"actor","attempt_id":attempt_id}
    svc.assert_broker_run=lambda *_args,**_kwargs:None
    class Adapter:
        def __init__(self): self.prepares=[]; self.commits=[]
        def prepare(self,**kwargs):
            self.prepares.append(kwargs)
            return {"operation_id":kwargs["operation_id"],"state":"prepared",
                "instructions":["Complete the canonical closeout."],"required_fields":["facts","texture","exchange","notes"]}
        def commit(self,**kwargs):
            self.commits.append(kwargs)
            return {"operation_id":kwargs["operation_id"],"state":"complete",
                "receipt":{"id":"canonical-closeout-id","profile_id":kwargs["profile_id"],"facts":kwargs["closeout"]["facts"]}}
    adapter=Adapter(); svc.closeout_adapter=adapter
    prepared=svc.closeout("owner",run["run_id"],"actor","conversational",{},"session")
    assert prepared["state"]=="prepared" and adapter.commits==[]
    payload={"facts":"I kept the letter hidden.","texture":"The room stayed quiet.","exchange":"The scene ended on the unanswered knock."}
    committed=svc.closeout("owner",run["run_id"],"actor","conversational",payload,"session")
    assert committed["closeout_id"]=="canonical-closeout-id"
    assert adapter.commits[0]["closeout"]["notes"]==""
    replay=svc.closeout("owner",run["run_id"],"actor","conversational",payload,"session")
    assert replay["replayed"] is True and replay["receipt"]==committed["receipt"]
    with connect() as conn:
        row=conn.execute("select closeout_id,attempt_id,operation_id,payload_hash from autonomy_closeouts where run_id=%s",(run["run_id"],)).fetchone()
    assert row["closeout_id"]=="canonical-closeout-id" and str(row["attempt_id"])==attempt_id
    assert row["operation_id"]==prepared["operation_id"]


def test_idempotent_admission_and_changed_payload_conflict(service):
    svc,connect,_=service
    first=admit(svc)
    second=admit(svc)
    assert first==second and first["state"]=="accepted"
    with pytest.raises(GatewayError,match="different arguments"):
        admit(svc,objective="changed")
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_runs").fetchone()["n"]==1
        stored=conn.execute("select canonical_input from autonomy_tasks where task_id=%s",(first["task_id"],)).fetchone()["canonical_input"]
        assert stored["model"]=="gpt-5.6-luna" and stored["reasoning_effort"]=="medium"
        assert conn.execute("select count(*) n from autonomy_outbox").fetchone()["n"]==1
        envelope=conn.execute("select payload from autonomy_outbox where kind='root_run'").fetchone()["payload"]
        budget=conn.execute("select deadline_at from autonomy_root_budgets where root_run_id=%s",(first["run_id"],)).fetchone()["deadline_at"]
        assert envelope["deadline_at"]==budget.isoformat()


def test_root_native_binding_verifies_project_and_reopens_only_prelaunch_uncertainty(service):
    svc, connect, _ = service
    root = admit(svc, "root-native-bind")
    native_id = "native-root-bind"
    class Native:
        task_id = root["task_id"]
        def verify_root_native_identity(self, *, logical_run_id, native_run_id):
            assert native_run_id.startswith("native-root-")
            return {"run_id": logical_run_id, "root_run_id": logical_run_id,
                    "project_id": "garden", "task_id": self.task_id,
                    "native_run_id": native_run_id}
    native = Native(); svc.native_adapter = native
    bound = svc.bind_root_native(root["run_id"], native_id)
    assert bound["state"] == "queued" and not bound["replayed"]
    with connect() as conn:
        row = conn.execute("select native_run_id,state,failure from autonomy_runs where run_id=%s", (root["run_id"],)).fetchone()
        assert row == {"native_run_id": native_id, "state": "queued", "failure": None}
        assert conn.execute("select state from autonomy_outbox where kind='root_run' and entity_id=%s", (root["run_id"],)).fetchone()["state"] == "bound"
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (root["run_id"],))
    replay = svc.bind_root_native(root["run_id"], native_id)
    assert replay["replayed"] and replay["state"] == "running"
    native.task_id = "wrong-task"
    with pytest.raises(GatewayError, match="task does not match"):
        svc.bind_root_native(root["run_id"], native_id)
    native.task_id = root["task_id"]

    uncertain = admit(svc, "root-native-uncertain", task_id="root-native-uncertain")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='uncertain',failure=%s where run_id=%s",
                     (json.dumps({"phase":"native_binding","code":"indeterminate"}), uncertain["run_id"]))
    uncertain_native = "native-root-uncertain"
    native.task_id = uncertain["task_id"]
    reopened = svc.bind_root_native(uncertain["run_id"], uncertain_native)
    assert reopened["state"] == "queued"

    closed = admit(svc, "root-native-closed", task_id="root-native-closed")
    native.task_id = closed["task_id"]
    with connect() as conn:
        conn.execute("update autonomy_runs set state='cancelled',admission_closed=true where run_id=%s", (closed["run_id"],))
    with pytest.raises(GatewayError, match="fenced"):
        svc.bind_root_native(closed["run_id"], "native-root-closed")

    admitted = admit(svc, "root-native-admitted", task_id="root-native-admitted")
    native.task_id = admitted["task_id"]
    with connect() as conn:
        conn.execute("update autonomy_runs set state='uncertain',failure=%s where run_id=%s",
                     (json.dumps({"phase":"native_binding","code":"indeterminate"}), admitted["run_id"]))
        conn.execute("insert into autonomy_turn_admissions(run_id,turn,root_run_id,attempt_id,state) values(%s,0,%s,%s,'admitted')",
                     (admitted["run_id"], admitted["run_id"], str(uuid.uuid4())))
    with pytest.raises(GatewayError, match="post-admission"):
        svc.bind_root_native(admitted["run_id"], "native-root-admitted")


def test_root_dispatch_lost_ack_does_not_regress_worker_bound_running_state(service, monkeypatch):
    svc, connect, _ = service
    root = admit(svc, "root-native-dispatch", task_id="root-native-dispatch")
    entered = threading.Event(); release = threading.Event()
    native_id = "native-root-dispatch"
    class Native:
        def start_root(self, **_kwargs):
            entered.set()
            assert release.wait(5)
            raise GatewayError("indeterminate", "lost engine ACK")
        def verify_root_native_identity(self, *, logical_run_id, native_run_id):
            return {"run_id": logical_run_id, "root_run_id": logical_run_id,
                    "project_id": "garden", "task_id": root["task_id"],
                    "native_run_id": native_run_id}
    svc.native_adapter = Native()
    # Hold the dispatcher's root lock after the failure is observed.  The
    # callback binds on another connection during that interval; the handler
    # must read the fresh row after acquiring the lock, not classify a stale
    # pre-lock snapshot.
    from profile_os.autonomy_budgets import RootBudgetGuard
    original_lock = RootBudgetGuard.lock_root
    dispatch_thread = {}
    lock_entered = threading.Event(); release_lock = threading.Event()
    def lock_with_race(conn, run_id):
        if threading.get_ident() == dispatch_thread.get("id") and not lock_entered.is_set():
            lock_entered.set()
            assert release_lock.wait(5)
        return original_lock(conn, run_id)
    monkeypatch.setattr(RootBudgetGuard, "lock_root", staticmethod(lock_with_race))
    with connect() as conn:
        outbox_id = conn.execute("select id from autonomy_outbox where kind='root_run' and entity_id=%s", (root["run_id"],)).fetchone()["id"]
    def dispatch():
        dispatch_thread["id"] = threading.get_ident()
        svc.dispatch_outbox_once(outbox_id)
    worker = threading.Thread(target=dispatch)
    worker.start(); assert entered.wait(5); release.set()
    # The lock hook is reached only while classifying the failed dispatch.
    assert lock_entered.wait(5)
    svc.bind_root_native(root["run_id"], native_id)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (root["run_id"],))
    release_lock.set(); worker.join(5); assert not worker.is_alive()
    with connect() as conn:
        row = conn.execute("select state,native_run_id from autonomy_runs where run_id=%s", (root["run_id"],)).fetchone()
        outbox = conn.execute("select state from autonomy_outbox where id=%s", (outbox_id,)).fetchone()
    assert row == {"state": "running", "native_run_id": native_id}
    assert outbox["state"] == "bound"


def test_status_read_reconciles_native_prestart_failure_and_stops_result_polling(service):
    svc,connect,_=service
    run=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id='native-failed' where run_id=%s",(run["run_id"],))
    class Native:
        def inspect_prestart_failure(self,**binding):
            assert binding=={"logical_run_id":run["run_id"],"native_run_id":"native-failed"}
            return {"state":"failed","failure":{"phase":"native_execution",
                "code":"native_workflow_failed","detail":"The native workflow failed before a verified logical result was stored."}}
    svc.native_adapter=Native()
    status=svc.get_run_status("owner",run["run_id"])
    json.dumps(status)  # Actual MCP text/content serialization must preserve UTC wire values.
    assert status["state"]=="failed" and status["failure"]["code"]=="native_workflow_failed"
    result=svc.get_result("owner",run["run_id"],None)
    assert result=={"state":"failed","failure":status["failure"],"receipt_hash":None}


def test_status_read_reconciles_failed_native_with_prepared_attempt_without_receipt(service):
    svc,connect,_=service
    run=admit(svc,"native-failed-prepared")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running',native_run_id='native-failed-prepared' where run_id=%s",(run["run_id"],))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"native-failed-sandbox","provider_session_id":None,
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"prepared","provider_started":False,"effective_route_verified":False})
    class Native:
        calls=0
        def inspect_prestart_failure(self,**binding):
            self.calls+=1
            assert binding=={"logical_run_id":run["run_id"],"native_run_id":"native-failed-prepared"}
            return {"state":"failed","finished_at":datetime.now(timezone.utc),
                "failure":{"phase":"native_execution","code":"native_workflow_failed","detail":"native failed before provider launch"}}
    native=Native(); svc.native_adapter=native
    status=svc.get_run_status("owner",run["run_id"])
    assert status["state"]=="failed" and status["failure"]["code"]=="native_workflow_failed"
    assert native.calls==1
    with connect() as conn:
        row=conn.execute("select state,admission_closed,receipt_hash from autonomy_runs where run_id=%s",(run["run_id"],)).fetchone()
        attempt=conn.execute("select cleanup_state,cleanup_verified,receipt_hash from autonomy_attempts where attempt_id=%s",(attempt_id,)).fetchone()
    assert row=={"state":"failed","admission_closed":True,"receipt_hash":None}
    assert attempt=={"cleanup_state":"prepared","cleanup_verified":False,"receipt_hash":None}
    assert svc.get_result("owner",run["run_id"],None)["receipt_hash"] is None
    assert native.calls==1


def test_status_read_fences_native_failure_when_attempt_start_or_cleanup_is_unknown(service):
    svc,connect,_=service
    run=admit(svc,"native-failed-unknown")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running',native_run_id='native-failed-unknown' where run_id=%s",(run["run_id"],))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"native-unknown-sandbox","provider_session_id":"unknown-session",
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    class Native:
        def inspect_prestart_failure(self,**_binding):
            return {"state":"failed","failure":{"phase":"native_execution","code":"native_workflow_failed","detail":"native failed"}}
    svc.native_adapter=Native()
    status=svc.get_run_status("owner",run["run_id"])
    assert status["state"]=="uncertain" and status["failure"]["code"]=="native_failure_cleanup_unknown"
    with connect() as conn:
        row=conn.execute("select state,admission_closed,receipt_hash from autonomy_runs where run_id=%s",(run["run_id"],)).fetchone()
        attempt=conn.execute("select cleanup_state,provider_started,receipt_hash from autonomy_attempts where attempt_id=%s",(attempt_id,)).fetchone()
    assert row=={"state":"uncertain","admission_closed":True,"receipt_hash":None}
    assert attempt=={"cleanup_state":"active","provider_started":True,"receipt_hash":None}


def test_native_failure_recheck_classifies_all_descendant_attempts_after_race(service):
    svc,connect,_=service
    root=admit(svc,"native-failed-mixed")
    child_run=str(uuid.uuid4()); child_task="native-mixed-child"
    child_input=CanonicalTaskInput.model_validate(task(child_task,"root")).model_dump(mode="json")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running',native_run_id='native-failed-mixed' where run_id=%s",(root["run_id"],))
        conn.execute("insert into autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) values(%s,'garden',%s,'trace',%s,%s)",
            (child_task,root["task_id"],json.dumps(child_input),hashlib.sha256(json.dumps(child_input,sort_keys=True,separators=(",",":")).encode()).hexdigest()))
        conn.execute("insert into autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin,intent_state) values(%s,%s,'garden',%s,%s,1,'running','agent_spawn','ready')",
            (child_run,child_task,root["run_id"],root["run_id"]))
    root_attempt=str(uuid.uuid4()); child_attempt=str(uuid.uuid4())
    for run_id,attempt_id,started,cleanup in ((root["run_id"],root_attempt,False,"prepared"),(child_run,child_attempt,True,"active")):
        svc.start_attempt({"attempt_id":attempt_id,"run_id":run_id,"turn":0,"attempt_no":1,
            "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
            "sandbox_id":"mixed-sandbox","provider_session_id":"mixed-session" if started else None,
            "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
            "cleanup_state":cleanup,"provider_started":started,"effective_route_verified":started})
    class Native:
        def inspect_prestart_failure(self,**binding):
            # Simulate provider authorization winning between the native read
            # and the reconciliation transaction's root lock.
            with connect() as conn:
                conn.execute("update autonomy_attempts set provider_started=true,cleanup_state='active' where attempt_id=%s",(root_attempt,))
            return {"state":"failed","failure":{"phase":"native_execution","code":"native_workflow_failed","detail":"native failed"}}
    svc.native_adapter=Native()
    status=svc.get_run_status("owner",root["run_id"])
    assert status["state"]=="uncertain" and status["failure"]["code"]=="native_failure_cleanup_unknown"
    with connect() as conn:
        attempts=conn.execute("select attempt_id,provider_started,cleanup_state,receipt_hash from autonomy_attempts where attempt_id in (%s,%s) order by attempt_id",(root_attempt,child_attempt)).fetchall()
    assert all(row["provider_started"] for row in attempts)
    assert all(row["cleanup_state"]=="active" and row["receipt_hash"] is None for row in attempts)


def test_status_mcp_http_json_boundary_preserves_projection_and_utc(service):
    """The real MCP transport must serialize the status projection as JSON."""
    from profile_os.autonomy_runtime import _create_autonomy_mcp_app
    from profile_os.mcp_server import MCPSettings
    from profile_os.autonomy_mcp import AutonomyMCPGateway
    svc, connect, _ = service
    run = admit(svc)
    svc.grant_project("anonymous", "garden", ["read"], [])
    app = _create_autonomy_mcp_app(
        gateway=AutonomyMCPGateway(service=svc, task_input_model=CanonicalTaskInput),
        settings=MCPSettings(auth_required=False),
        broker_only=False,
    )
    with TestClient(app) as client:
        response = client.post("/mcp", json={"jsonrpc":"2.0", "id":1,
            "method":"tools/call", "params":{"name":"get_run_status",
            "arguments":{"run_id":run["run_id"]}}})
    assert response.status_code == 200
    payload = response.json()
    assert payload["result"]["isError"] is False
    status = payload["result"]["structuredContent"]
    assert status["run_id"] == run["run_id"]
    assert status["domain_state"] == "accepted"
    assert status["engine"]["state"] is None
    assert status["accepted_at"].endswith("Z")
    json.dumps(payload)


def test_native_running_observation_supplies_start_timestamp_when_engine_omits_it(service):
    svc,connect,_=service
    run=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id='native-timing' where run_id=%s",(run["run_id"],))
    svc.record_native_status(run["run_id"],"native-timing","running")
    finished=datetime.now(timezone.utc)
    svc.record_native_status(run["run_id"],"native-timing","failed",finished_at=finished,
        failure={"phase":"fixture","code":"failed"})
    with connect() as conn:
        row=conn.execute("select started_at,finished_at from autonomy_runs where run_id=%s",(run["run_id"],)).fetchone()
    assert row["started_at"] is not None and row["started_at"].tzinfo is not None
    assert row["finished_at"]>=row["started_at"]
    elapsed=svc._elapsed(row["started_at"],row["finished_at"])
    assert elapsed["unavailable"] is False and elapsed["value"]>=0


def test_start_attempt_accepts_worker_route_object_as_canonical_text(service):
    from fastapi import FastAPI
    from types import SimpleNamespace
    from profile_os.autonomy_worker_http import WorkerGrant,install_worker_routes
    svc,connect,_=service
    run=admit(svc)
    aid=str(uuid.uuid4())
    requested={"model":"gpt-5.6-luna","reasoning_effort":"medium"}
    attempt={"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"worker-shaped-sandbox","requested_route":requested,
        "effective_route":requested,"started_at":datetime.now(timezone.utc).isoformat(),
        "cleanup_state":"prepared","provider_started":False}
    app=FastAPI()
    install_worker_routes(app,service=svc,settings=SimpleNamespace(),
        grants={("pilot","agent"):WorkerGrant("isolated","fixture-worker",frozenset({"garden"}),
            frozenset({"start_attempt"}))},canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        binding_matcher=lambda _settings,_token:SimpleNamespace(route="pilot",worker_id="agent"))
    with TestClient(app) as client:
        response=client.post("/autonomy-worker/start_attempt",headers={"Authorization":"Bearer fixture-only"},
            json={"arguments":{"attempt":attempt}})
    assert response.status_code==200,response.json()
    with connect() as conn:
        row=conn.execute("select requested_route,effective_route from autonomy_attempts where attempt_id=%s",(aid,)).fetchone()
    assert row=={"requested_route":"gpt-5.6-luna/medium","effective_route":"gpt-5.6-luna/medium"}
    with pytest.raises(GatewayError,match="worker route binding"):
        svc.start_attempt({"attempt_id":str(uuid.uuid4()),"run_id":run["run_id"],"turn":1,"attempt_no":1,
            "requested_route":{"model":"gpt-5.6-luna","reasoning_effort":"medium","provider":"forged"}})


@pytest.mark.parametrize("provider_exit_code,expected_admission,expected_cleanup",
    [(0,"complete","reaped"),(125,"unknown","cleanup_unverified")])
def test_finish_provider_attempt_requires_pid_bound_supervisor_reap_proof(
        service,provider_exit_code,expected_admission,expected_cleanup):
    svc,connect,_=service
    run=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(run["run_id"],))
    aid=str(uuid.uuid4()); pid=4812; session="cleanup-proof-session"
    route={"model":"gpt-5.6-luna","reasoning_effort":"medium"}
    svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"cleanup-proof-sandbox","requested_route":route,
        "started_at":datetime.now(timezone.utc),"cleanup_state":"prepared","provider_started":False})
    svc.admit_provider_turn(run["run_id"],0,aid)
    svc.authorize_provider_launch(aid)
    svc.record_provider_pid(aid,pid,supervised=True)
    svc.record_effective_route(aid,session_id=session,model=route["model"],
        reasoning_effort=route["reasoning_effort"],proof={"runtime_routes":[route]})
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
        "status":"completed","session_id":session,"result":"done","structured_result":None,
        "task_outcome":"done","result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
        "result_is_partial":False,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,
            "provider_started":True,"provider_process_supervised":True,"provider_process_id":pid,
            "provider_exit_code":provider_exit_code,"termination_confirmed":True},
        "requested_session_id":session,"observed_session_id":session}
    raw=json.dumps(receipt,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    digest=hashlib.sha256(raw).hexdigest()
    svc.finish_provider_attempt(aid,disposition="complete",receipt_hash=digest,
        receipt_body_b64=base64.b64encode(raw).decode(),finished_at=datetime.now(timezone.utc),
        cleanup_state="reaped",domain_status="done")
    with connect() as conn:
        attempt=conn.execute("select cleanup_state,cleanup_verified from autonomy_attempts where attempt_id=%s",(aid,)).fetchone()
        admission=conn.execute("select state from autonomy_turn_admissions where attempt_id=%s",(aid,)).fetchone()
    assert attempt["cleanup_state"]==expected_cleanup
    assert attempt["cleanup_verified"]==(expected_cleanup=="reaped")
    assert admission["state"]==expected_admission
    with connect() as conn:
        conn.execute("update autonomy_runs set state='cancelling',admission_closed=true where run_id=%s",(run["run_id"],))
    assert svc.verify_subtree_cleanup(run["run_id"]) is False
    with connect() as conn:
        conn.execute("update autonomy_outbox set state='bound' where kind='root_run' and entity_id=%s",(run["run_id"],))
    assert svc.verify_subtree_cleanup(run["run_id"])==(expected_cleanup=="reaped")
    stored=svc.get_result("owner",run["run_id"],digest)
    assert base64.b64decode(stored["body_b64"])==raw and stored["attempt_id"]==aid


def test_verified_prestart_failure_can_commit_only_a_blocked_turn(service):
    from types import SimpleNamespace
    svc,connect,_=service
    live=PostgresAutonomyService(connect,canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,fixture_receipts_allowed=False)
    run=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(run["run_id"],))
    aid=str(uuid.uuid4())
    live.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"prestart-sandbox","requested_route":{"model":"gpt-5.6-luna","reasoning_effort":"medium"},
        "cleanup_state":"prepared","provider_started":False})
    live.admit_provider_turn(run["run_id"],0,aid)
    live.authorize_provider_launch(aid)
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
        "status":"blocked","session_id":None,"result":"Provider setup was blocked before launch.",
        "structured_result":None,"task_outcome":"blocked","result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
        "result_is_partial":False,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,"provider_started":False},
        "requested_session_id":None,"observed_session_id":None}
    raw=json.dumps(receipt,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    digest=hashlib.sha256(raw).hexdigest()
    live.finish_provider_attempt(aid,disposition="not_started_failed",receipt_hash=digest,
        receipt_body_b64=base64.b64encode(raw).decode(),finished_at=datetime.now(timezone.utc),
        cleanup_state="clean",domain_status="blocked",failure_code="provider_preflight_blocked")
    with connect() as conn:
        task=CanonicalTaskInput.model_validate_json(json.dumps(
            conn.execute("select canonical_input from autonomy_tasks where task_id=%s",(run["task_id"],)).fetchone()["canonical_input"]))
    output={"task_id":task.task_id,"status":"blocked","summary":"Provider setup was blocked before launch.",
        "blocker":"The approved provider setup was unavailable before a process started."}
    envelope=SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",
        task_id=task.task_id,depth=0,turn=0)
    assert live.commit_turn(envelope,task,output,digest)==[]
    stored=live.get_result("owner",run["run_id"],None)
    assert stored["task_output"]["status"]=="blocked" and stored["receipt_hash"]==digest



def test_pending_broker_token_carries_exact_run_and_turn_and_is_list_only(service,monkeypatch):
    svc,connect,_=service
    root=admit(svc)
    attempt_id=str(uuid.uuid4())
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":3,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"actor","hydration_mode":"actor",
        "sandbox_id":"sandbox-a","provider_session_id":None,"requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"prepared","provider_started":False,
        "effective_route_verified":False})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-secret-only")
    token=svc.open_turn_capability("owner",root["run_id"],3,"broker-nonce",attempt_id=attempt_id)
    identity=svc.authenticate_turn_token(token)
    assert identity=={"capability_id":hashlib.sha256(token.encode()).hexdigest(),"principal_id":"owner",
        "run_id":root["run_id"],"session_id":"broker-nonce","turn":3}
    with pytest.raises(GatewayError,match="verified"):
        svc.broker_context("owner","broker-nonce",root["run_id"],3,identity["capability_id"])
    with pytest.raises(GatewayError):
        svc.broker_context("owner","broker-nonce",str(uuid.uuid4()),3,identity["capability_id"])


def test_worker_can_irreversibly_restrict_prepared_turn_to_own_status_only(service,monkeypatch):
    from fastapi import FastAPI
    from types import SimpleNamespace
    from profile_os.autonomy_worker_http import WorkerGrant,install_worker_routes
    from profile_os.autonomy_runtime import _create_autonomy_mcp_app
    from profile_os.mcp_server import MCPSettings

    svc,connect,_=service
    root=admit(svc,key="own-status-root",task_id="own-status-root")
    foreign=admit(svc,key="own-status-foreign",task_id="own-status-foreign")
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s",(root["run_id"],))
    attempt_id=str(uuid.uuid4()); session="own-status-session"
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"own-status-sandbox","provider_session_id":session,
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"prepared","provider_started":False,"effective_route_verified":False})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-only-own-status-turn-key")
    token=svc.open_turn_capability("owner",root["run_id"],0,session,attempt_id=attempt_id)

    worker_app=FastAPI()
    grants={("pilot","agent"):WorkerGrant("isolated","owner",frozenset({"garden"}),
                frozenset({"restrict_turn_capability"})),
            ("pilot","limited"):WorkerGrant("isolated","owner",frozenset({"garden"}),
                frozenset({"start_attempt"}))}
    install_worker_routes(worker_app,service=svc,settings=SimpleNamespace(),grants=grants,
        canonical_task_model=CanonicalTaskInput,canonical_output_model=_MODULE.TaskOutput,
        binding_matcher=lambda _settings,bearer:SimpleNamespace(route="pilot",worker_id=bearer))
    packet={"arguments":{"run_id":root["run_id"],"turn":0,"attempt_id":attempt_id,"scope":"own_status"}}
    with TestClient(worker_app) as client:
        unauth=client.post("/autonomy-worker/restrict_turn_capability",json=packet)
        assert unauth.status_code==403
        not_granted=client.post("/autonomy-worker/restrict_turn_capability",
            headers={"Authorization":"Bearer limited"},json=packet)
        assert not_granted.status_code==403
        fake=client.post("/autonomy-worker/restrict_turn_capability",
            headers={"Authorization":"Bearer agent"},json={"arguments":{**packet["arguments"],
                "attempt_id":str(uuid.uuid4())}})
        assert fake.status_code==403
        bad_scope=client.post("/autonomy-worker/restrict_turn_capability",
            headers={"Authorization":"Bearer agent"},json={"arguments":{**packet["arguments"],
                "scope":"turn"}})
        assert bad_scope.status_code==409
        restricted=client.post("/autonomy-worker/restrict_turn_capability",
            headers={"Authorization":"Bearer agent"},json=packet)
        assert restricted.status_code==200 and restricted.json()["result"]=={
            "restricted":True,"scope":"own_status"}
        replay=client.post("/autonomy-worker/restrict_turn_capability",
            headers={"Authorization":"Bearer agent"},json=packet)
        assert replay.status_code==200 and replay.json()["result"]=={
            "restricted":True,"scope":"own_status"}

    with connect() as conn:
        scope=conn.execute("SELECT broker_scope FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=0",
                           (root["run_id"],)).fetchone()["broker_scope"]
    assert scope=="own_status"
    # Replacing/reissuing the same turn capability must preserve the narrower
    # scope; normal open capability upserts never widen it back to turn scope.
    token=svc.open_turn_capability("owner",root["run_id"],0,session,attempt_id=attempt_id)
    with connect() as conn:
        scope=conn.execute("SELECT broker_scope FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=0",
                           (root["run_id"],)).fetchone()["broker_scope"]
    assert scope=="own_status"
    # Replacing/reissuing the same turn capability must preserve the narrower
    # scope; normal open capability upserts never widen it back to turn scope.
    token=svc.open_turn_capability("owner",root["run_id"],0,session,attempt_id=attempt_id)
    with connect() as conn:
        scope=conn.execute("SELECT broker_scope FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=0",
                           (root["run_id"],)).fetchone()["broker_scope"]
    assert scope=="own_status"
    # Model the provider-start callback after the task agent has applied the
    # restriction and before it begins its first MCP call.
    with connect() as conn:
        conn.execute("UPDATE autonomy_attempts SET provider_started=true,effective_route_verified=true,cleanup_state='active' WHERE attempt_id=%s",
                     (attempt_id,))
    context=svc.broker_context("owner",session,root["run_id"],0,hashlib.sha256(token.encode()).hexdigest())
    assert context["broker_scope"]=="own_status"

    broker_app=_create_autonomy_mcp_app(
        gateway=build_turn_broker_gateway(svc,CanonicalTaskInput),
        settings=MCPSettings(auth_required=True,oauth_signing_key="test-only-own-status-oauth-key"),
        broker_only=True)
    with TestClient(broker_app) as client:
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        def call(name,args,request_id):
            response=client.post("/mcp",headers=headers,json={"jsonrpc":"2.0","id":request_id,
                "method":"tools/call","params":{"name":name,"arguments":args}})
            assert response.status_code==200,(name,response.json())
            payload=response.json()
            assert "result" in payload,(name,payload)
            return payload["result"]
        own=call("get_run_status",{"run_id":root["run_id"]},1)
        assert own["isError"] is False and own["structuredContent"]["run_id"]==root["run_id"]
        denied_calls=[
            ("spawn_subtask",{"parent_run_id":root["run_id"],"persona":"actor","task":task("forbidden-child","root"),"depends_on":[],"request_key":"forbidden-spawn"}),
            ("get_result",{"run_id":root["run_id"]}),
            ("get_project",{"project_id":"garden"}),
            ("checkpoint_project",{"project_id":"garden","expected_version":1,"checkpoint":{"goal":"denied"},
                "open_questions":[],"next_action":"continue","state":"active","artifact_refs":[],"request_key":"forbidden-checkpoint"}),
            ("read_reference",{"run_id":root["run_id"],"digest":"a"*64}),
            ("publish_artifact",{"run_id":root["run_id"],"stage":"draft","body":"denied",
                "media_type":"text/plain","inputs":[],"detail":{"assembly_note":"denied"}}),
            ("closeout",{"run_id":root["run_id"],"profile_id":"trace","category":"conversational"}),
            ("get_run_status",{"run_id":foreign["run_id"]}),
        ]
        for request_id,(name,args) in enumerate(denied_calls,2):
            denied=call(name,args,request_id)
            assert denied["isError"] is True and denied["structuredContent"]["error"]["code"]=="forbidden",name
    gateway=build_turn_broker_gateway(svc,CanonicalTaskInput)
    capability_id=hashlib.sha256(token.encode()).hexdigest()
    for name,args in [
        ("submit_task",{"project_id":"garden","persona":"trace","task":task("direct-denied-root"),"request_key":"direct-denied-submit"}),
        ("list_runs",{"project_id":"garden"}),
        ("schedule_task",{"project_id":"garden","persona":"trace","task":task("direct-denied-schedule"),
            "request_key":"direct-denied-schedule","when":{"cron":"0 0 * * *","timezone":"UTC"}}),
        ("get_metrics",{"project_id":"garden"}),
        ("cancel_run",{"run_id":root["run_id"],"request_key":"direct-denied-cancel"}),
        ("disable_schedule",{"schedule_id":str(uuid.uuid4()),"request_key":"direct-denied-disable"}),
    ]:
        with pytest.raises(GatewayError) as denied:
            gateway.call("owner",name,args,session,root["run_id"],0,capability_id)
        assert denied.value.code=="forbidden",name
    with connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM autonomy_commands WHERE request_key LIKE 'forbidden-%'").fetchone()["n"]==0
        assert conn.execute("SELECT count(*) AS n FROM autonomy_checkpoint_candidates WHERE run_id=%s",
                            (root["run_id"],)).fetchone()["n"]==0
        assert conn.execute("SELECT count(*) AS n FROM autonomy_artifacts WHERE run_id=%s",
                            (root["run_id"],)).fetchone()["n"]==0
        assert conn.execute("SELECT count(*) AS n FROM autonomy_closeouts WHERE run_id=%s",
                            (root["run_id"],)).fetchone()["n"]==0
        assert conn.execute("SELECT count(*) AS n FROM autonomy_project_versions WHERE project_id='garden'").fetchone()["n"]==1
        states={row["run_id"]:row["state"] for row in conn.execute(
            "SELECT run_id,state FROM autonomy_runs WHERE run_id IN (%s,%s)",(root["run_id"],foreign["run_id"])).fetchall()}
        assert {str(run_id):state for run_id,state in states.items()}=={
            root["run_id"]:"running",foreign["run_id"]:"accepted"}


def test_new_broker_scope_defaults_to_full_turn_and_cannot_be_restricted_after_start(service,monkeypatch):
    svc,connect,_=service
    root=admit(svc,key="own-status-full-turn",task_id="own-status-full-turn")
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s",(root["run_id"],))
    attempt_id=str(uuid.uuid4()); session="full-turn-scope-session"
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"full-turn-sandbox","provider_session_id":session,
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-only-full-turn-scope-key")
    token=svc.open_turn_capability("owner",root["run_id"],0,session,attempt_id=attempt_id)
    with connect() as conn:
        scope=conn.execute("SELECT broker_scope FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=0",
                           (root["run_id"],)).fetchone()["broker_scope"]
    assert scope=="turn"
    with pytest.raises(GatewayError,match="prepared"):
        svc.restrict_turn_capability("owner",root["run_id"],0,attempt_id)
    context=svc.broker_context("owner",session,root["run_id"],0,hashlib.sha256(token.encode()).hexdigest())
    assert context["broker_scope"]=="turn"


def test_release_pin_reader_uses_fixed_manifest_and_fails_closed(service,monkeypatch,tmp_path):
    svc,_,_=service
    manifest=tmp_path/"release.json"
    monkeypatch.setattr(PostgresAutonomyService,"_release_manifest_path",staticmethod(lambda:manifest))
    manifest.write_text(json.dumps({"gateway_pin":"a"*40,"task_pin":"b"*40,"other":"ignored"}))
    assert svc.get_release_pins("run") == {"gateway_pin":"a"*40,"task_pin":"b"*40}
    for raw in (b"not json",b"[]",json.dumps({"gateway_pin":"a"*40}).encode(),
                json.dumps({"gateway_pin":"A"*40,"task_pin":"b"*40}).encode(),
                json.dumps({"gateway_pin":"a"*40,"task_pin":"b"*39}).encode(),
                (b'{"gateway_pin":"'+b'a'*40+b'","gateway_pin":"'+b'b'*40+b'","task_pin":"'+b'c'*40+b'"}')):
        manifest.write_bytes(raw)
        with pytest.raises(GatewayError) as error:
            svc.get_release_pins("run")
        assert error.value.code=="unavailable"
    manifest.unlink()
    with pytest.raises(GatewayError) as missing:
        svc.get_release_pins("run")
    assert missing.value.code=="unavailable"


def test_real_turn_bearer_gets_no_companions_resource_surface(service,monkeypatch):
    pytest.importorskip("cryptography.hazmat.primitives.asymmetric.ed25519")
    from profile_os.autonomy_runtime import _create_autonomy_mcp_app
    from profile_os.mcp_server import MCPSettings
    svc,connect,_=service
    root=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"resource-test-sandbox","provider_session_id":"resource-test-session",
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-only-resource-signing-key")
    token=svc.open_turn_capability("owner",root["run_id"],0,"resource-test-session",attempt_id=attempt_id)
    app=_create_autonomy_mcp_app(
        gateway=build_turn_broker_gateway(svc,CanonicalTaskInput),
        settings=MCPSettings(auth_required=True,oauth_signing_key="test-only-oauth-signing-key"),
        broker_only=True)
    with TestClient(app) as client:
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        for method,field in (("resources/list","resources"),("resources/templates/list","resourceTemplates")):
            response=client.post("/mcp",headers=headers,json={"jsonrpc":"2.0","id":1,"method":method})
            assert response.status_code==200 and response.json()["result"][field]==[]
        denied=client.post("/mcp",headers=headers,json={"jsonrpc":"2.0","id":2,"method":"resources/read",
            "params":{"uri":"companions://profiles/trace/private"}})
        assert denied.status_code==200 and denied.json()["error"]["code"]==-32003


@pytest.mark.parametrize("mode,persona",[("actor","actor"),("editor","editor"),("conversation","trace")])
def test_real_turn_broker_role_gates_project_reads_checkpoint_and_child_spawn(service,monkeypatch,mode,persona):
    from profile_os.mcp_server import MCPSettings
    from profile_os.autonomy_runtime import _create_autonomy_mcp_app
    svc,connect,_=service
    root=svc.submit_task("owner","garden",persona,
        CanonicalTaskInput.model_validate(task("root")),"role-gate-"+mode,1)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
    attempt_id=str(uuid.uuid4()); session="role-gate-session-"+mode
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":persona,"profile_mode":mode,"hydration_mode":mode,
        "sandbox_id":"role-gate-sandbox","provider_session_id":session,
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-only-role-gate-signing-key")
    if mode=="conversation":
        svc.verify_turn_capability=svc._verify_turn_capability
    token=svc.open_turn_capability("owner",root["run_id"],0,session,attempt_id=attempt_id)
    app = _create_autonomy_mcp_app(
        settings=MCPSettings(auth_required=True, oauth_signing_key="test-only-role-gate-oauth-key"),
        gateway=build_turn_broker_gateway(svc, CanonicalTaskInput), broker_only=True,
    )
    with TestClient(app) as client:
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        def call(name,arguments,request_id):
            response=client.post("/mcp",headers=headers,json={"jsonrpc":"2.0","id":request_id,
                "method":"tools/call","params":{"name":name,"arguments":arguments}})
            assert response.status_code==200
            return response.json()["result"]
        project=call("get_project",{"project_id":"garden"},10)
        checkpoint=call("checkpoint_project",{"project_id":"garden","expected_version":1,
            "checkpoint":{"goal":"director-owned change"},"open_questions":[],
            "next_action":"continue","state":"active","artifact_refs":[],"request_key":"role-checkpoint"},11)
        child=call("spawn_subtask",{"parent_run_id":root["run_id"],"persona":"actor",
            "task":task("child","root"),"depends_on":[],"request_key":"role-child"},12)
    if mode in {"actor","editor"}:
        for result in (project,checkpoint,child):
            assert result["isError"] is True
            assert result["structuredContent"]["error"]["code"]=="forbidden"
        with connect() as conn:
            assert conn.execute("select count(*) AS n from autonomy_commands where operation='spawn_subtask'").fetchone()["n"]==0
            assert conn.execute("select count(*) AS n from autonomy_project_versions where project_id='garden'").fetchone()["n"]==1
    else:
        assert all(result.get("isError") is not True for result in (project,checkpoint,child))
        assert checkpoint["structuredContent"]["pending"] is True
        with connect() as conn:
            assert conn.execute("select count(*) AS n from autonomy_commands where operation='spawn_subtask'").fetchone()["n"]==1
            assert conn.execute("select count(*) AS n from autonomy_project_versions where project_id='garden'").fetchone()["n"]==1
            assert conn.execute("select count(*) AS n from autonomy_checkpoint_candidates where project_id='garden' and status='staged'").fetchone()["n"]==1


def test_check_attempt_stop_is_scoped_read_only_and_fences_cancel_or_deadline(service):
    svc,connect,_=service
    root=admit(svc)
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"sandbox-stop","requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"prepared"})
    with connect() as conn:
        budget_before=conn.execute("select deadline_at,turns_used from autonomy_root_budgets where root_run_id=%s",(root["run_id"],)).fetchone()
    active=svc.check_attempt_stop(attempt_id)
    assert active["stop_requested"] is False and active["reason"] is None and active["remaining_seconds"]>0
    with connect() as conn:
        before=conn.execute("select state,admission_closed from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()
        budget_after=conn.execute("select deadline_at,turns_used from autonomy_root_budgets where root_run_id=%s",(root["run_id"],)).fetchone()
    assert budget_after==budget_before
    svc.cancel_run("owner",root["run_id"],"stop-poll-cancel")
    stopped=svc.check_attempt_stop(attempt_id)
    assert stopped["stop_requested"] is True and stopped["reason"]=="cancellation"
    with connect() as conn:
        after=conn.execute("select state,admission_closed from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()
    assert before["state"]=="accepted" and before["admission_closed"] is False
    assert after["state"]=="cancelling" and after["admission_closed"] is True
    with pytest.raises(GatewayError,match="attempt scope"):
        svc.check_attempt_stop(str(uuid.uuid4()))

    expired=admit(svc,"deadline-root","deadline-task")
    expired_attempt=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":expired_attempt,"run_id":expired["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"sandbox-deadline","requested_route":"gpt-5.6-luna/medium",
        "started_at":datetime.now(timezone.utc),"cleanup_state":"prepared"})
    with connect() as conn:
        conn.execute("update autonomy_root_budgets set deadline_at=now()-interval '1 second' where root_run_id=%s",(expired["run_id"],))
    timeout=svc.check_attempt_stop(expired_attempt)
    assert timeout["stop_requested"] is True and timeout["reason"]=="root_deadline"


def test_broker_token_cannot_be_rebound_to_another_run_on_same_session(service,monkeypatch):
    svc,connect,_=service
    first=admit(svc,"first","first-task")
    second=admit(svc,"second","second-task")
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","test-secret-only")
    caps=[]
    for root in (first,second):
        attempt_id=str(uuid.uuid4())
        with connect() as conn:
            conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
        svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":2,"attempt_no":1,
            "observed_profile":"trace","profile_mode":"actor","hydration_mode":"actor",
            "sandbox_id":"sandbox-a","provider_session_id":None,"requested_route":"gpt-5.6-luna/medium",
            "started_at":datetime.now(timezone.utc),"cleanup_state":"prepared","provider_started":False,
            "effective_route_verified":False})
        token=svc.open_turn_capability("owner",root["run_id"],2,"shared-oauth-session",attempt_id=attempt_id)
        caps.append(svc.authenticate_turn_token(token))
    assert caps[0]["capability_id"]!=caps[1]["capability_id"]
    with pytest.raises(GatewayError,match="no active turn capability"):
        svc.broker_context("owner","shared-oauth-session",caps[1]["run_id"],caps[1]["turn"],caps[0]["capability_id"])


def test_turn_context_uses_admin_role_mode_and_hides_private_ancestor_checkpoint(service):
    from types import SimpleNamespace
    svc,connect,_=service
    with connect() as conn:
        conn.execute("update autonomy_projects set route_policy=route_policy || %s::jsonb where project_id='garden'",
            (json.dumps({"profile_modes":{"trace":"conversation","aster":"actor"}}),))
    root=admit(svc)
    with connect() as conn:
        deadline=conn.execute("select deadline_at from autonomy_root_budgets where root_run_id=%s",(root["run_id"],)).fetchone()["deadline_at"].isoformat()
    envelope={"project_id":"garden","task_id":root["task_id"],"run_id":root["run_id"],
        "root_run_id":root["run_id"],"deadline_at":deadline,"depth":0,"turn":0,"result_refs":[],"profile_mode":"editor"}
    context=svc.load_turn_context(envelope)
    assert context["profile_mode"]=="conversation"  # task's trusted profile is trace
    roster=context["authorized_packet"]["available_personas"]
    assert {item["profile_id"] for item in roster}=={"trace","aster"}
    assert {item["profile_mode"] for item in roster}=={"conversation","actor"}
    assert all(item["display_name"] and item["lane"] for item in roster)
    with pytest.raises(GatewayError,match="differs from the accepted root deadline"):
        svc.load_turn_context({**envelope,"deadline_at":"2027-01-01T00:00:00Z"})
    # Actor profiles use the privileged project policy, not the caller-supplied
    # profile_mode field, and do not inherit project checkpoints.
    with connect() as conn:
        conn.execute("update autonomy_tasks set persona='aster' where task_id=%s",(root["task_id"],))
    actor_context=svc.load_turn_context(envelope)
    assert actor_context["profile_mode"]=="actor"
    assert actor_context["canonical_task_hydration_mode"] in {"conversation","workbench"}
    rendered=actor_context["authorized_packet"]
    assert rendered["project_checkpoint"] is None and rendered["previous_partial_turn"] is None
    assert rendered["joined_results"]==[]
    assert "available_personas" not in rendered


def test_root_activation_refreshes_checkpoint_version_once_and_private_roles_stay_withheld(service):
    from types import SimpleNamespace
    svc,connect,_=service
    root=admit(svc,"activation-refresh")
    with connect() as conn:
        deadline=conn.execute("select b.deadline_at,r.project_version_read from autonomy_root_budgets b join autonomy_runs r on b.root_run_id=r.run_id where r.run_id=%s",(root["run_id"],)).fetchone()
        accepted_version=conn.execute("select project_version_read from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()["project_version_read"]
    assert accepted_version==1
    svc.checkpoint_project("owner","garden",1,{"goal":"new activation checkpoint"},["open"],"review","active",[],"activation-checkpoint")
    envelope={"project_id":"garden","task_id":root["task_id"],"run_id":root["run_id"],
        "root_run_id":root["run_id"],"deadline_at":deadline["deadline_at"].isoformat(),"depth":0,"turn":0,"result_refs":[]}
    activated=svc.load_turn_context(envelope)
    checkpoint=activated["authorized_packet"]["project_checkpoint"]
    assert activated["project_version_read"]==2
    assert checkpoint["version"]==2 and checkpoint["checkpoint"]=={"goal":"new activation checkpoint"}
    with connect() as conn:
        assert conn.execute("select project_version_read from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()["project_version_read"]==2
    # A later checkpoint does not rewrite a turn that already has an attempt.
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"activation-sandbox","provider_session_id":"activation-session",
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    svc.checkpoint_project("owner","garden",2,{"goal":"later checkpoint"},[],"continue","active",[],"later-checkpoint")
    stable=svc.load_turn_context(envelope)
    assert stable["project_version_read"]==2
    assert stable["authorized_packet"]["project_checkpoint"]["version"]==2
    # Actor activation records the refreshed version but receives no checkpoint
    # contents or prior private packet.
    actor=svc.submit_task("owner","garden","aster",CanonicalTaskInput.model_validate(task("activation-actor")),"activation-actor",3)
    with connect() as conn:
        actor_deadline=conn.execute("select deadline_at from autonomy_root_budgets where root_run_id=%s",(actor["run_id"],)).fetchone()["deadline_at"].isoformat()
    actor_context=svc.load_turn_context({"project_id":"garden","task_id":actor["task_id"],"run_id":actor["run_id"],
        "root_run_id":actor["run_id"],"deadline_at":actor_deadline,"depth":0,"turn":0,"result_refs":[]})
    assert actor_context["project_version_read"]==3
    assert actor_context["authorized_packet"]["project_checkpoint"] is None
    with connect() as conn:
        assert conn.execute("select project_version_read from autonomy_runs where run_id=%s",(actor["run_id"],)).fetchone()["project_version_read"]==3
    with pytest.raises(GatewayError) as denied:
        svc.load_turn_context({**envelope,"project_id":"other-project"})
    assert denied.value.code=="not_found"


def test_committed_turn_context_replays_exact_native_activity_without_mutating_ledger(service):
    from types import SimpleNamespace
    svc,connect,_=service
    live=PostgresAutonomyService(connect,canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,fixture_receipts_allowed=False)
    run=admit(svc,"committed-native-replay")
    activity_id="native-ordinary-activity-replay"
    coordinator_id="native-root-coordinator-replay"
    attempt_id=str(uuid.uuid5(uuid.NAMESPACE_URL,f"autonomy-attempt:{activity_id}"))
    with connect() as conn:
        deadline=conn.execute("select deadline_at from autonomy_root_budgets where root_run_id=%s",
                              (run["run_id"],)).fetchone()["deadline_at"]
        conn.execute("update autonomy_runs set state='running',native_run_id=%s where run_id=%s",
                     (coordinator_id,run["run_id"]))
    now=datetime.now(timezone.utc)
    live.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "native_activity_id":activity_id,"observed_profile":"trace","profile_mode":"conversation",
        "hydration_mode":"conversation","sandbox_id":"replay-sandbox",
        "requested_route":{"model":"gpt-5.6-luna","reasoning_effort":"medium"},
        "started_at":now,"cleanup_state":"prepared","provider_kind":"live"})
    live.admit_provider_turn(run["run_id"],0,attempt_id)
    live.authorize_provider_launch(attempt_id)
    live.record_provider_pid(attempt_id,12345,supervised=True)
    live.record_effective_route(attempt_id,session_id="replay-session",model="gpt-5.6-luna",
        reasoning_effort="medium",proof={"runtime_routes":[{"model":"gpt-5.6-luna","reasoning_effort":"medium"}]})
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
        "status":"completed","session_id":"replay-session","result":"fixture result",
        "structured_result":None,"task_outcome":"partial",
        "result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
        "result_is_partial":True,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,
            "provider_started":True,"provider_process_supervised":True,"provider_process_id":12345,
            "provider_exit_code":0,"termination_confirmed":True},
        "requested_session_id":"replay-session","observed_session_id":"replay-session"}
    raw=json.dumps(receipt,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    receipt_hash=hashlib.sha256(raw).hexdigest()
    live.finish_provider_attempt(attempt_id,disposition="complete",receipt_hash=receipt_hash,
        receipt_body_b64=base64.b64encode(raw).decode(),finished_at=now,
        cleanup_state="reaped",domain_status="partial")
    with connect() as conn:
        canonical=CanonicalTaskInput.model_validate_json(json.dumps(
            conn.execute("select canonical_input from autonomy_tasks where task_id=%s",
                         (run["task_id"],)).fetchone()["canonical_input"]))
    output=_MODULE.TaskOutput(task_id=canonical.task_id,status=_MODULE.TaskStatus.PARTIAL,
        summary="Persisted before the native activity failure",remaining_work="Review the committed child.",
        subtasks=[{"objective":"review the committed child","reason":"verify the handoff","estimated_minutes":5}])
    value=SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",
        task_id=canonical.task_id,depth=0,turn=0)
    committed=live.commit_turn(value,canonical,output,receipt_hash)
    assert len(committed)==1
    with connect() as conn:
        tables=("autonomy_attempts","autonomy_turn_admissions","autonomy_turns",
                "autonomy_turn_children","autonomy_usage","autonomy_infra_failures")
        before={table:conn.execute(f"select count(*) from {table}").fetchone()["count"] for table in tables}
        version_before=conn.execute("select project_version_read from autonomy_runs where run_id=%s",
                                    (run["run_id"],)).fetchone()["project_version_read"]
    deadline_utc=deadline.astimezone(timezone.utc).isoformat()
    request={"project_id":"garden","task_id":run["task_id"],"run_id":run["run_id"],
        "root_run_id":run["run_id"],"deadline_at":deadline_utc,"depth":0,"turn":0,
        "result_refs":[],"attempt_id":attempt_id,"activity_id":activity_id,
        "coordinator_run_id":coordinator_id}
    def forbidden_hydration(*_args,**_kwargs):
        raise AssertionError("committed replay must return before task hydration")
    live.load_turn_task=forbidden_hydration
    payload=live.load_turn_context(request)["committed_turn_replay"]
    assert payload["receipt_ref"]==receipt_hash and payload["receipt_sha256"]==receipt_hash
    assert payload["task_output"]==output.model_dump(mode="json")
    assert payload["children"]==list(committed)
    # Exercise the actual Task adapter against the service result. The loader
    # must return its typed replay sentinel without asking for hydrated role data.
    from autonomy_hatchet import TurnInput, TaskStatus
    from autonomy_worker_runtime import TurnContextLoader
    activity_context=SimpleNamespace(task_run_id=activity_id,parent_workflow_run_id=coordinator_id)
    turn=TurnInput(project_id="garden",task_id=run["task_id"],run_id=run["run_id"],
        root_run_id=run["run_id"],deadline_at=deadline_utc,depth=0,turn=0,result_refs=[])
    class ServiceGateway:
        def load_turn_context(self,*,value): return live.load_turn_context(value)
    typed_replay=TurnContextLoader(ServiceGateway(),"https://gateway.fixture.invalid/mcp")(
        turn,activity_context)
    assert typed_replay.result.status==TaskStatus.PARTIAL
    assert typed_replay.result.receipt_ref==receipt_hash
    assert len(typed_replay.result.children)==len(committed)==1
    assert typed_replay.result.children[0].run_id==committed[0]["run_id"]
    with connect() as conn:
        after={table:conn.execute(f"select count(*) from {table}").fetchone()["count"] for table in tables}
        version_after=conn.execute("select project_version_read from autonomy_runs where run_id=%s",
                                   (run["run_id"],)).fetchone()["project_version_read"]
    assert after==before and version_after==version_before
    with pytest.raises(GatewayError,match="differs from the accepted root deadline"):
        live.load_turn_context({**request,"deadline_at":"2030-01-01T00:00:00Z"})
    with pytest.raises(GatewayError,match="native identity"):
        live.load_turn_context({**request,"coordinator_run_id":"different-coordinator"})
    with pytest.raises(GatewayError,match="native identity"):
        live.load_turn_context({**request,"attempt_id":str(uuid.uuid4())})
    with connect() as conn:
        conn.execute("update autonomy_runs set state='uncertain' where run_id=%s",(run["run_id"],))
    with pytest.raises(GatewayError,match="cancellation or uncertain"):
        live.load_turn_context(request)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running',admission_closed=true where run_id=%s",
                     (run["run_id"],))
    with pytest.raises(GatewayError,match="cancellation or uncertain"):
        live.load_turn_context(request)
    with connect() as conn:
        conn.execute("update autonomy_runs set admission_closed=false where run_id=%s",(run["run_id"],))
        conn.execute("update autonomy_attempts set cleanup_verified=false where attempt_id=%s",(attempt_id,))
    with pytest.raises(GatewayError,match="verified terminal attempt evidence"):
        live.load_turn_context(request)
    # A committed TaskOutput alone is insufficient for a non-partial native
    # result: crash between journal commit and terminal publication must fence.
    done_output=_MODULE.TaskOutput(task_id=canonical.task_id,status=_MODULE.TaskStatus.DONE,
        summary="Output journaled before terminal publication",
        evidence=[{"description":"fixture evidence","reference":"fixture://receipt","verified":True}])
    done_data=done_output.model_dump(mode="json")
    done_hash=hashlib.sha256(json.dumps(done_data,sort_keys=True,separators=(",",":"),
                               ensure_ascii=False).encode()).hexdigest()
    with connect() as conn:
        conn.execute("update autonomy_attempts set cleanup_verified=true where attempt_id=%s",(attempt_id,))
        conn.execute("update autonomy_turns set task_output=%s,output_hash=%s where run_id=%s and turn=0",
                     (json.dumps(done_data),done_hash,run["run_id"]))
    with pytest.raises(GatewayError,match="terminal turn has not been authoritatively published"):
        live.load_turn_context(request)


def test_fallback_child_intents_require_trusted_director_mode_and_record_attempt(service):
    from types import SimpleNamespace
    svc,connect,_=service
    svc.canonical_task_model=CanonicalTaskInput
    root=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_tasks set persona='aster' where task_id=%s",(root["task_id"],))
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
        canonical_task=CanonicalTaskInput.model_validate_json(json.dumps(
            conn.execute("select canonical_input from autonomy_tasks where task_id=%s",(root["task_id"],)).fetchone()["canonical_input"]))
    output=_MODULE.TaskOutput(task_id=root["task_id"],status=_MODULE.TaskStatus.PARTIAL,
        summary="A partial response with a fallback child.",remaining_work="Child evidence is pending.",
        subtasks=[{"objective":"verify the scene","reason":"independent check","estimated_minutes":5}])
    actor_attempt=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":actor_attempt,"run_id":root["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"aster","profile_mode":"actor","hydration_mode":"actor",
        "sandbox_id":"actor-sandbox","requested_route":"gpt-5.6-luna/medium","cleanup_state":"prepared"})
    envelope=SimpleNamespace(run_id=root["run_id"],root_run_id=root["run_id"],project_id="garden",
        task_id=root["task_id"],depth=0,turn=0)
    with pytest.raises(GatewayError,match="trusted conversation or workbench role"):
        svc.commit_turn(envelope,canonical_task,output,"d"*64)
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_runs where parent_run_id=%s",(root["run_id"],)).fetchone()["n"]==0
        conn.execute("update autonomy_tasks set persona='trace' where task_id=%s",(root["task_id"],))
    director_attempt=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":director_attempt,"run_id":root["run_id"],"turn":0,"attempt_no":2,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"director-sandbox","requested_route":"gpt-5.6-luna/medium","cleanup_state":"prepared"})
    children=svc.commit_turn(envelope,canonical_task,output,"e"*64)
    assert len(children)==1
    with connect() as conn:
        row=conn.execute("select spawn_attempt_id from autonomy_runs where run_id=%s",(children[0]["run_id"],)).fetchone()
    assert str(row["spawn_attempt_id"])==director_attempt


def test_broker_result_read_requires_exact_reference_digest_for_this_turn(service):
    svc,connect,_=service
    run=admit(svc)
    body=b"authorized result"
    hidden=b"unreferenced sibling packet"
    allowed_digest=hashlib.sha256(body).hexdigest()
    hidden_digest=hashlib.sha256(hidden).hexdigest()
    output={"task_id":"root","status":"done","summary":"finished",
        "evidence":[{"description":"authorized output","reference":allowed_digest,"verified":True}]}
    svc.commit_result(run["run_id"],output,{"attempt":"fixture"},[
        {"body":body,"digest":allowed_digest},{"body":hidden,"digest":hidden_digest}])
    with connect() as conn:
        conn.execute("insert into autonomy_turn_result_refs(run_id,turn,producer_run_id,digest,output_hash) values(%s,3,%s,%s,%s)",
            (run["run_id"],run["run_id"],allowed_digest,"f"*64))
    svc.broker_context=lambda _principal,_session,_run,_turn,_cap:{
        "run_id":run["run_id"],"root_run_id":run["run_id"],"project_id":"garden","turn":3}
    svc.assert_broker_run("owner","broker",run["run_id"],result=True,digest=allowed_digest,
        broker_run_id=run["run_id"],broker_turn_id=3,capability_id="a"*64)
    with pytest.raises(GatewayError,match="outside this turn"):
        svc.assert_broker_run("owner","broker",run["run_id"],result=True,digest=hidden_digest,
            broker_run_id=run["run_id"],broker_turn_id=3,capability_id="a"*64)


def test_load_turn_context_resolves_exact_child_receipt_and_artifact_refs(service):
    from types import SimpleNamespace
    from profile_os.autonomy_store import canonical_hash
    svc,connect,_=service
    svc.canonical_task_model=CanonicalTaskInput
    root=admit(svc)
    child_task=CanonicalTaskInput.model_validate(task("child",root["task_id"])).model_dump(mode="json")
    child_run=str(uuid.uuid4())
    artifact=b"Only this explicitly joined child artifact is visible."
    artifact_digest=hashlib.sha256(artifact).hexdigest()
    output=_MODULE.TaskOutput(task_id="child",status=_MODULE.TaskStatus.DONE,summary="child result",
        evidence=[{"description":"scene","reference":artifact_digest,"verified":True}]).model_dump(mode="json")
    receipt_digest="b"*64
    with connect() as conn:
        conn.execute("insert into autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) values('child','garden',%s,'trace',%s,%s)",
            (root["task_id"],json.dumps(child_task),canonical_hash(child_task)))
        conn.execute("insert into autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin) values(%s,'child','garden',%s,%s,1,'running','agent_spawn')",
            (child_run,root["run_id"],root["run_id"]))
        conn.execute("insert into autonomy_turn_children(parent_run_id,turn,child_run_id,intent_id,task_id) values(%s,0,%s,%s,'child')",
            (root["run_id"],child_run,child_run))
    svc.commit_result(child_run,output,{"fixture":"receipt"},[{"body":artifact,"digest":artifact_digest}])
    with connect() as conn:
        conn.execute("insert into autonomy_turns(run_id,turn,task_output,receipt_ref,output_hash,children) values(%s,0,%s,%s,%s,'[]')",
            (child_run,json.dumps(output),receipt_digest,canonical_hash(output)))
    turn=SimpleNamespace(project_id="garden",task_id=root["task_id"],run_id=root["run_id"],
        root_run_id=root["run_id"],depth=0,turn=1,
        result_refs=[{"run_id":child_run,"digest":receipt_digest}])
    hydrated,_profile=svc.load_turn_task(turn)
    joined=json.loads(next(item.split("\n",1)[1] for item in hydrated.context if item.startswith("Trusted autonomy continuity:")))
    assert joined["joined_results"][0]["run_id"]==child_run
    assert joined["joined_results"][0]["artifacts"][0]["digest"]==artifact_digest
    assert joined["joined_results"][0]["artifacts"][0]["content"]==artifact.decode()
    with connect() as conn:
        refs=conn.execute("select digest from autonomy_turn_result_refs where run_id=%s and turn=1 order by digest",(root["run_id"],)).fetchall()
    assert {row["digest"] for row in refs}=={receipt_digest,artifact_digest}
    dependencies = svc.get_run_status("owner", root["run_id"])["dependencies"]
    assert {(d["producer_run_id"], d["result_hash"], d["consumed_turn"]) for d in dependencies} == {
        (child_run, receipt_digest, 1), (child_run, artifact_digest, 1)}
    svc.load_turn_task(turn)  # hydration replay cannot duplicate dependency accounting
    assert len(svc.get_run_status("owner", root["run_id"])["dependencies"]) == 2


def test_native_schedule_occurrence_admits_one_stable_root(service):
    svc,connect,_=service
    svc.canonical_task_model=CanonicalTaskInput
    schedule_id=str(uuid.uuid4())
    template=CanonicalTaskInput.model_validate(task("schedule-template")).model_dump(mode="json")
    with connect() as conn:
        conn.execute("insert into autonomy_schedules(schedule_id,project_id,project_version_read,principal_id,task_template,persona,when_spec,enabled,request_key) values(%s,'garden',1,'owner',%s,'trace',%s,true,'schedule-fixture')",
            (schedule_id,json.dumps(template),json.dumps({"at":"2026-12-02T00:00:00Z"})))
    fire="2026-12-02T00:00:00Z"
    first=svc.admit_scheduled_occurrence(schedule_id,fire)
    second=svc.admit_scheduled_occurrence(schedule_id,fire)
    assert first["run_id"]==second["run_id"] and not first["replayed"] and second["replayed"]
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_runs where schedule_id=%s",(schedule_id,)).fetchone()["n"]==1
        assert conn.execute("select count(*) n from autonomy_root_budgets where root_run_id=%s",(first["run_id"],)).fetchone()["n"]==1


def test_schedule_disabled_during_native_create_is_deleted_before_binding(service):
    svc,connect,_=service
    entered=threading.Event(); release=threading.Event()
    class Native:
        calls=[]
        def create_schedule(self,**kwargs):
            self.calls.append(("create",kwargs))
            entered.set(); assert release.wait(5)
            return {"native_trigger_id":"cron:trigger-race","next_fire_at":None}
        def disable_schedule(self,**kwargs):
            self.calls.append(("disable",kwargs))
            self.deleted=kwargs["native_trigger_id"]
            return {"enabled":False}
    native=Native(); svc.native_adapter=native
    schedule_id=str(uuid.uuid4())
    template=CanonicalTaskInput.model_validate(task("schedule-template")).model_dump(mode="json")
    payload={"schedule_id":schedule_id,"project_id":"garden","persona":"trace","task":template,
        "when":{"cron":"0 9 * * *","timezone":"UTC"}}
    with connect() as conn:
        conn.execute("insert into autonomy_schedules(schedule_id,project_id,project_version_read,principal_id,task_template,persona,when_spec,enabled,request_key) values(%s,'garden',1,'owner',%s,'trace',%s,true,'race-fixture')",
            (schedule_id,json.dumps(template),json.dumps(payload["when"])))
        conn.execute("insert into autonomy_outbox(kind,entity_id,payload) values('schedule',%s,%s)",(schedule_id,json.dumps(payload)))
        outbox_id=conn.execute("select id from autonomy_outbox where kind='schedule' and entity_id=%s",(schedule_id,)).fetchone()["id"]
    worker=threading.Thread(target=lambda:svc.dispatch_outbox_once(outbox_id))
    worker.start(); assert entered.wait(5)
    svc.disable_schedule("owner",schedule_id,"disable-race")
    release.set(); worker.join(5); assert not worker.is_alive()
    with connect() as conn:
        outbox=conn.execute("select state,last_error from autonomy_outbox where id=%s",(outbox_id,)).fetchone()
        state=outbox["state"]
        enabled=conn.execute("select enabled,native_trigger_id from autonomy_schedules where schedule_id=%s",(schedule_id,)).fetchone()
    assert state=="suppressed" and enabled["enabled"] is False and enabled["native_trigger_id"] is None, (outbox,native.calls)
    assert native.deleted=="cron:trigger-race"


def test_cancelled_turn_keeps_late_receipt_without_returning_children(service):
    from types import SimpleNamespace
    svc,connect,_=service
    module=_MODULE
    svc.canonical_task_model=CanonicalTaskInput
    svc.canonical_output_model=module.TaskOutput
    root=admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(root["run_id"],))
    svc.cancel_run("owner",root["run_id"],"cancel-late")
    output=module.TaskOutput(task_id=root["task_id"],status=module.TaskStatus.BLOCKED,
        summary="late provider result",blocker="cancellation arrived after provider start")
    value=SimpleNamespace(run_id=root["run_id"],task_id=root["task_id"],project_id="garden",
        root_run_id=root["run_id"],depth=0,turn=0)
    children=svc.commit_turn(value,CanonicalTaskInput.model_validate(task()),output,"e"*64)
    assert children==[]
    with connect() as conn:
        late=conn.execute("select receipt_ref,reason from autonomy_late_turn_receipts where run_id=%s and turn=0",(root["run_id"],)).fetchone()
        assert late=={"receipt_ref":"e"*64,"reason":"cancelled"}
        assert conn.execute("select count(*) n from autonomy_turns where run_id=%s",(root["run_id"],)).fetchone()["n"]==0


def test_cancel_racing_terminal_publish_preserves_late_receipt_and_returns_blocked_cleanup_result(service):
    svc,connect,_=service
    root=admit(svc)
    class Native:
        def cancel_subtree(self,**_kwargs): return {"applied":True,"cleanup_proven":True}
    svc.native_adapter=Native()
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id='native-root' where run_id=%s",(root["run_id"],))
    svc.cancel_run("owner",root["run_id"],"cancel-vs-terminal")
    artifact=b"late private artifact"
    artifact_digest=hashlib.sha256(artifact).hexdigest()
    output={"task_id":"root","status":"done","summary":"late completed output",
        "evidence":[{"description":"late output","reference":artifact_digest,"verified":True}]}
    late_receipt_hash=svc.commit_result(root["run_id"],output,{"fixture":"late"},
        [{"body":artifact,"digest":artifact_digest}])
    svc.record_native_status(root["run_id"],"native-root","succeeded")
    with connect() as conn:
        assert conn.execute("select state from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()["state"]=="cancelling"
        late=conn.execute("select receipt_hash,receipt_body,artifact_digests from autonomy_late_results where run_id=%s",(root["run_id"],)).fetchone()
        assert late["receipt_hash"]==late_receipt_hash and late["receipt_body"] and late["artifact_digests"]==[artifact_digest]
        assert conn.execute("select count(*) n from autonomy_results where run_id=%s",(root["run_id"],)).fetchone()["n"]==0
        cancel_outbox_id=conn.execute("select id from autonomy_outbox where kind='cancel_run' and entity_id=%s",(root["run_id"],)).fetchone()["id"]
    svc.dispatch_outbox_once(cancel_outbox_id)
    with connect() as conn:
        outbox=conn.execute("select state,last_error from autonomy_outbox where id=%s",(cancel_outbox_id,)).fetchone()
    assert outbox["state"]=="bound",outbox
    result=svc.get_result("owner",root["run_id"],None)
    assert "task_output" in result, result
    assert result["task_output"]["status"]=="blocked"
    assert "cleanup was verified" in result["task_output"]["blocker"]
    assert result["receipt"]["cleanup_proven"] is True
    assert result["receipt"]["cause"]=="authorized subtree cancellation"
    with connect() as conn:
        row=conn.execute("select state,admission_closed,receipt_hash from autonomy_runs where run_id=%s",(root["run_id"],)).fetchone()
        assert row["state"]=="cancelled" and row["admission_closed"] is True
        assert row["receipt_hash"]==result["receipt_hash"] and row["receipt_hash"]!=late_receipt_hash


def test_cancel_outbox_forwards_only_registered_subtree_native_activity_ids(service):
    svc,connect,_=service
    root=admit(svc)
    root_native=str(uuid.uuid4()); activities=sorted([str(uuid.uuid4()),str(uuid.uuid4())])
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id=%s where run_id=%s",(root_native,root["run_id"]))
        for turn,activity in enumerate(activities):
            conn.execute("insert into autonomy_attempts(attempt_id,run_id,turn,attempt_no,native_activity_id,cleanup_state) values(%s,%s,%s,1,%s,'prepared')",
                (str(uuid.uuid4()),root["run_id"],turn,activity))
    class Native:
        def cancel_subtree(self,**kwargs):
            self.kwargs=kwargs
            return {"applied":False,"cleanup_proven":False}
    native=Native(); svc.native_adapter=native
    svc.cancel_run("owner",root["run_id"],"cancel-native-identities")
    with connect() as conn:
        outbox_id=conn.execute("select id from autonomy_outbox where kind='cancel_run' and entity_id=%s",
            (root["run_id"],)).fetchone()["id"]
    svc.dispatch_outbox_once(outbox_id)
    assert native.kwargs["native_run_id"]==root_native
    assert native.kwargs["native_run_ids"]==[root_native]
    assert native.kwargs["activity_ids"]==activities


def test_concurrent_same_key_admission_has_one_logical_run(service):
    svc,connect,_=service
    barrier=threading.Barrier(8)
    def submit(_):
        barrier.wait()
        return admit(svc)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(submit,range(8)))
    assert len({r["run_id"] for r in results})==1
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_tasks").fetchone()["n"]==1


def test_project_version_compare_and_swap_has_one_winner(service):
    svc,_,_=service
    barrier=threading.Barrier(2)
    def write(i):
        barrier.wait()
        try:
            return svc.checkpoint_project("owner","garden",1,{"candidate":i},[],"next","active",[],f"ck-{i}")
        except GatewayError as exc:
            return exc.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(write,[1,2]))
    assert sum(isinstance(x,dict) and x["version"]==2 for x in results)==1
    assert results.count("conflict")==1


def test_broker_checkpoint_is_invisible_until_verified_turn_commit(service):
    from types import SimpleNamespace
    svc,connect,_=service
    run=admit(svc,"checkpoint-atomic")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(run["run_id"],))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"checkpoint-sandbox","provider_session_id":"checkpoint-session",
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    context={"project_id":"garden","run_id":run["run_id"],"turn":0,"attempt_id":attempt_id}
    staged=svc.checkpoint_project("owner","garden",1,{"goal":"atomic"},[],"continue","active",[],
        "checkpoint-atomic-key",_broker_context=context)
    assert staged["pending"] is True and staged["status"]=="staged"
    with connect() as conn:
        assert conn.execute("select count(*) AS n from autonomy_project_versions where project_id='garden'").fetchone()["n"]==1
        assert conn.execute("select status from autonomy_checkpoint_candidates where candidate_id=%s",(staged["candidate_id"],)).fetchone()["status"]=="staged"
    receipt_body=b"verified-checkpoint-receipt"
    receipt_ref=hashlib.sha256(receipt_body).hexdigest()
    with connect() as conn:
        conn.execute("insert into autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) values(%s,%s,%s,%s)",(attempt_id,run["run_id"],receipt_ref,receipt_body))
        conn.execute("update autonomy_attempts set cleanup_state='reaped',cleanup_verified=true,cleanup_proof=%s,receipt_hash=%s where attempt_id=%s",(json.dumps({"receipt_hash":receipt_ref}),receipt_ref,attempt_id))
    task_obj=CanonicalTaskInput.model_validate(task("root"))
    output=_MODULE.TaskOutput(task_id=task_obj.task_id,status=_MODULE.TaskStatus.DONE,
        summary="committed",evidence=[_MODULE.Evidence(description="proof",reference="fixture://proof",verified=True)])
    value=SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",task_id=task_obj.task_id,depth=0,turn=0)
    outcome=svc.commit_turn(value,task_obj,output,receipt_ref)
    assert outcome==[] and outcome.outcome["status"]=="published"
    with connect() as conn:
        assert conn.execute("select count(*) AS n from autonomy_project_versions where project_id='garden'").fetchone()["n"]==2
        assert conn.execute("select status,receipt_ref from autonomy_checkpoint_candidates where candidate_id=%s",(staged["candidate_id"],)).fetchone()=={"status":"published","receipt_ref":receipt_ref}
        assert conn.execute("select count(*) AS n from autonomy_turns where run_id=%s and turn=0",(run["run_id"],)).fetchone()["n"]==1


def test_checkpoint_cas_loser_retains_candidate_original_output_and_receipt(service):
    from types import SimpleNamespace
    svc,connect,_=service
    prepared=[]
    for index,key in enumerate(("checkpoint-cas-a","checkpoint-cas-b")):
        task_id="root-cas-"+str(index)
        run=admit(svc,key,task_id=task_id)
        with connect() as conn:
            conn.execute("update autonomy_runs set state='running' where run_id=%s",(run["run_id"],))
        attempt_id=str(uuid.uuid4())
        svc.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
            "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
            "sandbox_id":"cas-sandbox","provider_session_id":"cas-session-"+key,
            "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
            "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
        context={"project_id":"garden","run_id":run["run_id"],"turn":0,"attempt_id":attempt_id}
        staged=svc.checkpoint_project("owner","garden",1,{"winner":key},[],"continue","active",[],
            key+"-request",_broker_context=context)
        body=("raw-receipt-"+key).encode()
        receipt_ref=hashlib.sha256(body).hexdigest()
        with connect() as conn:
            conn.execute("insert into autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) values(%s,%s,%s,%s)",(attempt_id,run["run_id"],receipt_ref,body))
            conn.execute("update autonomy_attempts set cleanup_state='reaped',cleanup_verified=true,cleanup_proof=%s,receipt_hash=%s where attempt_id=%s",(json.dumps({"receipt_hash":receipt_ref}),receipt_ref,attempt_id))
        prepared.append((run,attempt_id,staged,receipt_ref,body,CanonicalTaskInput.model_validate(task(task_id))))
    value_for=lambda run,task_obj: SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",task_id=task_obj.task_id,depth=0,turn=0)
    barrier=threading.Barrier(2)
    def commit_one(index):
        run,_,_,receipt_ref,_,task_obj=prepared[index]
        output=_MODULE.TaskOutput(task_id=task_obj.task_id,status=_MODULE.TaskStatus.DONE,
            summary="original-"+str(index),evidence=[_MODULE.Evidence(description="proof",reference="fixture://proof",verified=True)])
        barrier.wait()
        return index,svc.commit_turn(value_for(run,task_obj),task_obj,output,receipt_ref)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=dict(pool.map(commit_one,[0,1]))
    assert {result.outcome["status"] for result in results.values()}=={"published","conflict"}
    loser_index=next(index for index,result in results.items() if result.outcome["status"]=="conflict")
    run,_,_,_,body,task_obj=prepared[loser_index]
    assert list(results[loser_index])==[]
    with connect() as conn:
        original=conn.execute("select task_output,receipt_body from autonomy_turn_originals where run_id=%s and turn=0",(run["run_id"],)).fetchone()
        turn=conn.execute("select task_output from autonomy_turns where run_id=%s and turn=0",(run["run_id"],)).fetchone()
        assert original["receipt_body"]==body
        assert original["task_output"]["summary"]=="original-"+str(loser_index)
        assert turn["task_output"]["status"]=="partial"
    with connect() as conn:
        statuses={row["status"] for row in conn.execute("select status from autonomy_checkpoint_candidates where project_id='garden'").fetchall()}
        assert statuses >= {"published","conflict"}
        assert conn.execute("select count(*) AS n from autonomy_project_versions where project_id='garden'").fetchone()["n"]==2


def test_committed_cas_loser_replay_preserves_empty_child_result_with_staged_broker_intent(service,monkeypatch):
    from types import SimpleNamespace
    svc,connect,_=service
    live=PostgresAutonomyService(connect,canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,fixture_receipts_allowed=False)
    run=admit(svc,"committed-cas-replay")
    activity_id="native-cas-loser-activity"
    coordinator_id="native-cas-loser-coordinator"
    attempt_id=str(uuid.uuid5(uuid.NAMESPACE_URL,f"autonomy-attempt:{activity_id}"))
    session_id="cas-replay-session"
    with connect() as conn:
        deadline=conn.execute("select deadline_at from autonomy_root_budgets where root_run_id=%s",
                              (run["run_id"],)).fetchone()["deadline_at"]
        conn.execute("update autonomy_runs set state='running',native_run_id=%s where run_id=%s",
                     (coordinator_id,run["run_id"]))
        parent_task=CanonicalTaskInput.model_validate_json(json.dumps(
            conn.execute("select canonical_input from autonomy_tasks where task_id=%s",
                         (run["task_id"],)).fetchone()["canonical_input"]))
    now=datetime.now(timezone.utc)
    live.start_attempt({"attempt_id":attempt_id,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "native_activity_id":activity_id,"observed_profile":"trace","profile_mode":"conversation",
        "hydration_mode":"conversation","sandbox_id":"cas-replay-sandbox",
        "provider_session_id":session_id,"requested_route":{"model":"gpt-5.6-luna","reasoning_effort":"medium"},
        "started_at":now,"cleanup_state":"prepared","provider_kind":"live"})
    live.admit_provider_turn(run["run_id"],0,attempt_id)
    live.authorize_provider_launch(attempt_id)
    live.record_provider_pid(attempt_id,12346,supervised=True)
    live.record_effective_route(attempt_id,session_id=session_id,model="gpt-5.6-luna",
        reasoning_effort="medium",proof={"runtime_routes":[{"model":"gpt-5.6-luna","reasoning_effort":"medium"}]})
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY","synthetic-cas-replay-key")
    svc.verify_turn_capability=svc._verify_turn_capability
    token=svc.open_turn_capability("owner",run["run_id"],0,session_id,attempt_id=attempt_id)
    context={"project_id":"garden","run_id":run["run_id"],"turn":0,"attempt_id":attempt_id}
    staged=svc.checkpoint_project("owner","garden",1,{"goal":"candidate loses CAS"},[],
        "continue","active",[],"cas-replay-candidate",_broker_context=context)
    child_task=CanonicalTaskInput.model_validate(task("cas-replay-broker-child",parent_task.task_id))
    staged_child=svc.spawn_subtask("owner",run["run_id"],"trace",child_task,[],
        "cas-replay-broker-intent",token,caller_session_id=session_id)
    assert staged["pending"] is True and staged_child["state"]=="accepted"
    # A separate management write advances the project after the worker staged
    # its expected-version candidate, forcing commit_turn's CAS conflict path.
    svc.checkpoint_project("owner","garden",1,{"goal":"winning checkpoint"},[],
        "continue","active",[],"cas-replay-winning-write")
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"b"*64,
        "status":"completed","session_id":session_id,"result":"fixture result",
        "structured_result":None,"task_outcome":"done",
        "result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
        "result_is_partial":False,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,
            "provider_started":True,"provider_process_supervised":True,"provider_process_id":12346,
            "provider_exit_code":0,"termination_confirmed":True},
        "requested_session_id":session_id,"observed_session_id":session_id}
    raw=json.dumps(receipt,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
    receipt_hash=hashlib.sha256(raw).hexdigest()
    live.finish_provider_attempt(attempt_id,disposition="complete",receipt_hash=receipt_hash,
        receipt_body_b64=base64.b64encode(raw).decode(),finished_at=now,
        cleanup_state="reaped",domain_status="completed")
    output=_MODULE.TaskOutput(task_id=parent_task.task_id,status=_MODULE.TaskStatus.DONE,
        summary="The losing candidate retains its evidence.",
        evidence=[{"description":"fixture evidence","reference":"fixture://cas-replay","verified":True}])
    turn_value=SimpleNamespace(run_id=run["run_id"],root_run_id=run["run_id"],project_id="garden",
        task_id=parent_task.task_id,depth=0,turn=0)
    original_response=live.commit_turn(turn_value,parent_task,output,receipt_hash)
    assert original_response==[] and original_response.outcome["status"]=="conflict"
    with connect() as conn:
        stored=conn.execute("select children,task_output from autonomy_turns where run_id=%s and turn=0",
                             (run["run_id"],)).fetchone()
        assert len(stored["children"])==1 and stored["children"][0]["run_id"]==staged_child["run_id"]
        before={table:conn.execute(f"select count(*) from {table}").fetchone()["count"] for table in
            ("autonomy_runs","autonomy_commands","autonomy_attempts","autonomy_turn_admissions",
             "autonomy_turns","autonomy_turn_children","autonomy_usage")}
        assert stored["task_output"]["status"]=="partial"
    request={"project_id":"garden","task_id":run["task_id"],"run_id":run["run_id"],
        "root_run_id":run["run_id"],"deadline_at":deadline.isoformat(),"depth":0,"turn":0,
        "result_refs":[],"attempt_id":attempt_id,"activity_id":activity_id,
        "coordinator_run_id":coordinator_id}
    payload=live.load_turn_context(request)["committed_turn_replay"]
    assert payload["children"]==[]
    from autonomy_hatchet import TurnInput,TaskStatus
    from autonomy_worker_runtime import TurnContextLoader
    class ServiceGateway:
        def load_turn_context(self,*,value): return live.load_turn_context(value)
    turn=TurnInput(project_id="garden",task_id=run["task_id"],run_id=run["run_id"],
        root_run_id=run["run_id"],deadline_at=deadline.isoformat(),depth=0,turn=0,result_refs=[])
    typed=TurnContextLoader(ServiceGateway(),"https://gateway.fixture.invalid/mcp")(
        turn,SimpleNamespace(task_run_id=activity_id,parent_workflow_run_id=coordinator_id))
    assert typed.result.status==TaskStatus.PARTIAL and typed.result.children==[]
    with connect() as conn:
        after={table:conn.execute(f"select count(*) from {table}").fetchone()["count"] for table in before}
    assert after==before
    with connect() as conn:
        conn.execute("update autonomy_checkpoint_candidates set status='published' where candidate_id=%s",
                     (staged["candidate_id"],))
    with pytest.raises(GatewayError,match="checkpoint conflict replay lacks exact candidate evidence"):
        live.load_turn_context(request)


def test_staged_checkpoint_is_fenced_by_cancel_and_unknown_attempt_scope(service):
    svc,connect,_=service
    run=admit(svc,"checkpoint-fence")
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s",(run["run_id"],))
    aid=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
        "sandbox_id":"fence-sandbox","provider_session_id":"fence-session",
        "requested_route":"gpt-5.6-luna/medium","started_at":datetime.now(timezone.utc),
        "cleanup_state":"active","provider_started":True,"effective_route_verified":True})
    context={"project_id":"garden","run_id":run["run_id"],"turn":0,"attempt_id":aid}
    svc.checkpoint_project("owner","garden",1,{"goal":"fence"},[],"continue","active",[],"fence-request",_broker_context=context)
    svc.cancel_run("owner",run["run_id"],"checkpoint-fence-cancel")
    with pytest.raises(GatewayError) as cancelled:
        svc.checkpoint_project("owner","garden",1,{"goal":"late"},[],"continue","active",[],"late-request",_broker_context=context)
    assert cancelled.value.code=="forbidden"
    unknown={"project_id":"garden","run_id":run["run_id"],"turn":0,"attempt_id":str(uuid.uuid4())}
    with pytest.raises(GatewayError) as denied:
        svc.checkpoint_project("owner","garden",1,{"goal":"unknown"},[],"continue","active",[],"unknown-request",_broker_context=unknown)
    assert denied.value.code=="forbidden"


def test_scoping_and_signed_cursor_filter_binding(service):
    svc,_,_=service
    first=admit(svc)
    svc.authorize("owner","garden","read")
    page=svc.list_runs("owner",project_id="garden",limit=1)
    assert page["items"][0]["run_id"]==first["run_id"]
    with pytest.raises(GatewayError) as denied:
        svc.list_runs("intruder",project_id="garden")
    assert denied.value.code=="forbidden"
    with pytest.raises(GatewayError,match="cursor"):
        svc.list_runs("owner",project_id="garden",state="failed",cursor="tampered")


def test_paginated_runs_do_not_skip_rows_or_admit_later_insertions_and_bind_caller(service, monkeypatch):
    monkeypatch.setenv('AUTONOMY_CURSOR_KEY', 'synthetic-pagination-test-key-not-a-credential')
    svc, connect, _ = service
    original = [admit(svc, key=f'page-{i}', task_id=f'page-task-{i}')['run_id'] for i in range(5)]
    tied = datetime.now(timezone.utc)
    with connect() as conn:
        conn.execute('UPDATE autonomy_runs SET accepted_at=%s WHERE project_id=%s', (tied, 'garden'))
    svc.grant_project('another-reader', 'garden', ['read'], ['trace'])
    first = svc.list_runs('owner', project_id='garden', limit=2)
    cursor = first['next_cursor']
    assert cursor
    with pytest.raises(GatewayError, match='cursor'):
        svc.list_runs('another-reader', project_id='garden', limit=2, cursor=cursor)
    with pytest.raises(GatewayError, match='cursor'):
        svc.list_runs('owner', project_id='garden', limit=2, state='failed', cursor=cursor)
    later = admit(svc, key='later-admission', task_id='later-task')['run_id']
    seen = [row['run_id'] for row in first['items']]
    while cursor:
        page = svc.list_runs('owner', project_id='garden', limit=1, cursor=cursor)
        assert page['admission_snapshot_at'] == first['admission_snapshot_at']
        seen.extend(row['run_id'] for row in page['items'])
        cursor = page['next_cursor']
    assert len(seen) == len(set(seen)) == 5
    assert seen == sorted(original) and later not in seen


def test_public_status_and_queue_use_latest_worker_not_healthy_history(service):
    svc, connect, _ = service
    root = admit(svc)
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET native_run_id='worker-health-fixture',state='queued' WHERE run_id=%s", (root['run_id'],))
    class Observer:
        def observe(self, *args, **kwargs):
            return {'engine_state': 'QUEUED', 'last_observed_worker_id': 'current', 'workers': [
                {'worker_id': 'old', 'health': 'healthy', 'last_heartbeat_at': '2026-12-04T07:00:00Z'},
                {'worker_id': 'current', 'health': 'stale', 'last_heartbeat_at': '2026-12-04T06:59:15Z',
                 'heartbeat_age_seconds': 45, 'heartbeat_threshold_seconds': 30}]}
    svc.status_observer = Observer()
    status = svc.get_run_status('owner', root['run_id'])
    assert status['health'] == 'stale' and status['last_observed_worker_id'] == 'current'
    assert status['heartbeat_age_seconds'] == 45 and status['heartbeat_threshold_seconds'] == 30
    assert status['waiting_reason'] == 'nativeworkerunknown'
    listed = svc.list_runs('owner', project_id='garden')['items'][0]
    assert listed['health'] == 'stale' and listed['waiting_reason'] == 'nativeworkerunknown'


@pytest.mark.parametrize('activity_available', [True, False])
def test_active_provider_worker_health_is_independent_of_healthy_coordinator(service, activity_available):
    svc, connect, _ = service
    run = admit(svc)
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET native_run_id='coordinator-healthy',state='running' WHERE run_id=%s", (run['run_id'],))
        conn.execute("""INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,
            native_activity_id,provider_started,cleanup_state) VALUES(%s,%s,0,1,'provider-stale',true,'active')""",
            (str(uuid.uuid4()), run['run_id']))
    class Observer:
        def observe(self, nid, **kw):
            if nid == 'provider-stale' and not activity_available:
                raise RuntimeError('activity temporarily unavailable')
            active = nid == 'provider-stale'
            return {'engine_state': 'RUNNING', 'last_observed_worker_id': nid, 'workers': [{
                'worker_id': nid, 'health': 'stale' if active else 'healthy',
                'last_heartbeat_at': '2026-12-04T19:00:00Z',
                'heartbeat_age_seconds': 45 if active else 1, 'heartbeat_threshold_seconds': 30}]}
    svc.status_observer = Observer()
    for status in (svc.get_run_status('owner', run['run_id']), svc.list_runs('owner', project_id='garden')['items'][0]):
        assert status['health'] == ('stale' if activity_available else 'unknown')
        assert status['last_observed_worker_id'] == ('provider-stale' if activity_available else None)
        assert status['engine']['native_run_id'] == 'coordinator-healthy'


def test_dispatch_sequence_tracks_actual_first_starts_and_serializes_concurrent_roots(service):
    svc, connect, _ = service
    roots = [admit(svc, key=f'dispatch-{i}', task_id=f'dispatch-task-{i}') for i in range(4)]
    attempts = []
    for run in roots:
        aid = str(uuid.uuid4()); attempts.append(aid)
        svc.start_attempt({'attempt_id': aid, 'run_id': run['run_id'], 'turn': 0, 'attempt_no': 1,
            'cleanup_state': 'prepared', 'provider_started': False})
        svc.admit_provider_turn(run['run_id'], 0, aid)
        svc.authorize_provider_launch(aid)
    # Dispatch in the opposite order to admission; event IDs are not involved.
    svc.record_provider_pid(attempts[1], 5101, supervised=True)
    svc.record_provider_pid(attempts[0], 5100, supervised=True)
    barrier = threading.Barrier(2)
    def started(index):
        barrier.wait(timeout=10)
        svc.record_provider_pid(attempts[index], 5100+index, supervised=True)
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(started, [2, 3]))
    svc.record_provider_pid(attempts[1], 5101, supervised=True)
    with connect() as conn:
        rows = conn.execute('SELECT run_id,dispatch_seq FROM autonomy_runs ORDER BY dispatch_seq').fetchall()
    sequences = {str(r['run_id']): r['dispatch_seq'] for r in rows}
    assert sequences[roots[1]['run_id']] == 1 and sequences[roots[0]['run_id']] == 2
    assert sorted(sequences.values()) == [1, 2, 3, 4]


def test_fenced_unknown_claim_does_not_assert_current_host_occupancy(service):
    svc, connect, _ = service
    old = admit(svc, key='fenced-claim', task_id='fenced-claim-task')
    fresh = admit(svc, key='fresh-after-fence', task_id='fresh-after-fence-task')
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='uncertain',admission_closed=true WHERE run_id=%s", (old['run_id'],))
        conn.execute("INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,provider_started,cleanup_state) VALUES(%s,%s,0,1,true,'active')",
            (str(uuid.uuid4()), old['run_id']))
    snapshot = svc._queue_snapshot('garden')
    assert fresh['run_id'] in {str(r['run_id']) for r in snapshot['eligible']}
    with connect() as conn:
        old_row = conn.execute('SELECT state,admission_closed FROM autonomy_runs WHERE run_id=%s', (old['run_id'],)).fetchone()
    assert old_row == {'state': 'uncertain', 'admission_closed': True}


def test_result_foreign_scope_is_indistinguishable_from_missing_run(service):
    svc, _, _ = service
    run = admit(svc)
    for digest in (None, 'a'*64):
        errors = []
        for rid in (run['run_id'], str(uuid.uuid4())):
            with pytest.raises(GatewayError) as denied:
                svc.get_result('intruder', rid, digest)
            errors.append((denied.value.code, str(denied.value)))
        assert errors[0] == errors[1] == ('not_found', 'run not found')


def test_uncertain_cancel_reconciles_verified_cleanup_without_another_native_cancel(service):
    svc, connect, _ = service
    class Native:
        ready = False
        cancels = 0
        reads = 0
        def start_root(self, **kw): return {'native_run_id': 'cancel-native'}
        def cancel_subtree(self, **kw):
            self.cancels += 1
            return {'applied': True, 'cleanup_proven': False}
        def inspect_subtree_cancellation(self, **kw):
            self.reads += 1
            assert kw['native_run_id'] == 'cancel-native'
            return {'applied': self.ready, 'cleanup_proven': self.ready and svc.verify_subtree_cleanup(kw['run_id'])}
    native = Native(); svc.native_adapter = native
    run = admit(svc)
    assert svc.dispatch_outbox_once()
    ack = svc.cancel_run('owner', run['run_id'], 'cancel-readback-key')
    assert ack['applied_at'] is None
    assert svc.dispatch_outbox_once()
    assert not svc.dispatch_outbox_once()
    native.ready = True
    assert svc.dispatch_outbox_once()
    retry = svc.cancel_run('owner', run['run_id'], 'cancel-readback-key')
    assert retry['requested_at'] == ack['requested_at'] and retry['applied_at']
    assert native.cancels == 1 and native.reads == 2
    assert svc.get_run_status('owner', run['run_id'])['state'] == 'cancelled'


@pytest.mark.parametrize('case', ['early-session', 'no-session', 'wrong-pid', 'no-cleanup'])
def test_cancel_reconciles_interrupted_container_without_model_route(service, case):
    svc, connect, _ = service

    class Native:
        cancels = 0

        def start_root(self, **kwargs):
            return {'native_run_id': 'cancelled-container-native'}

        def cancel_subtree(self, **kwargs):
            self.cancels += 1
            return {'applied': True, 'cleanup_proven': False}

        def inspect_subtree_cancellation(self, **kwargs):
            return {'applied': True, 'cleanup_proven': svc.verify_subtree_cleanup(kwargs['run_id'])}

    native = Native()
    svc.native_adapter = native
    run_id = admit(svc)['run_id']
    assert svc.dispatch_outbox_once()
    attempt_id, sandbox_id = str(uuid.uuid4()), str(uuid.uuid4())
    svc.start_attempt({'attempt_id': attempt_id, 'run_id': run_id, 'turn': 0, 'attempt_no': 1,
        'sandbox_id': sandbox_id, 'started_at': datetime.now(timezone.utc),
        'cleanup_state': 'prepared', 'provider_started': False})
    svc.admit_provider_turn(run_id, 0, attempt_id)
    svc.authorize_provider_launch(attempt_id)
    svc.record_provider_pid(attempt_id, 4812, supervised=True)
    session = None if case in {'no-session', 'no-cleanup'} else 'thread-observed-by-executor'
    receipt = {'contract_version': '1.0', 'execution_id': str(uuid.uuid4()), 'input_sha256': 'a' * 64,
        'status': 'interrupted', 'session_id': session, 'observed_session_id': session,
        'requested_session_id': None, 'result': None, 'structured_result': None, 'task_outcome': None,
        'result_is_partial': False, 'error': None,
        'result_validation': {'status': 'not_requested', 'schema_sha256': None, 'errors': []},
        'execution_metadata': {'receipt_state': 'terminal', 'receipt_persisted': True,
            'backend': 'codex-container', 'provider_started': True, 'provider_process_supervised': True,
            'provider_process_id': 4813 if case == 'wrong-pid' else 4812, 'provider_exit_code': None,
            'cleanup_confirmed': case != 'no-cleanup', 'termination_confirmed': True,
            'termination_method': 'podman_resource_absence', 'effective_route_verified': False,
            'autonomy_role': {'attempt_id': attempt_id, 'sandbox_id': sandbox_id, 'provider_session_id': session}}}
    raw = json.dumps(receipt).encode()
    digest = hashlib.sha256(raw).hexdigest()
    evidence = {'disposition': 'unknown', 'receipt_hash': digest, 'receipt_body_b64': base64.b64encode(raw).decode(),
                'finished_at': datetime.now(timezone.utc), 'cleanup_state': 'unverified',
                'failure_code': 'route_unverified'}
    if case == 'early-session':
        with pytest.raises(GatewayError, match='session does not match'):
            svc.finish_provider_attempt(attempt_id, **evidence)

    key = 'cancel-container-without-route'
    assert svc.cancel_run('owner', run_id, key)['applied_at'] is None
    assert svc.dispatch_outbox_once()
    assert not svc.dispatch_outbox_once()
    with pytest.raises(GatewayError):
        svc.authorize_provider_launch(attempt_id)

    if case in {'wrong-pid', 'no-cleanup'}:
        if case == 'wrong-pid':
            with pytest.raises(GatewayError, match='session does not match'):
                svc.finish_provider_attempt(attempt_id, **evidence)
        else:
            svc.finish_provider_attempt(attempt_id, **evidence)
        assert not svc.dispatch_outbox_once()
        assert svc.get_run_status('owner', run_id)['state'] == 'cancelling'
        assert native.cancels == 1
        return

    svc.finish_provider_attempt(attempt_id, **evidence)
    svc.finish_provider_attempt(attempt_id, **evidence)
    altered = raw + b' '
    with pytest.raises(GatewayError, match='immutable'):
        svc.finish_provider_attempt(attempt_id, **{**evidence, 'receipt_hash': hashlib.sha256(altered).hexdigest(),
            'receipt_body_b64': base64.b64encode(altered).decode()})
    with pytest.raises(GatewayError, match='immutable'):
        svc.finish_provider_attempt(attempt_id, **{**evidence, 'receipt_body_b64': None})
    assert svc.dispatch_outbox_once()
    assert svc.cancel_run('owner', run_id, key)['applied_at']
    assert native.cancels == 1
    assert svc.get_run_status('owner', run_id)['state'] == 'cancelled'
    stored = svc.get_result('owner', run_id, digest)
    assert base64.b64decode(stored['body_b64']) == raw
    with connect() as conn:
        binding = conn.execute('''SELECT provider_session_id,effective_route_verified,cleanup_verified,ad.state
            FROM autonomy_attempts JOIN autonomy_turn_admissions ad USING(attempt_id)
            WHERE attempt_id=%s''', (attempt_id,)).fetchone()
    assert binding == {'provider_session_id': None, 'effective_route_verified': False,
                       'cleanup_verified': True, 'state': 'unknown'}
    candidate = admit(svc, key='after-cancelled-container', task_id='next-container')
    queue = svc.get_run_status('owner', candidate['run_id'])['queue']
    assert not queue['cancelling']
    assert [str(row['run_id']) for row in queue['eligible']] == [candidate['run_id']]


def test_queue_reads_real_deadline_dependency_and_active_execution_claim_facts(service):
    svc, connect, _ = service
    expired, producer, consumer, holder, candidate = [admit(svc, key=f'facts-{i}', task_id=f'facts-task-{i}')
        for i in range(5)]
    with connect() as conn:
        conn.execute("UPDATE autonomy_root_budgets SET deadline_at=now()-interval '1 second' WHERE root_run_id=%s", (expired['run_id'],))
        conn.execute('INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) VALUES(%s,%s,%s,0)',
                     (consumer['run_id'], producer['run_id'], 'a'*64))
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (holder['run_id'],))
        conn.execute("INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,provider_started,cleanup_state) VALUES(%s,%s,0,1,true,'active')",
                     (str(uuid.uuid4()), holder['run_id']))
    def reasons():
        return {str(row['run_id']): row['waiting_reason'] for row in svc._queue_snapshot('garden')['waiting']}
    initial = reasons()
    assert initial[expired['run_id']] == 'deadline'
    assert initial[consumer['run_id']] == 'pending_prereq'
    assert initial[candidate['run_id']] == 'hostslot'
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='failed' WHERE run_id=%s", (producer['run_id'],))
        conn.execute("UPDATE autonomy_attempts SET cleanup_state='reaped' WHERE run_id=%s", (holder['run_id'],))
    final = reasons()
    assert final[consumer['run_id']] == 'failed_prereq'
    assert candidate['run_id'] not in final
    assert svc.get_run_status('owner', consumer['run_id'])['waiting_reason'] == 'failed_prereq'


@pytest.mark.parametrize('limit', [0, -1, 101, True, 1.0, '10'])
def test_list_runs_rejects_bad_limits_at_service_boundary(service, limit):
    svc, _, _ = service
    admit(svc)
    with pytest.raises(GatewayError) as rejected:
        svc.list_runs('owner', project_id='garden', limit=limit)
    assert rejected.value.code == 'invalid_input'


def test_admission_cutoff_uses_database_clock_when_gateway_clock_lags(service, monkeypatch):
    from profile_os import autonomy_store
    svc, _, _ = service
    run = admit(svc)
    class LaggingClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2000, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(autonomy_store, 'datetime', LaggingClock)
    page = svc.list_runs('owner', project_id='garden')
    assert [row['run_id'] for row in page['items']] == [run['run_id']]
    assert datetime.fromisoformat(page['admission_snapshot_at']).year > 2000


def test_result_artifact_and_terminal_receipt_are_immutable(service):
    svc,connect,_=service
    run=admit(svc)
    body=b"A complete scene."
    digest=hashlib.sha256(body).hexdigest()
    receipt={"attempt":"trusted"}
    output={"task_id":"root","status":"done","summary":"finished","evidence":[{"description":"scene","reference":digest,"verified":True}]}
    receipt_hash=svc.commit_result(run["run_id"],output,receipt,
                                   [{"body":body,"digest":digest,"media_type":"text/plain"}])
    assert svc.get_result("owner",run["run_id"],digest)["body_b64"]
    assert svc.commit_result(run["run_id"],output,receipt)==receipt_hash
    with pytest.raises(GatewayError):
        svc.commit_result(run["run_id"],output,{"attempt":"other"})
    with connect() as conn:
        assert conn.execute("select state from autonomy_runs").fetchone()["state"]=="succeeded"


def test_terminal_result_uses_sha256_of_exact_receipt_bytes(service):
    svc,connect,_=service
    contracts_path="/home/agent/work/task-system-autonomy-executor/vendor/task-system-executor"
    if contracts_path not in sys.path: sys.path.insert(0,contracts_path)
    run=admit(svc)
    receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
        "status":"completed","session_id":"provider-session","result":"finished",
        "structured_result":None,"task_outcome":"done","result_validation":{"status":"not_requested",
            "schema_sha256":None,"errors":[]},"result_is_partial":False,"error":None,
        "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True},
        "requested_session_id":"provider-session","observed_session_id":"provider-session"}
    raw=json.dumps(receipt,indent=2,ensure_ascii=False).encode()
    digest=hashlib.sha256(raw).hexdigest()
    output={"task_id":"root","status":"done","summary":"finished",
        "evidence":[{"description":"scene","reference":"c"*64,"verified":True}]}
    stored=svc.commit_result(run["run_id"],output,receipt,receipt_body_b64=base64.b64encode(raw).decode())
    assert stored==digest
    with connect() as conn:
        row=conn.execute("select receipt_hash,receipt from autonomy_results where run_id=%s",(run["run_id"],)).fetchone()
    assert row["receipt_hash"]==digest and row["receipt"]==receipt
    assert svc.get_result("owner",run["run_id"],None)["receipt_hash"]==digest


def test_terminal_output_rejects_noncanonical_status_and_missing_required_fields(service):
    svc,_,_=service
    run=admit(svc)
    with pytest.raises(GatewayError,match="canonical TaskOutput"):
        svc.commit_result(run["run_id"],{"task_id":"root","status":"complete","summary":"finished"},{"attempt":"fixture"})
    with pytest.raises(GatewayError,match="canonical TaskOutput"):
        svc.commit_result(run["run_id"],{"task_id":"root","status":"done"},{"attempt":"fixture"})


def test_usage_is_receipt_bound_immutable_and_aggregated(service):
    svc,connect,_=service
    run=admit(svc)
    aid=str(uuid.uuid4())
    now=datetime.now(timezone.utc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running',started_at=%s where run_id=%s",(now,run["run_id"]))
    svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":1,"attempt_no":1,
        "observed_profile":"trace","hydration_mode":"conversation","sandbox_id":"sbx","provider_session_id":"sess",
        "started_at":now,"finished_at":now,"cleanup_state":"clean","provider_started":True,"provider_kind":"live",
        "effective_route_verified":True,"receipt_hash":"a"*64})
    invocation={"invocation_id":"call-1","provider":"codex","model":"m","observed_at":now.isoformat(),
        "tokens_in":{"value":10,"unavailable":False,"source":"receipt"},
        "tokens_out":{"value":4,"unavailable":False,"source":"receipt"},
        "cost_usd":{"value":"0.02","unavailable":False,"source":"receipt"},
        "quota":[{"quota_bucket":"week","unit":"requests","consumed":{"value":"2","unavailable":False,"source":"receipt"}}],
        "evidence_hash":"b"*64,"source":"worker receipt","price_version":None}
    invocation={**add_usage_evidence({**invocation,"provider":"openai"},"sess"),"model":"m"}
    receipt,raw,receipt_hash=bound_usage_receipt([invocation],"sess")
    with connect() as conn:
        conn.execute("update autonomy_attempts set provider_started=true,effective_route_verified=true,effective_route='m/medium',provider_kind='codex',cleanup_state='clean',receipt_hash=%s where attempt_id=%s",(receipt_hash,aid))
    attempt={"attempt_id":aid,"run_id":run["run_id"],"task_id":"root","project_id":"garden","receipt_hash":receipt_hash}
    receipt_args={"receipt_hash":receipt_hash,"receipt_body_b64":base64.b64encode(raw).decode()}
    invocation_row={key:value for key,value in invocation.items() if key!="evidence"}
    svc.append_attempt_usage(attempt,[invocation_row],**receipt_args); svc.append_attempt_usage(attempt,[invocation_row],**receipt_args)
    result=svc.get_metrics("owner",project_id="garden")
    assert len(result["runs"])==1 and result["runs"][0]["attempts"][0]["usage"][0]["invocation_id"]=="call-1"
    grouped=svc.get_metrics("owner",project_id="garden",group_by=["provider"])
    assert grouped["groups"][0]["metrics"]["tokens_in"]["total"]==10
    forged={**attempt,"task_id":"different-task"}
    with pytest.raises(GatewayError,match="binding"):
        svc.append_attempt_usage(forged,[invocation_row],**receipt_args)
    with pytest.raises(GatewayError,match="canonical terminal receipt"):
        svc.append_attempt_usage(attempt,[invocation_row],receipt_hash=receipt_hash,
            receipt_body_b64=base64.b64encode(raw+b" ").decode())
    conflicting={**invocation,"tokens_in":{"value":99,"unavailable":False,"source":"receipt"}}
    with pytest.raises(GatewayError,match="receipt"):
        svc.append_attempt_usage(attempt,[{key:value for key,value in conflicting.items() if key!="evidence"}],**receipt_args)


@pytest.mark.parametrize("missing_session",[False,True])
def test_unverified_attempt_accepts_only_exact_unknown_usage_placeholder(service,missing_session):
    svc,connect,_=service
    now=datetime.now(timezone.utc).isoformat()

    def prepare(task_id, *, model="unknown", tokens_reason="incomplete", known_count=False,
                row_source="codex_rollout_increment", ev_source="codex_rollout"):
        run=admit(svc,"unknown-usage-"+task_id,task_id=task_id)
        aid=str(uuid.uuid4()); pid=5000+len(task_id)
        session=None if missing_session else "unknown-session-"+task_id
        svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
            "observed_profile":"trace","profile_mode":"conversation","hydration_mode":"conversation",
            "sandbox_id":"unknown-usage-sandbox","provider_session_id":session,
            "started_at":datetime.now(timezone.utc),
            "cleanup_state":"prepared","provider_started":False})
        svc.admit_provider_turn(run["run_id"],0,aid)
        svc.authorize_provider_launch(aid)
        svc.record_provider_pid(aid,pid,supervised=True)
        evidence={"session_id":session,"source":ev_source,"usage":"incomplete"}
        evidence_hash=hashlib.sha256(json.dumps(evidence,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()).hexdigest()
        unavailable=lambda reason:{"value":None,"unavailable":True,"reason":reason,"source":ev_source}
        call={"invocation_id":"unknown-call-"+task_id,"provider":"openai","model":model,
            "observed_at":now,"tokens_in":({"value":0,"unavailable":False,"source":"receipt"}
                if known_count else unavailable(tokens_reason)),"tokens_out":unavailable("incomplete"),
            "cost_usd":unavailable("not_billable"),"quota":[{"quota_bucket":None,"unit":None,
                "window_start":None,"window_end":None,"consumed":unavailable("shared_window")}],
            "evidence_hash":evidence_hash,"source":row_source,"price_version":None}
        receipt={"contract_version":"1.0","execution_id":str(uuid.uuid4()),"input_sha256":"a"*64,
            "status":"completed","session_id":session,"result":"finished","structured_result":None,
            "task_outcome":"done","result_validation":{"status":"not_requested","schema_sha256":None,"errors":[]},
            "result_is_partial":False,"error":None,
            "execution_metadata":{"receipt_state":"terminal","receipt_persisted":True,"provider_started":True,
                "provider_process_supervised":True,"provider_process_id":pid+1,"provider_exit_code":1,
                "termination_confirmed":True,"autonomy_usage":[call],"usage_evidence":{evidence_hash:evidence}},
            "requested_session_id":session,"observed_session_id":session}
        raw=json.dumps(receipt,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
        digest=hashlib.sha256(raw).hexdigest()
        svc.finish_provider_attempt(aid,disposition="unknown",receipt_hash=digest,
            receipt_body_b64=base64.b64encode(raw).decode(),finished_at=datetime.now(timezone.utc),
            cleanup_state="cleanup_unverified",domain_status="failed")
        attempt={"attempt_id":aid,"run_id":run["run_id"],"task_id":task_id,"project_id":"garden",
            "receipt_hash":digest}
        return attempt,call,digest,base64.b64encode(raw).decode()

    attempt,call,digest,body=prepare("unknown-ok")
    invocation={key:value for key,value in call.items()}
    svc.append_attempt_usage(attempt,[invocation],receipt_hash=digest,receipt_body_b64=body)
    svc.append_attempt_usage(attempt,[invocation],receipt_hash=digest,receipt_body_b64=body)
    failure_result=svc.get_result("owner",attempt["run_id"],None)
    assert failure_result["receipt_hash"]==digest
    receipt_result=svc.get_result("owner",attempt["run_id"],digest)
    assert receipt_result["attempt_id"]==attempt["attempt_id"]
    assert hashlib.sha256(base64.b64decode(receipt_result["body_b64"])).hexdigest()==digest
    with connect() as conn:
        row=conn.execute("select model,tokens_in,tokens_out,cost_usd,quota from autonomy_usage where invocation_id=%s",
                         (call["invocation_id"],)).fetchone()
        assert row["model"]=="unknown" and row["tokens_in"]["value"] is None
        assert row["tokens_out"]["value"] is None and row["cost_usd"]["value"] is None
        assert row["quota"][0]["quota_bucket"] is None
        assert conn.execute("select count(*) n from autonomy_usage where invocation_id=%s",
                            (call["invocation_id"],)).fetchone()["n"]==1

    for task_id,overrides in (("unknown-known-count",{"known_count":True}),
                              ("unknown-requested-model",{"model":"gpt-5.6-luna"})):
        bad_attempt,bad_call,bad_digest,bad_body=prepare(task_id,**overrides)
        with pytest.raises(GatewayError):
            svc.append_attempt_usage(bad_attempt,[bad_call],receipt_hash=bad_digest,receipt_body_b64=bad_body)

    with pytest.raises(GatewayError):
        svc.append_attempt_usage(attempt,[invocation],receipt_hash="f"*64,receipt_body_b64=body)

    # AGY and Codex container explicit unknown-usage placeholders must be
    # admitted idempotently while mismatched/forged sources stay rejected.
    for suffix, row_src, ev_src, should_pass in (
        ("agy-ok", "agy_executor_usage_unavailable", "agy_executor_usage_unavailable", True),
        ("codex-container-ok", "codex_container_usage_unavailable", "codex_container_usage_unavailable", True),
        ("agy-mismatch", "agy_executor_usage_unavailable", "codex_rollout", False),
        ("forged-src", "forged_executor_usage", "forged_executor_usage", False),
    ):
        att, row_call, dig, b64 = prepare(suffix, row_source=row_src, ev_source=ev_src)
        if should_pass:
            svc.append_attempt_usage(att, [row_call], receipt_hash=dig, receipt_body_b64=b64)
            svc.append_attempt_usage(att, [row_call], receipt_hash=dig, receipt_body_b64=b64)
            with connect() as conn:
                assert conn.execute("select count(*) n from autonomy_usage where invocation_id=%s",
                                    (row_call["invocation_id"],)).fetchone()["n"] == 1
        else:
            with pytest.raises(GatewayError):
                svc.append_attempt_usage(att, [row_call], receipt_hash=dig, receipt_body_b64=b64)


def test_persisted_q3_known_replay_then_unknown_failed_attempt(service):
    from profile_os.autonomy_metrics import aggregate_usage
    svc,connect,_=service
    run=admit(svc)
    now=datetime.now(timezone.utc)
    aid1,aid2=str(uuid.uuid4()),str(uuid.uuid4())
    with connect() as conn:
        conn.execute("update autonomy_runs set state='failed',started_at=%s,finished_at=%s where run_id=%s",(now,now,run["run_id"]))
    for aid,attempt_no in ((aid1,1),(aid2,2)):
        svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":1,"attempt_no":attempt_no,
            "observed_profile":"trace","hydration_mode":"conversation","sandbox_id":f"sbx-{attempt_no}",
            "provider_session_id":f"session-{attempt_no}","started_at":now,"cleanup_state":"clean",
            "provider_started":True,"provider_kind":"live","effective_route_verified":True,"receipt_hash":("a" if attempt_no==1 else "c")*64})
        svc.finish_attempt(aid,finished_at=now,cleanup_state="clean",receipt_hash=("a" if attempt_no==1 else "c")*64,
                           domain_status="done" if attempt_no==1 else "failed")
    call_a={"invocation_id":"Q3-A","provider":"codex","model":"m","observed_at":now.isoformat(),
        "tokens_in":{"value":10,"unavailable":False,"source":"receipt"},
        "tokens_out":{"value":4,"unavailable":False,"source":"receipt"},
        "cost_usd":{"value":"0.02000000","unavailable":False,"source":"receipt"},
        "quota":[{"quota_bucket":"X","unit":"requests","window_start":"2026-12-01T00:00:00Z","window_end":"2026-12-08T00:00:00Z","consumed":{"value":"2","unavailable":False,"source":"receipt"}}],
        "evidence_hash":"b"*64,"source":"worker receipt","price_version":"q3-test"}
    call_b={"invocation_id":"Q3-B","provider":"codex","model":"m","observed_at":now.isoformat(),
        "tokens_in":{"value":5,"unavailable":False,"source":"receipt"},
        "tokens_out":{"value":None,"unavailable":True,"reason":"incomplete"},
        "cost_usd":{"value":None,"unavailable":True,"reason":"price_unknown"},
        "quota":[{"quota_bucket":None,"unit":None,"window_start":None,"window_end":None,
                   "consumed":{"value":None,"unavailable":True,"reason":"provider_omitted"}}],
        "evidence_hash":"d"*64,"source":"worker receipt","price_version":None}
    parent={"run_id":run["run_id"],"task_id":"root","project_id":"garden"}
    call_a=add_usage_evidence({**call_a,"provider":"openai"},"session-1")
    call_b=add_usage_evidence({**call_b,"provider":"openai"},"session-2")
    receipt_a,raw_a,hash_a=bound_usage_receipt([call_a],"session-1")
    receipt_b,raw_b,hash_b=bound_usage_receipt([call_b],"session-2")
    with connect() as conn:
        conn.execute("update autonomy_attempts set provider_started=true,effective_route_verified=true,effective_route='m/medium',provider_kind='codex',cleanup_state='clean',receipt_hash=%s where attempt_id=%s",(hash_a,aid1))
        conn.execute("update autonomy_attempts set provider_started=true,effective_route_verified=true,effective_route='m/medium',provider_kind='codex',cleanup_state='clean',receipt_hash=%s where attempt_id=%s",(hash_b,aid2))
    attempt_a={**parent,"attempt_id":aid1,"receipt_hash":hash_a}
    attempt_b={**parent,"attempt_id":aid2,"receipt_hash":hash_b}
    row_a={key:value for key,value in call_a.items() if key!="evidence"}
    row_b={key:value for key,value in call_b.items() if key!="evidence"}
    svc.append_attempt_usage(attempt_a,[row_a],receipt_hash=hash_a,receipt_body_b64=base64.b64encode(raw_a).decode())
    svc.append_attempt_usage(attempt_a,[row_a],receipt_hash=hash_a,receipt_body_b64=base64.b64encode(raw_a).decode()) # exact replay is one row
    svc.append_attempt_usage(attempt_b,[row_b],receipt_hash=hash_b,receipt_body_b64=base64.b64encode(raw_b).decode())
    grouped=svc.get_metrics("owner",project_id="garden",group_by=[])["groups"][0]["metrics"]
    assert grouped["tokens_in"]=={"observed_subtotal":15,"available_count":2,"unavailable_count":0,"complete":True,"total":15}
    assert grouped["tokens_out"]["observed_subtotal"]==4 and grouped["tokens_out"]["total"] is None
    assert grouped["cost_usd"]["observed_subtotal"]=="0.02000000" and grouped["cost_usd"]["total"] is None
    assert len(grouped["quota"])==2
    known=next(q for q in grouped["quota"] if q["quota_bucket"]=="X")
    unknown=next(q for q in grouped["quota"] if q["quota_bucket"] is None)
    assert known["observed_subtotal"]=="2" and unknown["reason"]=="provider_omitted"
    with connect() as conn:
        rows=conn.execute("select invocation_id,attempt_id,task_id,project_id,model,provider,tokens_in,tokens_out,cost_usd,quota from autonomy_usage where project_id='garden' order by invocation_id").fetchall()
    assert len(rows)==2
    raw=[]
    for row in rows:
        raw.append({**row,"tokens_in":row["tokens_in"],"tokens_out":row["tokens_out"],"cost_usd":row["cost_usd"],"quota":row["quota"]})
    dims=["task_id","project_id","model","provider"]
    recomputed=aggregate_usage(raw,dims)
    persisted=svc.get_metrics("owner",project_id="garden",group_by=dims)["groups"]
    assert persisted==recomputed


def test_metrics_use_receipt_monotonic_attempt_time_and_acceptance_wall_latency(service):
    svc,connect,_=service
    failed=admit(svc,"metrics-failed",task_id="metrics-failed")
    blocked=admit(svc,"metrics-blocked",task_id="metrics-blocked")
    accepted=datetime(2026,1,1,tzinfo=timezone.utc)
    finished=accepted.replace(minute=1)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='failed',accepted_at=%s,started_at=%s,finished_at=%s where run_id=%s",
                     (accepted,accepted.replace(second=30),finished,failed["run_id"]))
        conn.execute("update autonomy_runs set state='blocked',accepted_at=%s,started_at=%s,finished_at=%s where run_id=%s",
                     (accepted,accepted.replace(second=45),finished,blocked["run_id"]))
    attempt_id=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":attempt_id,"run_id":failed["run_id"],"turn":1,"attempt_no":1,
        "observed_profile":"trace","hydration_mode":"conversation","sandbox_id":"metrics-sandbox",
        "started_at":accepted.replace(second=30),"cleanup_state":"clean","provider_started":True})
    receipt={"execution_metadata":{"duration_seconds":1.234,"provider_started":True}}
    raw=json.dumps(receipt,separators=(",",":")).encode()
    with connect() as conn:
        conn.execute("insert into autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) values(%s,%s,%s,%s)",
                     (attempt_id,failed["run_id"],hashlib.sha256(raw).hexdigest(),raw))
    result=svc.get_metrics("owner",project_id="garden")
    by_id={row["run_id"]:row for row in result["runs"]}
    assert by_id[failed["run_id"]]["duration_ms"]=={
        "value":60000,"unavailable":False,"source":"postgres timestamps"}
    assert by_id[failed["run_id"]]["attempts"][0]["duration_ms"]=={
        "value":1234,"unavailable":False,"source":"receipt monotonic duration_seconds"}
    assert by_id[blocked["run_id"]]["duration_ms"]["value"]==60000
    assert by_id[blocked["run_id"]]["state"]=="blocked"


def test_metrics_project_stable_unknown_launch_claim_until_receipt_usage_reconciles(service):
    svc, connect, _ = service
    run = admit(svc, "metrics-unknown-launch", task_id="metrics-unknown-launch")
    aid = str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    svc.start_attempt({"attempt_id":aid,"run_id":run["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","hydration_mode":"conversation","sandbox_id":"unknown-claim",
        "requested_route":{"model":"gpt-5.6-luna","reasoning_effort":"medium"},
        "started_at":started,"cleanup_state":"active","provider_started":False})
    svc.admit_provider_turn(run["run_id"],0,aid)
    svc.authorize_provider_launch(aid)
    # This is the trusted post-launch observation, distinct from merely
    # authorizing the provider call.
    svc.record_provider_started(aid)
    first=svc.get_metrics("owner",project_id="garden")
    item=next(a for r in first["runs"] for a in r["attempts"] if a["attempt_id"]==aid)
    claim=item["usage"]
    assert len(claim)==1 and claim[0]["invocation_id"]==f"unknown-launch:{aid}"
    assert claim[0]["provider"]=="unknown" and claim[0]["model"]=="unknown"
    assert claim[0]["tokens_in"]["reason"]=="incomplete"
    assert claim[0]["cost_usd"]["reason"]=="incomplete"
    assert claim[0]["quota"][0]["consumed"]["reason"]=="shared_window"
    grouped=svc.get_metrics("owner",project_id="garden",group_by=[])["groups"][0]["metrics"]
    assert grouped["invocations"]==1 and grouped["tokens_in"]["unavailable_count"]==1
    second=svc.get_metrics("owner",project_id="garden")
    assert next(a for r in second["runs"] for a in r["attempts"] if a["attempt_id"]==aid)["usage"][0]["invocation_id"]==claim[0]["invocation_id"]

    # A real receipt-bound usage row reconciles the derived claim; it must not
    # be emitted alongside the immutable observed invocation.
    body=b'{"execution_metadata":{"receipt_state":"terminal"}}'
    receipt_hash=hashlib.sha256(body).hexdigest()
    observed_at=started.isoformat()
    with connect() as conn:
        conn.execute("insert into autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) values(%s,%s,%s,%s)",
                     (aid,run["run_id"],receipt_hash,body))
    with_receipt_only=svc.get_metrics("owner",project_id="garden")
    assert next(a for r in with_receipt_only["runs"] for a in r["attempts"] if a["attempt_id"]==aid)["usage"][0]["invocation_id"]==f"unknown-launch:{aid}"
    with connect() as conn:
        conn.execute("insert into autonomy_usage(invocation_id,attempt_id,run_id,task_id,project_id,provider,model,observed_at,tokens_in,tokens_out,cost_usd,quota,evidence_hash,source,price_version,receipt_hash) values(%s,%s,%s,%s,'garden','openai','gpt-5.6-luna',%s,%s,%s,%s,%s,%s,'receipt','v1',%s)",
            ("observed-call",aid,run["run_id"],run["task_id"],observed_at,
             json.dumps({"value":3,"unavailable":False,"source":"receipt"}),
             json.dumps({"value":2,"unavailable":False,"source":"receipt"}),
             json.dumps({"value":"0.01","unavailable":False,"source":"receipt"}),
             json.dumps([{"quota_bucket":None,"unit":None,"window_start":None,"window_end":None,
                          "consumed":{"value":None,"unavailable":True,"reason":"shared_window"}}]),
             "e"*64,receipt_hash))
    reconciled=svc.get_metrics("owner",project_id="garden")
    usage=next(a for r in reconciled["runs"] for a in r["attempts"] if a["attempt_id"]==aid)["usage"]
    assert [row["invocation_id"] for row in usage]==["observed-call"]
    assert svc.get_metrics("owner",project_id="garden",group_by=[])["groups"][0]["metrics"]["invocations"]==1
    # Provider/model filters must consult unfiltered durable usage existence;
    # otherwise filtering for unknown would recreate the synthetic claim.
    assert svc.get_metrics("owner",project_id="garden",run_id=run["run_id"],provider="unknown")["runs"][0]["attempts"][0]["usage"]==[]

    # A prepared/authorized attempt without the trusted start observation is
    # not a provider-start claim.
    pre=admit(svc,"metrics-prelaunch",task_id="metrics-prelaunch")
    pre_aid=str(uuid.uuid4())
    svc.start_attempt({"attempt_id":pre_aid,"run_id":pre["run_id"],"turn":0,"attempt_no":1,
        "observed_profile":"trace","hydration_mode":"conversation","sandbox_id":"prelaunch",
        "requested_route":"gpt-5.6-luna/medium","started_at":started,"cleanup_state":"prepared",
        "provider_started":False})
    pre_metrics=svc.get_metrics("owner",project_id="garden",run_id=pre["run_id"])
    assert pre_metrics["runs"][0]["attempts"][0]["usage"]==[]


@pytest.mark.parametrize('defect', [None, 'partial_child', 'receipt', 'child', 'native_parent', 'project', 'cleanup', 'active_sibling',
                                   'native_exception', 'native_exception_bad_receipt', 'native_exception_cancelled'])
def test_native_join_failure_preserves_partial_without_continuation(service, defect):
    svc, connect, _ = service
    root = admit(svc)
    child_id, sibling_id, native = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    partial = {'task_id': root['task_id'], 'status': 'partial', 'summary': 'Await child', 'remaining_work': 'join'}
    binding = {'run_id': root['run_id'], 'root_run_id': root['run_id'], 'project_id': 'garden',
               'task_id': root['task_id'], 'parent_run_id': None}
    with connect() as conn:
        conn.execute("update autonomy_runs set state='waiting',native_run_id=%s where run_id=%s", (native, root['run_id']))
        for cid, child_state in [(child_id, 'partial' if defect == 'partial_child' else 'failed'), (sibling_id, 'running' if defect == 'active_sibling' else 'succeeded')]:
            conn.execute("insert into autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) values(%s,'garden',%s,'trace','{}',%s)", (cid, root['task_id'], 'a'*64))
            conn.execute("""insert into autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,native_run_id,native_parent_run_id,state,origin,failure,project_version_read)
                values(%s,%s,'garden',%s,%s,%s,%s,%s,'agent_spawn',%s,1)""",
                (cid,cid,root['run_id'],root['run_id'],str(uuid.uuid4()), 'wrong' if defect == 'native_parent' else native, child_state,
                 json.dumps({'code': 'fixture_prerequisite_failure'}) if child_state == 'failed' else None))
            conn.execute("insert into autonomy_turn_children(parent_run_id,turn,child_run_id,intent_id,task_id) values(%s,0,%s,%s,%s)", (root['run_id'],cid,cid,cid))
        conn.execute("insert into autonomy_turns(run_id,turn,task_output,receipt_ref,output_hash,children) values(%s,0,%s,%s,%s,'[]')", (root['run_id'],json.dumps(partial),'e'*64,'f'*64))
    aid = str(uuid.uuid4())
    svc.start_attempt({'attempt_id': aid, 'run_id': root['run_id'], 'turn': 0, 'attempt_no': 1,
        'observed_profile': 'trace', 'profile_mode': 'conversation', 'hydration_mode': 'conversation',
        'sandbox_id': 'join-fixture', 'requested_route': 'gpt-5.6-luna/medium', 'cleanup_state': 'prepared'})
    with connect() as conn:
        conn.execute("update autonomy_attempts set receipt_hash=%s,cleanup_state=%s,cleanup_verified=%s where attempt_id=%s",
                     ('e'*64, 'cleanup_unverified' if defect == 'cleanup' else 'reaped', defect != 'cleanup', aid))
    proof = {'binding': {**binding, **({'project_id': 'foreign'} if defect == 'project' else {})},
             'native_parent_run_id': None, 'child_run_id': str(uuid.uuid4()) if defect == 'child' else child_id,
             'receipt_ref': 'b'*64 if defect == 'receipt' else 'e'*64, 'finished_at': None}
    native_exception = defect is not None and defect.startswith('native_exception')
    if native_exception:
        child_attempt = str(uuid.uuid4())
        svc.start_attempt({'attempt_id': child_attempt, 'run_id': child_id, 'turn': 0, 'attempt_no': 1,
            'observed_profile': 'trace', 'profile_mode': 'conversation', 'hydration_mode': 'conversation',
            'sandbox_id': 'child-fixture', 'requested_route': 'gpt-5.6-luna/medium', 'cleanup_state': 'prepared'})
        raw = b'{"status":"blocked","error":{"code":"autonomy_hydration_failed","message":"Unavailable"}}'
        digest = hashlib.sha256(raw).hexdigest() if defect != 'native_exception_bad_receipt' else 'b'*64
        root_state = 'cancelled' if defect == 'native_exception_cancelled' else 'uncertain'
        with connect() as conn:
            conn.execute("update autonomy_runs set state=%s,admission_closed=true,failure=%s where run_id=%s",
                         (root_state, json.dumps({'code': 'native_failure_cleanup_unknown'}), root['run_id']))
            conn.execute("update autonomy_runs set state='running',failure=null where run_id=%s", (child_id,))
            conn.execute("""update autonomy_attempts set finished_at=now(),cleanup_state='clean',
                cleanup_verified=true,receipt_hash=%s where attempt_id=%s""", (digest, child_attempt))
            conn.execute("""insert into autonomy_turn_admissions(run_id,turn,root_run_id,attempt_id,state,receipt_hash)
                values(%s,0,%s,%s,'not_started_failed',%s)""", (child_id, root['run_id'], child_attempt, digest))
            conn.execute("""insert into autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body)
                values(%s,%s,%s,%s)""", (child_attempt, child_id, digest, raw))
        proof = {'binding': binding, 'native_parent_run_id': None, 'native_join_failed': True, 'finished_at': None}
    class Native:
        def inspect_prerequisite_failure(self, **kw):
            return proof if kw['logical_run_id'] == root['run_id'] else None
        def inspect_prestart_failure(self, **kw):
            if native_exception and kw['logical_run_id'] == child_id:
                assert kw['native_parent_run_id'] == native
                return {'state': 'failed', 'binding': {'run_id': child_id, 'root_run_id': root['run_id'],
                    'parent_run_id': root['run_id'], 'task_id': child_id, 'project_id': 'garden'}}
    svc.native_adapter = Native()
    status = svc.get_run_status('owner', root['run_id'])
    valid = defect in (None, 'partial_child', 'native_exception')
    assert status['state'] == ('blocked' if valid else root_state if native_exception else 'waiting')
    if valid:
        assert status['failure']['child_run_id'] == child_id
        if defect == 'partial_child':
            assert status['failure']['child_state'] == 'partial' and status['failure']['cause'] is None
        elif native_exception:
            assert status['failure']['cause']['code'] == 'autonomy_hydration_failed'
            child_status = svc.get_run_status('owner', child_id)
            assert child_status['state'] == 'failed' and child_status['receipt_hash'] == digest
        else:
            assert status['failure']['cause']['code'] == 'fixture_prerequisite_failure'
        result = svc.get_result('owner', root['run_id'], None)
        assert result['state'] == 'blocked' and 'task_output' not in result
        assert result['last_partial_task_output'] == partial and result['receipt_hash'] == 'e'*64
        assert svc.get_run_status('owner', root['run_id'])['failure'] == status['failure']
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_attempts where run_id=%s", (root['run_id'],)).fetchone()['n'] == 1
        assert conn.execute("select task_output from autonomy_turns where run_id=%s", (root['run_id'],)).fetchone()['task_output'] == partial


@pytest.mark.parametrize('state', ['failed', 'blocked'])
def test_domain_terminal_cause_is_visible_and_bound_to_immutable_receipt(service, state):
    svc, connect, _ = service
    root = admit(svc)
    output = {'task_id': root['task_id'], 'status': state, 'summary': 'A fixture requirement could not be met.'}
    if state == 'blocked':
        output['blocker'] = 'The prerequisite is unavailable.'
    receipt = {'fixture': 'domain-failure', 'private_engine_diagnostic': 'must not enter status'}
    digest = svc.commit_result(root['run_id'], output, receipt)
    status = svc.get_run_status('owner', root['run_id'])
    assert status['state'] == state
    assert status['failure'] == {'phase': 'domain_outcome', 'code': 'task_reported_' + state,
        'detail': output.get('blocker', output['summary']), 'receipt_hash': digest}
    assert 'must not enter status' not in repr(status)
    assert svc.commit_result(root['run_id'], output, receipt) == digest
    assert svc.get_run_status('owner', root['run_id'])['failure'] == status['failure']
    assert svc.get_result('owner', root['run_id'], None)['task_output']['status'] == state
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_attempts where run_id=%s", (root['run_id'],)).fetchone()['n'] == 0


@pytest.mark.parametrize('state', ['queued', 'running', 'waiting', 'succeeded', 'failed', 'blocked'])
def test_child_native_binding_replay_preserves_every_domain_state(service, state):
    svc, connect, _ = service
    root = admit(svc)
    child, parent_native, native = (str(uuid.uuid4()) for _ in range(3))
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id=%s,state='running' where run_id=%s", (parent_native, root['run_id']))
        conn.execute("insert into autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) values(%s,'garden',%s,'trace','{}',%s)", (child,root['task_id'],'a'*64))
        conn.execute("insert into autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,state,origin,spawn_turn,intent_state,project_version_read) values(%s,%s,'garden',%s,%s,'accepted','agent_spawn',0,'ready',1)", (child,child,root['run_id'],root['run_id']))
        conn.execute("insert into autonomy_turn_children(parent_run_id,turn,child_run_id,intent_id,task_id) values(%s,0,%s,%s,%s)", (root['run_id'],child,child,child))
    proof = dict(run_id=child,root_run_id=root['run_id'],parent_run_id=root['run_id'],project_id='garden',task_id=child)
    class Native:
        def verify_child_native_identity(self, **kw):
            if kw['native_run_id'] != native: raise GatewayError('conflict','wrong native child')
            return proof
    svc.native_adapter = Native()
    svc.bind_child_native(child, native, parent_native)
    with connect() as conn:
        conn.execute("update autonomy_runs set state=%s,receipt_hash=%s where run_id=%s", (state,'e'*64,child))
        before = dict(conn.execute("select * from autonomy_runs where run_id=%s", (child,)).fetchone())
    svc.bind_child_native(child, native, parent_native)
    with connect() as conn:
        assert dict(conn.execute("select * from autonomy_runs where run_id=%s", (child,)).fetchone()) == before
    with pytest.raises(GatewayError): svc.bind_child_native(child, str(uuid.uuid4()), parent_native)
    with connect() as conn:
        conn.execute("update autonomy_runs set admission_closed=true where run_id=%s", (root['run_id'],))
    with pytest.raises(GatewayError, match='fenced'): svc.bind_child_native(child, native, parent_native)


@pytest.mark.parametrize('defect', ['unready', 'uncommitted', 'wrong_project', 'cancel_race'])
def test_child_initial_binding_rejects_unproven_or_cancelled_intents(service, defect):
    svc, connect, _ = service
    root = admit(svc)
    child, native, parent_native = (str(uuid.uuid4()) for _ in range(3))
    with connect() as conn:
        conn.execute("update autonomy_runs set native_run_id=%s,state='running' where run_id=%s", (parent_native,root['run_id']))
        conn.execute("insert into autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) values(%s,'garden',%s,'trace','{}',%s)", (child,root['task_id'],'a'*64))
        conn.execute("insert into autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,state,origin,spawn_turn,intent_state,project_version_read) values(%s,%s,'garden',%s,%s,'accepted','agent_spawn',0,%s,1)", (child,child,root['run_id'],root['run_id'],'accepted' if defect=='unready' else 'ready'))
        if defect != 'uncommitted':
            conn.execute("insert into autonomy_turn_children(parent_run_id,turn,child_run_id,intent_id,task_id) values(%s,0,%s,%s,%s)", (root['run_id'],child,child,child))
    class Native:
        def verify_child_native_identity(self, **kw):
            if defect == 'cancel_race':
                with connect() as conn:
                    conn.execute("update autonomy_runs set admission_closed=true,state='cancelling' where run_id=%s", (root['run_id'],))
            return dict(run_id=child,root_run_id=root['run_id'],parent_run_id=root['run_id'],
                project_id='foreign' if defect=='wrong_project' else 'garden',task_id=child)
    svc.native_adapter = Native()
    with pytest.raises(GatewayError): svc.bind_child_native(child,native,parent_native)
    with connect() as conn:
        row=conn.execute("select native_run_id,state from autonomy_runs where run_id=%s", (child,)).fetchone()
        assert row['native_run_id'] is None and row['state']=='accepted'


@pytest.mark.parametrize('cleanup_proven', [False, True, 'true', 1])
@pytest.mark.parametrize('applied', [True, False])
def test_cancel_replay_reports_application_only_after_verified_cleanup(service, cleanup_proven, applied):
    svc, connect, _ = service
    root = admit(svc)
    class Native:
        def cancel_subtree(self, **kw):
            return {'applied': applied, 'cleanup_proven': cleanup_proven}
    svc.native_adapter = Native()
    svc._record_root_binding(root["run_id"], "already-bound")
    requested = svc.cancel_run('owner', root['run_id'], 'stop')
    assert requested['applied_at'] is None
    with connect() as conn:
        oid = conn.execute("select id from autonomy_outbox where kind='cancel_run' and entity_id=%s", (root['run_id'],)).fetchone()['id']
    svc.dispatch_outbox_once(oid)
    replay = svc.cancel_run('owner', root['run_id'], 'stop')
    assert replay['requested_at'] == requested['requested_at']
    verified = applied is True and cleanup_proven is True
    assert bool(replay['applied_at']) is verified
    assert svc.get_run_status('owner', root['run_id'])['state'] == ('cancelled' if verified else 'cancelling')
    if verified:
        result = svc.get_result('owner', root['run_id'], None)
        assert replay['applied_at'] == result['receipt']['verified_at']
        later = svc.cancel_run('owner', root['run_id'], 'stop-again')
        assert later['applied_at'] == replay['applied_at']
        assert svc.cancel_run('owner', root['run_id'], 'stop') == replay


def test_cancel_denies_foreign_and_unknown_before_taking_root_lock(service, monkeypatch):
    from profile_os.autonomy_budgets import RootBudgetGuard
    svc, connect, _ = service
    root = admit(svc)
    with connect() as conn:
        before = conn.execute("select count(*) n from autonomy_commands").fetchone()['n']
    def forbidden_lock(*args): raise AssertionError('unauthorized root lock')
    monkeypatch.setattr(RootBudgetGuard, 'lock_root', forbidden_lock)
    for rid in [root['run_id'], str(uuid.uuid4())]:
        with pytest.raises(GatewayError) as denied:
            svc.cancel_run('outsider', rid, 'forbidden')
        assert denied.value.code == 'not_found'
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_commands").fetchone()['n'] == before
        row = conn.execute("select state,admission_closed from autonomy_runs where run_id=%s", (root['run_id'],)).fetchone()
        assert row['state'] == 'accepted' and row['admission_closed'] is False


def _make_prestart_receipt(*, status="blocked", error=None, provider_started=False):
    receipt = {
        "contract_version": "1.0",
        "execution_id": str(uuid.uuid4()),
        "input_sha256": "a" * 64,
        "status": status,
        "session_id": None,
        "result": None,
        "structured_result": None,
        "task_outcome": status if status in {"done", "partial", "blocked", "failed"} else None,
        "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
        "result_is_partial": False,
        "error": error,
        "execution_metadata": {
            "receipt_state": "terminal",
            "receipt_persisted": True,
            "provider_started": provider_started,
        },
        "requested_session_id": None,
        "observed_session_id": None,
    }
    raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return raw, hashlib.sha256(raw).hexdigest()


def test_verified_host_slot_busy_refunds_turn_without_consuming_infra_failure_budget(service):
    svc, connect, _ = service
    live = PostgresAutonomyService(
        connect,
        canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        fixture_receipts_allowed=False,
    )
    run = admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (run["run_id"],))

    for attempt_no in (1, 2, 3):
        aid = str(uuid.uuid4())
        live.start_attempt({
            "attempt_id": aid, "run_id": run["run_id"], "turn": 0, "attempt_no": attempt_no,
            "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
            "sandbox_id": f"busy-sandbox-{attempt_no}",
            "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
            "cleanup_state": "prepared", "provider_started": False,
        })
        admission = live.admit_provider_turn(run["run_id"], 0, aid)
        assert admission["new"] is True
        live.authorize_provider_launch(aid)
        with connect() as conn:
            assert conn.execute(
                "select turns_used from autonomy_root_budgets where root_run_id=%s", (run["run_id"],)
            ).fetchone()["turns_used"] == 1
        raw, digest = _make_prestart_receipt(
            status="blocked",
            error={"code": "host_slot_busy", "message": "slot occupied", "details": {}},
        )
        live.finish_provider_attempt(
            aid, disposition="not_started_failed", receipt_hash=digest,
            receipt_body_b64=base64.b64encode(raw).decode(),
            finished_at=datetime.now(timezone.utc),
            cleanup_state="clean", domain_status="blocked", failure_code="host_slot_busy",
        )
        # Immutable receipt check: replacing the persisted receipt for the same attempt fails.
        other_raw, other_digest = _make_prestart_receipt(
            status="blocked",
            error={"code": "host_slot_busy", "message": "tampered", "details": {}},
        )
        with pytest.raises(GatewayError) as conflict:
            live.finish_provider_attempt(
                aid, disposition="not_started_failed", receipt_hash=other_digest,
                receipt_body_b64=base64.b64encode(other_raw).decode(),
                finished_at=datetime.now(timezone.utc),
                cleanup_state="clean", domain_status="blocked", failure_code="host_slot_busy",
            )
        assert conflict.value.code == "conflict"
        with connect() as conn:
            assert conn.execute(
                "select turns_used from autonomy_root_budgets where root_run_id=%s", (run["run_id"],)
            ).fetchone()["turns_used"] == 0
            assert conn.execute(
                "select count(*) n from autonomy_infra_failures where run_id=%s", (run["run_id"],)
            ).fetchone()["n"] == 0
            stored = conn.execute(
                "select receipt_hash, body from autonomy_attempt_receipts where attempt_id=%s", (aid,)
            ).fetchone()
            assert stored["receipt_hash"] == digest and bytes(stored["body"]) == raw

    # A 4th attempt after 3 contention retries is still admitted cleanly.
    aid4 = str(uuid.uuid4())
    live.start_attempt({
        "attempt_id": aid4, "run_id": run["run_id"], "turn": 0, "attempt_no": 4,
        "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
        "sandbox_id": "busy-sandbox-4",
        "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
        "cleanup_state": "prepared", "provider_started": False,
    })
    assert live.admit_provider_turn(run["run_id"], 0, aid4)["new"] is True


def test_caller_supplied_host_slot_busy_label_without_receipt_evidence_counts_as_infra_failure(service):
    svc, connect, _ = service
    live = PostgresAutonomyService(
        connect,
        canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        fixture_receipts_allowed=False,
    )
    run = admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (run["run_id"],))

    spoofed_cases = [
        ("blocked", {"code": "autonomy_hydration_failed", "message": "not busy", "details": {}}),
        ("failed", {"code": "host_slot_busy", "message": "wrong status", "details": {}}),
    ]
    for attempt_no, (status, error) in enumerate(spoofed_cases, start=1):
        aid = str(uuid.uuid4())
        live.start_attempt({
            "attempt_id": aid, "run_id": run["run_id"], "turn": 0, "attempt_no": attempt_no,
            "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
            "sandbox_id": f"spoof-sandbox-{attempt_no}",
            "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
            "cleanup_state": "prepared", "provider_started": False,
        })
        assert live.admit_provider_turn(run["run_id"], 0, aid)["new"] is True
        live.authorize_provider_launch(aid)
        raw, digest = _make_prestart_receipt(status=status, error=error)
        live.finish_provider_attempt(
            aid, disposition="not_started_failed", receipt_hash=digest,
            receipt_body_b64=base64.b64encode(raw).decode(),
            finished_at=datetime.now(timezone.utc),
            cleanup_state="clean", domain_status="blocked",
            failure_code="host_slot_busy",  # caller-supplied label must NOT bypass receipt check
        )

    with connect() as conn:
        assert conn.execute(
            "select count(*) n from autonomy_infra_failures where run_id=%s", (run["run_id"],)
        ).fetchone()["n"] == 2
        assert conn.execute(
            "select turns_used from autonomy_root_budgets where root_run_id=%s", (run["run_id"],)
        ).fetchone()["turns_used"] == 0

    aid3 = str(uuid.uuid4())
    live.start_attempt({
        "attempt_id": aid3, "run_id": run["run_id"], "turn": 0, "attempt_no": 3,
        "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
        "sandbox_id": "spoof-sandbox-3",
        "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
        "cleanup_state": "prepared", "provider_started": False,
    })
    with pytest.raises(GatewayError) as exhausted:
        live.admit_provider_turn(run["run_id"], 0, aid3)
    assert exhausted.value.code == "budget_exhausted"


def test_host_slot_busy_still_enforces_root_deadline_on_readmission(service):
    svc, connect, _ = service
    live = PostgresAutonomyService(
        connect,
        canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        fixture_receipts_allowed=False,
    )
    run = admit(svc)
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (run["run_id"],))

    aid1 = str(uuid.uuid4())
    live.start_attempt({
        "attempt_id": aid1, "run_id": run["run_id"], "turn": 0, "attempt_no": 1,
        "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
        "sandbox_id": "deadline-sandbox-1",
        "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
        "cleanup_state": "prepared", "provider_started": False,
    })
    assert live.admit_provider_turn(run["run_id"], 0, aid1)["new"] is True
    live.authorize_provider_launch(aid1)
    raw, digest = _make_prestart_receipt(
        status="blocked",
        error={"code": "host_slot_busy", "message": "slot occupied", "details": {}},
    )
    live.finish_provider_attempt(
        aid1, disposition="not_started_failed", receipt_hash=digest,
        receipt_body_b64=base64.b64encode(raw).decode(),
        finished_at=datetime.now(timezone.utc),
        cleanup_state="clean", domain_status="blocked", failure_code="host_slot_busy",
    )

    with connect() as conn:
        conn.execute(
            "update autonomy_root_budgets set deadline_at=now()-interval '1 second' where root_run_id=%s",
            (run["run_id"],),
        )

    aid2 = str(uuid.uuid4())
    live.start_attempt({
        "attempt_id": aid2, "run_id": run["run_id"], "turn": 0, "attempt_no": 2,
        "observed_profile": "trace", "profile_mode": "workbench", "hydration_mode": "workbench",
        "sandbox_id": "deadline-sandbox-2",
        "requested_route": {"model": "gpt-5.4-mini", "reasoning_effort": "low"},
        "cleanup_state": "prepared", "provider_started": False,
    })
    with pytest.raises(GatewayError) as expired:
        live.admit_provider_turn(run["run_id"], 0, aid2)
    assert expired.value.code == "budget_exhausted"


def test_root_budget_guard_rejects_unverified_admission_contention_flag(service):
    from profile_os.autonomy_budgets import RootBudgetGuard
    svc, connect, _ = service
    run = admit(svc)
    aid = str(uuid.uuid4())
    with connect() as conn:
        conn.execute("update autonomy_runs set state='running' where run_id=%s", (run["run_id"],))
        RootBudgetGuard.admit_turn(conn, run["run_id"], 0, aid)
        for kwargs, expected_code in [
            ({"disposition": "not_started_failed", "terminal_receipt_verified": False,
              "verified_not_started": True, "admission_contention": True}, "indeterminate"),
            ({"disposition": "not_started_failed", "terminal_receipt_verified": True,
              "verified_not_started": False, "admission_contention": True}, "indeterminate"),
            ({"disposition": "complete", "terminal_receipt_verified": True,
              "verified_not_started": True, "admission_contention": True}, "indeterminate"),
            ({"disposition": "not_started_failed", "terminal_receipt_verified": True,
              "verified_not_started": True, "admission_contention": "yes"}, "invalid_input"),
        ]:
            with pytest.raises(GatewayError) as exc:
                RootBudgetGuard.finish(conn, aid, receipt_hash="b" * 64, **kwargs)
            assert exc.value.code == expected_code


def _bind_native_root_for_attempt_registration(connect, run_id, coordinator_id="native-root-registration"):
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running',native_run_id=%s WHERE run_id=%s",
                     (coordinator_id, run_id))
    return coordinator_id


def test_native_attempt_registration_allocates_replays_and_fences_second_launch(service):
    svc, connect, _ = service
    run = admit(svc, "native-attempt-registration-replay")
    coordinator_id = _bind_native_root_for_attempt_registration(connect, run["run_id"])
    activity_id = "native-activity-registration-one"
    attempt_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"autonomy-attempt:{activity_id}"))

    registration = svc.register_native_attempt(run["run_id"], 0, attempt_id, activity_id, coordinator_id)
    assert registration == {"attempt_no": 1}
    assert svc.register_native_attempt(
        run["run_id"], 0, attempt_id, activity_id, coordinator_id) == registration
    svc.start_attempt({
        "attempt_id": attempt_id, "run_id": run["run_id"], "turn": 0,
        "attempt_no": registration["attempt_no"], "native_activity_id": activity_id,
        "cleanup_state": "prepared", "provider_started": False,
    })
    assert svc.admit_provider_turn(run["run_id"], 0, attempt_id)["new"] is True
    svc.authorize_provider_launch(attempt_id)

    # A transport replay for the exact identity returns its original number;
    # the existing launch admission rejects another provider start.
    replay = svc.register_native_attempt(run["run_id"], 0, attempt_id, activity_id, coordinator_id)
    assert replay == registration
    svc.start_attempt({
        "attempt_id": attempt_id, "run_id": run["run_id"], "turn": 0,
        "attempt_no": replay["attempt_no"], "native_activity_id": activity_id,
        "cleanup_state": "prepared", "provider_started": False,
    })
    assert svc.admit_provider_turn(run["run_id"], 0, attempt_id)["new"] is False

    second_activity = "native-activity-registration-two"
    second_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"autonomy-attempt:{second_activity}"))
    assert svc.register_native_attempt(
        run["run_id"], 0, second_id, second_activity, coordinator_id) == {"attempt_no": 2}


def test_native_attempt_registration_rejects_conflicting_activity_attempt_and_coordinator_bindings(service):
    svc, connect, _ = service
    run = admit(svc, "native-attempt-registration-conflicts")
    coordinator_id = _bind_native_root_for_attempt_registration(connect, run["run_id"])
    activity_id = "native-activity-registration-conflict"
    attempt_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"autonomy-attempt:{activity_id}"))
    assert svc.register_native_attempt(run["run_id"], 0, attempt_id, activity_id, coordinator_id) == {
        "attempt_no": 1}

    with pytest.raises(GatewayError) as activity_conflict:
        svc.register_native_attempt(run["run_id"], 0, str(uuid.uuid4()), activity_id, coordinator_id)
    assert activity_conflict.value.code == "conflict"

    with pytest.raises(GatewayError) as attempt_conflict:
        svc.register_native_attempt(
            run["run_id"], 0, attempt_id, "different-native-activity", coordinator_id)
    assert attempt_conflict.value.code == "conflict"

    with pytest.raises(GatewayError) as coordinator_conflict:
        svc.register_native_attempt(
            run["run_id"], 0, attempt_id, activity_id, "different-native-coordinator")
    assert coordinator_conflict.value.code == "conflict"

    with connect() as conn:
        assert conn.execute(
            "SELECT count(*) AS n FROM autonomy_native_attempt_registrations WHERE run_id=%s",
            (run["run_id"],)).fetchone()["n"] == 1
        assert conn.execute(
            "SELECT count(*) AS n FROM autonomy_attempts WHERE run_id=%s",
            (run["run_id"],)).fetchone()["n"] == 0


def test_concurrent_native_attempt_registrations_receive_distinct_numbers(service):
    svc, connect, _ = service
    run = admit(svc, "native-attempt-registration-concurrent")
    coordinator_id = _bind_native_root_for_attempt_registration(connect, run["run_id"])
    identities = [
        (str(uuid.uuid5(uuid.NAMESPACE_URL, f"autonomy-attempt:concurrent-{index}")),
         f"native-activity-concurrent-{index}")
        for index in range(12)
    ]

    def register(identity):
        attempt_id, activity_id = identity
        return svc.register_native_attempt(
            run["run_id"], 0, attempt_id, activity_id, coordinator_id)["attempt_no"]

    with ThreadPoolExecutor(max_workers=len(identities)) as workers:
        allocated = list(workers.map(register, identities))

    assert sorted(allocated) == list(range(1, len(identities) + 1))
    with connect() as conn:
        rows = conn.execute(
            "SELECT attempt_no,native_activity_id FROM autonomy_native_attempt_registrations "
            "WHERE run_id=%s AND turn=0 ORDER BY attempt_no", (run["run_id"],)).fetchall()
    assert [row["attempt_no"] for row in rows] == list(range(1, len(identities) + 1))
    assert {row["native_activity_id"] for row in rows} == {activity for _, activity in identities}


def test_native_worker_registration_busy_busy_then_success_uses_real_store_numbers(service, monkeypatch):
    from types import SimpleNamespace
    from fastapi import FastAPI

    worker_root_value = os.environ.get("AUTONOMY_TASK_SYSTEM_SOURCE")
    if not worker_root_value:
        pytest.skip("AUTONOMY_TASK_SYSTEM_SOURCE is required for the combined worker/store regression")
    worker_root = Path(worker_root_value)
    if not worker_root.is_dir():
        pytest.skip("AUTONOMY_TASK_SYSTEM_SOURCE is not a directory")
    for source in (worker_root, worker_root / "vendor" / "task-system-executor"):
        if str(source) not in sys.path:
            sys.path.insert(0, str(source))
    import httpx
    import autonomy_hatchet
    from autonomy_worker_runtime import AttemptLifecycle, TurnContextLoader
    from profile_os.autonomy_worker_http import WorkerGatewayClient, WorkerGrant, install_worker_routes

    svc, connect, _ = service
    live = PostgresAutonomyService(
        connect, canonical_task_model=CanonicalTaskInput,
        canonical_output_model=_MODULE.TaskOutput, fixture_receipts_allowed=False)
    run = admit(svc, "native-worker-busy-busy-success")
    # The gateway binds open_turn_capability to the worker, not the submitter.
    svc.grant_project("fixture-worker", "garden", ["spawn"], ["trace"])
    coordinator_id = "native-worker-coordinator-success"
    with connect() as conn:
        run_state = conn.execute(
            "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s",
            (run["run_id"],)).fetchone()
        conn.execute("UPDATE autonomy_runs SET state='running',native_run_id=%s WHERE run_id=%s",
                     (coordinator_id, run["run_id"]))
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "fixture-native-registration-key")

    operations = frozenset({
        "load_turn_context", "register_native_attempt", "start_attempt",
        "admit_provider_turn", "record_native_status", "open_turn_capability",
        "record_hydration", "authorize_provider_launch", "record_provider_pid",
        "record_effective_route", "finish_provider_attempt", "append_attempt_usage",
    })
    app = FastAPI()
    install_worker_routes(
        app, service=live, settings=SimpleNamespace(),
        grants={("pilot", "agent"): WorkerGrant(
            "isolated", "fixture-worker", frozenset({"garden"}), operations)},
        canonical_task_model=CanonicalTaskInput, canonical_output_model=_MODULE.TaskOutput,
        binding_matcher=lambda _settings, token: (
            SimpleNamespace(route="pilot", worker_id="agent") if token == "fixture-worker" else None))

    with TestClient(app) as rpc:
        def transport(request):
            response = rpc.request(request.method, request.url.path,
                headers={"Authorization": request.headers["authorization"],
                         "Content-Type": request.headers.get("content-type", "application/json")},
                content=request.content)
            return httpx.Response(response.status_code, headers=dict(response.headers),
                                  content=response.content, request=request)

        gateway = WorkerGatewayClient(
            "https://gateway.fixture.invalid", "fixture-worker",
            canonical_task_model=CanonicalTaskInput, transport=httpx.MockTransport(transport))
        try:
            turn = autonomy_hatchet.TurnInput(
                project_id="garden", task_id=run["task_id"], run_id=run["run_id"],
                root_run_id=run["run_id"], deadline_at=run_state["deadline_at"].isoformat(),
                depth=0, turn=0, result_refs=[])
            loader = TurnContextLoader(gateway, "https://broker.fixture.invalid/mcp")
            lifecycles = []
            for index in range(3):
                activity_id = f"native-worker-activity-{index + 1}"
                _, _, context = loader(turn, SimpleNamespace(
                    task_run_id=activity_id, parent_workflow_run_id=coordinator_id))
                lifecycle = AttemptLifecycle(gateway, context.trusted, turn, provider_kind="fixture")
                started = lifecycle.start()
                lifecycles.append((lifecycle, started))
                assert started.attempt_no == index + 1
                lifecycle("hydrated", {
                    "attempt_id": started.attempt_id,
                    "hydration_proof": {"receipt_id": f"fixture-hydration-{index + 1}"},
                })
                lifecycle("launch_authorized", {"attempt_id": started.attempt_id})

                if index < 2:
                    raw, digest = _make_prestart_receipt(
                        status="blocked",
                        error={"code": "host_slot_busy", "message": "fixture busy", "details": {}})
                    lifecycle("receipt_persisted", {
                        "attempt_id": started.attempt_id,
                        "receipt_hash": digest,
                        "receipt_body_b64": base64.b64encode(raw).decode(),
                        "failure_code": "host_slot_busy",
                        "failure_detail": "fixture busy",
                    })
                else:
                    pid = 7603
                    session = "native-worker-success-session"
                    route = started.requested_route
                    # The third turn is a provider-free fixture observation sent
                    # through the worker's real lifecycle RPCs.
                    lifecycle("provider_started", {
                        "attempt_id": started.attempt_id, "provider_pid": pid, "supervised": True})
                    lifecycle("session_observed", {
                        "attempt_id": started.attempt_id, "provider_session_id": session,
                        "effective_route_verified": True, "runtime_routes": [route],
                    })
                    now = datetime.now(timezone.utc)
                    invocation = add_usage_evidence({
                        "invocation_id": "native-worker-success-invocation",
                        "provider": "openai", "model": route["model"], "observed_at": now.isoformat(),
                        "tokens_in": {"value": 12, "unavailable": False, "source": "fixture"},
                        "tokens_out": {"value": 6, "unavailable": False, "source": "fixture"},
                        "cost_usd": {"value": "0.01", "unavailable": False, "source": "fixture"},
                        "quota": [{"quota_bucket": "fixture", "unit": "request",
                                   "consumed": {"value": "1", "unavailable": False, "source": "fixture"}}],
                        "source": "fixture", "price_version": None,
                    }, session, index=0)
                    receipt, _, _ = bound_usage_receipt([invocation], session)
                    receipt["execution_metadata"].update({
                        "provider_started": True, "provider_process_supervised": True,
                        "provider_process_id": pid, "provider_exit_code": 0,
                        "termination_confirmed": True,
                    })
                    raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()
                    digest = hashlib.sha256(raw).hexdigest()
                    lifecycle("receipt_persisted", {
                        "attempt_id": started.attempt_id, "receipt_hash": digest,
                        "receipt_body_b64": base64.b64encode(raw).decode(),
                    })
                    assert lifecycle.receipt_written is True
        finally:
            gateway.close()

    assert [started.attempt_no for _, started in lifecycles] == [1, 2, 3]
    with connect() as conn:
        attempts = conn.execute(
            "SELECT attempt_no,native_activity_id,failure_code,cleanup_state FROM autonomy_attempts "
            "WHERE run_id=%s AND turn=0 ORDER BY attempt_no", (run["run_id"],)).fetchall()
        admissions = conn.execute(
            "SELECT state FROM autonomy_turn_admissions WHERE run_id=%s AND turn=0",
            (run["run_id"],)).fetchone()
        registrations = conn.execute(
            "SELECT attempt_no,native_activity_id FROM autonomy_native_attempt_registrations "
            "WHERE run_id=%s AND turn=0 ORDER BY attempt_no", (run["run_id"],)).fetchall()
        infrastructure_failures = conn.execute(
            "SELECT count(*) AS n FROM autonomy_infra_failures WHERE run_id=%s",
            (run["run_id"],)).fetchone()["n"]
    assert [row["attempt_no"] for row in attempts] == [1, 2, 3]
    assert [row["attempt_no"] for row in registrations] == [1, 2, 3]
    assert [row["failure_code"] for row in attempts] == ["host_slot_busy", "host_slot_busy", None]
    assert len({row["native_activity_id"] for row in attempts}) == 3
    assert admissions["state"] == "complete"
    assert infrastructure_failures == 0


def test_zero_attempt_cancelling_child_reconciles_to_cancelled_with_truthful_receipt(service):
    svc, connect, _ = service

    class Native:
        reads = 0

        def start_root(self, **kw):
            return {"native_run_id": "parent-native-72fd"}

        def inspect_subtree_cancellation(self, **kw):
            self.reads += 1
            assert kw["native_run_id"] == "child-native-72fd"
            return {"applied": True, "cleanup_proven": svc.verify_subtree_cleanup(kw["run_id"])}

    native = Native()
    svc.native_adapter = native
    parent = admit(svc)
    assert svc.dispatch_outbox_once()
    child_id = str(uuid.uuid4())
    child_task_id = f"child-{uuid.uuid4().hex[:8]}"
    with connect() as conn:
        parent_row = conn.execute(
            "SELECT project_id,task_id,root_run_id,project_version_read FROM autonomy_runs WHERE run_id=%s",
            (parent["run_id"],),
        ).fetchone()
        conn.execute(
            "INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
            "VALUES(%s,%s,%s,'limo','{}'::jsonb,%s)",
            (child_task_id, parent_row["project_id"], parent_row["task_id"], hashlib.sha256(b"{}").hexdigest()),
        )
        conn.execute(
            "INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,native_run_id,"
            "project_version_read,state,admission_closed,origin) VALUES(%s,%s,%s,%s,%s,'child-native-72fd',%s,'cancelling',true,'spawn')",
            (child_id, child_task_id, parent_row["project_id"], parent_row["root_run_id"],
             parent["run_id"], parent_row["project_version_read"]),
        )

    assert svc.verify_subtree_cleanup(child_id) is True
    status = svc.get_run_status("owner", child_id)
    assert status["state"] == "cancelled"
    assert status["admission_closed"] is True
    assert native.reads == 1

    # Repeat reconciliation is idempotent and does not re-query native adapter.
    assert svc.reconcile_zero_attempt_cancelling_run(child_id) is False
    status_again = svc.get_run_status("owner", child_id)
    assert status_again["state"] == "cancelled"
    assert native.reads == 1

    with connect() as conn:
        result = conn.execute("SELECT task_output,receipt FROM autonomy_results WHERE run_id=%s", (child_id,)).fetchone()
        parent_state = conn.execute("SELECT state FROM autonomy_runs WHERE run_id=%s", (parent["run_id"],)).fetchone()["state"]
    assert result is not None
    assert result["task_output"]["status"] == "blocked"
    assert result["receipt"]["status"] == "cancelled"
    assert result["receipt"]["cleanup_proven"] is True
    assert result["receipt"]["zero_attempt"] is True
    assert result["receipt"]["attempts_observed"] == 0
    assert parent_state == "queued"


def test_zero_attempt_cancelling_child_fails_closed_when_native_not_terminal_or_attempt_exists(service):
    svc, connect, _ = service

    class Native:
        terminal = False

        def start_root(self, **kw):
            return {"native_run_id": "parent-native-fc"}

        def inspect_subtree_cancellation(self, **kw):
            return {"applied": self.terminal, "cleanup_proven": self.terminal and svc.verify_subtree_cleanup(kw["run_id"])}

    native = Native()
    svc.native_adapter = native
    parent = admit(svc)
    assert svc.dispatch_outbox_once()
    child_id = str(uuid.uuid4())
    child_task_id = f"child-{uuid.uuid4().hex[:8]}"
    with connect() as conn:
        parent_row = conn.execute(
            "SELECT project_id,task_id,root_run_id,project_version_read FROM autonomy_runs WHERE run_id=%s",
            (parent["run_id"],),
        ).fetchone()
        conn.execute(
            "INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
            "VALUES(%s,%s,%s,'limo','{}'::jsonb,%s)",
            (child_task_id, parent_row["project_id"], parent_row["task_id"], hashlib.sha256(b"{}").hexdigest()),
        )
        conn.execute(
            "INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,native_run_id,"
            "project_version_read,state,admission_closed,origin) VALUES(%s,%s,%s,%s,%s,'child-native-fc',%s,'cancelling',true,'spawn')",
            (child_id, child_task_id, parent_row["project_id"], parent_row["root_run_id"],
             parent["run_id"], parent_row["project_version_read"]),
        )

    # Non-terminal native status must fail closed.
    assert svc.reconcile_zero_attempt_cancelling_run(child_id) is False
    assert svc.get_run_status("owner", child_id)["state"] == "cancelling"

    # Once an attempt exists, zero-attempt reconciliation must fail closed even if native is terminal.
    native.terminal = True
    attempt_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,sandbox_id,started_at,cleanup_state,provider_started) "
            "VALUES(%s,%s,0,1,%s,now(),'prepared',false)",
            (attempt_id, child_id, str(uuid.uuid4())),
        )
    assert svc.reconcile_zero_attempt_cancelling_run(child_id) is False
    assert svc.get_run_status("owner", child_id)["state"] == "cancelling"


def _stage_native_dispatch_child(svc, connect):
    from types import SimpleNamespace

    root = admit(svc)
    svc._record_root_binding(root["run_id"], "parent-coordinator")
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (root["run_id"],))
        parent_task = CanonicalTaskInput.model_validate(conn.execute(
            "SELECT canonical_input FROM autonomy_tasks WHERE task_id=%s", (root["task_id"],),
        ).fetchone()["canonical_input"])
    svc.verify_turn_capability = lambda *_: {"capability_id": "cap-1", "turn_id": 0}
    child_task = CanonicalTaskInput.model_validate(task("dispatch-child", root["task_id"]))
    child = svc.spawn_subtask("owner", root["run_id"], "trace", child_task, [], "spawn", "valid")
    value = SimpleNamespace(run_id=root["run_id"], root_run_id=root["run_id"],
                            project_id="garden", task_id=root["task_id"], depth=0, turn=0)
    output = _MODULE.TaskOutput(task_id=root["task_id"], status=_MODULE.TaskStatus.PARTIAL,
                                summary="Continue after the child", remaining_work="Join child")
    return root, child, value, parent_task, output


def test_undispatched_deadline_expired_accepted_child_reconciles_to_failed_preserving_parent(service):
    svc, connect, _ = service
    parent, child, *_ = _stage_native_dispatch_child(svc, connect)
    child_id = child["run_id"]
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='uncertain' WHERE run_id=%s", (parent["run_id"],))
        conn.execute("UPDATE autonomy_root_budgets SET deadline_at=now() - interval '10 minutes' "
                     "WHERE root_run_id=%s", (parent["run_id"],))

    status = svc.get_run_status("owner", child_id)
    assert status["state"] == "failed"
    assert status["admission_closed"] is True
    assert status["failure"]["code"] == "undispatched_deadline_expired"

    # Repeat reconciliation is idempotent.
    assert svc.reconcile_undispatched_deadline_child(child_id) is False

    with connect() as conn:
        result = conn.execute("SELECT task_output,receipt FROM autonomy_results WHERE run_id=%s", (child_id,)).fetchone()
        parent_state = conn.execute("SELECT state FROM autonomy_runs WHERE run_id=%s", (parent["run_id"],)).fetchone()["state"]
    assert result is not None
    assert result["task_output"]["status"] == "blocked"
    assert result["receipt"]["status"] == "failed"
    assert result["receipt"]["cause"] == "undispatched_deadline_expired"
    assert result["receipt"]["zero_attempt"] is True
    assert result["receipt"]["attempts_observed"] == 0
    assert result["receipt"]["native_dispatched"] is False
    # Parent uncertainty is preserved untouched.
    assert parent_state == "uncertain"


def test_undispatched_deadline_child_fails_closed_on_future_deadline_native_binding_or_attempt(service):
    svc, connect, _ = service
    parent = admit(svc)
    child_id = str(uuid.uuid4())
    child_task_id = f"child-{uuid.uuid4().hex[:8]}"
    with connect() as conn:
        parent_row = conn.execute(
            "SELECT project_id,task_id,root_run_id,project_version_read FROM autonomy_runs WHERE run_id=%s",
            (parent["run_id"],),
        ).fetchone()
        conn.execute(
            "INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
            "VALUES(%s,%s,%s,'limo','{}'::jsonb,%s)",
            (child_task_id, parent_row["project_id"], parent_row["task_id"], hashlib.sha256(b"{}").hexdigest()),
        )
        conn.execute(
            "INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,native_run_id,"
            "project_version_read,state,admission_closed,origin) VALUES(%s,%s,%s,%s,%s,NULL,%s,'accepted',false,'spawn')",
            (child_id, child_task_id, parent_row["project_id"], parent_row["root_run_id"],
             parent["run_id"], parent_row["project_version_read"]),
        )

    # Future deadline must fail closed.
    assert svc.reconcile_undispatched_deadline_child(child_id) is False

    # Past deadline with native_run_id bound must fail closed.
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_root_budgets SET deadline_at=now() - interval '10 minutes' WHERE root_run_id=%s",
            (parent_row["root_run_id"],),
        )
        conn.execute("UPDATE autonomy_runs SET native_run_id='bound-native-child' WHERE run_id=%s", (child_id,))
    assert svc.reconcile_undispatched_deadline_child(child_id) is False

    # Past deadline with native_run_id NULL but an attempt present must fail closed.
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET native_run_id=NULL WHERE run_id=%s", (child_id,))
        conn.execute(
            "INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,sandbox_id,started_at,cleanup_state,provider_started) "
            "VALUES(%s,%s,0,1,%s,now(),'prepared',false)",
            (str(uuid.uuid4()), child_id, str(uuid.uuid4())),
        )
    assert svc.reconcile_undispatched_deadline_child(child_id) is False
    assert svc.get_run_status("owner", child_id)["state"] == "accepted"


def test_undispatched_root_cancellation_suppresses_unclaimed_native_start(service):
    svc, connect, _ = service

    class Native:
        def start_root(self, **kw):
            pytest.fail("the suppressed outbox must never dispatch")

    svc.native_adapter = Native()
    root = admit(svc)
    ack = svc.cancel_run("owner", root["run_id"], "cancel-before-claim")
    assert ack["applied_at"] is None
    assert svc.dispatch_outbox_once()
    assert svc.get_run_status("owner", root["run_id"])["state"] == "cancelled"
    assert not svc.dispatch_outbox_once()
    with connect() as conn:
        start = conn.execute("SELECT state,attempts FROM autonomy_outbox WHERE kind='root_run' "
                             "AND entity_id=%s", (root["run_id"],)).fetchone()
        receipt = conn.execute("SELECT receipt FROM autonomy_results WHERE run_id=%s",
                               (root["run_id"],)).fetchone()["receipt"]
    assert start == {"state": "suppressed", "attempts": 0}
    assert receipt["source"] == "verified_dispatch_fence"
    assert svc.cancel_run("owner", root["run_id"], "cancel-before-claim")["applied_at"] == receipt["verified_at"]


def test_uncommitted_cancelled_child_cannot_be_published_by_later_parent_commit(service):
    svc, connect, _ = service
    parent, child, value, parent_task, output = _stage_native_dispatch_child(svc, connect)
    svc.cancel_run("owner", child["run_id"], "close-child")
    assert svc.get_run_status("owner", child["run_id"])["state"] == "cancelled"
    assert svc.commit_turn(value, parent_task, output, "e" * 64) == []
    with connect() as conn:
        assert not conn.execute("SELECT 1 FROM autonomy_turn_children WHERE child_run_id=%s",
                                (child["run_id"],)).fetchone()


@pytest.mark.parametrize("operation", ["deadline", "cancel", "cancel_bound_parent"])
def test_committed_child_dispatched_before_binding_stays_fenced_without_receipt(service, operation):
    svc, connect, _ = service
    parent, child, value, parent_task, output = _stage_native_dispatch_child(svc, connect)
    children = svc.commit_turn(value, parent_task, output, "e" * 64)
    assert [item["run_id"] for item in children] == [child["run_id"]]

    class Native:
        dispatched = []
        reads = 0

        def start_child_before_callback(self, envelope):
            self.dispatched.append((envelope["run_id"], "unbound-child-native"))

        def cancel_subtree(self, **kw):
            # Terminal parent-only readback must not stand in for the
            # separately dispatched child whose identity is still missing.
            assert operation == "cancel_bound_parent"
            return self.inspect_subtree_cancellation(**kw)

        def inspect_subtree_cancellation(self, **kw):
            assert operation == "cancel_bound_parent"
            assert kw["native_run_ids"] == ["parent-coordinator"]
            self.reads += 1
            return {"applied": True, "cleanup_proven": True}

    native = Native()
    svc.native_adapter = native
    native.start_child_before_callback(children[0])
    assert native.dispatched == [(child["run_id"], "unbound-child-native")]
    with connect() as conn:
        assert conn.execute("SELECT intent_state,native_run_id FROM autonomy_runs WHERE run_id=%s",
                            (child["run_id"],)).fetchone() == {"intent_state": "ready", "native_run_id": None}
        attempt_id = str(uuid.uuid4())
        body = b'{"fixture":"retained parent receipt"}'
        receipt_hash = hashlib.sha256(body).hexdigest()
        conn.execute("""INSERT INTO autonomy_attempts
            (attempt_id,run_id,turn,attempt_no,sandbox_id,cleanup_state,provider_started,receipt_hash)
            VALUES(%s,%s,0,1,'history','clean',false,%s)""",
            (attempt_id, parent["run_id"], receipt_hash))
        conn.execute("INSERT INTO autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) "
                     "VALUES(%s,%s,%s,%s)", (attempt_id, parent["run_id"], receipt_hash, body))
        previous_receipts = conn.execute("SELECT * FROM autonomy_attempt_receipts").fetchall()
        previous_attempts = conn.execute("SELECT * FROM autonomy_attempts").fetchall()
        previous_turns = conn.execute("SELECT * FROM autonomy_turns").fetchall()
        if operation != "cancel_bound_parent":
            conn.execute("UPDATE autonomy_runs SET state='uncertain' WHERE run_id=%s", (parent["run_id"],))
        if operation == "deadline":
            conn.execute("UPDATE autonomy_root_budgets SET deadline_at=now() - interval '1 minute' "
                         "WHERE root_run_id=%s", (parent["run_id"],))

    if operation == "deadline":
        expected_state = "uncertain"
    else:
        expected_state = "cancelling"
        target = parent if operation == "cancel_bound_parent" else child
        ack = svc.cancel_run("owner", target["run_id"], "cancel-after-dispatch")
        assert svc.dispatch_outbox_once()
        assert not svc.dispatch_outbox_once()
        assert svc.cancel_run("owner", target["run_id"], "cancel-after-dispatch") == ack
        assert ack["applied_at"] is None
    for _ in range(2):
        status = svc.get_run_status("owner", child["run_id"])
        assert status["state"] == expected_state and status["admission_closed"] is True
        if operation == "deadline":
            assert status["failure"]["code"] == "native_dispatch_unverified"
    with connect() as conn:
        assert not conn.execute("SELECT 1 FROM autonomy_results").fetchone()
        assert conn.execute("SELECT * FROM autonomy_attempts").fetchall() == previous_attempts
        assert conn.execute("SELECT * FROM autonomy_turns").fetchall() == previous_turns
        assert conn.execute("SELECT * FROM autonomy_attempt_receipts").fetchall() == previous_receipts
        assert conn.execute("SELECT state FROM autonomy_runs WHERE run_id=%s", (parent["run_id"],)
                            ).fetchone()["state"] == ("cancelling" if operation == "cancel_bound_parent" else "uncertain")


@pytest.mark.parametrize("cancel_during_start", [False, True])
def test_lost_root_native_ack_never_proves_zero_attempt_cancellation(service, cancel_during_start):
    svc, connect, _ = service
    root = admit(svc)

    class Native:
        starts = 0

        def start_root(self, **kw):
            self.starts += 1
            assert kw["logical_run_id"] == root["run_id"]
            if cancel_during_start:
                svc.cancel_run("owner", root["run_id"], "cancel-lost-ack")
            raise TimeoutError("engine accepted start but acknowledgement was lost")

    native = Native()
    svc.native_adapter = native
    assert svc.dispatch_outbox_once()
    ack = svc.cancel_run("owner", root["run_id"], "cancel-lost-ack")
    assert svc.dispatch_outbox_once()
    assert not svc.dispatch_outbox_once()
    for _ in range(2):
        status = svc.get_run_status("owner", root["run_id"])
        assert status["state"] == "cancelling" and status["admission_closed"] is True
        assert svc.cancel_run("owner", root["run_id"], "cancel-lost-ack") == ack
        assert ack["applied_at"] is None
    assert native.starts == 1
    with connect() as conn:
        rows = conn.execute("SELECT kind,state,attempts FROM autonomy_outbox WHERE entity_id=%s ORDER BY id",
                            (root["run_id"],)).fetchall()
        assert rows == [{"kind": "root_run", "state": "uncertain", "attempts": 1},
                        {"kind": "cancel_run", "state": "uncertain", "attempts": 1}]
        assert not conn.execute("SELECT 1 FROM autonomy_results").fetchone()
        assert not conn.execute("SELECT 1 FROM autonomy_attempts").fetchone()


def test_append_attempt_usage_accepts_google_agy_and_effort_suffix_model(service):
    """Issue #48: accept google/agy provider provenance and {model}-{effort} suffix, fail closed otherwise."""
    svc, connect, _ = service

    def make_attempt(task_id: str, *, route_model: str, route_effort: str, usage_model: str, provider: str):
        run = admit(svc, task_id=task_id)
        now = datetime.now(timezone.utc)
        aid = str(uuid.uuid4())
        session = str(uuid.uuid4())
        svc.begin_attempt_admission(run["run_id"], aid, 0, 1, now=now)
        svc.record_provider_start(aid, pid=42001, sandbox_id=str(uuid.uuid4()), now=now)
        svc.record_effective_route(
            aid, session_id=session, model=route_model, reasoning_effort=route_effort,
            proof={"runtime_routes": [{"model": route_model, "reasoning_effort": route_effort}], "source": "attempt rollout"},
        )
        evidence = {
            "session_id": session, "index": 0, "model": usage_model,
            "observed_at": now.isoformat(), "usage": {"input_tokens": 100, "output_tokens": 25},
            "source": "agy_executor_json_output",
        }
        ev_raw = json.dumps(evidence, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        ev_hash = hashlib.sha256(ev_raw).hexdigest()
        call = {
            "invocation_id": hashlib.sha256(f"{aid}:{session}:0".encode()).hexdigest(),
            "provider": provider, "model": usage_model, "observed_at": now.isoformat(),
            "tokens_in": {"value": 100, "unavailable": False, "source": "agy_executor_json_output"},
            "tokens_out": {"value": 25, "unavailable": False, "source": "agy_executor_json_output"},
            "cost_usd": {"value": None, "unavailable": True, "reason": "not_billable", "source": "google_agy_subscription"},
            "quota": [{"quota_bucket": None, "unit": None, "window_start": None, "window_end": None,
                       "consumed": {"value": None, "unavailable": True, "reason": "shared_window",
                                    "source": "google_agy_shared_subscription"}}],
            "evidence_hash": ev_hash, "source": "agy_executor_json_output", "price_version": None,
        }
        receipt = {
            "contract_version": "1.0", "execution_id": str(uuid.uuid4()), "input_sha256": "a" * 64,
            "status": "completed", "session_id": session, "result": "ok", "structured_result": None,
            "task_outcome": "done", "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
            "result_is_partial": False, "error": None,
            "execution_metadata": {
                "receipt_state": "terminal", "receipt_persisted": True, "provider_started": True,
                "provider_process_supervised": True, "provider_process_id": 42001, "provider_exit_code": 0,
                "termination_confirmed": True, "autonomy_usage": [call], "usage_evidence": {ev_hash: evidence},
            },
            "requested_session_id": session, "observed_session_id": session,
        }
        raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        digest = hashlib.sha256(raw).hexdigest()
        b64 = base64.b64encode(raw).decode()
        svc.finish_provider_attempt(
            aid, disposition="complete", receipt_hash=digest, receipt_body_b64=b64,
            finished_at=now, cleanup_state="reaped", domain_status="done",
        )
        return {"attempt_id": aid, "run_id": run["run_id"], "task_id": task_id, "project_id": "garden", "receipt_hash": digest}, call, digest, b64

    for task_id, usage_model, provider, should_pass in (
        ("agy-base-google", "gemini-4-neon", "google", True),
        ("agy-suffix-agy", "gemini-4-neon-low", "agy", True),
        ("agy-suffix-openai-legacy", "gemini-4-neon-low", "openai", True),
        ("agy-wrong-effort", "gemini-4-neon-high", "google", False),
        ("agy-wrong-model", "gemini-4-carbon-low", "google", False),
        ("agy-forged-provider", "gemini-4-neon", "evil_provider", False),
    ):
        att, call, dig, b64 = make_attempt(task_id, route_model="gemini-4-neon", route_effort="low",
                                           usage_model=usage_model, provider=provider)
        if should_pass:
            svc.append_attempt_usage(att, [call], receipt_hash=dig, receipt_body_b64=b64)
            svc.append_attempt_usage(att, [call], receipt_hash=dig, receipt_body_b64=b64)
            with connect() as conn:
                row = conn.execute("SELECT provider, model FROM autonomy_usage WHERE invocation_id=%s",
                                   (call["invocation_id"],)).fetchone()
                assert row == {"provider": provider, "model": usage_model}
        else:
            with pytest.raises(GatewayError):
                svc.append_attempt_usage(att, [call], receipt_hash=dig, receipt_body_b64=b64)
