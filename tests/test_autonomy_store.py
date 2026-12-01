"""PostgreSQL integration tests; configure AUTONOMY_TEST_DATABASE_URL to run."""
from __future__ import annotations

import hashlib
import importlib.util
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row
import pytest

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_store import PostgresAutonomyService

_MODEL_PATH=os.environ.get("AUTONOMY_TASK_MODELS", "/home/agent/work/task-system-autonomy-executor/io_models.py")
_SPEC=importlib.util.spec_from_file_location("autonomy_canonical_io_models",_MODEL_PATH)
_MODULE=importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
CanonicalTaskInput=_MODULE.TaskInput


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
        turn_capability_verifier=lambda principal,parent,cap: {
            "capability_id":"cap-1","turn_id":1} if (principal,parent,cap)==("owner","parent","valid") else None)
    svc.bootstrap(); svc.bootstrap()
    svc.seed_project("garden","isolated","Write a scene",{"goal":"write"})
    svc.grant_project("owner","garden",["submit","spawn","read","metrics","checkpoint","schedule"],["trace","actor"])
    try:
        yield svc, connect, schema
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


def task(task_id="root", parent_id=None):
    return {"task_id":task_id,"parent_id":parent_id,"objective":"write","repository":"https://example.test/repo",
            "branch":"main","deliverable":"script","acceptance_criteria":["complete"]}


def admit(svc, key="key", task_id="root", objective="write"):
    parsed=CanonicalTaskInput.model_validate({**task(task_id),"objective":objective})
    return svc.submit_task("owner","garden","trace",parsed,key,1)


def test_idempotent_admission_and_changed_payload_conflict(service):
    svc,connect,_=service
    first=admit(svc)
    second=admit(svc)
    assert first==second and first["state"]=="accepted"
    with pytest.raises(GatewayError,match="different arguments"):
        admit(svc,objective="changed")
    with connect() as conn:
        assert conn.execute("select count(*) n from autonomy_runs").fetchone()["n"]==1
        assert conn.execute("select count(*) n from autonomy_outbox").fetchone()["n"]==1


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


def test_result_artifact_and_terminal_receipt_are_immutable(service):
    svc,connect,_=service
    run=admit(svc)
    body=b"A complete scene."
    digest=hashlib.sha256(body).hexdigest()
    receipt={"attempt":"trusted"}
    receipt_hash=svc.commit_result(run["run_id"],{"task_id":"root","status":"done","summary":"finished","evidence":[{"verified":True}]},receipt,
                                   [{"body":body,"digest":digest,"media_type":"text/plain"}])
    assert svc.get_result("owner",run["run_id"],digest)["body_b64"]
    assert svc.commit_result(run["run_id"],{"task_id":"root"},receipt)==receipt_hash
    with pytest.raises(GatewayError,match="immutable"):
        svc.commit_result(run["run_id"],{"task_id":"root"},{"attempt":"other"})
    with connect() as conn:
        assert conn.execute("select state from autonomy_runs").fetchone()["state"]=="succeeded"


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
    attempt={"attempt_id":aid,"run_id":run["run_id"],"task_id":"root","project_id":"garden"}
    svc.append_attempt_usage(attempt,[invocation]); svc.append_attempt_usage(attempt,[invocation])
    result=svc.get_metrics("owner",project_id="garden")
    assert len(result["runs"])==1 and result["runs"][0]["attempts"][0]["usage"][0]["invocation_id"]=="call-1"
    grouped=svc.get_metrics("owner",project_id="garden",group_by=["provider"])
    assert grouped["groups"][0]["metrics"]["tokens_in"]["total"]==10
    conflicting={**invocation,"tokens_in":{"value":99,"unavailable":False,"source":"receipt"}}
    with pytest.raises(GatewayError,match="conflicts"):
        svc.append_attempt_usage(attempt,[conflicting])
