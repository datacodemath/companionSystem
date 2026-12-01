import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from test_autonomy_store import service, admit, task
from profile_os.autonomy_budgets import RootBudgetGuard as Guard
from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_store import canonical_hash


def prepare(service):
    svc, connect, *_ = service
    root = admit(svc)
    with connect() as conn:
        Guard.bootstrap(conn)
        Guard.register_root(conn, root["run_id"])
    return connect, root


def child(connect, root, number):
    run = str(uuid4())
    tid = "budget-child-" + str(number)
    payload = task(tid, root["task_id"])
    with connect() as conn:
        conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
            "VALUES(%s,'garden',%s,'trace',%s,%s)", (tid, root["task_id"], json.dumps(payload), canonical_hash(payload)))
        conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin) "
            "VALUES(%s,%s,'garden',%s,%s,1,'queued','agent_spawn')", (run, tid, root["run_id"], root["run_id"]))
    return run


def test_siblings_share_one_atomic_turn_ceiling(service):
    connect, root = prepare(service)
    children = [child(connect, root, i) for i in range(2)]
    with connect() as conn:
        conn.execute("UPDATE autonomy_root_budgets SET turns_used=63")
    barrier = Barrier(2)
    def invoke(run):
        barrier.wait()
        try:
            with connect() as conn:
                attempt=str(uuid4())
                Guard.admit_turn(conn, run, 0, attempt)
                Guard.mark_launched(conn, attempt)
                return True
        except GatewayError as exc:
            return exc.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(invoke, children))
    assert results.count(True) == 1 and results.count("budget_exhausted") == 1
    with connect() as conn:
        assert conn.execute("SELECT turns_used FROM autonomy_root_budgets").fetchone()["turns_used"] == 64


def test_verified_not_started_retries_have_two_attempt_limit_one_turn(service):
    connect, root = prepare(service)
    for i in range(2):
        attempt = str(uuid4())
        with connect() as conn:
            assert Guard.admit_turn(conn, root["run_id"], 0, attempt)["new"] is True
            Guard.finish(conn, attempt, disposition="not_started_failed", receipt_hash="a" * 64)
    with pytest.raises(GatewayError) as error, connect() as conn:
        Guard.admit_turn(conn, root["run_id"], 0, str(uuid4()))
    assert error.value.code == "budget_exhausted"
    with connect() as conn:
        assert conn.execute("SELECT turns_used FROM autonomy_root_budgets").fetchone()["turns_used"] == 0


def test_possible_launch_is_fenced_for_reconciliation(service):
    connect, root = prepare(service)
    attempt = str(uuid4())
    with connect() as conn:
        Guard.admit_turn(conn, root["run_id"], 0, attempt)
        Guard.mark_launched(conn, attempt)
    with connect() as conn:
        duplicate = Guard.admit_turn(conn, root["run_id"], 0, str(uuid4()))
        assert duplicate["new"] is False and duplicate["attempt_id"] == attempt
    with pytest.raises(GatewayError) as error, connect() as conn:
        Guard.finish(conn, attempt, disposition="not_started_failed", receipt_hash="a" * 64)
    assert error.value.code == "indeterminate"


def test_expired_root_and_cancelled_run_cannot_admit(service):
    connect, root = prepare(service)
    with connect() as conn:
        conn.execute("UPDATE autonomy_root_budgets SET deadline_at=now()-interval '1 second'")
    with pytest.raises(GatewayError) as error, connect() as conn:
        Guard.admit_turn(conn, root["run_id"], 0, str(uuid4()))
    assert error.value.code == "budget_exhausted"
    with connect() as conn:
        conn.execute("UPDATE autonomy_root_budgets SET deadline_at=now()+interval '1 minute'")
        conn.execute("UPDATE autonomy_runs SET admission_closed=true")
    with pytest.raises(GatewayError) as error, connect() as conn:
        Guard.check_child_admission(conn, root["run_id"])
    assert error.value.code == "conflict"


def test_completion_requires_actual_start_and_verified_terminal_receipt(service):
    connect, root=prepare(service)
    attempt=str(uuid4())
    with connect() as conn:
        Guard.admit_turn(conn,root["run_id"],0,attempt)
    with pytest.raises(GatewayError), connect() as conn:
        Guard.finish(conn,attempt,disposition="complete",receipt_hash="a"*64,terminal_receipt_verified=True)
    with connect() as conn:
        Guard.mark_launched(conn,attempt)
        Guard.observe_provider_start(conn,attempt)
    with pytest.raises(GatewayError), connect() as conn:
        Guard.finish(conn,attempt,disposition="complete",receipt_hash="a"*64)
    with connect() as conn:
        Guard.finish(conn,attempt,disposition="complete",receipt_hash="a"*64,terminal_receipt_verified=True)


def test_proven_failed_spawn_releases_only_its_pending_turn_count(service):
    connect,root=prepare(service)
    attempt=str(uuid4())
    with connect() as conn:
        Guard.admit_turn(conn,root["run_id"],0,attempt)
        Guard.mark_launched(conn,attempt)
        Guard.finish(conn,attempt,disposition="not_started_failed",receipt_hash="a"*64,
                     terminal_receipt_verified=True,verified_not_started=True)
        assert conn.execute("SELECT turns_used FROM autonomy_root_budgets").fetchone()["turns_used"]==0
        assert Guard.admit_turn(conn,root["run_id"],0,str(uuid4()))["new"] is True
