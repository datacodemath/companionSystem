"""Isolated PostgreSQL qualification of interrupted terminal publisher recovery,
restart, duplicate/conflicting callbacks, concurrent replay, and cancellation fencing.
"""
from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import json
import os
from types import SimpleNamespace
import uuid

import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_store import PostgresAutonomyService


_MODEL_PATH = os.environ.get(
    "AUTONOMY_TASK_MODELS",
    "/home/agent/work/autonomy-pinned-checkout/io_models.py",
)
_SPEC = importlib.util.spec_from_file_location("autonomy_canonical_io_models_tpr", _MODEL_PATH)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
CanonicalTaskInput = _MODULE.TaskInput
CanonicalTaskOutput = _MODULE.TaskOutput
TaskStatus = _MODULE.TaskStatus


def _canonical_hash(obj) -> str:
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def _make_terminal_receipt(run_id: str, attempt_id: str, summary: str = "Completed cleanly") -> tuple[dict, bytes, str, str]:
    """Build a valid canonical execution output receipt (OUTPUT_VALIDATOR compliant)."""
    session_id = f"session-{run_id[:8]}"
    receipt = {
        "contract_version": "1.0",
        "execution_id": str(uuid.uuid4()),
        "input_sha256": "a" * 64,
        "status": "completed",
        "session_id": session_id,
        "requested_session_id": session_id,
        "observed_session_id": session_id,
        "result": summary,
        "structured_result": None,
        "task_outcome": "done",
        "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
        "result_is_partial": False,
        "error": None,
        "execution_metadata": {
            "receipt_state": "terminal",
            "receipt_persisted": True,
            "run_id": run_id,
            "attempt_id": attempt_id,
            "provider_started": True,
            "provider_process_supervised": True,
            "provider_process_id": 12345,
            "provider_exit_code": 0,
            "cleanup_confirmed": True,
            "termination_confirmed": True,
            "observed_model": "gpt-6.2-sol",
            "observed_provider": "openai",
            "autonomy_usage": [],
            "usage_evidence": {},
        },
    }
    raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    b64 = base64.b64encode(raw).decode("ascii")
    return receipt, raw, digest, b64


@pytest.fixture
def pg_service():
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    schema = "autonomy_tpr_" + uuid.uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        conn = psycopg.connect(dsn, row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn

    svc = PostgresAutonomyService(
        connect,
        canonical_task_model=CanonicalTaskInput,
        canonical_output_model=CanonicalTaskOutput,
        fixture_receipts_allowed=False,
    )
    svc.bootstrap()
    route = {
        "default_model": "gpt-6.2-sol",
        "default_reasoning_effort": "low",
        "allowed_routes": [{"model": "gpt-6.2-sol", "reasoning_effort": "low"}],
        "profile_modes": {"trace": "workbench"},
    }
    svc.seed_project("project-tpr", "isolated", "Synthetic TPR test project", {"goal": "test"}, route_policy=route)
    svc.grant_project(
        "owner",
        "project-tpr",
        ["submit", "spawn", "read", "metrics", "checkpoint", "schedule", "cancel"],
        ["trace"],
    )
    try:
        yield svc, connect
    finally:
        with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def _admit_and_commit_terminal_turn(svc: PostgresAutonomyService, connect):
    """Admit a run, persist a verified terminal attempt, and commit a DONE turn (before commit_result)."""
    task_id = f"tpr-task-{uuid.uuid4().hex[:8]}"
    task_input = {
        "task_id": task_id,
        "parent_id": None,
        "hydration_mode": "workbench",
        "objective": "Synthetic terminal publisher recovery test",
        "context": [],
        "repository": "datacodemath/companions-platform-private",
        "branch": "work/autonomy-terminal-publisher-recovery",
        "base_commit": "723be68e4a9ab51b977380569f2307eab65f7731",
        "allowed_actions": ["Run isolated synthetic test"],
        "constraints": ["No live actions"],
        "time_limit_minutes": 10,
        "deliverable": "Synthetic output",
        "acceptance_criteria": ["Verified terminal receipt"],
    }
    canonical_task = CanonicalTaskInput.model_validate(task_input)
    admitted = svc.submit_task(
        "owner",
        "project-tpr",
        "trace",
        canonical_task,
        f"idem-{task_id}",
        1,
    )
    run_id = admitted["run_id"]
    attempt_id = str(uuid.uuid4())
    activity_id = f"act-{uuid.uuid4().hex[:8]}"
    coordinator_id = f"coord-{uuid.uuid4().hex[:8]}"

    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
            (coordinator_id, run_id),
        )
        conn.execute(
            "INSERT INTO autonomy_turn_admissions(run_id,turn,root_run_id,attempt_id,state,turn_counted,provider_observed) "
            "VALUES(%s,0,%s,%s,'launched',true,true)",
            (run_id, run_id, attempt_id),
        )

    svc.start_attempt(
        {
            "attempt_id": attempt_id,
            "run_id": run_id,
            "turn": 0,
            "attempt_no": 1,
            "native_activity_id": activity_id,
            "observed_profile": "limo",
            "profile_mode": "workbench",
            "hydration_mode": "workbench",
            "sandbox_id": "synthetic-sandbox",
            "requested_route": "gpt-6.2-sol/low",
            "cleanup_state": "prepared",
        }
    )

    from datetime import datetime, timedelta, timezone
    receipt, raw_bytes, receipt_hash, receipt_b64 = _make_terminal_receipt(run_id, attempt_id)
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_attempts SET provider_started=true, provider_pid=12345, "
            "provider_session_id=%s, effective_route_verified=true WHERE attempt_id=%s",
            (receipt["session_id"], attempt_id),
        )
    svc.finish_provider_attempt(
        attempt_id,
        disposition="complete",
        receipt_hash=receipt_hash,
        receipt_body_b64=receipt_b64,
        finished_at=datetime.now(timezone.utc),
        cleanup_state="cleaned",
        domain_status="done",
    )

    output = CanonicalTaskOutput(
        task_id=task_id,
        status=TaskStatus.DONE,
        summary="Durable terminal output before commit_result",
        changes=["Synthetic change"],
        evidence=[{"description": "Synthetic receipt", "reference": f"sha256:{receipt_hash}", "verified": True}],
    )
    envelope = SimpleNamespace(
        run_id=run_id,
        root_run_id=run_id,
        project_id="project-tpr",
        task_id=task_id,
        depth=0,
        turn=0,
    )
    canonical_task = CanonicalTaskInput.model_validate(task_input)
    svc.commit_turn(envelope, canonical_task, output, receipt_hash)

    with connect() as conn:
        deadline = conn.execute(
            "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_id,)
        ).fetchone()["deadline_at"]
    replay_req = {
        "project_id": "project-tpr",
        "task_id": task_id,
        "run_id": run_id,
        "root_run_id": run_id,
        "turn": 0,
        "depth": 0,
        "result_refs": [],
        "deadline_at": deadline.isoformat(),
        "attempt_id": attempt_id,
        "activity_id": activity_id,
        "coordinator_run_id": coordinator_id,
    }
    return {
        "run_id": run_id,
        "task_id": task_id,
        "attempt_id": attempt_id,
        "activity_id": activity_id,
        "coordinator_id": coordinator_id,
        "output": output.model_dump(mode="json"),
        "receipt": receipt,
        "receipt_hash": receipt_hash,
        "receipt_b64": receipt_b64,
        "envelope": envelope,
        "replay_req": replay_req,
        "deadline": deadline,
    }


def test_crash_before_commit_result_fences_replay_and_recovers_authoritatively(pg_service):
    """Interruption after finish_provider_attempt + commit_turn and before commit_result:
    1. _load_committed_turn_replay fails closed (indeterminate).
    2. Authoritative reconciliation via commit_result with exact durable receipt publishes terminal state.
    3. Subsequent _load_committed_turn_replay succeeds idempotently with zero duplicate execution.
    """
    svc, connect = pg_service
    ctx = _admit_and_commit_terminal_turn(svc, connect)

    # 1. Before commit_result: replay must fail closed.
    with pytest.raises(GatewayError, match="terminal turn has not been authoritatively published"):
        svc.load_turn_context(ctx["replay_req"])

    # 2. Authoritative reconciliation publishes the exact durable receipt and TaskOutput.
    published_hash = svc.commit_result(
        ctx["run_id"],
        ctx["output"],
        ctx["receipt"],
        receipt_body_b64=ctx["receipt_b64"],
    )
    assert published_hash == ctx["receipt_hash"]

    # 3. After reconciliation, load_turn_context returns committed_turn_replay idempotently.
    replayed = svc.load_turn_context(ctx["replay_req"])["committed_turn_replay"]
    assert replayed["receipt_ref"] == ctx["receipt_hash"]
    assert replayed["task_output"] == ctx["output"]
    assert replayed["output_hash"] == _canonical_hash(ctx["output"])


def test_duplicate_callback_idempotent_and_conflicting_output_rejected(pg_service):
    """ACK loss / duplicate callback after commit_result:
    1. Identical (task_output, receipt) replay returns receipt_hash idempotently.
    2. Conflicting task_output with the SAME receipt_hash MUST fail closed with conflict.
    3. Conflicting receipt_hash MUST fail closed with conflict.
    """
    svc, connect = pg_service
    ctx = _admit_and_commit_terminal_turn(svc, connect)

    h1 = svc.commit_result(
        ctx["run_id"], ctx["output"], ctx["receipt"], receipt_body_b64=ctx["receipt_b64"]
    )
    assert h1 == ctx["receipt_hash"]

    # 1. Exact duplicate callback is idempotent.
    h2 = svc.commit_result(
        ctx["run_id"], ctx["output"], ctx["receipt"], receipt_body_b64=ctx["receipt_b64"]
    )
    assert h2 == ctx["receipt_hash"]

    # 2. Conflicting task_output with the SAME receipt_hash must fail closed (never silently accept).
    tampered_output = dict(ctx["output"], summary="Tampered conflicting summary")
    with pytest.raises(GatewayError, match="immutable|conflict"):
        svc.commit_result(
            ctx["run_id"], tampered_output, ctx["receipt"], receipt_body_b64=ctx["receipt_b64"]
        )

    # 3. Conflicting receipt_hash must fail closed.
    other_receipt, _raw, _other_hash, other_b64 = _make_terminal_receipt(
        ctx["run_id"], ctx["attempt_id"], summary="Different receipt body"
    )
    with pytest.raises(GatewayError, match="terminal receipt is immutable"):
        svc.commit_result(
            ctx["run_id"], ctx["output"], other_receipt, receipt_body_b64=other_b64
        )


def test_concurrent_commit_result_replay_is_serialized_and_idempotent(pg_service):
    """Concurrent duplicate commit_result callbacks serialize cleanly with one immutable row."""
    svc, connect = pg_service
    ctx = _admit_and_commit_terminal_turn(svc, connect)

    def _call(_idx):
        return svc.commit_result(
            ctx["run_id"], ctx["output"], ctx["receipt"], receipt_body_b64=ctx["receipt_b64"]
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_call, range(4)))

    assert results == [ctx["receipt_hash"]] * 4
    with connect() as conn:
        count = conn.execute(
            "SELECT count(*) AS n FROM autonomy_results WHERE run_id=%s", (ctx["run_id"],)
        ).fetchone()["n"]
    assert count == 1


def test_cancellation_during_interruption_window_fences_late_commit_result(pg_service):
    """If the run is cancelled after commit_turn and before commit_result:
    1. Late commit_result preserves evidence in autonomy_late_results without transitioning run to succeeded.
    2. lookup_turn_commit remains fenced.
    """
    svc, connect = pg_service
    ctx = _admit_and_commit_terminal_turn(svc, connect)

    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_runs SET state='cancelled', admission_closed=true WHERE run_id=%s",
            (ctx["run_id"],),
        )

    late_hash = svc.commit_result(
        ctx["run_id"], ctx["output"], ctx["receipt"], receipt_body_b64=ctx["receipt_b64"]
    )
    assert late_hash == ctx["receipt_hash"]

    with connect() as conn:
        run_row = conn.execute(
            "SELECT state, receipt_hash FROM autonomy_runs WHERE run_id=%s", (ctx["run_id"],)
        ).fetchone()
        late_row = conn.execute(
            "SELECT receipt_hash, reason FROM autonomy_late_results WHERE run_id=%s", (ctx["run_id"],)
        ).fetchone()
        res_count = conn.execute(
            "SELECT count(*) AS n FROM autonomy_results WHERE run_id=%s", (ctx["run_id"],)
        ).fetchone()["n"]

    assert run_row["state"] == "cancelled"
    assert late_row["receipt_hash"] == ctx["receipt_hash"]
    assert late_row["reason"] == "cancelled"
    assert res_count == 0

    with pytest.raises(GatewayError):
        svc.load_turn_context(ctx["replay_req"])


def test_uncertain_cleanup_remains_fenced_even_with_committed_turn(pg_service):
    """If cleanup_verified is False (uncertain external effect), load_turn_context stays fenced."""
    svc, connect = pg_service
    ctx = _admit_and_commit_terminal_turn(svc, connect)

    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_attempts SET cleanup_verified=false WHERE attempt_id=%s",
            (ctx["attempt_id"],),
        )

    with pytest.raises(GatewayError, match="verified terminal attempt evidence"):
        svc.load_turn_context(ctx["replay_req"])
