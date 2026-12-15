"""Focused offline reproduction for historical AT-TRACE artifact publication HTTP 500.

Separates historical receipt evidence (evaluator 2905e5d1-5732-5f1d-85a1-da80f2ce090e)
from reproduced behavior on pinned base 19145c192f024cd2edb9873ed4a0a9bd812683b3.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import uuid
from datetime import datetime, timezone

import pytest
psycopg = pytest.importorskip("psycopg")
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from profile_os.autonomy_mcp import build_turn_broker_gateway
from profile_os.autonomy_runtime import _create_autonomy_mcp_app
from profile_os.autonomy_store import PostgresAutonomyService

_MODEL_PATH = os.environ.get("AUTONOMY_TASK_MODELS", "/home/agent/work/autonomy-pinned-checkout/io_models.py")
_SPEC = importlib.util.spec_from_file_location("autonomy_canonical_io_models_repro", _MODEL_PATH)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
CanonicalTaskInput = _MODULE.TaskInput


@pytest.fixture
def isolated_service():
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    schema = "autonomy_repro_" + uuid.uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        return psycopg.connect(dsn, options=f"-c search_path={schema}", row_factory=dict_row)

    svc = PostgresAutonomyService(connect, canonical_task_model=CanonicalTaskInput)
    svc.bootstrap()
    try:
        yield svc, connect
    finally:
        with psycopg.connect(dsn, autocommit=True) as admin:
            admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def _task(task_id: str, parent_id: str | None = None) -> CanonicalTaskInput:
    return CanonicalTaskInput(
        task_id=task_id,
        parent_id=parent_id,
        hydration_mode="workbench",
        objective="Synthetic offline artifact publication reproduction",
        context=[],
        repository="datacodemath/companions-platform-private",
        branch="work/trace-artifact-publication-reproduction",
        base_commit="19145c192f024cd2edb9873ed4a0a9bd812683b3",
        allowed_actions=["inspect"],
        constraints=["offline only"],
        time_limit_minutes=5,
        deliverable="synthetic",
        acceptance_criteria=["offline"],
    )


def _setup_evaluator_fixture(svc: PostgresAutonomyService, connect, monkeypatch):
    route = {
        "default_model": "synthetic",
        "default_reasoning_effort": "low",
        "allowed_routes": [{"model": "synthetic", "reasoning_effort": "low"}],
        "profile_modes": {"trace": "workbench", "rita": "editor"},
    }
    svc.seed_project("trace-repro", "isolated", "Reproduce artifact publication", {"goal": "repro"}, route_policy=route)
    svc.grant_project("owner", "trace-repro", ["submit", "spawn", "read", "metrics", "checkpoint", "schedule", "cancel"], ["trace", "rita"])
    producer = svc.submit_task("owner", "trace-repro", "trace", _task("producer-rev"), "req-producer", 1)
    evaluator = svc.submit_task("owner", "trace-repro", "rita", _task("evaluator-run"), "req-evaluator", 1)
    foreign = svc.submit_task("owner", "trace-repro", "trace", _task("foreign-assembly"), "req-foreign", 1)

    prod_attempt = str(uuid.uuid4())
    eval_attempt = str(uuid.uuid4())
    eval_session = "eval-session-" + uuid.uuid4().hex[:8]

    rev_body = "Revised manuscript body for synthetic AT-TRACE evaluation."
    rev_digest = hashlib.sha256(rev_body.encode("utf-8")).hexdigest()
    foreign_body = "Unscoped assembly artifact outside declared dependency scope."
    foreign_digest = hashlib.sha256(foreign_body.encode("utf-8")).hexdigest()

    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='succeeded' WHERE run_id IN (%s, %s)",
                     (producer["run_id"], foreign["run_id"]))
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s",
                     (evaluator["run_id"],))
        conn.execute(
            "INSERT INTO autonomy_dependencies(consumer_run_id, producer_run_id, result_hash, consumed_turn) VALUES(%s, %s, %s, 0)",
            (evaluator["run_id"], producer["run_id"], rev_digest),
        )

    svc.start_attempt({
        "attempt_id": prod_attempt,
        "run_id": producer["run_id"],
        "turn": 0,
        "attempt_no": 1,
        "observed_profile": "trace",
        "profile_mode": "workbench",
        "hydration_mode": "workbench",
        "sandbox_id": "prod-sandbox",
        "provider_session_id": "prod-session",
        "requested_route": "synthetic/offline",
        "started_at": datetime.now(timezone.utc),
        "cleanup_state": "active",
        "provider_started": True,
        "effective_route_verified": True,
    })
    svc.start_attempt({
        "attempt_id": eval_attempt,
        "run_id": evaluator["run_id"],
        "turn": 0,
        "attempt_no": 1,
        "observed_profile": "rita",
        "profile_mode": "editor",
        "hydration_mode": "editor",
        "sandbox_id": "eval-sandbox",
        "provider_session_id": eval_session,
        "requested_route": "synthetic/offline",
        "started_at": datetime.now(timezone.utc),
        "cleanup_state": "active",
        "provider_started": True,
        "effective_route_verified": True,
    })

    with connect() as conn:
        conn.execute(
            "INSERT INTO autonomy_artifacts(project_id, digest, run_id, media_type, body, metadata) "
            "VALUES(%s, %s, %s, %s, %s, %s)",
            ("trace-repro", rev_digest, producer["run_id"], "text/markdown", rev_body.encode("utf-8"),
             json.dumps({"stage": "revision"})),
        )
        conn.execute(
            "INSERT INTO autonomy_stage_evidence(run_id, attempt_id, stage, digest, inputs, detail) "
            "VALUES(%s, %s, 'revision', %s, %s, %s)",
            (producer["run_id"], prod_attempt, rev_digest, json.dumps([]),
             json.dumps({"change_log": [{"change": "tightened scene", "decision": "accepted", "note": "ok"}]})),
        )
        conn.execute(
            "INSERT INTO autonomy_turn_result_refs(run_id, turn, producer_run_id, digest, output_hash) "
            "VALUES(%s, 0, %s, %s, %s)",
            (evaluator["run_id"], producer["run_id"], rev_digest, rev_digest),
        )
        # Foreign artifact exists in same project, but NOT in evaluator's declared dependencies or turn refs
        conn.execute(
            "INSERT INTO autonomy_artifacts(project_id, digest, run_id, media_type, body, metadata) "
            "VALUES(%s, %s, %s, %s, %s, %s)",
            ("trace-repro", foreign_digest, foreign["run_id"], "text/markdown", foreign_body.encode("utf-8"),
             json.dumps({"stage": "draft"})),
        )

    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "test-only-trace-repro-key")
    token = svc.open_turn_capability(
        "owner", evaluator["run_id"], 0, eval_session, attempt_id=eval_attempt
    )
    app = _create_autonomy_mcp_app(
        gateway=build_turn_broker_gateway(svc, CanonicalTaskInput),
        broker_only=True,
    )
    return {
        "app": app,
        "token": token,
        "evaluator_run_id": evaluator["run_id"],
        "producer_run_id": producer["run_id"],
        "foreign_run_id": foreign["run_id"],
        "rev_digest": rev_digest,
        "foreign_digest": foreign_digest,
    }


def _rpc_publish(client: TestClient, token: str, args: dict, req_id: int = 1):
    return client.post(
        "/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": "publish_artifact", "arguments": args},
        },
    )


def test_authorized_evaluation_publish_and_scope_denials_return_200_structured_results(
    isolated_service, monkeypatch
):
    svc, _ = isolated_service
    fx = _setup_evaluator_fixture(svc, _, monkeypatch)

    with TestClient(fx["app"], raise_server_exceptions=False) as client:
        # 1. Authorized evaluation publication succeeds with HTTP 200
        ok = _rpc_publish(
            client,
            fx["token"],
            {
                "run_id": fx["evaluator_run_id"],
                "stage": "evaluation",
                "body": "Evaluation: sufficient.",
                "media_type": "text/markdown",
                "inputs": [fx["rev_digest"]],
                "detail": {
                    "verdict": "sufficient",
                    "locations": [{"location": "L1", "finding": "coherent", "suggestion": "ship"}],
                    "whole_work_hash": fx["rev_digest"],
                },
            },
            req_id=1,
        )
        assert ok.status_code == 200, ok.text
        ok_res = ok.json()["result"]
        assert ok_res["isError"] is False
        assert ok_res["structuredContent"]["run_id"] == fx["evaluator_run_id"]

        # 2. Out-of-scope dependency input is denied cleanly (HTTP 200 JSON-RPC forbidden, NOT HTTP 500)
        denied = _rpc_publish(
            client,
            fx["token"],
            {
                "run_id": fx["evaluator_run_id"],
                "stage": "evaluation",
                "body": "Evaluation citing unscoped foreign artifact.",
                "media_type": "text/markdown",
                "inputs": [fx["foreign_digest"]],
                "detail": {
                    "verdict": "unevaluable",
                    "locations": [{"location": "L1", "finding": "unscoped", "suggestion": "declare dep"}],
                    "whole_work_hash": fx["foreign_digest"],
                },
            },
            req_id=2,
        )
        assert denied.status_code == 200, denied.text
        denied_res = denied.json()["result"]
        assert denied_res["isError"] is True
        assert denied_res["structuredContent"]["error"]["code"] == "forbidden"
        assert "not a scoped immutable reference" in denied_res["structuredContent"]["error"]["detail"]


def test_publish_artifact_invalid_inputs_return_structured_errors_without_writing_artifacts(
    isolated_service, monkeypatch
):
    """Malformed UUID run_id and embedded NUL in JSONB detail return structured invalid_input errors."""
    svc, connect = isolated_service
    fx = _setup_evaluator_fixture(svc, connect, monkeypatch)

    with TestClient(fx["app"], raise_server_exceptions=False) as client:
        # Path A: Non-UUID run_id is rejected at the boundary with structured invalid_input (not HTTP 500)
        bad_uuid = _rpc_publish(
            client,
            fx["token"],
            {
                "run_id": "not-a-valid-uuid",
                "stage": "evaluation",
                "body": "Evaluation body",
                "media_type": "text/markdown",
                "inputs": [fx["rev_digest"]],
                "detail": {
                    "verdict": "sufficient",
                    "locations": [{"location": "L1", "finding": "ok", "suggestion": "none"}],
                    "whole_work_hash": fx["rev_digest"],
                },
            },
            req_id=3,
        )
        assert bad_uuid.status_code == 200, bad_uuid.text
        bad_uuid_res = bad_uuid.json()["result"]
        assert bad_uuid_res["isError"] is True
        assert bad_uuid_res["structuredContent"]["error"]["code"] == "invalid_input"
        assert "UUID" in bad_uuid_res["structuredContent"]["error"]["detail"]

        # Path B: NUL byte in detail string is rejected at the boundary with structured invalid_input (not HTTP 500)
        nul_detail = _rpc_publish(
            client,
            fx["token"],
            {
                "run_id": fx["evaluator_run_id"],
                "stage": "evaluation",
                "body": "Evaluation with NUL in detail",
                "media_type": "text/markdown",
                "inputs": [fx["rev_digest"]],
                "detail": {
                    "verdict": "sufficient",
                    "locations": [{"location": "L1", "finding": "bad\x00char", "suggestion": "clean"}],
                    "whole_work_hash": fx["rev_digest"],
                },
            },
            req_id=4,
        )
        assert nul_detail.status_code == 200, nul_detail.text
        nul_res = nul_detail.json()["result"]
        assert nul_res["isError"] is True
        assert nul_res["structuredContent"]["error"]["code"] == "invalid_input"
        assert "NUL" in nul_res["structuredContent"]["error"]["detail"]

    with connect() as conn:
        art_count = conn.execute(
            "SELECT count(*) AS n FROM autonomy_artifacts WHERE run_id = %s",
            (fx["evaluator_run_id"],),
        ).fetchone()["n"]
        ev_count = conn.execute(
            "SELECT count(*) AS n FROM autonomy_stage_evidence WHERE run_id = %s",
            (fx["evaluator_run_id"],),
        ).fetchone()["n"]
    assert art_count == 0
    assert ev_count == 0


def test_publish_artifact_unexpected_db_error_returns_structured_internal_error_with_correlation(
    isolated_service, monkeypatch
):
    """Unexpected psycopg failures return structured internal_error with correlation ID and no secret leak."""
    svc, connect = isolated_service
    fx = _setup_evaluator_fixture(svc, connect, monkeypatch)

    def _boom(*args, **kwargs):
        raise psycopg.OperationalError("simulated secret_dsn=postgres://user:pass@db/prod failure")

    monkeypatch.setattr(svc, "publish_artifact", _boom)

    with TestClient(fx["app"], raise_server_exceptions=False) as client:
        resp = _rpc_publish(
            client,
            fx["token"],
            {
                "run_id": fx["evaluator_run_id"],
                "stage": "evaluation",
                "body": "Evaluation body",
                "media_type": "text/markdown",
                "inputs": [fx["rev_digest"]],
                "detail": {
                    "verdict": "sufficient",
                    "locations": [{"location": "L1", "finding": "ok", "suggestion": "none"}],
                    "whole_work_hash": fx["rev_digest"],
                },
            },
            req_id=5,
        )
        assert resp.status_code == 200, resp.text
        res = resp.json()["result"]
        assert res["isError"] is True
        err = res["structuredContent"]["error"]
        assert err["code"] == "internal_error"
        assert err.get("error_id")
        assert f"ref: {err['error_id']}" in err["detail"]
        assert "secret_dsn" not in err["detail"]
        assert "postgres://" not in err["detail"]
