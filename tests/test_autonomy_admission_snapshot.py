"""PostgreSQL tests for stable, short-lived list_runs admission snapshots."""
from __future__ import annotations

import hashlib
import base64
import hmac
import importlib.util
import json
import os
import uuid
from pathlib import Path

import pytest
psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row
import pytest

from profile_os.autonomy_store import PostgresAutonomyService
from profile_os.autonomy_mcp import GatewayError

_MODEL_PATH = os.environ.get("AUTONOMY_TASK_MODELS", "/home/agent/work/task-system-autonomy-executor/io_models.py")
_SPEC = importlib.util.spec_from_file_location("admission_snapshot_io_models", _MODEL_PATH)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)


@pytest.fixture
def service():
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    schema = "admission_snapshot_" + uuid.uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        conn = psycopg.connect(dsn, row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn

    svc = PostgresAutonomyService(connect,
        canonical_task_model=_MODULE.TaskInput,
        canonical_output_model=_MODULE.TaskOutput,
        fixture_receipts_allowed=True)
    svc.bootstrap()
    route = {"default_model": "gpt-5.6-luna", "default_reasoning_effort": "medium",
             "allowed_routes": [{"model": "gpt-5.6-luna", "reasoning_effort": "medium"}],
             "profile_modes": {"trace": "conversation"}}
    for project, objective in (("garden", "Write a scene"), ("other", "Other project")):
        svc.seed_project(project, "isolated", objective, {"goal": objective}, route_policy=route)
    svc.grant_project("owner", "garden", ["submit", "read"], ["trace"])
    svc.grant_project("owner", "other", ["submit", "read"], ["trace"])
    try:
        yield svc, connect, dsn, schema
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


def _task(task_id: str) -> dict:
    return {"task_id": task_id, "parent_id": None, "objective": "write",
            "repository": "https://example.test/repo", "branch": "main",
            "deliverable": "script", "acceptance_criteria": ["complete"]}


def _admit(svc, project: str, task_id: str):
    task = _MODULE.TaskInput.model_validate(_task(task_id))
    return svc.submit_task("owner", project, "trace", task, "key-" + task_id, 1)


def _insert_pending_run(conn, project: str, label: str) -> str:
    """Insert a minimal valid logical run in the caller's still-open transaction."""
    run_id = str(uuid.uuid4())
    task_id = "pending-task-" + label
    body = json.dumps({"task_id": task_id, "objective": "pending"}, sort_keys=True)
    digest = hashlib.sha256(body.encode()).hexdigest()
    conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,persona,canonical_input,canonical_input_hash) "
                 "VALUES(%s,%s,'trace',%s,%s)", (task_id, project, body, digest))
    conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,project_version_read,state,origin) "
                 "VALUES(%s,%s,%s,%s,1,'accepted','direct')", (run_id, task_id, project, run_id))
    return run_id


def test_list_runs_uses_pg_visibility_snapshot_with_fresh_rows(service, monkeypatch):
    monkeypatch.setenv("AUTONOMY_CURSOR_KEY", "synthetic-admission-snapshot-key-not-a-credential")
    svc, connect, _, _ = service
    members = [_admit(svc, "garden", f"member-{i}")["run_id"] for i in range(4)]
    foreign = _admit(svc, "other", "foreign-project")["run_id"]
    svc.grant_project("different-caller", "garden", ["read"], ["trace"])
    tied = "2026-12-01T12:00:00+00:00"
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET accepted_at=%s WHERE project_id='garden'", (tied,))

    # Assign the transaction ID before page one and keep it active. It began
    # before the first page, and its DEFAULT now() accepted_at is earlier than
    # the clock cutoff, but it does not commit until after that page.
    pending = connect()
    try:
        pending.execute("SELECT pg_current_xact_id()")
        page = svc.list_runs("owner", project_id="garden", limit=1)
        cursor = page["next_cursor"]
        assert cursor
        decoded = base64.urlsafe_b64decode(cursor + "=" * ((4-len(cursor)%4)%4))
        raw, mac = decoded[:-32], decoded[-32:]
        # An older timestamp-only reader must reject this v2 cursor, even
        # while the configured signing key is unchanged across rollback.
        legacy_mac = hmac.new(svc._cursor_key(), raw, hashlib.sha256).digest()
        assert not hmac.compare_digest(mac, legacy_mac)
        legacy_signed = base64.urlsafe_b64encode(raw + legacy_mac).decode().rstrip("=")
        with pytest.raises(GatewayError, match="cursor"):
            svc.list_runs("owner", project_id="garden", limit=1, cursor=legacy_signed)
        with pytest.raises(GatewayError, match="cursor"):
            svc.list_runs("different-caller", project_id="garden", limit=1, cursor=cursor)
        with pytest.raises(GatewayError, match="cursor"):
            svc.list_runs("owner", project_id="garden", state="failed", limit=1, cursor=cursor)

        pending_id = _insert_pending_run(pending, "garden", "late-commit")
        pending.commit()
    finally:
        pending.close()

    # Existing membership survives a normal mutable state update, and the
    # later page returns that latest state.
    page_one_ids = {row["run_id"] for row in page["items"]}
    changed = next(run_id for run_id in members if run_id not in page_one_ids)
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='failed' WHERE run_id=%s", (changed,))

    rows = list(page["items"])
    while cursor:
        next_page = svc.list_runs("owner", project_id="garden", limit=1, cursor=cursor)
        assert next_page["admission_snapshot_at"] == page["admission_snapshot_at"]
        rows.extend(next_page["items"])
        cursor = next_page["next_cursor"]
    ids = [row["run_id"] for row in rows]
    assert ids == sorted(members)
    assert pending_id not in ids
    assert foreign not in ids
    assert all("membership_snapshot" not in row and "admission_xid" not in row for row in rows)
    assert next(row for row in rows if row["run_id"] == changed)["state"] == "failed"


def test_bootstrap_backfills_preexisting_runs_under_migration(service):
    svc, connect, _, _ = service
    # Model the pre-migration table while retaining a real preexisting row.
    with connect() as conn:
        conn.execute("ALTER TABLE autonomy_runs DROP COLUMN admission_xid")
    legacy = _admit(svc, "garden", "legacy-before-migration")["run_id"]
    svc.bootstrap()
    with connect() as conn:
        row = conn.execute("SELECT admission_xid IS NOT NULL AS populated, "
                           "pg_typeof(admission_xid)::text AS xid_type FROM autonomy_runs WHERE run_id=%s",
                           (legacy,)).fetchone()
    assert row == {"populated": True, "xid_type": "xid8"}
    assert legacy in [item["run_id"] for item in svc.list_runs("owner", project_id="garden")["items"]]
    status = svc.get_run_status("owner", legacy)
    assert "admission_xid" not in status

    # A new row uses the default after migration. Repeated owner bootstrap
    # must preserve the immutable transaction IDs for both rows.
    new_run = _admit(svc, "garden", "after-migration")["run_id"]
    with connect() as conn:
        before = conn.execute("SELECT run_id,admission_xid FROM autonomy_runs "
                              "WHERE run_id IN (%s,%s) ORDER BY run_id", (legacy, new_run)).fetchall()
    assert len(before) == 2 and all(row["admission_xid"] is not None for row in before)
    svc.bootstrap()
    with connect() as conn:
        after = conn.execute("SELECT run_id,admission_xid FROM autonomy_runs "
                             "WHERE run_id IN (%s,%s) ORDER BY run_id", (legacy, new_run)).fetchall()
    assert after == before
