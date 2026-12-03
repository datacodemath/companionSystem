from contextlib import nullcontext
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
from itertools import permutations
import json
from pathlib import Path
from uuid import uuid4

from psycopg import IsolationLevel
import pytest

from profile_os.autonomy_metrics import aggregate_usage
from profile_os.autonomy_store import PostgresAutonomyService
from test_autonomy_store import service as postgres_service


SPEC = spec_from_file_location("q3_usage_fixture", Path(__file__).resolve().parents[1]
    / "ops/autonomy-pilot/q3_usage_fixture.py")
fixture = module_from_spec(SPEC)
SPEC.loader.exec_module(fixture)


def _raw_stimuli():
    return [{**stimulus, "invocation_id": name, "project_id": "project", "provider": "openai",
             "task_id": "quota-task" if name == "quota" else "baseline-task",
             "model": "quota-model" if name == "quota" else "baseline-model"}
            for name, stimulus in fixture._stimuli().items()]


def test_q3_checker_preserves_partial_totals_distinct_reasons_and_real_zero():
    a, b, supplemental = _raw_stimuli()
    result = fixture._check_fixture_totals([a, b], [supplemental])
    assert result["baseline"]["invocations"] == 2
    assert result["baseline"]["tokens_in"]["total"] == 15
    assert result["baseline"]["tokens_out"] == {
        "observed_subtotal": 4, "available_count": 1, "unavailable_count": 1, "complete": False, "total": None,
    }
    assert result["baseline"]["cost_usd"]["observed_subtotal"] == "0.02000000"
    quota = {row["reason"]: row for row in result["supplemental"]["quota"]}
    assert set(quota) == {None, "shared_window", "reset_crossed"}
    assert quota[None]["total"] == "0"
    assert quota["shared_window"]["total"] is quota["reset_crossed"]["total"] is None


def test_q3_checker_rejects_repeated_invocations_and_a_false_zero():
    a, b, supplemental = _raw_stimuli()
    with pytest.raises(fixture.QualificationError, match="duplicate persisted invocation"):
        fixture.recompute_groups([a, a], ())
    b["tokens_out"] = fixture._known(0)
    with pytest.raises(fixture.QualificationError, match="output token completeness"):
        fixture._check_fixture_totals([a, b], [supplemental])


def test_q3_independent_groups_partition_every_dimension_order():
    rows = _raw_stimuli()
    for size in range(len(fixture.DIMENSIONS) + 1):
        for dimensions in permutations(fixture.DIMENSIONS, size):
            assert fixture.recompute_groups(rows, dimensions) == fixture._ordered_groups(
                aggregate_usage(rows, list(dimensions)))
    for dimensions in permutations(fixture.DIMENSIONS):
        grouped = fixture.recompute_groups(rows, dimensions)
        assert len(grouped) == 2
        assert all(tuple(group["key"]) == dimensions for group in grouped)
        by_task = {group["key"]["task_id"]: group["metrics"] for group in grouped}
        assert by_task["baseline-task"]["tokens_in"]["total"] == 15
        assert by_task["quota-task"]["tokens_in"]["total"] == 0


def test_failed_attempt_receipt_is_explicitly_a_recorded_fixture():
    run = {"run_id": "run", "task_id": "task", "project_id": "project"}
    attempt, status, call, raw = fixture._recorded_receipt(run, "fixture-model", "B", 2, datetime.now(timezone.utc))
    document = json.loads(raw)
    metadata = document["execution_metadata"]
    assert attempt["attempt_no"] == 2 and attempt["provider_kind"] == "fixture"
    assert status == document["status"] == "failed"
    assert document["session_id"] == attempt["provider_session_id"]
    assert metadata["recorded_usage_fixture"] is True
    assert metadata["provider_kind"] == "fixture"
    assert "provider_process_id" not in metadata
    assert metadata["autonomy_usage"] == [call]
    assert fixture._sha(fixture._json_bytes(metadata["usage_evidence"][call["evidence_hash"]])) == call["evidence_hash"]


def test_q3_postgres_harness_verifies_committed_fixture(postgres_service):
    shared, connect, _ = postgres_service
    task_model = shared.canonical_task_model
    project_id = str(uuid4())
    principal = f"q3-recorded:{project_id}"
    with connect() as writer:
        service = PostgresAutonomyService(lambda: nullcontext(writer), canonical_task_model=task_model)
        receipts = fixture._write_fixture(service, writer, task_model, project_id, principal)
        with connect() as observer:
            assert observer.execute("SELECT 1 FROM autonomy_projects WHERE project_id=%s", (project_id,)).fetchone() is None
            assert observer.execute("SELECT 1 FROM autonomy_outbox WHERE payload->>'project_id'=%s",
                                    (project_id,)).fetchone() is None

    with connect() as reader:
        reader.commit()
        reader.read_only = True
        reader.isolation_level = IsolationLevel.REPEATABLE_READ
        service = PostgresAutonomyService(lambda: nullcontext(reader), canonical_task_model=task_model)
        evidence = fixture._read_fixture(service, reader, project_id, principal, receipts)
        outbox = reader.execute("""SELECT state,attempts FROM autonomy_outbox
            WHERE payload->>'project_id'=%s ORDER BY id""", (project_id,)).fetchall()
        admission = reader.execute("""SELECT 1 FROM autonomy_turn_admissions a JOIN autonomy_runs r USING(run_id)
            WHERE r.project_id=%s""", (project_id,)).fetchone()

    assert outbox == [{"state": "suppressed", "attempts": 0}, {"state": "suppressed", "attempts": 0}]
    assert admission is None
    assert len(evidence["group_checks"]) == 65
    assert len(evidence["raw_usage_rows"]) == 3
    assert receipts["A"]["task_id"] == receipts["B"]["task_id"]
    assert receipts["A"]["attempt_no"] == 1 and receipts["B"]["attempt_no"] == 2
    assert receipts["B"]["domain_status"] == "failed"
    assert evidence["totals"]["baseline"]["tokens_in"]["total"] == 15
    assert evidence["totals"]["baseline"]["cost_usd"]["total"] is None


def test_q3_postgres_harness_rolls_back_partial_injection(postgres_service, monkeypatch):
    shared, connect, _ = postgres_service
    task_model = shared.canonical_task_model
    project_id = str(uuid4())
    append_fixture = fixture._append_fixture

    def fail_after_b(service, conn, run, model, name, attempt_no):
        result = append_fixture(service, conn, run, model, name, attempt_no)
        if name == "B":
            raise RuntimeError("recording interrupted")
        return result

    monkeypatch.setattr(fixture, "_append_fixture", fail_after_b)
    with pytest.raises(RuntimeError, match="recording interrupted"):
        with connect() as writer:
            service = PostgresAutonomyService(lambda: nullcontext(writer), canonical_task_model=task_model)
            fixture._write_fixture(service, writer, task_model, project_id, f"q3-recorded:{project_id}")

    with connect() as reader:
        assert reader.execute("SELECT 1 FROM autonomy_projects WHERE project_id=%s", (project_id,)).fetchone() is None
        assert reader.execute("SELECT 1 FROM autonomy_usage WHERE project_id=%s", (project_id,)).fetchone() is None
        assert reader.execute("SELECT 1 FROM autonomy_outbox WHERE payload->>'project_id'=%s",
                              (project_id,)).fetchone() is None
