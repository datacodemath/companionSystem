from __future__ import annotations

from datetime import datetime, timezone
import importlib.util
from pathlib import Path

import pytest


PATH = Path(__file__).parents[1] / "ops/autonomy-pilot/q4_mcp_schedule_fixture.py"
SPEC = importlib.util.spec_from_file_location("q4_mcp_schedule_fixture", PATH)
q4 = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(q4)


def test_dry_run_is_synthetic_and_uses_next_utc_minute_plus_one_second():
    plan = q4._dry_run(datetime(2026, 12, 3, 10, 4, 33, tzinfo=timezone.utc))
    assert plan["mode"] == "dry_run"
    assert plan["fixture_only"] is True and plan["passed"] is False
    assert plan["one_shot"]["at"] == "2026-12-03T10:05:01Z"
    assert plan["cron"] == {"cron": "* * * * *", "timezone": "UTC"}
    assert "native restart/misfire history" in plan["required"]


def test_live_mode_fails_closed_without_fixture_opt_in(monkeypatch):
    monkeypatch.delenv("AUTONOMY_Q4_FIXTURE_ONLY", raising=False)
    with pytest.raises(RuntimeError, match="requires AUTONOMY_Q4_FIXTURE_ONLY"):
        q4._live()


def test_occurrence_qualifier_rejects_early_dispatch_and_duplicate_run_ids():
    checker = q4._checker()
    once = datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc)
    disabled = datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc)
    rows = [
        {"schedule_id": "once", "run_id": "a", "nominal_at": "2026-12-03T10:05:01Z",
         "accepted_at": "2026-12-03T10:05:01Z", "dispatched_at": "2026-12-03T10:05:01Z"},
        {"schedule_id": "cron", "run_id": "b", "nominal_at": "2026-12-03T10:06:00Z",
         "accepted_at": "2026-12-03T10:06:00Z", "dispatched_at": "2026-12-03T10:06:00Z"},
        {"schedule_id": "cron", "run_id": "c", "nominal_at": "2026-12-03T10:07:00Z",
         "accepted_at": "2026-12-03T10:07:00Z", "dispatched_at": "2026-12-03T10:07:00Z"},
    ]
    result = checker.verify_occurrences(rows, once_schedule_id="once", cron_schedule_id="cron",
        once_at=once, disabled_at=disabled,
        observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30)
    assert result["passed"]
    rows[1]["run_id"] = "a"
    rows[2]["dispatched_at"] = "2026-12-03T10:06:59Z"
    result = checker.verify_occurrences(rows, once_schedule_id="once", cron_schedule_id="cron",
        once_at=once, disabled_at=disabled,
        observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30)
    assert not result["passed"]
    assert not next(row for row in result["checks"] if row["name"] == "unique_run_ids")["passed"]
    assert not next(row for row in result["checks"] if row["name"] == "no_early_dispatch")["passed"]


def test_final_qualification_requires_native_restart_and_misfire_evidence():
    once = datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc)
    disabled = datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc)
    rows = [
        {"schedule_id": "once", "run_id": "a", "nominal_at": "2026-12-03T10:05:01Z",
         "accepted_at": "2026-12-03T10:05:01Z", "dispatched_at": "2026-12-03T10:05:01Z"},
        {"schedule_id": "cron", "run_id": "b", "nominal_at": "2026-12-03T10:06:00Z",
         "accepted_at": "2026-12-03T10:06:00Z", "dispatched_at": "2026-12-03T10:06:00Z"},
        {"schedule_id": "cron", "run_id": "c", "nominal_at": "2026-12-03T10:07:00Z",
         "accepted_at": "2026-12-03T10:07:00Z", "dispatched_at": "2026-12-03T10:07:00Z"},
    ]
    args = dict(once_schedule_id="once", cron_schedule_id="cron", once_at=once,
        disabled_at=disabled, observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30)
    assert not q4.qualify(rows, **args, native_evidence={})["passed"]
    proof = {"source": "native_engine_fire_history", "fixture_only": True,
        "restart_observed": True, "misfire_policy_observed": True,
        "native_fire_history_ref": "sha256:fixture-proof"}
    assert q4.qualify(rows, **args, native_evidence=proof)["passed"]
