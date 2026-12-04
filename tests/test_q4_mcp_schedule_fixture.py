from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest

from hatchet_sdk.clients.rest.models import (
    APIResourceMeta,
    PaginationResponse,
    V1TaskEvent,
    V1TaskEventList,
    V1TaskEventType,
    V1TaskStatus,
    V1TaskSummary,
    V1TaskSummaryList,
    V1WorkflowRun,
    V1WorkflowRunDetails,
)


def _load(name: str, rel: str):
    path = Path(__file__).parents[1] / rel
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


q4 = _load("q4_mcp_schedule_fixture", "ops/autonomy-pilot/q4_mcp_schedule_fixture.py")
q4_ev = _load("q4_native_evidence", "ops/autonomy-pilot/q4_native_evidence.py")
q4_journal = _load("q4_journal", "ops/autonomy-pilot/q4_journal.py")


class _HTTPStatusError(Exception):
    def __init__(self, status: int, message: str = "http error"):
        super().__init__(message)
        self.status = status


def _trusted_provenance(
    *,
    unit_id: str = "hatchet-isolated-pilot.service",
    correlation_id: str | None = None,
    before_inv: str = "inv-before-1111",
    after_inv: str = "inv-after-2222",
    before_pid: int = 41001,
    after_pid: int = 42002,
    before_probed: str = "2026-12-03T10:11:05Z",
    after_probed: str = "2026-12-03T10:13:30Z",
    enter_before: str = "2026-12-03T09:00:00Z",
    enter_after: str = "2026-12-03T10:13:20Z",
    unit_scope: str = "user",
    engine_image: str = "ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:81ae82598faa8bb14ce01e6fa18d26b156eff8e427dd88b4063dded28028f7fc",
    postgres_image: str = "docker.io/library/postgres@sha256:86e0b703649d7a792bd9243ee28afc9d8f7c6b2b5638077c9d6882d4d472bbfd",
    sdk_version: str = "1.46.0",
) -> dict:
    corr = correlation_id or str(uuid4())
    obs = {
        "hatchet_engine_image": engine_image,
        "postgres_image": postgres_image,
        "hatchet_sdk": sdk_version,
    }
    before = {
        "provenance_source": "trusted_operator_probe",
        "correlation_id": corr,
        "probed_at": before_probed,
        "unit_id": unit_id,
        "unit_scope": unit_scope,
        "active_state": "active",
        "sub_state": "running",
        "main_pid": before_pid,
        "invocation_id": before_inv,
        "active_enter_timestamp": enter_before,
        "observed_versions": dict(obs),
    }
    after = {
        "provenance_source": "trusted_operator_probe",
        "correlation_id": corr,
        "probed_at": after_probed,
        "unit_id": unit_id,
        "unit_scope": unit_scope,
        "active_state": "active",
        "sub_state": "running",
        "main_pid": after_pid,
        "invocation_id": after_inv,
        "active_enter_timestamp": enter_after,
        "observed_versions": dict(obs),
    }
    return q4_ev.build_restart_provenance(before, after, correlation_id=corr)


def _sdk_run_details(
    *,
    native_run_id: str,
    schedule_id: str,
    command_id: str,
    created_at: datetime,
    cron_nominal_at: datetime | None = None,
    task_external_id: str | None = None,
    status: V1TaskStatus = V1TaskStatus.COMPLETED,
    workflow_name: str = "autonomy-schedule-entry-v1",
    event_type: V1TaskEventType = V1TaskEventType.FINISHED,
):
    tid = task_external_id or str(uuid4())
    meta = {
        "autonomy_schedule_id": schedule_id,
        "autonomy_command_id": command_id,
    }
    if cron_nominal_at is not None:
        meta.update(
            {
                "hatchet__cron_expression": "* * * * *",
                "hatchet__cron_name": f"autonomy-{schedule_id}",
                "hatchet__cron_scheduled_at": cron_nominal_at.isoformat().replace("+00:00", "Z"),
            }
        )
    now_meta = APIResourceMeta(id=native_run_id, createdAt=created_at, updatedAt=created_at)
    task_meta = APIResourceMeta(id=tid, createdAt=created_at, updatedAt=created_at)
    wrapped_input = {"input": {"schedule_id": schedule_id}, "parents": {}, "triggers": {}}
    run = V1WorkflowRun(
        metadata=now_meta,
        status=status,
        tenantId=str(uuid4()),
        displayName=workflow_name,
        workflowId=str(uuid4()),
        workflowVersionId=str(uuid4()),
        input=wrapped_input,
        output={},
        additionalMetadata=meta,
        createdAt=created_at,
        startedAt=created_at,
        finishedAt=created_at + timedelta(seconds=1),
    )
    summary = V1TaskSummary(
        metadata=task_meta,
        actionId="admit-scheduled-occurrence",
        retryCount=0,
        attempt=1,
        additionalMetadata=meta,
        createdAt=created_at,
        displayName="admit-scheduled-occurrence",
        isDurable=False,
        input=wrapped_input,
        numSpawnedChildren=0,
        output={},
        status=status,
        isEvicted=None,
        stepId=str(uuid4()),
        taskExternalId=tid,
        taskId=1,
        taskInsertedAt=created_at,
        tenantId=run.tenant_id,
        type="TASK",
        workflowId=run.workflow_id,
        workflowName=workflow_name,
        workflowRunExternalId=native_run_id,
        workflowVersionId=run.workflow_version_id,
    )
    details = V1WorkflowRunDetails(
        run=run,
        taskEvents=[],
        shape=[],
        tasks=[summary],
    )
    event_list = V1TaskEventList(
        rows=[
            V1TaskEvent(
                id=1,
                taskId=tid,
                timestamp=created_at,
                eventType=event_type,
                message="event",
                workerId=str(uuid4()),
                retryCount=0,
                attempt=1,
            )
        ]
    )
    return summary, details, event_list


class _FakeHatchetSDK:
    """Fake SDK surface returning real SDK 1.46.0 Pydantic objects with authentic 404/auth/pagination."""

    def __init__(
        self,
        entries_by_schedule: dict[str, list[tuple]],
        *,
        trigger_behaviors: dict[str, object] | None = None,
        cron_list_rows: list[object] | None = None,
        scheduled_list_rows: list[object] | None = None,
        force_num_pages: int | None = None,
    ):
        self._entries = entries_by_schedule
        self._details = {}
        self._events = {}
        for items in entries_by_schedule.values():
            for summary, details, event_list in items:
                self._details[summary.workflow_run_external_id] = details
                self._events[summary.task_external_id] = event_list
        self._triggers = trigger_behaviors or {}
        self._force_num_pages = force_num_pages
        self.runs = self
        self.cron = SimpleNamespace(
            get=lambda ident: self._get_trigger(f"cron:{ident}"),
            list=lambda **kw: SimpleNamespace(
                rows=list(cron_list_rows or []),
                pagination=PaginationResponse(currentPage=1, nextPage=1, numPages=1),
            ),
        )
        self.scheduled = SimpleNamespace(
            get=lambda ident: self._get_trigger(f"once:{ident}"),
            list=lambda **kw: SimpleNamespace(
                rows=list(scheduled_list_rows or []),
                pagination=PaginationResponse(currentPage=1, nextPage=1, numPages=1),
            ),
        )

    def _get_trigger(self, key: str):
        behavior = self._triggers.get(key, _HTTPStatusError(404, "not found"))
        if isinstance(behavior, BaseException):
            raise behavior
        return behavior

    def list(self, **kwargs):
        sid = (kwargs.get("additional_metadata") or {}).get("autonomy_schedule_id")
        offset = kwargs.get("offset") or 0
        limit = kwargs.get("limit") or 100
        all_rows = [item[0] for item in self._entries.get(sid, [])]
        page_rows = all_rows[offset : offset + limit]
        total_pages = self._force_num_pages or max(1, (len(all_rows) + limit - 1) // limit)
        cur_page = (offset // limit) + 1
        return V1TaskSummaryList(
            rows=page_rows,
            pagination=PaginationResponse(
                currentPage=cur_page,
                nextPage=min(cur_page + 1, total_pages),
                numPages=total_pages,
            ),
        )

    def get(self, workflow_run_id: str):
        return self._details[workflow_run_id]

    def read_events(self, _hatchet, task_external_id: str):
        rows = self._events[task_external_id].rows or []
        return [
            {
                "task_external_id": task_external_id,
                "event_id": ev.id,
                "event_type": ev.event_type.value,
                "timestamp": ev.timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
                "worker_id": ev.worker_id,
                "retry_count": ev.retry_count,
                "attempt": ev.attempt,
            }
            for ev in rows
        ]


def _valid_fixture_scenario(
    *,
    delayed_misfire: bool = False,
    trigger_behaviors: dict[str, object] | None = None,
    provenance: dict | None = None,
):
    once_id = str(uuid4())
    cron_id = str(uuid4())
    restart_cron_id = str(uuid4())
    once_trig = f"once:{uuid4()}"
    cron_trig = f"cron:{uuid4()}"
    restart_trig = f"cron:{uuid4()}"
    once_at = datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc)
    disabled_at = datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc)
    observation_end = datetime(2026, 12, 3, 10, 10, 0, tzinfo=timezone.utc)
    rows = [
        {
            "schedule_id": once_id,
            "run_id": "run-once-1",
            "nominal_at": "2026-12-03T10:05:01Z",
            "accepted_at": "2026-12-03T10:05:01Z",
            "dispatched_at": "2026-12-03T10:05:01Z",
        },
        {
            "schedule_id": cron_id,
            "run_id": "run-cron-1",
            "nominal_at": "2026-12-03T10:06:00Z",
            "accepted_at": "2026-12-03T10:06:00Z",
            "dispatched_at": "2026-12-03T10:06:00Z",
        },
        {
            "schedule_id": cron_id,
            "run_id": "run-cron-2",
            "nominal_at": "2026-12-03T10:07:00Z",
            "accepted_at": "2026-12-03T10:07:00Z",
            "dispatched_at": "2026-12-03T10:07:00Z",
        },
    ]
    restart_runs = [
        _sdk_run_details(
            native_run_id=str(uuid4()),
            schedule_id=restart_cron_id,
            command_id="cmd-restart-cron",
            created_at=datetime(2026, 12, 3, 10, 11, 0, tzinfo=timezone.utc),
            cron_nominal_at=datetime(2026, 12, 3, 10, 11, 0, tzinfo=timezone.utc),
        ),
        _sdk_run_details(
            native_run_id=str(uuid4()),
            schedule_id=restart_cron_id,
            command_id="cmd-restart-cron",
            created_at=datetime(2026, 12, 3, 10, 14, 1, tzinfo=timezone.utc),
            cron_nominal_at=datetime(2026, 12, 3, 10, 14, 0, tzinfo=timezone.utc),
        ),
    ]
    if delayed_misfire:
        restart_runs.append(
            _sdk_run_details(
                native_run_id=str(uuid4()),
                schedule_id=restart_cron_id,
                command_id="cmd-restart-cron",
                created_at=datetime(2026, 12, 3, 10, 13, 25, tzinfo=timezone.utc),
                cron_nominal_at=datetime(2026, 12, 3, 10, 12, 0, tzinfo=timezone.utc),
            )
        )
    hatchet = _FakeHatchetSDK(
        {
            once_id: [
                _sdk_run_details(
                    native_run_id=str(uuid4()),
                    schedule_id=once_id,
                    command_id=f"autonomy-schedule:{once_id}",
                    created_at=once_at,
                )
            ],
            cron_id: [
                _sdk_run_details(
                    native_run_id=str(uuid4()),
                    schedule_id=cron_id,
                    command_id=f"autonomy-schedule:{cron_id}",
                    created_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                    cron_nominal_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                ),
                _sdk_run_details(
                    native_run_id=str(uuid4()),
                    schedule_id=cron_id,
                    command_id=f"autonomy-schedule:{cron_id}",
                    created_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                    cron_nominal_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                ),
            ],
            restart_cron_id: restart_runs,
        },
        trigger_behaviors=trigger_behaviors,
    )
    evidence = q4_ev.export_native_evidence(
        hatchet,
        once_schedule_id=once_id,
        cron_schedule_id=cron_id,
        once_native_trigger_id=once_trig,
        cron_native_trigger_id=cron_trig,
        once_at=once_at,
        disabled_at=disabled_at,
        dispatch_deadline_seconds=30,
        restart_window={
            "restart_schedule_id": restart_cron_id,
            "restart_native_trigger_id": restart_trig,
            "engine_stopped_at": datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
            "engine_started_at": datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
            "post_restart_observed_until": datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
        },
        restart_provenance=provenance if provenance is not None else _trusted_provenance(),
        task_event_reader=hatchet.read_events,
    )
    return dict(
        rows=rows,
        once_schedule_id=once_id,
        cron_schedule_id=cron_id,
        once_at=once_at,
        disabled_at=disabled_at,
        observation_end=observation_end,
        dispatch_deadline_seconds=30,
        native_evidence=evidence,
        expected_bindings={
            "once_native_trigger_id": once_trig,
            "cron_native_trigger_id": cron_trig,
            "once_command_id": f"autonomy-schedule:{once_id}",
            "cron_command_id": f"autonomy-schedule:{cron_id}",
        },
    )


def test_dry_run_is_synthetic_workbench_and_next_utc_minute_plus_one_second():
    plan = q4._dry_run(datetime(2026, 12, 3, 10, 4, 33, tzinfo=timezone.utc))
    assert plan["mode"] == "dry_run"
    assert plan["fixture_only"] is True and plan["passed"] is False
    assert plan["hydration_mode"] == "workbench"
    assert plan["persona"] == "limo"
    assert plan["one_shot"]["at"] == "2026-12-03T10:05:01Z"
    assert plan["cron"] == {"cron": "* * * * *", "timezone": "UTC"}


def test_portable_checker_enforces_timing_order_and_dispatch_deadline():
    source = (Path(__file__).parents[1] / "ops/autonomy-pilot/q4_mcp_schedule_fixture.py").read_text()
    assert "/home/agent/work/autonomy-v1-foundation" not in source
    checker = q4._checker()
    once = datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc)
    disabled = datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc)
    rows = [
        {
            "schedule_id": "once",
            "run_id": "a",
            "nominal_at": "2026-12-03T10:05:01Z",
            "accepted_at": "2026-12-03T10:05:01Z",
            "dispatched_at": "2026-12-03T10:05:01Z",
        },
        {
            "schedule_id": "cron",
            "run_id": "b",
            "nominal_at": "2026-12-03T10:06:00Z",
            "accepted_at": "2026-12-03T10:06:00Z",
            "dispatched_at": "2026-12-03T10:06:00Z",
        },
        {
            "schedule_id": "cron",
            "run_id": "c",
            "nominal_at": "2026-12-03T10:07:00Z",
            "accepted_at": "2026-12-03T10:07:00Z",
            "dispatched_at": "2026-12-03T10:07:00Z",
        },
    ]
    assert checker.verify_occurrences(
        rows,
        once_schedule_id="once",
        cron_schedule_id="cron",
        once_at=once,
        disabled_at=disabled,
        observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )["passed"]

    # dispatched_at < accepted_at AND dispatched_at > nominal_at + deadline
    bad = [dict(r) for r in rows]
    bad[1]["accepted_at"] = "2026-12-03T10:06:05Z"
    bad[1]["dispatched_at"] = "2026-12-03T10:06:02Z"
    bad[2]["dispatched_at"] = "2026-12-03T10:07:45Z"  # > 30s deadline
    res = checker.verify_occurrences(
        bad,
        once_schedule_id="once",
        cron_schedule_id="cron",
        once_at=once,
        disabled_at=disabled,
        observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )
    assert not res["passed"]
    by_name = {c["name"]: c["passed"] for c in res["checks"]}
    assert not by_name["accepted_before_dispatched"]
    assert not by_name["within_dispatch_deadline"]


def test_trigger_state_distinguishes_definite_404_disabled_active_and_auth_timeout_errors():
    hatchet = _FakeHatchetSDK(
        {},
        trigger_behaviors={
            "cron:deleted": _HTTPStatusError(404, "not found"),
            "cron:disabled": SimpleNamespace(enabled=False),
            "cron:active": SimpleNamespace(enabled=True),
            "cron:authfail": _HTTPStatusError(403, "forbidden"),
            "cron:timeout": TimeoutError("network timeout"),
        },
    )
    assert q4_ev.inspect_native_trigger_state(hatchet, "cron:deleted")["state"] == "deleted_404"
    assert q4_ev.inspect_native_trigger_state(hatchet, "cron:disabled")["state"] == "disabled"
    assert q4_ev.inspect_native_trigger_state(hatchet, "cron:active")["state"] == "active"
    auth = q4_ev.inspect_native_trigger_state(hatchet, "cron:authfail")
    assert auth["state"] == "unknown_error" and auth["http_status"] == 403
    to = q4_ev.inspect_native_trigger_state(hatchet, "cron:timeout")
    assert to["state"] == "unknown_error" and to["error_type"] == "TimeoutError"


def test_validate_native_evidence_rejects_active_trigger_auth_error_duplicates_bad_workflow_and_no_completion():
    # Happy path passes with trusted provenance and definite 404 disabled triggers.
    scenario = _valid_fixture_scenario(delayed_misfire=False)
    assert q4.qualify(**scenario)["passed"] is True

    # 1. Active original cron trigger fails closed.
    ev_active = json.loads(json.dumps(scenario["native_evidence"]))
    ev_active["schedules"][scenario["cron_schedule_id"]]["trigger_state"] = "active"
    ev_active["schedules"][scenario["cron_schedule_id"]]["trigger_http_status"] = 200
    ev_active["evidence_digest"] = q4_ev._canonical_digest(ev_active)
    res = q4.qualify(**{**scenario, "native_evidence": ev_active})
    assert res["passed"] is False
    assert not next(c for c in res["checks"] if c["name"] == "native_cron_triggers_disabled")["passed"]

    # 2. Active restart-test cron trigger fails closed.
    ev_r_active = json.loads(json.dumps(scenario["native_evidence"]))
    restart_sid = ev_r_active["restart_misfire"]["restart_schedule_id"]
    ev_r_active["schedules"][restart_sid]["trigger_state"] = "active"
    ev_r_active["schedules"][restart_sid]["trigger_http_status"] = 200
    ev_r_active["evidence_digest"] = q4_ev._canonical_digest(ev_r_active)
    res_ra = q4.qualify(**{**scenario, "native_evidence": ev_r_active})
    assert res_ra["passed"] is False
    assert not next(c for c in res_ra["checks"] if c["name"] == "native_cron_triggers_disabled")["passed"]

    # 3. Auth error (403 -> unknown_error) on trigger check fails closed.
    ev_auth = json.loads(json.dumps(scenario["native_evidence"]))
    ev_auth["schedules"][scenario["cron_schedule_id"]]["trigger_state"] = "unknown_error"
    ev_auth["schedules"][scenario["cron_schedule_id"]]["trigger_http_status"] = 403
    ev_auth["evidence_digest"] = q4_ev._canonical_digest(ev_auth)
    assert q4.qualify(**{**scenario, "native_evidence": ev_auth})["passed"] is False

    # 4. Duplicate (schedule_id, nominal_at) with distinct native_run_id rejected BEFORE dict insertion.
    ev_dup = json.loads(json.dumps(scenario["native_evidence"]))
    dup_run = json.loads(json.dumps(ev_dup["native_runs"][1]))
    dup_run["native_run_id"] = str(uuid4())
    ev_dup["native_runs"].append(dup_run)
    ev_dup["evidence_digest"] = q4_ev._canonical_digest(ev_dup)
    res_dup = q4.qualify(**{**scenario, "native_evidence": ev_dup})
    assert res_dup["passed"] is False
    by_name = {c["name"]: c for c in res_dup["checks"]}
    assert not by_name["native_runs_metadata_and_inputs"]["passed"]
    assert "duplicate native fire" in by_name["native_runs_metadata_and_inputs"]["detail"]
    assert not by_name["native_fire_cardinality"]["passed"]

    # 5. FAILED native run rejected.
    ev_failed = json.loads(json.dumps(scenario["native_evidence"]))
    ev_failed["native_runs"][0]["status"] = "FAILED"
    ev_failed["evidence_digest"] = q4_ev._canonical_digest(ev_failed)
    assert q4.qualify(**{**scenario, "native_evidence": ev_failed})["passed"] is False

    # 6. Wrong workflow name rejected (no fallback).
    ev_wf = json.loads(json.dumps(scenario["native_evidence"]))
    ev_wf["native_runs"][0]["workflow_name"] = "some-other-workflow"
    ev_wf["evidence_digest"] = q4_ev._canonical_digest(ev_wf)
    assert q4.qualify(**{**scenario, "native_evidence": ev_wf})["passed"] is False

    # 7. Task events without FINISHED completion event rejected.
    ev_no_fin = json.loads(json.dumps(scenario["native_evidence"]))
    ev_no_fin["native_runs"][0]["task_events"][0]["event_type"] = "STARTED"
    ev_no_fin["evidence_digest"] = q4_ev._canonical_digest(ev_no_fin)
    res_nf = q4.qualify(**{**scenario, "native_evidence": ev_no_fin})
    assert res_nf["passed"] is False
    assert not next(c for c in res_nf["checks"] if c["name"] == "native_task_events_present")["passed"]

    # 8. Mismatched journal native_trigger_id binding rejected.
    bad_bindings = {**scenario["expected_bindings"], "cron_native_trigger_id": f"cron:{uuid4()}"}
    assert q4.qualify(**{**scenario, "expected_bindings": bad_bindings})["passed"] is False

    # 9. Incomplete pagination flag rejected.
    ev_trunc = json.loads(json.dumps(scenario["native_evidence"]))
    ev_trunc["pagination_complete"] = False
    ev_trunc["evidence_digest"] = q4_ev._canonical_digest(ev_trunc)
    assert q4.qualify(**{**scenario, "native_evidence": ev_trunc})["passed"] is False


def test_pagination_reads_multiple_pages_and_fails_closed_at_cap():
    sid = str(uuid4())
    entries = [
        _sdk_run_details(
            native_run_id=str(uuid4()),
            schedule_id=sid,
            command_id=f"autonomy-schedule:{sid}",
            created_at=datetime(2026, 12, 3, 10, 6 + i, 0, tzinfo=timezone.utc),
            cron_nominal_at=datetime(2026, 12, 3, 10, 6 + i, 0, tzinfo=timezone.utc),
        )
        for i in range(3)
    ]
    # 3 runs across 2 pages (page_size=2, max_pages=3) succeeds completely.
    hatchet_ok = _FakeHatchetSDK({sid: entries})
    runs, complete = q4_ev._read_schedule_runs(
        hatchet_ok, sid, page_size=2, max_pages=3, task_event_reader=hatchet_ok.read_events
    )
    assert complete is True and len(runs) == 3

    # Reaching cap with more pages remaining raises RuntimeError (no silent truncation).
    hatchet_cap = _FakeHatchetSDK({sid: entries}, force_num_pages=5)
    with pytest.raises(RuntimeError, match="pagination cap"):
        q4_ev._read_schedule_runs(
            hatchet_cap, sid, page_size=1, max_pages=2, task_event_reader=hatchet_cap.read_events
        )


def test_restart_provenance_rejects_missing_unchanged_invocation_and_wrong_versions():
    # Missing provenance fails.
    scenario = _valid_fixture_scenario()
    ev_no_prov = json.loads(json.dumps(scenario["native_evidence"]))
    ev_no_prov.pop("restart_provenance")
    ev_no_prov["evidence_digest"] = q4_ev._canonical_digest(ev_no_prov)
    res = q4.qualify(**{**scenario, "native_evidence": ev_no_prov})
    assert res["passed"] is False
    assert not next(c for c in res["checks"] if c["name"] == "native_restart_provenance")["passed"]

    # Same InvocationID (unit did not actually restart) fails.
    same_inv = _trusted_provenance(before_inv="inv-same", after_inv="inv-same")
    scen_same = _valid_fixture_scenario(provenance=same_inv)
    res_same = q4.qualify(**scen_same)
    assert res_same["passed"] is False
    assert not next(c for c in res_same["checks"] if c["name"] == "native_restart_provenance")["passed"]

    # Wrong observed engine image version fails.
    wrong_ver = _trusted_provenance(engine_image="ghcr.io/hatchet-dev/hatchet/hatchet-engine:v0.999.0")
    scen_ver = _valid_fixture_scenario(provenance=wrong_ver)
    assert q4.qualify(**scen_ver)["passed"] is False

    # A version-looking tag is not proof of the reviewed immutable digest.
    version_lookalike = _trusted_provenance(
        engine_image="ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.120.24"
    )
    assert q4_ev.validate_restart_provenance(
        version_lookalike,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
    )[0] is False
    wrong_digest = _trusted_provenance(
        engine_image="ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:" + "0" * 64
    )
    assert q4_ev.validate_restart_provenance(
        wrong_digest,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
    )[0] is False
    wrong_pg_digest = _trusted_provenance(
        postgres_image="docker.io/library/postgres@sha256:" + "0" * 64
    )
    assert q4_ev.validate_restart_provenance(
        wrong_pg_digest,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
    )[0] is False
    good_digest = _trusted_provenance()
    assert q4_ev.validate_restart_provenance(
        good_digest,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
    )[0] is True
    mismatched_scope = _trusted_provenance()
    mismatched_scope["after"]["unit_scope"] = "system"
    assert q4_ev.validate_restart_provenance(
        mismatched_scope,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
    )[0] is False

    # Trusted operator probe parses fixed systemctl/podman output with shell=False.
    recorded_cmds = []

    def fake_runner(cmd, **kwargs):
        assert kwargs.get("shell") is False
        recorded_cmds.append(cmd)
        if cmd[0] == "systemctl":
            return SimpleNamespace(
                stdout=(
                "Id=autonomy-v1-hatchet.service\n"
                    "ActiveState=active\n"
                    "SubState=running\n"
                    "MainPID=51234\n"
                    "InvocationID=abcd1234\n"
                    "ActiveEnterTimestamp=Thu 2026-12-03 10:13:20 UTC\n"
                )
            )
        if cmd[-1] == "hatchet-pilot-engine":
            return SimpleNamespace(stdout=q4_ev.EXPECTED_PINS["hatchet_engine_image_ref"] + "\n")
        return SimpleNamespace(stdout=q4_ev.EXPECTED_PINS["postgres_image_ref"] + "\n")

    probe = q4_ev.probe_isolated_engine_state(
        "autonomy-v1-hatchet.service",
        correlation_id="corr-1",
        unit_scope="user",
        engine_container="hatchet-pilot-engine",
        postgres_container="hatchet-pilot-pg",
        runner=fake_runner,
        now_utc=lambda: datetime(2026, 12, 3, 10, 13, 25, tzinfo=timezone.utc),
    )
    assert probe["provenance_source"] == "trusted_operator_probe"
    assert probe["unit_scope"] == "user"
    assert probe["main_pid"] == 51234 and probe["invocation_id"] == "abcd1234"
    assert probe["observed_versions"]["hatchet_sdk"] == "1.46.0"
    assert probe["observed_versions"]["hatchet_engine_image"] == q4_ev.EXPECTED_PINS["hatchet_engine_image_ref"]
    assert probe["observed_versions"]["postgres_image"] == q4_ev.EXPECTED_PINS["postgres_image_ref"]
    assert "--user" in recorded_cmds[0]
    assert len(recorded_cmds) == 3

    # System scope uses the system manager and is explicitly recorded as such.
    recorded_cmds.clear()
    system_probe = q4_ev.probe_isolated_engine_state(
        "hatchet-isolated-pilot.service",
        correlation_id="corr-system",
        unit_scope="system",
        runner=fake_runner,
        now_utc=lambda: datetime(2026, 12, 3, 10, 13, 25, tzinfo=timezone.utc),
    )
    assert system_probe["unit_scope"] == "system"
    assert "--user" not in recorded_cmds[0]

    # Protected service name rejected.
    with pytest.raises(ValueError, match="isolated pilot engine unit"):
        q4_ev.probe_isolated_engine_state("companions.service", correlation_id="corr-2", runner=fake_runner)


def test_pre_mutation_config_validation_rejects_wrong_scope_http_and_shared_tokens(tmp_path):
    ca = tmp_path / "pilot-ca.pem"
    ca.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", encoding="utf-8")
    base_env = {
        "AUTONOMY_Q4_FIXTURE_ONLY": "1",
        "AUTONOMY_MCP_URL": "https://127.0.0.1:30888/mcp",
        "AUTONOMY_PILOT_TLS_CA_FILE": str(ca),
        "AUTONOMY_Q4_GARDEN_PROJECT_ID": "garden-q4",
        "AUTONOMY_Q4_FIXTURE_PERSONA": "limo",
        "AUTONOMY_Q4_HYDRATION_MODE": "workbench",
        "AUTONOMY_Q4_MODEL": "gpt-5.6-luna",
        "AUTONOMY_Q4_REASONING_EFFORT": "medium",
        "AUTONOMY_Q4_OPERATOR_TOKEN": "op-token-1",
        "AUTONOMY_Q4_OPERATOR_PRINCIPAL": "commissioner",
        "AUTONOMY_Q4_OBSERVER_TOKEN": "obs-token-2",
        "AUTONOMY_Q4_NATIVE_EVIDENCE_FILE": str(tmp_path / "native.json"),
        "AUTONOMY_Q4_JOURNAL_FILE": str(tmp_path / "journal.json"),
    }
    cfg = q4.validate_live_config(base_env)
    assert cfg.persona == "limo" and cfg.hydration_mode == "workbench"
    with pytest.raises(RuntimeError, match="private HTTPS"):
        q4.validate_live_config({**base_env, "AUTONOMY_MCP_URL": "http://127.0.0.1:30888/mcp"})
    with pytest.raises(RuntimeError, match="distinct"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_OBSERVER_TOKEN": "op-token-1"})
    with pytest.raises(RuntimeError, match="hydration_mode"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_HYDRATION_MODE": "conversation"})


class _FakeMCPServer:
    def __init__(
        self,
        *,
        drop_all_cron_acks: bool = False,
        fail_disable_times: int = 0,
        fail_observe: Exception | None = None,
        always_fail_disable: bool = False,
        on_disable_hook=None,
    ):
        self.schedules_by_key: dict[str, dict] = {}
        self.schedules_by_id: dict[str, dict] = {}
        self.disabled_ids: list[str] = []
        self.drop_all_cron_acks = drop_all_cron_acks
        self.fail_disable_times = fail_disable_times
        self.fail_observe = fail_observe
        self.always_fail_disable = always_fail_disable
        self.on_disable_hook = on_disable_hook
        self.create_calls: list[dict] = []
        self.disable_calls: list[dict] = []
        self.runs: list[dict] = []

    def client_factory(self, base_url: str, token: str, ca_file: str):
        server = self

        class _Client:
            def __init__(self):
                self.base_url = base_url

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def post(self, _url: str, json: dict):
                method = json["method"]
                params = json.get("params") or {}
                if method == "tools/list":
                    tools = (
                        [{"name": "schedule_task"}, {"name": "disable_schedule"}]
                        if token == "op-token-1"
                        else [{"name": "list_runs"}, {"name": "get_run_status"}, {"name": "get_project"}]
                    )
                    return _Resp({"jsonrpc": "2.0", "id": json["id"], "result": {"tools": tools}})
                name = params["name"]
                args = params["arguments"]
                if name == "get_project":
                    return _Resp(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {
                                "isError": False,
                                "structuredContent": {"project_id": args["project_id"], "state": "active"},
                            },
                        }
                    )
                if name == "schedule_task":
                    server.create_calls.append(args)
                    rk = args["request_key"]
                    if rk not in server.schedules_by_key:
                        sid = str(uuid4())
                        kind = "once" if "at" in args["when"] else "cron"
                        rec = {
                            "schedule_id": sid,
                            "native_trigger_id": f"{kind}:{uuid4()}",
                            # The core creates native metadata from its logical schedule UUID;
                            # the external request key is a separate idempotency scope.
                            "command_id": f"autonomy-schedule:{sid}",
                            "enabled": True,
                            "next_fire_at": args["when"].get("at"),
                        }
                        server.schedules_by_key[rk] = rec
                        server.schedules_by_id[sid] = rec
                    if server.drop_all_cron_acks and "cron" in args["when"]:
                        raise ConnectionError(f"simulated lost ACK for {rk}")
                    return _Resp(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {"isError": False, "structuredContent": server.schedules_by_key[rk]},
                        }
                    )
                if name == "disable_schedule":
                    server.disable_calls.append(args)
                    if server.on_disable_hook:
                        server.on_disable_hook()
                    if server.always_fail_disable:
                        raise RuntimeError("simulated permanent disable failure")
                    if server.fail_disable_times > 0:
                        server.fail_disable_times -= 1
                        raise ConnectionError("simulated interrupted disable")
                    sid = args["schedule_id"]
                    server.disabled_ids.append(sid)
                    return _Resp(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {"isError": False, "structuredContent": {"schedule_id": sid, "enabled": False}},
                        }
                    )
                if name == "list_runs":
                    if server.fail_observe is not None:
                        raise server.fail_observe
                    items = [{"run_id": r["run_id"], "task_id": "schedule-" + r["run_id"]} for r in server.runs]
                    return _Resp(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {"isError": False, "structuredContent": {"items": items, "next_cursor": None}},
                        }
                    )
                if name == "get_run_status":
                    run = next(r for r in server.runs if r["run_id"] == args["run_id"])
                    return _Resp(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {"isError": False, "structuredContent": run},
                        }
                    )
                raise AssertionError(f"unexpected tool {name}")

        class _Resp:
            def __init__(self, body):
                self._body = body

            def raise_for_status(self):
                return None

            def json(self):
                return self._body

        return _Client()


def _driver_config(tmp_path: Path) -> q4.Q4LiveConfig:
    ca = tmp_path / "pilot-ca.pem"
    ca.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", encoding="utf-8")
    return q4.Q4LiveConfig(
        mcp_url="https://127.0.0.1:30888/mcp",
        ca_file=str(ca),
        project_id="garden-q4",
        persona="limo",
        hydration_mode="workbench",
        model="gpt-5.6-luna",
        reasoning_effort="medium",
        operator_token="op-token-1",
        operator_principal="commissioner",
        observer_token="obs-token-2",
        native_evidence_file=tmp_path / "native.json",
        journal_file=tmp_path / "journal.json",
        dispatch_deadline_seconds=30,
        observation_timeout_seconds=10,
        max_retries=3,
    )


def _trusted_reconciler(server):
    def resolve(kind: str, request_key: str, context: dict):
        row = server.schedules_by_key.get(request_key)
        if row is None:
            return None
        return {
            **context,
            **row,
            "kind": kind,
            "logical_schedule_id": row["schedule_id"],
        }
    return resolve


def test_crossed_minute_disable_rpc_observes_full_minute_after_confirmed_commit(tmp_path):
    """A :59.9 -> :00.2 disable RPC must anchor observation_end on post-RPC :00.2, not pre-RPC :59.9."""
    cfg = _driver_config(tmp_path)
    clock = [datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc)]

    def advance_clock_across_minute():
        # Simulate RPC starting at 10:07:59.9Z and committing at 10:08:00.2Z.
        clock[0] = datetime(2026, 12, 3, 10, 8, 0, 200000, tzinfo=timezone.utc)

    server = _FakeMCPServer(on_disable_hook=advance_clock_across_minute)
    orig_factory = server.client_factory

    def factory_with_data(base_url, token, ca_file):
        c = orig_factory(base_url, token, ca_file)
        orig_post = c.post

        def wrapped(url, json=None):
            payload = json or {}
            if (
                payload.get("method") == "tools/call"
                and payload["params"]["name"] == "list_runs"
                and not server.runs
                and len(server.schedules_by_key) == 2
            ):
                once_rec = next(v for k, v in server.schedules_by_key.items() if k.startswith("q4-once-"))
                cron_rec = next(v for k, v in server.schedules_by_key.items() if k.startswith("q4-cron-"))
                server.runs = [
                    {
                        "run_id": "r1",
                        "project_id": "garden-q4",
                        "schedule_id": once_rec["schedule_id"],
                        "occurrence_at": "2026-12-03T10:05:01Z",
                        "accepted_at": "2026-12-03T10:05:01Z",
                        "started_at": "2026-12-03T10:05:01Z",
                    },
                    {
                        "run_id": "r2",
                        "project_id": "garden-q4",
                        "schedule_id": cron_rec["schedule_id"],
                        "occurrence_at": "2026-12-03T10:06:00Z",
                        "accepted_at": "2026-12-03T10:06:00Z",
                        "started_at": "2026-12-03T10:06:00Z",
                    },
                    {
                        "run_id": "r3",
                        "project_id": "garden-q4",
                        "schedule_id": cron_rec["schedule_id"],
                        "occurrence_at": "2026-12-03T10:07:00Z",
                        "accepted_at": "2026-12-03T10:07:00Z",
                        "started_at": "2026-12-03T10:07:00Z",
                    },
                ]
                # Set clock right before disable to 10:07:59.9Z!
                clock[0] = datetime(2026, 12, 3, 10, 7, 59, 900000, tzinfo=timezone.utc)
                restart_id = str(uuid4())
                hatchet = _FakeHatchetSDK(
                    {
                        once_rec["schedule_id"]: [
                            _sdk_run_details(
                                native_run_id=str(uuid4()),
                                schedule_id=once_rec["schedule_id"],
                                command_id=f"autonomy-schedule:{once_rec['schedule_id']}",
                                created_at=datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc),
                            )
                        ],
                        cron_rec["schedule_id"]: [
                            _sdk_run_details(
                                native_run_id=str(uuid4()),
                                schedule_id=cron_rec["schedule_id"],
                                command_id=f"autonomy-schedule:{cron_rec['schedule_id']}",
                                created_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                                cron_nominal_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                            ),
                            _sdk_run_details(
                                native_run_id=str(uuid4()),
                                schedule_id=cron_rec["schedule_id"],
                                command_id=f"autonomy-schedule:{cron_rec['schedule_id']}",
                                created_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                                cron_nominal_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                            ),
                        ],
                        restart_id: [
                            _sdk_run_details(
                                native_run_id=str(uuid4()),
                                schedule_id=restart_id,
                                command_id="cmd-restart",
                                created_at=datetime(2026, 12, 3, 10, 11, 0, tzinfo=timezone.utc),
                                cron_nominal_at=datetime(2026, 12, 3, 10, 11, 0, tzinfo=timezone.utc),
                            ),
                            _sdk_run_details(
                                native_run_id=str(uuid4()),
                                schedule_id=restart_id,
                                command_id="cmd-restart",
                                created_at=datetime(2026, 12, 3, 10, 14, 0, tzinfo=timezone.utc),
                                cron_nominal_at=datetime(2026, 12, 3, 10, 14, 0, tzinfo=timezone.utc),
                            ),
                        ],
                    }
                )
                ev = q4_ev.export_native_evidence(
                    hatchet,
                    once_schedule_id=once_rec["schedule_id"],
                    cron_schedule_id=cron_rec["schedule_id"],
                    once_native_trigger_id=once_rec["native_trigger_id"],
                    cron_native_trigger_id=cron_rec["native_trigger_id"],
                    once_at=datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc),
                    disabled_at=datetime(2026, 12, 3, 10, 8, 0, 200000, tzinfo=timezone.utc),
                    dispatch_deadline_seconds=30,
                    restart_window={
                        "restart_schedule_id": restart_id,
                        "restart_native_trigger_id": f"cron:{uuid4()}",
                        "engine_stopped_at": datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
                        "engine_started_at": datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
                        "post_restart_observed_until": datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
                    },
                    restart_provenance=_trusted_provenance(),
                    task_event_reader=hatchet.read_events,
                )
                import json as _json

                cfg.native_evidence_file.write_text(_json.dumps(ev), encoding="utf-8")
            return orig_post(url, payload)

        c.post = wrapped
        return c

    def fake_sleep(_s):
        clock[0] = clock[0] + timedelta(seconds=90)

    res = q4.run_live_fixture(
        cfg,
        client_factory=factory_with_data,
        reconciler=_trusted_reconciler(server),
        now_utc=lambda: clock[0],
        monotonic=lambda: 0.0,
        sleep=fake_sleep,
    )
    assert res["passed"] is True
    assert res["disable_requested_at"] == "2026-12-03T10:07:59.900000Z"
    assert res["disabled_at"] == "2026-12-03T10:08:00.200000Z"
    # Full further UTC minute after 10:08:00.2Z is 10:10:00Z + 30s = 10:10:30Z (NOT 10:09:30Z!).
    assert res["observation_end"] == "2026-12-03T10:10:30Z"


def test_all_acks_lost_persists_unknown_cleanup_and_readonly_reconciliation_recovers_without_duplicate(tmp_path):
    cfg = _driver_config(tmp_path)
    server = _FakeMCPServer(drop_all_cron_acks=True)

    def once_only_reconciler(kind, request_key, context):
        return _trusted_reconciler(server)(kind, request_key, context) if kind == "once" else None

    # Run 1: first cron create ACK is lost and exact mapping is unavailable ->
    # preserve unknown state instead of blindly replaying schedule creation.
    with pytest.raises(ConnectionError, match="simulated lost ACK"):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=once_only_reconciler,
            now_utc=lambda: datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    saved1 = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    assert saved1["cron"]["attempts"] == 1
    assert saved1["cron"]["schedule_id"] is None
    assert saved1["cleanup"]["state"] == "unknown"
    assert saved1["phase"] == "cleanup_unknown"
    assert len(server.schedules_by_key) == 2  # once + orphan cron committed on server

    # Resume without a lookup must not replay even with retry budget remaining.
    attempted_calls = len(server.create_calls)
    with pytest.raises(q4.Q4NativeBindingUnresolved):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=None,
            now_utc=lambda: datetime(2026, 12, 3, 10, 5, 0, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    assert len(server.create_calls) == attempted_calls

    # Run 3: resume with bounded READ-ONLY reconciler and recover the original binding.
    # Network recovers for replay, then observe fails so cleanup disables ONLY the recovered cron.
    server.drop_all_cron_acks = False
    server.fail_observe = TimeoutError("observe failed after recovery")

    def readonly_reconciler(kind: str, request_key: str, context: dict):
        rec = server.schedules_by_key.get(request_key)
        return ({**context, **rec, "kind": kind, "logical_schedule_id": rec["schedule_id"]} if rec else None)

    with pytest.raises(TimeoutError, match="observe failed after recovery"):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=readonly_reconciler,
            now_utc=lambda: datetime(2026, 12, 3, 10, 7, 5, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    saved2 = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    cron_rec = next(v for k, v in server.schedules_by_key.items() if k.startswith("q4-cron-"))
    assert saved2["cron"]["schedule_id"] == cron_rec["schedule_id"]
    assert saved2["cron"]["reconciled_via"] == "readonly_resume_reconciler"
    assert saved2["disable"]["completed"] is True
    assert saved2["cleanup"]["state"] == "confirmed"
    assert server.disabled_ids == [cron_rec["schedule_id"]]
    # Zero duplicate schedules created across both runs!
    assert len(server.schedules_by_key) == 2


def test_exhausted_disable_budget_does_not_retry_noisily_and_preserves_original_error(tmp_path):
    cfg = _driver_config(tmp_path)
    server = _FakeMCPServer(
        fail_observe=TimeoutError("observer timeout"),
        always_fail_disable=True,
    )
    with pytest.raises(TimeoutError, match="observer timeout"):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=_trusted_reconciler(server),
            now_utc=lambda: datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    assert len(server.disable_calls) == 3
    saved = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    assert saved["cleanup"]["state"] == "unknown"

    # Second run: disable budget is already exhausted -> must NOT call disable_schedule noisily again!
    with pytest.raises(TimeoutError, match="observer timeout"):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=_trusted_reconciler(server),
            now_utc=lambda: datetime(2026, 12, 3, 10, 5, 30, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    assert len(server.disable_calls) == 3  # zero additional noisy disable calls!


def test_journal_enforces_exclusive_writer_lock_and_readonly_immutability(tmp_path):
    jpath = tmp_path / "q4-journal.json"
    scope = {"project_id": "garden-q4"}
    template = {"task_id": "t-1", "objective": "fixed"}
    with q4_journal.Q4MutationJournal.create(
        jpath,
        scope=scope,
        task_template=template,
        once_when={"at": "2026-12-03T10:05:01Z"},
        cron_when={"cron": "* * * * *", "timezone": "UTC"},
    ) as writer1:
        # Competing writer MUST fail closed with JournalLockError!
        with pytest.raises(q4_journal.JournalLockError, match="locked by another active writer"):
            q4_journal.Q4MutationJournal.load(jpath, expected_scope=scope)
        # Read-only load succeeds for inspection but refuses mutation.
        ro = q4_journal.Q4MutationJournal.load_readonly(jpath, expected_scope=scope)
        with pytest.raises(q4_journal.JournalLockError):
            ro.set_phase("observing")
        # Altering immutable task_template fails closed on save.
        writer1.state["task_template"]["objective"] = "mutated"
        with pytest.raises(RuntimeError, match="task template was altered"):
            writer1.save()
        writer1.state["task_template"]["objective"] = "fixed"

    # After writer1 releases lock, a new writer can acquire it cleanly.
    with q4_journal.Q4MutationJournal.load(jpath, expected_scope=scope) as writer2:
        writer2.set_phase("observing")
        assert writer2.state["revision"] >= 2


def test_reconcile_schedule_by_command_id_reads_hatchet_triggers():
    sid = str(uuid4())
    tid = str(uuid4())
    row = SimpleNamespace(
        metadata=SimpleNamespace(id=tid),
        additional_metadata={"autonomy_schedule_id": sid, "autonomy_command_id": f"autonomy-schedule:{sid}"},
        enabled=True,
    )
    hatchet = _FakeHatchetSDK({}, cron_list_rows=[row])
    found = q4_ev.reconcile_schedule_by_command_id(hatchet, kind="cron", command_id=f"autonomy-schedule:{sid}")
    assert found == {
        "schedule_id": sid,
        "native_trigger_id": f"cron:{tid}",
        "enabled": True,
        "next_fire_at": None,
    }
    assert q4_ev.reconcile_schedule_by_command_id(hatchet, kind="cron", command_id="autonomy-schedule:other") is None


def test_default_reconciler_maps_exact_request_to_core_command_id_then_verifies_sdk(monkeypatch):
    sid = str(uuid4())
    tid = str(uuid4())
    expected_command_id = f"autonomy-schedule:{sid}"
    queried = []
    row = SimpleNamespace(
        metadata=SimpleNamespace(id=tid),
        additional_metadata={"autonomy_schedule_id": sid, "autonomy_command_id": expected_command_id},
        enabled=True,
    )

    class SDK:
        def __init__(self):
            self.cron = SimpleNamespace(
                list=lambda **kwargs: (queried.append(kwargs) or SimpleNamespace(
                    rows=[row],
                    pagination=PaginationResponse(currentPage=1, nextPage=1, numPages=1),
                ))
            )
            self.scheduled = self.cron

    sdk = SDK()
    monkeypatch.setattr(q4_ev, "build_authenticated_hatchet_client", lambda _env: sdk)
    monkeypatch.setattr(q4, "_native_evidence_module", lambda: q4_ev)
    raw_payload = {
        "project_id": "garden-q4",
        "persona": "limo",
        "task": {
            "task_id": "task-1",
            "parent_id": None,
            "objective": "Q4 synthetic schedule fixture; no provider or creative work",
            "repository": "fixture/synthetic-garden",
            "branch": "main",
            "base_commit": "0" * 40,
            "hydration_mode": "workbench",
            "model": "gpt-5.6-luna",
            "reasoning_effort": "medium",
            "deliverable": "synthetic bounded receipt",
            "acceptance_criteria": ["exercise native scheduling only"],
        },
        "when": {"cron": "* * * * *", "timezone": "UTC"},
    }
    lookup_context = {
        "project_id": "garden-q4",
        "principal": "commissioner",
        "request_key": "q4-cron-client-key",
        "request_payload": raw_payload,
        "payload_sha256": q4_journal.canonical_sha256(raw_payload),
    }

    def trusted_lookup(**scope):
        assert scope == {"kind": "cron", **lookup_context}
        # A trusted resolver hashes the raw input independently before validating
        # TaskInput and comparing the normalized model to its stored canonical row.
        assert q4_journal.canonical_sha256(scope["request_payload"]) == scope["payload_sha256"]
        return {**lookup_context, "kind": "cron", "logical_schedule_id": sid, "command_id": expected_command_id}

    reconcile = q4.build_default_readonly_reconciler(
        {"HATCHET_SERVER_URL": "https://hatchet.invalid", "HATCHET_CLIENT_TOKEN": "synthetic"},
        command_binding_lookup=trusted_lookup,
        principal="commissioner",
    )
    assert reconcile is not None
    verified = reconcile("cron", "q4-cron-client-key", lookup_context)
    assert verified["command_id"] == expected_command_id
    assert verified["schedule_id"] == sid
    # Hatchet Lite 0.120.24 rejects colon-containing metadata filter values (key:value only),
    # so reconcile queries by colon-free autonomy_schedule_id and verifies autonomy_command_id client-side.
    assert queried[0]["additional_metadata"] == {"autonomy_schedule_id": sid}
    assert expected_command_id != lookup_context["request_key"]


def test_raw_payload_canonical_task_defaults_and_tamper_checks():
    # Load the approved TaskInput model from the sibling task-system source without
    # making the portable runtime harness depend on that checkout at runtime.
    task_model_path = Path(os.environ.get("AUTONOMY_TASK_MODELS",
        str(Path(__file__).resolve().parents[2] / "task-system" / "io_models.py")))
    spec = importlib.util.spec_from_file_location("q4_test_io_models", task_model_path)
    assert spec and spec.loader
    models = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = models
    spec.loader.exec_module(models)
    TaskInput = models.TaskInput

    raw_task = q4.build_fixture_task(
        SimpleNamespace(
            hydration_mode="workbench",
            model="gpt-5.6-luna",
            reasoning_effort="medium",
        ),
        task_id="task-1",
    )
    stored_task = TaskInput.model_validate(raw_task).model_dump(mode="json")
    # The MCP payload is sparse; core storage adds TaskInput defaults. The lookup
    # must validate/normalize raw TaskInput rather than compare these dicts directly.
    assert raw_task != stored_task
    assert TaskInput.model_validate(raw_task).model_dump(mode="json") == stored_task

    tampered_task = {**raw_task, "objective": "different objective"}
    assert TaskInput.model_validate(tampered_task).model_dump(mode="json") != stored_task


@pytest.mark.parametrize("lookup_result", [None, [{"ambiguous": True}]])
def test_missing_or_ambiguous_operator_mapping_fails_closed_after_ack(tmp_path, lookup_result):
    cfg = _driver_config(tmp_path)
    server = _FakeMCPServer()

    def no_valid_mapping(_kind, _request_key, _context):
        return lookup_result

    with pytest.raises((RuntimeError, ConnectionError)):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            reconciler=no_valid_mapping,
            now_utc=lambda: datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    saved = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    assert saved["once"]["schedule_id"] in saved["created_schedule_ids"]
    assert saved["cleanup"]["state"] == "unknown"
    assert saved["phase"] == "cleanup_unknown"
    assert len(server.schedules_by_key) == 1


def test_q4_real_postgres_schedule_and_actual_fixture_factory_lifecycle_without_bypass(monkeypatch):
    """Real PostgreSQL integration test: runs when AUTONOMY_TEST_DATABASE_URL is configured."""
    import os

    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "synthetic-q4-test-key-never-a-deployment-credential")
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    import psycopg
    from psycopg.rows import dict_row
    from profile_os.autonomy_store import PostgresAutonomyService

    # Import task-system modules from the sibling Q4 handoff workspace.
    # The qualified test wrapper binds the exact Task source explicitly;
    # never guess a sibling checkout that might belong to another workload.
    task_root = Path(os.environ["AUTONOMY_TASK_MODELS"]).parent
    if str(task_root) not in sys.path:
        sys.path.insert(0, str(task_root))
    from autonomy_hatchet import TurnInput
    from autonomy_worker_runtime import BoundRunner, TrustedTurnContext, WorkerTurnContext
    from io_models import TaskInput, TaskOutput, TaskStatus
    from tests.fixtures.runtime import q4_fixture_factory as factory

    schema = "autonomy_q4_test_" + uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        conn = psycopg.connect(dsn, row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn

    class StubNativeAdapter:
        def __init__(self):
            self.created = []
            self.disabled = []

        def create_schedule(self, *, schedule_id: str, payload: dict, idempotency_key: str) -> dict:
            self.created.append((schedule_id, payload, idempotency_key))
            when = payload["when"]
            if "at" in when:
                return {"native_trigger_id": f"once:{uuid4()}", "next_fire_at": when["at"]}
            return {"native_trigger_id": f"cron:{uuid4()}", "next_fire_at": None}

        def disable_schedule(self, *, schedule_id: str, native_trigger_id: str, idempotency_key: str) -> dict:
            self.disabled.append((schedule_id, native_trigger_id, idempotency_key))
            return {"schedule_id": schedule_id, "enabled": False}

        def verify_root_native_identity(self, *, logical_run_id: str, native_run_id: str) -> dict:
            return {
                "native_run_id": native_run_id,
                "run_id": logical_run_id,
                "root_run_id": logical_run_id,
                "project_id": "garden-q4",
                "task_id": f"schedule-{logical_run_id}",
            }

    adapter = StubNativeAdapter()
    # Strongest integration check: fixture_receipts_allowed=False (NO bypass!).
    svc = PostgresAutonomyService(
        connect,
        canonical_task_model=TaskInput,
        canonical_output_model=TaskOutput,
        native_adapter=adapter,
        fixture_receipts_allowed=False,
    )
    svc.bootstrap()
    route_policy = {
        "default_model": "gpt-5.6-luna",
        "default_reasoning_effort": "medium",
        "allowed_routes": [{"model": "gpt-5.6-luna", "reasoning_effort": "medium"}],
        "profile_modes": {"limo": "workbench"},
    }
    svc.seed_project("garden-q4", "isolated", "Q4 synthetic schedule fixture", {"goal": "q4"}, route_policy=route_policy)
    svc.grant_project("commissioner", "garden-q4", ["schedule", "read", "metrics"], ["limo"])
    svc.grant_project("observer", "garden-q4", ["read", "metrics"], ["limo"])
    svc.grant_project("fixture-worker", "garden-q4", ["spawn"], ["limo"])

    old_opt_in = os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY")
    os.environ["AUTONOMY_Q4_FIXTURE_ONLY"] = "1"
    try:
        template = TaskInput(
            task_id=str(uuid4()),
            parent_id=None,
            objective="Q4 synthetic schedule fixture; no provider or creative work",
            repository="fixture/synthetic-garden",
            branch="main",
            base_commit="0" * 40,
            hydration_mode="workbench",
            model="gpt-5.6-luna",
            reasoning_effort="medium",
            deliverable="synthetic bounded receipt",
            acceptance_criteria=["exercise native scheduling only"],
        )
        once_at = (datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=2, seconds=1))
        once_iso = once_at.isoformat().replace("+00:00", "Z")
        once_sched = svc.schedule_task(
            "commissioner", "garden-q4", "limo", template, {"at": once_iso}, "q4-once-key"
        )
        cron_sched = svc.schedule_task(
            "commissioner",
            "garden-q4",
            "limo",
            template,
            {"cron": "* * * * *", "timezone": "UTC"},
            "q4-cron-key",
        )
        cron_replay = svc.schedule_task(
            "commissioner",
            "garden-q4",
            "limo",
            template,
            {"cron": "* * * * *", "timezone": "UTC"},
            "q4-cron-key",
        )
        assert cron_replay["schedule_id"] == cron_sched["schedule_id"]
        # Actual core-service adapter contract: client request_key controls SQL
        # replay, while native metadata receives core's schedule UUID idempotency key.
        native_keys = {row[0]: row[2] for row in adapter.created}
        assert native_keys[once_sched["schedule_id"]] == f"autonomy-schedule:{once_sched['schedule_id']}"
        assert native_keys[cron_sched["schedule_id"]] == f"autonomy-schedule:{cron_sched['schedule_id']}"
        assert native_keys[cron_sched["schedule_id"]] != "q4-cron-key"

        # Admit one once occurrence and two distinct cron occurrences; replay deduplicates.
        occ_once = svc.admit_scheduled_occurrence(once_sched["schedule_id"], once_at)
        occ_once_dup = svc.admit_scheduled_occurrence(once_sched["schedule_id"], once_at)
        assert occ_once_dup["run_id"] == occ_once["run_id"] and occ_once_dup["replayed"] is True

        m1 = once_at.replace(second=0, microsecond=0) + timedelta(minutes=1)
        m2 = m1 + timedelta(minutes=1)
        occ_c1 = svc.admit_scheduled_occurrence(cron_sched["schedule_id"], m1)
        occ_c2 = svc.admit_scheduled_occurrence(cron_sched["schedule_id"], m2)
        assert len({occ_once["run_id"], occ_c1["run_id"], occ_c2["run_id"]}) == 3

        # Disable cron and confirm post-disable admission is forbidden.
        disabled = svc.disable_schedule("commissioner", cron_sched["schedule_id"], "q4-disable-key")
        assert disabled["enabled"] is False
        from profile_os.autonomy_mcp import GatewayError

        with pytest.raises(GatewayError, match="disabled"):
            svc.admit_scheduled_occurrence(cron_sched["schedule_id"], m2 + timedelta(minutes=1))

        # Now execute the first scheduled occurrence through ACTUAL AttemptLifecycle + BoundRunner
        # + build_q4_fixture_turn + real PostgresAutonomyService (fixture_receipts_allowed=False)!
        run_id = occ_once["run_id"]
        native_coord_id = f"native-coord-{run_id}"
        svc.bind_root_native(run_id, native_coord_id)
        with connect() as conn:
            row = conn.execute(
                """SELECT r.task_id, t.canonical_input, b.deadline_at
                   FROM autonomy_runs r
                   JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id
                   JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                   WHERE r.run_id=%s""",
                (run_id,),
            ).fetchone()
        admitted_task = TaskInput.model_validate(row["canonical_input"])
        deadline_iso = row["deadline_at"].astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        turn_value = TurnInput(
            project_id="garden-q4",
            task_id=admitted_task.task_id,
            run_id=run_id,
            root_run_id=run_id,
            deadline_at=deadline_iso,
            depth=0,
            turn=0,
            result_refs=[],
        )
        attempt_id = str(uuid4())
        trusted = TrustedTurnContext(
            task=admitted_task,
            profile_id="limo",
            profile_mode="workbench",
            hydration_mode="workbench",
            canonical_task_hydration_mode="workbench",
            authorized_packet={"scope": "q4_fixture"},
            attempt_id=attempt_id,
            attempt_no=1,
            native_activity_id=f"act-{attempt_id}",
            native_coordinator_run_id=native_coord_id,
            sandbox_id=f"sandbox-{attempt_id}",
            broker_url="https://127.0.0.1:30889/broker/mcp",
            broker_token=None,
            broker_session_nonce=f"nonce-{attempt_id}",
            root_deadline_at=deadline_iso,
            requested_route={"model": "gpt-5.6-luna", "reasoning_effort": "medium"},
            remaining_root_seconds=600,
        )
        class WorkerAdapter:
            # Match the trusted worker RPC's principal injection. Keep the
            # service capability/receipt/admission checks fully enabled.
            def open_turn_capability(self, run_id, turn, session_id, *, attempt_id):
                return svc.open_turn_capability("fixture-worker", run_id, turn, session_id,
                                                attempt_id=attempt_id)

            def __getattr__(self, name):
                return getattr(svc, name)

        runner = BoundRunner(WorkerAdapter(), factory.build_q4_fixture_turn, provider_kind="fixture")
        wctx = WorkerTurnContext(trusted=trusted, sdk_context=SimpleNamespace(is_cancelled=False))
        local = runner(turn_value, admitted_task, "limo", wctx)
        assert local.output.status == TaskStatus.DONE
        svc.commit_turn(turn_value, admitted_task, local.output, local.receipt_ref)
        runner.publish_terminal(turn_value, local, wctx)

        # Verify persisted PostgreSQL rows directly + via observer readback!
        status = svc.get_run_status("observer", run_id)
        assert status["state"] == "succeeded"
        assert status["schedule_id"] == once_sched["schedule_id"]
        result_view = svc.get_result("observer", run_id, None)
        assert result_view["receipt_hash"] == local.receipt_ref
        assert result_view["task_output"]["status"] == "done"

        metrics = svc.get_metrics("observer", project_id="garden-q4", run_id=run_id)
        assert len(metrics["runs"]) == 1
        usage_item = metrics["runs"][0]["attempts"][0]["usage"][0]
        assert usage_item["tokens_in"]["unavailable"] is True and usage_item["tokens_in"]["reason"] == "not_applicable"
        assert usage_item["tokens_out"]["unavailable"] is True and usage_item["tokens_out"]["reason"] == "not_applicable"
        assert usage_item["cost_usd"]["unavailable"] is True and usage_item["cost_usd"]["reason"] == "not_billable"
        assert usage_item["quota"][0]["consumed"]["reason"] == "not_applicable"

        with connect() as conn:
            att = conn.execute(
                "SELECT provider_kind, cleanup_state, cleanup_verified, effective_route_verified, receipt_hash FROM autonomy_attempts WHERE attempt_id=%s",
                (attempt_id,),
            ).fetchone()
            rec = conn.execute(
                "SELECT receipt_hash, body FROM autonomy_attempt_receipts WHERE attempt_id=%s",
                (attempt_id,),
            ).fetchone()
        assert att["provider_kind"] == "fixture"
        assert att["cleanup_state"] == "reaped"
        assert att["cleanup_verified"] is True
        assert att["effective_route_verified"] is True
        assert att["receipt_hash"] == local.receipt_ref
        assert rec["receipt_hash"] == local.receipt_ref
        assert hashlib.sha256(bytes(rec["body"])).hexdigest() == local.receipt_ref
    finally:
        if old_opt_in is None:
            os.environ.pop("AUTONOMY_Q4_FIXTURE_ONLY", None)
        else:
            os.environ["AUTONOMY_Q4_FIXTURE_ONLY"] = old_opt_in
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


def test_inspect_native_trigger_state_verifies_deleted_cron_via_scoped_list():
    ev = q4_ev

    class HttpErr(Exception):
        def __init__(self, status):
            super().__init__(f"HTTP {status}")
            self.status = status

    sid = str(uuid4())
    tid = str(uuid4())
    # 500 on cron.get + 200 empty scoped cron.list -> deleted_verified_absent
    hatchet_absent = SimpleNamespace(
        cron=SimpleNamespace(
            get=lambda _id: (_ for _ in ()).throw(HttpErr(500)),
            list=lambda **kw: SimpleNamespace(rows=[], pagination=SimpleNamespace(current_page=1, num_pages=0)),
        )
    )
    res = ev.inspect_native_trigger_state(hatchet_absent, f"cron:{tid}", schedule_id=sid)
    assert res == {"state": "deleted_verified_absent", "http_status": 200, "error_type": None}

    # 500 on cron.get + 500 on cron.list -> still unknown_error (fail closed)
    hatchet_broken = SimpleNamespace(
        cron=SimpleNamespace(
            get=lambda _id: (_ for _ in ()).throw(HttpErr(500)),
            list=lambda **kw: (_ for _ in ()).throw(HttpErr(500)),
        )
    )
    res2 = ev.inspect_native_trigger_state(hatchet_broken, f"cron:{tid}", schedule_id=sid)
    assert res2["state"] == "unknown_error" and res2["http_status"] == 500

    # 401 on cron.get -> never falls back to list, returns unknown_error
    hatchet_unauth = SimpleNamespace(
        cron=SimpleNamespace(
            get=lambda _id: (_ for _ in ()).throw(HttpErr(401)),
            list=lambda **kw: (_ for _ in ()).throw(AssertionError("should not call list on 401")),
        )
    )
    res3 = ev.inspect_native_trigger_state(hatchet_unauth, f"cron:{tid}", schedule_id=sid)
    assert res3["state"] == "unknown_error" and res3["http_status"] == 401

