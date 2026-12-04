from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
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


def _sdk_run_details(
    *,
    native_run_id: str,
    schedule_id: str,
    command_id: str,
    created_at: datetime,
    cron_nominal_at: datetime | None = None,
    task_external_id: str | None = None,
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
    # Pinned Hatchet 0.120.24 / SDK 1.46.0 wraps workflow input as {input, parents, triggers}
    # and leaves V1WorkflowRunDetails.task_events empty.
    wrapped_input = {"input": {"schedule_id": schedule_id}, "parents": {}, "triggers": {}}
    run = V1WorkflowRun(
        metadata=now_meta,
        status=V1TaskStatus.COMPLETED,
        tenantId=str(uuid4()),
        displayName="autonomy-schedule-entry-v1",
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
        status=V1TaskStatus.COMPLETED,
        isEvicted=None,
        stepId=str(uuid4()),
        taskExternalId=tid,
        taskId=1,
        taskInsertedAt=created_at,
        tenantId=run.tenant_id,
        type="TASK",
        workflowId=run.workflow_id,
        workflowName="autonomy-schedule-entry-v1",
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
                eventType=V1TaskEventType.FINISHED,
                message="completed",
                workerId=str(uuid4()),
                retryCount=0,
                attempt=1,
            )
        ]
    )
    return summary, details, event_list


class _FakeHatchetSDK:
    """Fake SDK surface returning real SDK 1.46.0 Pydantic objects."""

    def __init__(self, entries_by_schedule: dict[str, list[tuple]], active_triggers: set[str] | None = None):
        self._entries = entries_by_schedule
        self._details = {}
        self._events = {}
        for items in entries_by_schedule.values():
            for summary, details, event_list in items:
                self._details[summary.workflow_run_external_id] = details
                self._events[summary.task_external_id] = event_list
        self._active = active_triggers or set()
        self.runs = self
        self.cron = SimpleNamespace(get=lambda ident: object() if f"cron:{ident}" in self._active else None)
        self.scheduled = SimpleNamespace(get=lambda ident: object() if f"once:{ident}" in self._active else None)

    def list(self, **kwargs):
        sid = (kwargs.get("additional_metadata") or {}).get("autonomy_schedule_id")
        rows = [item[0] for item in self._entries.get(sid, [])]
        return V1TaskSummaryList(
            rows=rows,
            pagination=PaginationResponse(currentPage=1, nextPage=1, numPages=1),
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


def _valid_fixture_scenario(*, delayed_misfire: bool = False):
    once_id = str(uuid4())
    cron_id = str(uuid4())
    restart_cron_id = str(uuid4())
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
                    command_id="cmd-once",
                    created_at=once_at,
                )
            ],
            cron_id: [
                _sdk_run_details(
                    native_run_id=str(uuid4()),
                    schedule_id=cron_id,
                    command_id="cmd-cron",
                    created_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                    cron_nominal_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                ),
                _sdk_run_details(
                    native_run_id=str(uuid4()),
                    schedule_id=cron_id,
                    command_id="cmd-cron",
                    created_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                    cron_nominal_at=datetime(2026, 12, 3, 10, 7, 0, tzinfo=timezone.utc),
                ),
            ],
            restart_cron_id: restart_runs,
        }
    )
    evidence = q4_ev.export_native_evidence(
        hatchet,
        once_schedule_id=once_id,
        cron_schedule_id=cron_id,
        once_native_trigger_id=f"once:{uuid4()}",
        cron_native_trigger_id=f"cron:{uuid4()}",
        once_at=once_at,
        disabled_at=disabled_at,
        dispatch_deadline_seconds=30,
        restart_window={
            "restart_schedule_id": restart_cron_id,
            "restart_native_trigger_id": f"cron:{uuid4()}",
            "engine_stopped_at": datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
            "engine_started_at": datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
            "post_restart_observed_until": datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
        },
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
    )


def test_dry_run_is_synthetic_workbench_and_next_utc_minute_plus_one_second():
    plan = q4._dry_run(datetime(2026, 12, 3, 10, 4, 33, tzinfo=timezone.utc))
    assert plan["mode"] == "dry_run"
    assert plan["fixture_only"] is True and plan["passed"] is False
    assert plan["hydration_mode"] == "workbench"
    assert plan["persona"] == "limo"
    assert plan["one_shot"]["at"] == "2026-12-03T10:05:01Z"
    assert plan["cron"] == {"cron": "* * * * *", "timezone": "UTC"}
    assert "native restart/misfire history" in plan["required"]


def test_portable_occurrence_checker_has_no_hardcoded_foundation_path_and_rejects_bad_rows():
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

    bad_rows = [dict(r) for r in rows]
    bad_rows[1]["run_id"] = "a"
    bad_rows[2]["dispatched_at"] = "2026-12-03T10:06:59Z"
    bad_rows.append(
        {
            "schedule_id": "cron",
            "run_id": "d",
            "nominal_at": "2026-12-03T10:08:00Z",
            "accepted_at": "2026-12-03T10:08:00Z",
            "dispatched_at": "2026-12-03T10:08:00Z",
        }
    )
    res = checker.verify_occurrences(
        bad_rows,
        once_schedule_id="once",
        cron_schedule_id="cron",
        once_at=once,
        disabled_at=disabled,
        observation_end=datetime(2026, 12, 3, 10, 10, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )
    assert not res["passed"]
    checks = {c["name"]: c["passed"] for c in res["checks"]}
    assert not checks["unique_run_ids"]
    assert not checks["no_early_dispatch"]
    assert not checks["no_post_disable_accept"]


def test_final_qualification_rejects_false_boolean_proof_and_accepts_verified_sdk_evidence():
    scenario = _valid_fixture_scenario(delayed_misfire=False)
    assert q4.qualify(**scenario)["passed"] is True
    assert scenario["native_evidence"]["restart_misfire"]["classification"] == "skipped_no_backfill"

    # Legacy boolean-only stub MUST be rejected.
    fake_bool_proof = {
        "source": "native_engine_fire_history",
        "fixture_only": True,
        "restart_observed": True,
        "misfire_policy_observed": True,
        "native_fire_history_ref": "sha256:fixture-proof",
    }
    rejected = q4.qualify(**{**scenario, "native_evidence": fake_bool_proof})
    assert rejected["passed"] is False

    # Delayed misfire classification from real native runs is also validly classified and accepted.
    delayed = _valid_fixture_scenario(delayed_misfire=True)
    assert delayed["native_evidence"]["restart_misfire"]["classification"] == "engine_delayed_fire"
    assert len(delayed["native_evidence"]["restart_misfire"]["missed_fires_observed"]) == 1
    assert q4.qualify(**delayed)["passed"] is True

    # Tampering with classification or digest or adding non-opaque key fails closed.
    tampered = json.loads(json.dumps(scenario["native_evidence"]))
    tampered["restart_misfire"]["classification"] = "engine_delayed_fire"
    tampered["evidence_digest"] = q4_ev._canonical_digest(tampered)
    res_tampered = q4.qualify(**{**scenario, "native_evidence": tampered})
    assert res_tampered["passed"] is False
    assert not next(c for c in res_tampered["checks"] if c["name"] == "native_restart_misfire_evidence")["passed"]

    leaky = json.loads(json.dumps(scenario["native_evidence"]))
    leaky["native_runs"][0]["input"]["prompt"] = "leaked secret"
    leaky["evidence_digest"] = q4_ev._canonical_digest(leaky)
    res_leaky = q4.qualify(**{**scenario, "native_evidence": leaky})
    assert res_leaky["passed"] is False
    assert not next(c for c in res_leaky["checks"] if c["name"] == "native_payload_opaque")["passed"]

    no_events = json.loads(json.dumps(scenario["native_evidence"]))
    no_events["native_runs"][0]["task_events"] = []
    no_events["evidence_digest"] = q4_ev._canonical_digest(no_events)
    res_no_events = q4.qualify(**{**scenario, "native_evidence": no_events})
    assert res_no_events["passed"] is False
    assert not next(c for c in res_no_events["checks"] if c["name"] == "native_task_events_present")["passed"]


def test_restart_misfire_plan_is_dry_run_and_rejects_protected_services():
    plan = q4_ev.build_restart_misfire_plan(
        isolated_engine_unit="hatchet-isolated-pilot.service",
        project_id="garden-q4",
        schedule_id=str(uuid4()),
    )
    assert plan["mode"] == "dry_run_plan_only" and plan["executed"] is False
    with pytest.raises(ValueError, match="isolated pilot engine unit"):
        q4_ev.build_restart_misfire_plan(
            isolated_engine_unit="companions.service",
            project_id="garden-q4",
            schedule_id=str(uuid4()),
        )
    with pytest.raises(ValueError, match="strict systemd/container unit name"):
        q4_ev.build_restart_misfire_plan(
            isolated_engine_unit="hatchet-pilot; rm -rf /",
            project_id="garden-q4",
            schedule_id=str(uuid4()),
        )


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
        "AUTONOMY_Q4_OBSERVER_TOKEN": "obs-token-2",
        "AUTONOMY_Q4_NATIVE_EVIDENCE_FILE": str(tmp_path / "native.json"),
        "AUTONOMY_Q4_JOURNAL_FILE": str(tmp_path / "journal.json"),
    }
    cfg = q4.validate_live_config(base_env)
    assert cfg.persona == "limo" and cfg.hydration_mode == "workbench"

    with pytest.raises(RuntimeError, match="requires AUTONOMY_Q4_FIXTURE_ONLY"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_FIXTURE_ONLY": "0"})
    with pytest.raises(RuntimeError, match="private HTTPS"):
        q4.validate_live_config({**base_env, "AUTONOMY_MCP_URL": "http://127.0.0.1:30888/mcp"})
    with pytest.raises(RuntimeError, match="distinct"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_OBSERVER_TOKEN": "op-token-1"})
    with pytest.raises(RuntimeError, match="outside the approved synthetic fixture role scope"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_FIXTURE_PERSONA": "trace"})
    with pytest.raises(RuntimeError, match="hydration_mode"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_HYDRATION_MODE": "conversation"})
    with pytest.raises(RuntimeError, match="AUTONOMY_Q4_ALLOWED_ROUTES"):
        q4.validate_live_config(
            {
                **base_env,
                "AUTONOMY_Q4_ALLOWED_ROUTES": json.dumps(
                    [{"model": "other-model", "reasoning_effort": "low"}]
                ),
            }
        )
    with pytest.raises(RuntimeError, match="arbitrary repository"):
        q4.validate_live_config({**base_env, "AUTONOMY_Q4_REPOSITORY": "real/prod-repo"})


class _FakeMCPServer:
    """Bounded in-memory fake MCP JSON-RPC server for driver recovery/cleanup tests."""

    def __init__(self, *, drop_ack_on_keys: set[str] | None = None, fail_disable_times: int = 0,
                 fail_observe: Exception | None = None, always_fail_disable: bool = False):
        self.schedules_by_key: dict[str, dict] = {}
        self.schedules_by_id: dict[str, dict] = {}
        self.disabled_ids: list[str] = []
        self.drop_ack_on_keys = set(drop_ack_on_keys or ())
        self.fail_disable_times = fail_disable_times
        self.fail_observe = fail_observe
        self.always_fail_disable = always_fail_disable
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
                assert method == "tools/call"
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
                            "enabled": True,
                            "next_fire_at": args["when"].get("at"),
                        }
                        server.schedules_by_key[rk] = rec
                        server.schedules_by_id[sid] = rec
                    if rk in server.drop_ack_on_keys:
                        server.drop_ack_on_keys.remove(rk)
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
        observer_token="obs-token-2",
        native_evidence_file=tmp_path / "native.json",
        journal_file=tmp_path / "journal.json",
        dispatch_deadline_seconds=30,
        observation_timeout_seconds=10,
        max_retries=3,
    )


def test_journal_reconciles_lost_ack_and_interrupted_disable_without_duplicate_schedules(tmp_path):
    cfg = _driver_config(tmp_path)
    now = [datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc)]
    server = _FakeMCPServer(fail_disable_times=1)

    # First run: drop ACK on cron creation by inspecting request_key dynamically.
    orig_factory = server.client_factory
    dropped = {"done": False}

    def factory_with_cron_ack_drop(base_url, token, ca_file):
        client = orig_factory(base_url, token, ca_file)
        orig_post = client.post

        def wrapped_post(url, json):
            if (
                not dropped["done"]
                and json.get("method") == "tools/call"
                and json["params"]["name"] == "schedule_task"
                and "cron" in json["params"]["arguments"]["when"]
            ):
                dropped["done"] = True
                # Execute on server, then drop ACK before client sees it!
                orig_post(url, json)
                raise ConnectionError("lost ACK after server committed cron schedule")
            return orig_post(url, json)

        client.post = wrapped_post
        return client

    # Populate runs dynamically once both schedules exist on server.
    def populate_runs():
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
        # Write matching genuine native evidence for these exact schedule IDs.
        restart_id = str(uuid4())
        hatchet = _FakeHatchetSDK(
            {
                once_rec["schedule_id"]: [
                    _sdk_run_details(
                        native_run_id=str(uuid4()),
                        schedule_id=once_rec["schedule_id"],
                        command_id="cmd-once",
                        created_at=datetime(2026, 12, 3, 10, 5, 1, tzinfo=timezone.utc),
                    )
                ],
                cron_rec["schedule_id"]: [
                    _sdk_run_details(
                        native_run_id=str(uuid4()),
                        schedule_id=cron_rec["schedule_id"],
                        command_id="cmd-cron",
                        created_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                        cron_nominal_at=datetime(2026, 12, 3, 10, 6, 0, tzinfo=timezone.utc),
                    ),
                    _sdk_run_details(
                        native_run_id=str(uuid4()),
                        schedule_id=cron_rec["schedule_id"],
                        command_id="cmd-cron",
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
            disabled_at=datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc),
            dispatch_deadline_seconds=30,
            restart_window={
                "restart_schedule_id": restart_id,
                "restart_native_trigger_id": f"cron:{uuid4()}",
                "engine_stopped_at": datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
                "engine_started_at": datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
                "post_restart_observed_until": datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
            },
            task_event_reader=hatchet.read_events,
        )
        cfg.native_evidence_file.write_text(json.dumps(ev), encoding="utf-8")

    ticks = {"count": 0}

    def fake_now():
        ticks["count"] += 1
        if ticks["count"] == 1:
            return now[0]
        if ticks["count"] <= 4:
            if not server.runs and len(server.schedules_by_key) == 2:
                populate_runs()
            return datetime(2026, 12, 3, 10, 7, 3, tzinfo=timezone.utc)
        return datetime(2026, 12, 3, 10, 10, 0, tzinfo=timezone.utc)

    # Intercept list_runs to populate once schedules exist
    def smart_factory(base_url, token, ca_file):
        c = factory_with_cron_ack_drop(base_url, token, ca_file)
        orig_post = c.post

        def post_with_pop(url, json):
            if (
                json.get("method") == "tools/call"
                and json["params"]["name"] == "list_runs"
                and not server.runs
                and len(server.schedules_by_key) == 2
            ):
                populate_runs()
            return orig_post(url, json)

        c.post = post_with_pop
        return c

    result = q4.run_live_fixture(
        cfg,
        client_factory=smart_factory,
        now_utc=fake_now,
        monotonic=lambda: 0.0,
        sleep=lambda _s: None,
    )
    assert result["passed"] is True
    # Only TWO distinct schedules were created on the server despite the dropped ACK!
    assert len(server.schedules_by_key) == 2
    assert len(server.schedules_by_id) == 2
    # Interrupted disable retried with the exact same request_key and succeeded.
    assert len(server.disable_calls) == 2
    assert server.disable_calls[0]["request_key"] == server.disable_calls[1]["request_key"]
    saved = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    assert saved["phase"] == "qualified"
    assert saved["cron"]["attempts"] == 2
    assert saved["disable"]["attempts"] == 2 and saved["disable"]["completed"] is True


def test_cleanup_on_error_disables_only_owned_schedule_and_never_hides_original_failure(tmp_path):
    cfg = _driver_config(tmp_path)
    server = _FakeMCPServer(
        fail_observe=TimeoutError("observer timed out waiting for occurrences"),
        always_fail_disable=True,
    )
    with pytest.raises(TimeoutError, match="observer timed out"):
        q4.run_live_fixture(
            cfg,
            client_factory=server.client_factory,
            now_utc=lambda: datetime(2026, 12, 3, 10, 4, 30, tzinfo=timezone.utc),
            monotonic=lambda: 0.0,
            sleep=lambda _s: None,
        )
    saved = json.loads(cfg.journal_file.read_text(encoding="utf-8"))
    assert saved["phase"] == "failed"
    assert any(err["type"] == "TimeoutError" for err in saved["errors"])
    assert any(err["stage"] == "cleanup_disable_schedule" for err in saved["errors"])
    # Journal refuses to disable foreign schedules not created by this journal.
    journal = q4_journal.Q4MutationJournal.load(cfg.journal_file)
    with pytest.raises(RuntimeError, match="not created by this Q4 journal"):
        journal.begin_disable("foreign-schedule-id")


def test_restart_misfire_classifier_rejects_unobserved_and_inconsistent_windows():
    sid = str(uuid4())
    # No missed UTC minute between 10:11:10 and 10:11:50
    res_no_miss = q4_ev.classify_restart_misfire(
        [],
        restart_schedule_id=sid,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 10, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 11, 50, tzinfo=timezone.utc),
        post_restart_observed_until=datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )
    assert res_no_miss["classification"] == "unobserved_no_missed_minute"

    # Run created DURING claimed downtime -> inconsistent_downtime_fire
    bad_run = {
        "schedule_id": sid,
        "native_run_id": str(uuid4()),
        "created_at": "2026-12-03T10:12:00Z",
        "additional_metadata": {"hatchet__cron_scheduled_at": "2026-12-03T10:12:00Z"},
    }
    res_bad = q4_ev.classify_restart_misfire(
        [bad_run],
        restart_schedule_id=sid,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
        post_restart_observed_until=datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )
    assert res_bad["classification"] == "inconsistent_downtime_fire"

    # Pre-restart run only, missing post-restart run -> unobserved_no_post_restart_fire
    pre_run = {
        "schedule_id": sid,
        "native_run_id": str(uuid4()),
        "created_at": "2026-12-03T10:11:00Z",
        "additional_metadata": {"hatchet__cron_scheduled_at": "2026-12-03T10:11:00Z"},
    }
    res_no_post = q4_ev.classify_restart_misfire(
        [pre_run],
        restart_schedule_id=sid,
        engine_stopped_at=datetime(2026, 12, 3, 10, 11, 20, tzinfo=timezone.utc),
        engine_started_at=datetime(2026, 12, 3, 10, 13, 20, tzinfo=timezone.utc),
        post_restart_observed_until=datetime(2026, 12, 3, 10, 15, 0, tzinfo=timezone.utc),
        dispatch_deadline_seconds=30,
    )
    assert res_no_post["classification"] == "unobserved_no_post_restart_fire"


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
