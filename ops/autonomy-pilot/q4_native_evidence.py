"""Bounded authenticated Hatchet native-history reader, exporter, and validator for Q4.

Pinned compatibility:
- Hatchet engine: 0.120.24
- PostgreSQL: 17.7
- Hatchet Python SDK: 1.46.0

On this pinned engine:
- Native workflow input is wrapped as ``{"input": {...}, "parents": {...}, "triggers": {...}}``.
- ``V1WorkflowRunDetails.task_events`` is empty; actual task events are read via
  ``TaskApi(api_client).v1_task_event_list(task.task_external_id, offset=0, limit=100)``.
- Metadata keys ``autonomy_schedule_id``, ``autonomy_command_id``, and reserved
  ``hatchet__cron_scheduled_at`` / ``hatchet__cron_expression`` / ``hatchet__cron_name``
  are verified directly against SDK responses rather than caller assertions.
- Native payloads must remain opaque (IDs, states, digests, deadlines only).

Default CLI mode is read-only / dry-run. Never executes arbitrary shell commands.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
from importlib.metadata import version as pkg_version
import json
import os
from pathlib import Path
import re
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

EVIDENCE_SCHEMA_VERSION = "q4.native_evidence.v1"
EXPECTED_PINS = {
    "hatchet_engine": "0.120.24",
    "postgres": "17.7",
    "hatchet_sdk": "1.46.0",
}
SCHEDULE_ENTRY_WORKFLOW = "autonomy-schedule-entry-v1"
MAX_RUNS_PER_SCHEDULE = 100
MAX_TASK_EVENTS = 100
VALID_MISFIRE_CLASSIFICATIONS = frozenset({"skipped_no_backfill", "engine_delayed_fire"})
FORBIDDEN_PAYLOAD_KEYS = frozenset(
    {
        "prompt",
        "manuscript",
        "objective",
        "secret",
        "token",
        "password",
        "authorization",
        "api_key",
        "private_key",
        "deliverable",
        "acceptance_criteria",
        "context",
    }
)
FORBIDDEN_ISOLATED_TARGETS = frozenset(
    {
        "companions",
        "companions-canary",
        "companions-canary-staging",
        "task-system-worker",
        "caddy",
        "postgres",
        "postgresql",
        "sshd",
    }
)


def _utc(value: Any, label: str = "timestamp") -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{label} is not a valid RFC3339 timestamp") from exc
    else:
        raise ValueError(f"{label} is missing or invalid")
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{label} must be UTC timezone-aware")
    return parsed.astimezone(timezone.utc)


def _iso_z(dt: datetime) -> str:
    return _utc(dt).isoformat().replace("+00:00", "Z")


def _canonical_digest(payload: dict[str, Any]) -> str:
    body = {k: v for k, v in payload.items() if k != "evidence_digest"}
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(raw).hexdigest()


def unwrap_native_input(value: Any) -> dict[str, Any]:
    """Unwrap SDK 1.46 native workflow input ``{input, parents, triggers}``."""
    if not isinstance(value, dict):
        raise ValueError("native workflow input must be an object")
    if set(value) == {"input", "parents", "triggers"}:
        if (
            not isinstance(value["input"], dict)
            or not isinstance(value["parents"], dict)
            or not isinstance(value["triggers"], dict)
        ):
            raise ValueError("native workflow input wrapper is malformed")
        return dict(value["input"])
    return dict(value)


def _contains_forbidden_keys(obj: Any) -> list[str]:
    found: list[str] = []
    if isinstance(obj, dict):
        for key, val in obj.items():
            lowered = str(key).lower()
            if lowered in FORBIDDEN_PAYLOAD_KEYS:
                found.append(str(key))
            found.extend(_contains_forbidden_keys(val))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_contains_forbidden_keys(item))
    return sorted(set(found))


def _status_str(value: Any) -> str:
    raw = getattr(value, "value", value)
    return str(raw) if raw is not None else "UNKNOWN"


def _validate_hatchet_tenant_jwt(token: str, expected_tenant_id: str) -> None:
    try:
        parts = token.split(".")
        if len(parts) != 3:
            raise ValueError
        payload = parts[1] + "=" * (-len(parts[1]) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload.encode("ascii")))
        if (
            str(UUID(expected_tenant_id)) != expected_tenant_id
            or claims.get("sub") != expected_tenant_id
            or type(claims.get("exp")) is not int
            or claims["exp"] <= time.time()
        ):
            raise ValueError
    except (ValueError, TypeError, UnicodeError, json.JSONDecodeError):
        raise RuntimeError(
            "Hatchet client token is not scoped to the approved isolated pilot tenant"
        ) from None


def build_authenticated_hatchet_client(environ: dict[str, str] | None = None) -> Any:
    """Build a pinned TLS-authenticated Hatchet SDK 1.46.0 client for read-only evidence export."""
    if pkg_version("hatchet-sdk") != EXPECTED_PINS["hatchet_sdk"]:
        raise RuntimeError(f"Q4 evidence reader requires hatchet-sdk=={EXPECTED_PINS['hatchet_sdk']}")
    env = os.environ if environ is None else environ

    def req(name: str) -> str:
        val = env.get(name, "").strip()
        if not val:
            raise RuntimeError(f"{name} is required for native evidence readback")
        return val

    server_url = req("HATCHET_SERVER_URL")
    parsed = urlsplit(server_url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise RuntimeError("HATCHET_SERVER_URL must be an authenticated private HTTPS URL")
    ca_file = req("HATCHET_CA_FILE")
    if not Path(ca_file).is_file():
        raise RuntimeError("HATCHET_CA_FILE does not exist")
    token = req("HATCHET_CLIENT_TOKEN")
    tenant_id = req("AUTONOMY_HATCHET_TENANT_ID")
    _validate_hatchet_tenant_jwt(token, tenant_id)

    from hatchet_sdk import Hatchet
    from hatchet_sdk.config import ClientConfig, ClientTLSConfig

    config = ClientConfig(
        token=token,
        host_port=req("HATCHET_HOST_PORT"),
        server_url=server_url,
        tls_config=ClientTLSConfig(
            strategy="tls",
            root_ca_file=ca_file,
            server_name=req("HATCHET_SERVER_NAME"),
        ),
    )
    return Hatchet(config=config)


def missed_utc_minutes(engine_stopped_at: datetime, engine_started_at: datetime) -> list[str]:
    """Return every UTC minute boundary strictly inside (engine_stopped_at, engine_started_at)."""
    stopped = _utc(engine_stopped_at, "engine_stopped_at")
    started = _utc(engine_started_at, "engine_started_at")
    if started <= stopped:
        return []
    first = stopped.replace(second=0, microsecond=0) + timedelta(minutes=1)
    minutes: list[str] = []
    cur = first
    while cur < started:
        minutes.append(_iso_z(cur))
        cur += timedelta(minutes=1)
    return minutes


def _fetch_task_events(hatchet: Any, task_external_id: str, *, limit: int = MAX_TASK_EVENTS) -> list[dict[str, Any]]:
    """Read actual task events using official TaskApi.v1_task_event_list on SDK 1.46.0."""
    from hatchet_sdk.clients.rest.api.task_api import TaskApi

    bounded_limit = max(1, min(int(limit), MAX_TASK_EVENTS))
    with hatchet.runs.client() as api_client:
        event_list = TaskApi(api_client).v1_task_event_list(
            task_external_id, offset=0, limit=bounded_limit
        )
    rows = getattr(event_list, "rows", None) or []
    events: list[dict[str, Any]] = []
    for ev in rows[:bounded_limit]:
        ts = getattr(ev, "timestamp", None)
        events.append(
            {
                "task_external_id": task_external_id,
                "event_id": getattr(ev, "id", None),
                "event_type": _status_str(getattr(ev, "event_type", None)),
                "timestamp": _iso_z(ts) if ts is not None else None,
                "worker_id": getattr(ev, "worker_id", None),
                "retry_count": getattr(ev, "retry_count", None),
                "attempt": getattr(ev, "attempt", None),
            }
        )
    return events


def _read_schedule_runs(
    hatchet: Any,
    schedule_id: str,
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    max_runs: int = MAX_RUNS_PER_SCHEDULE,
    task_event_reader: Any = None,
) -> list[dict[str, Any]]:
    """Bounded read of native workflow runs and task events for one schedule_id."""
    bounded = max(1, min(int(max_runs), MAX_RUNS_PER_SCHEDULE))
    listing = hatchet.runs.list(
        since=since,
        until=until,
        additional_metadata={"autonomy_schedule_id": schedule_id},
        limit=bounded,
        offset=0,
        include_payloads=True,
    )
    summaries = getattr(listing, "rows", None) or []
    reader = task_event_reader or _fetch_task_events
    exported: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for summary in summaries[:bounded]:
        native_run_id = getattr(summary, "workflow_run_external_id", None) or getattr(
            getattr(summary, "metadata", None), "id", None
        )
        if not isinstance(native_run_id, str) or not native_run_id or native_run_id in seen_ids:
            continue
        seen_ids.add(native_run_id)
        details = hatchet.runs.get(native_run_id)
        run = getattr(details, "run", None)
        if run is None:
            raise RuntimeError(f"Hatchet returned no run details for {native_run_id}")
        run_meta = getattr(run, "metadata", None)
        fetched_id = getattr(run_meta, "id", None)
        if fetched_id != native_run_id:
            raise RuntimeError("Hatchet run metadata ID did not match requested workflow_run_id")
        unwrapped_input = unwrap_native_input(getattr(run, "input", None))
        forbidden = _contains_forbidden_keys(unwrapped_input)
        if forbidden:
            raise RuntimeError(f"native run input contains non-opaque keys: {forbidden}")
        additional = getattr(run, "additional_metadata", None)
        if not isinstance(additional, dict):
            raise RuntimeError(f"native run {native_run_id} is missing additional_metadata")
        # Retain only exact opaque schedule metadata keys.
        filtered_meta = {
            k: additional[k]
            for k in (
                "autonomy_schedule_id",
                "autonomy_command_id",
                "hatchet__cron_expression",
                "hatchet__cron_name",
                "hatchet__cron_scheduled_at",
            )
            if k in additional
        }
        tasks = getattr(details, "tasks", None) or []
        task_events: list[dict[str, Any]] = []
        workflow_name = getattr(run, "display_name", None)
        for task in tasks[:10]:
            ext_id = getattr(task, "task_external_id", None)
            if not workflow_name:
                workflow_name = getattr(task, "workflow_name", None)
            if isinstance(ext_id, str) and ext_id:
                task_events.extend(reader(hatchet, ext_id))
        created_at = getattr(run, "created_at", None)
        started_at = getattr(run, "started_at", None)
        finished_at = getattr(run, "finished_at", None)
        exported.append(
            {
                "schedule_id": schedule_id,
                "native_run_id": native_run_id,
                "workflow_name": workflow_name or SCHEDULE_ENTRY_WORKFLOW,
                "status": _status_str(getattr(run, "status", None)),
                "input": unwrapped_input,
                "additional_metadata": filtered_meta,
                "created_at": _iso_z(created_at) if created_at is not None else None,
                "started_at": _iso_z(started_at) if started_at is not None else None,
                "finished_at": _iso_z(finished_at) if finished_at is not None else None,
                "task_events": task_events,
            }
        )
    return exported


def classify_restart_misfire(
    native_runs: list[dict[str, Any]],
    *,
    restart_schedule_id: str,
    engine_stopped_at: datetime,
    engine_started_at: datetime,
    post_restart_observed_until: datetime,
    dispatch_deadline_seconds: int,
) -> dict[str, Any]:
    """Deterministically classify engine restart/misfire outcome from actual native runs."""
    stopped = _utc(engine_stopped_at, "engine_stopped_at")
    started = _utc(engine_started_at, "engine_started_at")
    obs_until = _utc(post_restart_observed_until, "post_restart_observed_until")
    missed = missed_utc_minutes(stopped, started)
    missed_set = set(missed)
    next_post_minute = started.replace(second=0, microsecond=0) + timedelta(minutes=1)
    min_post_obs = next_post_minute + timedelta(seconds=dispatch_deadline_seconds)

    scoped = [r for r in native_runs if r.get("schedule_id") == restart_schedule_id]
    pre_ids: list[str] = []
    post_ids: list[str] = []
    missed_observed: list[dict[str, str]] = []
    downtime_anomalies: list[str] = []

    for run in scoped:
        meta = run.get("additional_metadata") or {}
        nominal_raw = meta.get("hatchet__cron_scheduled_at")
        created_raw = run.get("created_at")
        if not nominal_raw or not created_raw:
            continue
        nominal = _utc(nominal_raw, "hatchet__cron_scheduled_at")
        created = _utc(created_raw, "created_at")
        nominal_iso = _iso_z(nominal)
        run_id = str(run.get("native_run_id", ""))
        if created <= stopped and nominal <= stopped:
            pre_ids.append(run_id)
        elif nominal_iso in missed_set:
            if created < started:
                downtime_anomalies.append(run_id)
            else:
                missed_observed.append(
                    {
                        "nominal_at": nominal_iso,
                        "native_run_id": run_id,
                        "created_at": _iso_z(created),
                    }
                )
        elif nominal >= next_post_minute and created >= started:
            post_ids.append(run_id)

    observed_missed_nominals = {item["nominal_at"] for item in missed_observed}
    missed_skipped = [m for m in missed if m not in observed_missed_nominals]

    if not missed:
        classification = "unobserved_no_missed_minute"
    elif obs_until < min_post_obs:
        classification = "unobserved_short_post_restart_window"
    elif downtime_anomalies:
        classification = "inconsistent_downtime_fire"
    elif not pre_ids:
        classification = "unobserved_no_pre_restart_fire"
    elif not post_ids:
        classification = "unobserved_no_post_restart_fire"
    elif not missed_observed:
        classification = "skipped_no_backfill"
    else:
        classification = "engine_delayed_fire"

    return {
        "restart_schedule_id": restart_schedule_id,
        "engine_stopped_at": _iso_z(stopped),
        "engine_started_at": _iso_z(started),
        "post_restart_observed_until": _iso_z(obs_until),
        "missed_nominal_minutes": missed,
        "pre_restart_native_run_ids": sorted(pre_ids),
        "post_restart_native_run_ids": sorted(post_ids),
        "missed_fires_observed": sorted(missed_observed, key=lambda x: x["nominal_at"]),
        "missed_fires_skipped": missed_skipped,
        "classification": classification,
    }


def export_native_evidence(
    hatchet: Any,
    *,
    once_schedule_id: str,
    cron_schedule_id: str,
    once_native_trigger_id: str,
    cron_native_trigger_id: str,
    once_at: datetime,
    disabled_at: datetime,
    dispatch_deadline_seconds: int,
    restart_window: dict[str, Any],
    since: datetime | None = None,
    until: datetime | None = None,
    task_event_reader: Any = None,
    pins: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Read bounded native Hatchet history and export a digest-bound Q4 evidence object."""
    schedule_ids = [once_schedule_id, cron_schedule_id]
    restart_schedule_id = str(restart_window.get("restart_schedule_id") or cron_schedule_id)
    if restart_schedule_id not in schedule_ids:
        schedule_ids.append(restart_schedule_id)

    native_runs: list[dict[str, Any]] = []
    for sid in schedule_ids:
        native_runs.extend(
            _read_schedule_runs(
                hatchet, sid, since=since, until=until, task_event_reader=task_event_reader
            )
        )

    def _trigger_state(native_trigger_id: str) -> str:
        kind, sep, ident = native_trigger_id.partition(":")
        if not sep or kind not in {"once", "cron"}:
            raise ValueError("invalid native_trigger_id")
        client = hatchet.cron if kind == "cron" else hatchet.scheduled
        try:
            ref = client.get(ident)
            return "active" if ref is not None else "deleted_or_disabled"
        except Exception:
            return "deleted_or_disabled"

    schedules: dict[str, dict[str, Any]] = {
        once_schedule_id: {
            "kind": "once",
            "native_trigger_id": once_native_trigger_id,
            "once_at": _iso_z(once_at),
            "trigger_state": _trigger_state(once_native_trigger_id),
        },
        cron_schedule_id: {
            "kind": "cron",
            "native_trigger_id": cron_native_trigger_id,
            "cron": "* * * * *",
            "timezone": "UTC",
            "disabled_at": _iso_z(disabled_at),
            "trigger_state": _trigger_state(cron_native_trigger_id),
        },
    }
    if restart_schedule_id not in schedules:
        restart_trigger_id = str(restart_window.get("restart_native_trigger_id") or "")
        schedules[restart_schedule_id] = {
            "kind": "cron",
            "native_trigger_id": restart_trigger_id,
            "cron": "* * * * *",
            "timezone": "UTC",
            "trigger_state": _trigger_state(restart_trigger_id) if restart_trigger_id else "unknown",
        }

    restart_misfire = classify_restart_misfire(
        native_runs,
        restart_schedule_id=restart_schedule_id,
        engine_stopped_at=restart_window["engine_stopped_at"],
        engine_started_at=restart_window["engine_started_at"],
        post_restart_observed_until=restart_window["post_restart_observed_until"],
        dispatch_deadline_seconds=dispatch_deadline_seconds,
    )

    evidence: dict[str, Any] = {
        "schema_version": EVIDENCE_SCHEMA_VERSION,
        "source": "native_engine_fire_history",
        "fixture_only": True,
        "captured_at": _iso_z(datetime.now(timezone.utc)),
        "pins": dict(pins or EXPECTED_PINS),
        "schedules": schedules,
        "native_runs": native_runs,
        "restart_misfire": restart_misfire,
    }
    evidence["evidence_digest"] = _canonical_digest(evidence)
    return evidence


def validate_native_evidence(
    native_evidence: Any,
    *,
    rows: list[dict[str, Any]],
    once_schedule_id: str,
    cron_schedule_id: str,
    once_at: datetime,
    disabled_at: datetime,
    dispatch_deadline_seconds: int,
) -> dict[str, Any]:
    """Strictly validate genuine native-engine fire history and restart/misfire proof.

    Rejects boolean-only stubs, missing digests, mismatched schedule/metadata
    bindings, non-opaque payloads, missing task events, post-disable native
    runs, or inconsistent/unobserved restart/misfire records.
    """
    checks: list[dict[str, Any]] = []

    def add(name: str, passed: bool, detail: str) -> None:
        checks.append({"name": name, "passed": passed, "detail": detail})

    if not isinstance(native_evidence, dict):
        add("native_evidence_schema", False, "native evidence must be a JSON object")
        return {"passed": False, "checks": checks}

    schema_ok = (
        native_evidence.get("schema_version") == EVIDENCE_SCHEMA_VERSION
        and native_evidence.get("source") == "native_engine_fire_history"
        and native_evidence.get("fixture_only") is True
        and isinstance(native_evidence.get("captured_at"), str)
    )
    add(
        "native_evidence_schema",
        schema_ok,
        "ok" if schema_ok else "missing or invalid q4.native_evidence.v1 header",
    )

    pins_ok = native_evidence.get("pins") == EXPECTED_PINS
    add(
        "native_evidence_pins",
        pins_ok,
        "ok" if pins_ok else f"expected pins {EXPECTED_PINS}",
    )

    supplied_digest = native_evidence.get("evidence_digest")
    digest_ok = (
        isinstance(supplied_digest, str)
        and bool(re.fullmatch(r"[0-9a-f]{64}", supplied_digest))
        and supplied_digest == _canonical_digest(native_evidence)
    )
    add(
        "native_evidence_digest",
        digest_ok,
        "ok" if digest_ok else "native evidence SHA-256 digest is missing or mismatched",
    )

    forbidden = _contains_forbidden_keys(native_evidence)
    add(
        "native_payload_opaque",
        not forbidden,
        "ok" if not forbidden else f"forbidden non-opaque keys present: {forbidden}",
    )

    schedules = native_evidence.get("schedules")
    if not isinstance(schedules, dict):
        add("native_schedule_bindings", False, "schedules map is missing")
        return {"passed": False, "checks": checks}

    once_sched = schedules.get(once_schedule_id)
    cron_sched = schedules.get(cron_schedule_id)
    try:
        utc_once = _utc(once_at, "once_at")
        utc_disabled = _utc(disabled_at, "disabled_at")
        bindings_ok = (
            isinstance(once_sched, dict)
            and once_sched.get("kind") == "once"
            and isinstance(once_sched.get("native_trigger_id"), str)
            and once_sched["native_trigger_id"].startswith("once:")
            and len(once_sched["native_trigger_id"]) > 5
            and _utc(once_sched.get("once_at"), "schedules.once.once_at") == utc_once
            and isinstance(cron_sched, dict)
            and cron_sched.get("kind") == "cron"
            and isinstance(cron_sched.get("native_trigger_id"), str)
            and cron_sched["native_trigger_id"].startswith("cron:")
            and len(cron_sched["native_trigger_id"]) > 5
            and cron_sched.get("cron") == "* * * * *"
            and cron_sched.get("timezone") == "UTC"
        )
    except ValueError:
        bindings_ok = False
    add(
        "native_schedule_bindings",
        bindings_ok,
        "ok" if bindings_ok else "once/cron native trigger bindings are incomplete or mismatched",
    )

    native_runs = native_evidence.get("native_runs")
    if not isinstance(native_runs, list) or not native_runs:
        add("native_runs_present", False, "native_runs list is missing or empty")
        return {"passed": False, "checks": checks}

    seen_native_ids: set[str] = set()
    run_errors: list[str] = []
    event_errors: list[str] = []
    post_disable_native: list[str] = []
    native_by_schedule_nominal: dict[tuple[str, str], str] = {}

    for idx, run in enumerate(native_runs):
        if not isinstance(run, dict):
            run_errors.append(f"run {idx}: not an object")
            continue
        nid = run.get("native_run_id")
        sid = run.get("schedule_id")
        if not isinstance(nid, str) or not nid.strip():
            run_errors.append(f"run {idx}: missing native_run_id")
            continue
        if nid in seen_native_ids:
            run_errors.append(f"run {idx}: duplicate native_run_id {nid}")
            continue
        seen_native_ids.add(nid)
        if sid not in schedules:
            run_errors.append(f"run {idx}: unknown schedule_id {sid}")
            continue
        try:
            unwrapped = unwrap_native_input(run.get("input"))
        except ValueError as exc:
            run_errors.append(f"run {idx}: {exc}")
            continue
        if unwrapped != {"schedule_id": sid}:
            run_errors.append(f"run {idx}: input does not match schedule_id {sid}")
            continue
        meta = run.get("additional_metadata")
        if (
            not isinstance(meta, dict)
            or meta.get("autonomy_schedule_id") != sid
            or not isinstance(meta.get("autonomy_command_id"), str)
            or not meta["autonomy_command_id"].strip()
        ):
            run_errors.append(f"run {idx}: autonomy_schedule_id/autonomy_command_id mismatch")
            continue
        try:
            created = _utc(run.get("created_at"), f"run {idx}.created_at")
        except ValueError as exc:
            run_errors.append(str(exc))
            continue

        sched_info = schedules[sid]
        if sched_info.get("kind") == "once":
            if created < utc_once:
                run_errors.append(f"run {idx}: once native run predates once_at")
            native_by_schedule_nominal[(sid, _iso_z(utc_once))] = nid
        elif sched_info.get("kind") == "cron":
            if (
                meta.get("hatchet__cron_expression") != "* * * * *"
                or meta.get("hatchet__cron_name") != f"autonomy-{sid}"
            ):
                run_errors.append(f"run {idx}: reserved cron metadata mismatch")
                continue
            try:
                nominal = _utc(
                    meta.get("hatchet__cron_scheduled_at"),
                    f"run {idx}.hatchet__cron_scheduled_at",
                )
            except ValueError as exc:
                run_errors.append(str(exc))
                continue
            if nominal.second != 0 or nominal.microsecond != 0:
                run_errors.append(f"run {idx}: cron nominal time is not on a UTC minute boundary")
            if created < nominal:
                run_errors.append(f"run {idx}: cron native run predates hatchet__cron_scheduled_at")
            if sid == cron_schedule_id and created > utc_disabled:
                post_disable_native.append(nid)
            native_by_schedule_nominal[(sid, _iso_z(nominal))] = nid

        events = run.get("task_events")
        if not isinstance(events, list) or not events:
            event_errors.append(f"run {nid}: missing v1_task_event_list task_events")
        else:
            for ev in events:
                if (
                    not isinstance(ev, dict)
                    or not isinstance(ev.get("task_external_id"), str)
                    or not ev["task_external_id"].strip()
                    or not isinstance(ev.get("event_type"), str)
                    or not ev["event_type"].strip()
                ):
                    event_errors.append(f"run {nid}: malformed task_event entry")
                    break
                try:
                    _utc(ev.get("timestamp"), f"run {nid}.task_event.timestamp")
                except ValueError:
                    event_errors.append(f"run {nid}: invalid task_event timestamp")
                    break

    add(
        "native_runs_metadata_and_inputs",
        not run_errors,
        "ok" if not run_errors else "; ".join(run_errors[:5]),
    )
    add(
        "native_task_events_present",
        not event_errors,
        "ok" if not event_errors else "; ".join(event_errors[:5]),
    )
    add(
        "native_no_post_disable_runs",
        not post_disable_native,
        "ok" if not post_disable_native else f"post-disable native runs: {post_disable_native}",
    )

    # Cross-check MCP observer rows against native runs
    missing_native_matches: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        sid = row.get("schedule_id")
        nom = row.get("nominal_at")
        if isinstance(sid, str) and isinstance(nom, str):
            try:
                norm_nom = _iso_z(_utc(nom))
            except ValueError:
                continue
            if (sid, norm_nom) not in native_by_schedule_nominal:
                missing_native_matches.append(f"{sid}@{norm_nom}")
    add(
        "native_matches_observed_occurrences",
        not missing_native_matches,
        "ok"
        if not missing_native_matches
        else f"observed rows missing from native history: {missing_native_matches}",
    )

    # Validate restart/misfire observation against actual native runs
    rm = native_evidence.get("restart_misfire")
    if not isinstance(rm, dict):
        add("native_restart_misfire_evidence", False, "restart_misfire observation is missing")
        return {"passed": False, "checks": checks}

    restart_sid = rm.get("restart_schedule_id")
    if not isinstance(restart_sid, str) or restart_sid not in schedules:
        add(
            "native_restart_misfire_evidence",
            False,
            "restart_schedule_id is missing or not in schedules",
        )
        return {"passed": False, "checks": checks}

    try:
        recomputed = classify_restart_misfire(
            native_runs,
            restart_schedule_id=restart_sid,
            engine_stopped_at=rm.get("engine_stopped_at"),
            engine_started_at=rm.get("engine_started_at"),
            post_restart_observed_until=rm.get("post_restart_observed_until"),
            dispatch_deadline_seconds=dispatch_deadline_seconds,
        )
    except ValueError as exc:
        add("native_restart_misfire_evidence", False, f"invalid restart timestamps: {exc}")
        return {"passed": False, "checks": checks}

    rm_matches = (
        recomputed["classification"] in VALID_MISFIRE_CLASSIFICATIONS
        and rm.get("classification") == recomputed["classification"]
        and rm.get("missed_nominal_minutes") == recomputed["missed_nominal_minutes"]
        and rm.get("pre_restart_native_run_ids") == recomputed["pre_restart_native_run_ids"]
        and rm.get("post_restart_native_run_ids") == recomputed["post_restart_native_run_ids"]
        and rm.get("missed_fires_observed") == recomputed["missed_fires_observed"]
        and rm.get("missed_fires_skipped") == recomputed["missed_fires_skipped"]
    )
    add(
        "native_restart_misfire_evidence",
        rm_matches,
        f"verified {recomputed['classification']}"
        if rm_matches
        else (
            f"restart/misfire proof invalid or unobserved "
            f"(computed={recomputed['classification']}, claimed={rm.get('classification')})"
        ),
    )

    return {"passed": all(c["passed"] for c in checks), "checks": checks}


def build_restart_misfire_plan(
    *,
    isolated_engine_unit: str,
    project_id: str,
    schedule_id: str,
    dispatch_deadline_seconds: int = 120,
    missed_minutes_count: int = 2,
) -> dict[str, Any]:
    """Build a reproducible, read-only plan for a NEW isolated pilot engine restart/misfire test.

    Rejects protected production/canary service names and never accepts or
    executes arbitrary shell commands.
    """
    unit = isolated_engine_unit.strip()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._@-]{2,80}", unit):
        raise ValueError("isolated_engine_unit must be a strict systemd/container unit name")
    lowered = unit.lower().removesuffix(".service")
    if lowered in FORBIDDEN_ISOLATED_TARGETS or not any(
        marker in lowered for marker in ("isolated", "pilot", "q4", "hatchet")
    ):
        raise ValueError(
            "restart procedure is restricted to a dedicated isolated pilot engine unit"
        )
    if type(missed_minutes_count) is not int or not 1 <= missed_minutes_count <= 5:
        raise ValueError("missed_minutes_count must be between 1 and 5")
    if type(dispatch_deadline_seconds) is not int or not 1 <= dispatch_deadline_seconds <= 300:
        raise ValueError("dispatch_deadline_seconds must be between 1 and 300")

    return {
        "mode": "dry_run_plan_only",
        "executed": False,
        "fixture_only": True,
        "pins": dict(EXPECTED_PINS),
        "isolated_engine_unit": unit,
        "project_id": project_id,
        "schedule_id": schedule_id,
        "missed_minutes_count": missed_minutes_count,
        "dispatch_deadline_seconds": dispatch_deadline_seconds,
        "steps": [
            "1. Confirm at least one pre-restart native cron occurrence has fired for schedule_id and record its native_run_id.",
            f"2. Stop ONLY the isolated engine unit ({unit}) mid-minute (e.g. :20Z) and record exact UTC engine_stopped_at.",
            f"3. Keep {unit} stopped across at least {missed_minutes_count} full UTC minute boundaries so missed_nominal_minutes is non-empty.",
            f"4. Start {unit} mid-minute (e.g. :20Z) and record exact UTC engine_started_at.",
            f"5. Observe passively through at least one full post-restart UTC minute plus {dispatch_deadline_seconds}s dispatch deadline; record post_restart_observed_until.",
            "6. Run q4_native_evidence.py --export (read-only Hatchet SDK 1.46.0 + TaskApi.v1_task_event_list) to write the digest-bound evidence JSON.",
            "7. Pass the exported evidence JSON to q4_mcp_schedule_fixture.py qualify() — never fabricate booleans.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Q4 native Hatchet evidence planner and read-only exporter (dry-run by default)"
    )
    parser.add_argument(
        "--export",
        action="store_true",
        help="Read-only export from authenticated TLS Hatchet API (requires explicit schedule IDs and restart timestamps)",
    )
    parser.add_argument("--once-schedule-id", default="")
    parser.add_argument("--cron-schedule-id", default="")
    parser.add_argument("--once-native-trigger-id", default="")
    parser.add_argument("--cron-native-trigger-id", default="")
    parser.add_argument("--once-at", default="")
    parser.add_argument("--disabled-at", default="")
    parser.add_argument("--dispatch-deadline-seconds", type=int, default=120)
    parser.add_argument("--restart-schedule-id", default="")
    parser.add_argument("--engine-stopped-at", default="")
    parser.add_argument("--engine-started-at", default="")
    parser.add_argument("--post-restart-observed-until", default="")
    parser.add_argument("--isolated-engine-unit", default="hatchet-isolated-pilot.service")
    parser.add_argument("--project-id", default="synthetic-garden-dry-run")
    parser.add_argument("--output", default="")
    args = parser.parse_args(argv)

    if not args.export:
        plan = build_restart_misfire_plan(
            isolated_engine_unit=args.isolated_engine_unit,
            project_id=args.project_id,
            schedule_id=args.cron_schedule_id or "00000000-0000-4000-8000-000000000000",
            dispatch_deadline_seconds=args.dispatch_deadline_seconds,
        )
        print(json.dumps(plan, sort_keys=True, indent=2))
        return 0

    if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") != "1":
        raise RuntimeError("native evidence export requires AUTONOMY_Q4_FIXTURE_ONLY=1")
    hatchet = build_authenticated_hatchet_client()
    evidence = export_native_evidence(
        hatchet,
        once_schedule_id=args.once_schedule_id,
        cron_schedule_id=args.cron_schedule_id,
        once_native_trigger_id=args.once_native_trigger_id,
        cron_native_trigger_id=args.cron_native_trigger_id,
        once_at=_utc(args.once_at, "once_at"),
        disabled_at=_utc(args.disabled_at, "disabled_at"),
        dispatch_deadline_seconds=args.dispatch_deadline_seconds,
        restart_window={
            "restart_schedule_id": args.restart_schedule_id or args.cron_schedule_id,
            "engine_stopped_at": _utc(args.engine_stopped_at, "engine_stopped_at"),
            "engine_started_at": _utc(args.engine_started_at, "engine_started_at"),
            "post_restart_observed_until": _utc(
                args.post_restart_observed_until, "post_restart_observed_until"
            ),
        },
    )
    text = json.dumps(evidence, sort_keys=True, indent=2) + "\n"
    if args.output:
        import importlib.util

        journal_path = Path(__file__).resolve().with_name("q4_journal.py")
        spec = importlib.util.spec_from_file_location("q4_journal", journal_path)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.atomic_write_json(Path(args.output), evidence)
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
