"""Bounded authenticated Hatchet native-history reader, exporter, operator probe, and validator for Q4.

Pinned compatibility:
- Hatchet engine: 0.120.24
- PostgreSQL: 17.7
- Hatchet Python SDK: 1.46.0

On this pinned engine:
- Native workflow input is wrapped as ``{"input": {...}, "parents": {...}, "triggers": {...}}``.
- ``V1WorkflowRunDetails.task_events`` is empty; actual task events are read via
  ``TaskApi(api_client).v1_task_event_list(task.task_external_id, offset=..., limit=100)``.
- Metadata keys ``autonomy_schedule_id``, ``autonomy_command_id``, and reserved
  ``hatchet__cron_scheduled_at`` / ``hatchet__cron_expression`` / ``hatchet__cron_name``
  are verified directly against SDK responses rather than caller assertions.
- Trigger deletion is accepted ONLY on an authenticated definite HTTP 404 (or explicit
  ``enabled=False``); auth/timeout/5xx errors are recorded as ``unknown_error`` and fail closed.
- Native run and task-event reads paginate completely up to bounded caps; hitting a cap
  with remaining pages fails closed rather than silently truncating history.
- Restart/misfire qualification requires trusted operator before/after unit provenance
  (isolated unit ID, InvocationID change, PID/ActiveEnterTimestamp, observed engine/PG/SDK
  identity, explicit system/user scope, immutable image digests, SDK version, and fresh
  correlation ID) paired with authenticated native fire history.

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
import subprocess
import time
from typing import Any, Callable
from urllib.parse import urlsplit
from uuid import UUID, uuid4

EVIDENCE_SCHEMA_VERSION = "q4.native_evidence.v2"
EXPECTED_PINS = {
    "hatchet_engine": "0.120.24",
    "postgres": "17.7",
    "hatchet_sdk": "1.46.0",
    # Immutable Config.Image references from the reviewed foundation-tls-evidence.json.
    "hatchet_engine_image_ref": "ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:81ae82598faa8bb14ce01e6fa18d26b156eff8e427dd88b4063dded28028f7fc",
    "postgres_image_ref": "docker.io/library/postgres@sha256:86e0b703649d7a792bd9243ee28afc9d8f7c6b2b5638077c9d6882d4d472bbfd",
}
SCHEDULE_ENTRY_WORKFLOW = "autonomy-schedule-entry-v1"
PAGE_SIZE = 100
MAX_PAGES_PER_SCHEDULE = 10
MAX_TOTAL_RUNS_PER_SCHEDULE = PAGE_SIZE * MAX_PAGES_PER_SCHEDULE
MAX_TASK_EVENT_PAGES = 10
VALID_MISFIRE_CLASSIFICATIONS = frozenset({"skipped_no_backfill", "engine_delayed_fire"})
DISABLED_TRIGGER_STATES = frozenset({"deleted_404", "deleted_verified_absent", "disabled"})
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


def _http_status_from_exception(exc: BaseException) -> int | None:
    status = getattr(exc, "status", None)
    if type(status) is int:
        return status
    response = getattr(exc, "response", None)
    code = getattr(response, "status_code", None)
    if type(code) is int:
        return code
    return None


def _is_definite_404(exc: BaseException) -> bool:
    if _http_status_from_exception(exc) == 404:
        return True
    try:
        from hatchet_sdk.clients.rest.exceptions import NotFoundException

        if isinstance(exc, NotFoundException):
            return True
    except ImportError:
        pass
    return False


def _validate_isolated_unit_name(unit_name: str) -> str:
    unit = unit_name.strip()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._@-]{2,80}", unit):
        raise ValueError("isolated_engine_unit must be a strict systemd/container unit name")
    lowered = unit.lower().removesuffix(".service")
    if lowered in FORBIDDEN_ISOLATED_TARGETS or not any(
        marker in lowered for marker in ("isolated", "pilot", "q4", "hatchet")
    ):
        raise ValueError(
            "restart procedure is restricted to a dedicated isolated pilot engine unit"
        )
    return unit


def _validate_container_name(name: str, label: str) -> str:
    cleaned = name.strip()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{1,80}", cleaned):
        raise ValueError(f"{label} must be a strict container name")
    if cleaned.lower() in FORBIDDEN_ISOLATED_TARGETS:
        raise ValueError(f"{label} must target an isolated pilot container, not a protected service")
    return cleaned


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


def probe_isolated_engine_state(
    unit_name: str,
    *,
    correlation_id: str,
    unit_scope: str = "system",
    engine_container: str | None = None,
    postgres_container: str | None = None,
    container_runtime: str = "podman",
    runner: Callable[..., Any] = subprocess.run,
    now_utc: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> dict[str, Any]:
    """Fixed read-only trusted operator probe for isolated unit identity and pinned images.

    Uses fixed argument vectors only (never ``shell=True``, never model-supplied commands).
    ``unit_scope`` explicitly selects ``systemctl show`` or ``systemctl --user show`` and is
    carried into the trusted provenance record for before/after scope consistency checks.
    Intended to be executed by the root operator outside any attempt sandbox before and after
    restarting the isolated pilot engine.
    """
    unit = _validate_isolated_unit_name(unit_name)
    if unit_scope not in {"user", "system"}:
        raise ValueError("unit_scope must be 'user' or 'system'")
    if not isinstance(correlation_id, str) or not correlation_id.strip():
        raise ValueError("correlation_id must be a non-empty string")
    if container_runtime not in {"podman", "docker"}:
        raise ValueError("container_runtime must be podman or docker")

    systemctl_cmd = ["systemctl"]
    if unit_scope == "user":
        systemctl_cmd.append("--user")
    systemctl_cmd.extend([
        "show",
        unit,
        "--property=Id,ActiveState,SubState,MainPID,InvocationID,ActiveEnterTimestamp",
        "--no-pager",
    ])
    proc = runner(
        systemctl_cmd,
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
        shell=False,
    )
    props: dict[str, str] = {}
    for line in (proc.stdout or "").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            props[k.strip()] = v.strip()

    main_pid_raw = props.get("MainPID", "")
    try:
        main_pid = int(main_pid_raw)
    except ValueError as exc:
        raise RuntimeError(f"systemctl show returned invalid MainPID {main_pid_raw!r}") from exc
    invocation_id = props.get("InvocationID", "")
    active_enter_raw = props.get("ActiveEnterTimestamp", "")
    if not props.get("Id") or not invocation_id or not active_enter_raw:
        raise RuntimeError("systemctl show omitted required unit identity fields")

    observed_engine_image: str | None = None
    if engine_container:
        ec = _validate_container_name(engine_container, "engine_container")
        ec_proc = runner(
            [container_runtime, "inspect", "--format", "{{.Config.Image}}", ec],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
            shell=False,
        )
        observed_engine_image = (ec_proc.stdout or "").strip() or None

    observed_postgres_image: str | None = None
    if postgres_container:
        pc = _validate_container_name(postgres_container, "postgres_container")
        pc_proc = runner(
            [container_runtime, "inspect", "--format", "{{.Config.Image}}", pc],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
            shell=False,
        )
        observed_postgres_image = (pc_proc.stdout or "").strip() or None

    observed_sdk = pkg_version("hatchet-sdk")
    return {
        "provenance_source": "trusted_operator_probe",
        "correlation_id": correlation_id,
        "probed_at": _iso_z(now_utc()),
        "unit_id": props["Id"],
        "unit_scope": unit_scope,
        "active_state": props.get("ActiveState", ""),
        "sub_state": props.get("SubState", ""),
        "main_pid": main_pid,
        "invocation_id": invocation_id,
        "active_enter_timestamp": active_enter_raw,
        "observed_versions": {
            "hatchet_engine_image": observed_engine_image,
            "postgres_image": observed_postgres_image,
            "hatchet_sdk": observed_sdk,
        },
    }


def _parse_active_enter(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _utc(value, "active_enter_timestamp")
    if isinstance(value, str):
        text = value.strip()
        try:
            return _utc(text, "active_enter_timestamp")
        except ValueError:
            pass
        # Support systemd UTC timestamp format e.g. "Thu 2026-12-03 10:13:20 UTC"
        m = re.search(r"(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2})\s+UTC$", text)
        if m:
            return _utc(f"{m.group(1)}T{m.group(2)}Z", "active_enter_timestamp")
    raise ValueError("active_enter_timestamp must be a valid UTC timestamp")


def build_restart_provenance(
    before_probe: dict[str, Any],
    after_probe: dict[str, Any],
    *,
    correlation_id: str,
) -> dict[str, Any]:
    """Assemble before/after operator unit probes into a restart provenance record."""
    return {
        "provenance_source": "trusted_operator_probe",
        "correlation_id": correlation_id,
        "unit_scope": before_probe.get("unit_scope"),
        "before": dict(before_probe),
        "after": dict(after_probe),
    }


def validate_restart_provenance(
    provenance: Any,
    *,
    engine_stopped_at: datetime,
    engine_started_at: datetime,
) -> tuple[bool, str]:
    """Verify trusted operator before/after probes prove an actual isolated engine restart & pins."""
    if not isinstance(provenance, dict):
        return False, "restart_provenance is missing"
    if provenance.get("provenance_source") != "trusted_operator_probe":
        return False, "restart_provenance is not from trusted_operator_probe"
    corr = provenance.get("correlation_id")
    if not isinstance(corr, str) or not corr.strip():
        return False, "restart_provenance correlation_id is missing"
    before = provenance.get("before")
    after = provenance.get("after")
    if not isinstance(before, dict) or not isinstance(after, dict):
        return False, "restart_provenance before/after snapshots are required"
    if (
        before.get("provenance_source") != "trusted_operator_probe"
        or after.get("provenance_source") != "trusted_operator_probe"
        or before.get("correlation_id") != corr
        or after.get("correlation_id") != corr
    ):
        return False, "before/after probe correlation_id or source mismatch"

    unit_scope = provenance.get("unit_scope")
    if unit_scope not in {"user", "system"}:
        return False, "restart_provenance unit_scope must be 'user' or 'system'"
    if before.get("unit_scope") != unit_scope or after.get("unit_scope") != unit_scope:
        return False, "before/after unit_scope does not match trusted provenance scope"

    unit_before = before.get("unit_id")
    unit_after = after.get("unit_id")
    if not isinstance(unit_before, str) or unit_before != unit_after:
        return False, "before/after unit_id missing or mismatched"
    try:
        _validate_isolated_unit_name(unit_before)
    except ValueError as exc:
        return False, str(exc)

    inv_before = before.get("invocation_id")
    inv_after = after.get("invocation_id")
    if (
        not isinstance(inv_before, str)
        or not inv_before.strip()
        or not isinstance(inv_after, str)
        or not inv_after.strip()
        or inv_before == inv_after
    ):
        return False, "InvocationID did not change across engine restart"

    pid_before = before.get("main_pid")
    pid_after = after.get("main_pid")
    if type(pid_before) is not int or pid_before <= 0 or type(pid_after) is not int or pid_after <= 0:
        return False, "before/after MainPID must be positive integers"
    if after.get("active_state") != "active":
        return False, f"post-restart unit active_state is {after.get('active_state')!r}, not 'active'"

    try:
        t_before_probe = _utc(before.get("probed_at"), "before.probed_at")
        t_after_probe = _utc(after.get("probed_at"), "after.probed_at")
        enter_before = _parse_active_enter(before.get("active_enter_timestamp"))
        enter_after = _parse_active_enter(after.get("active_enter_timestamp"))
    except ValueError as exc:
        return False, str(exc)

    if not (t_before_probe <= engine_stopped_at < engine_started_at <= t_after_probe):
        return False, "probe timestamps do not bracket engine_stopped_at..engine_started_at"
    if enter_after <= enter_before or enter_after <= engine_stopped_at:
        return False, "post-restart ActiveEnterTimestamp does not prove a fresh start after stop"
    if abs((enter_after - engine_started_at).total_seconds()) > 60:
        return False, "post-restart ActiveEnterTimestamp disagrees with engine_started_at by >60s"

    # Verify observed versions from actual operator probe (not hardcoded defaults).
    for label, snap in (("before", before), ("after", after)):
        obs = snap.get("observed_versions")
        if not isinstance(obs, dict):
            return False, f"{label}.observed_versions is missing"
        eng_img = obs.get("hatchet_engine_image")
        pg_img = obs.get("postgres_image")
        sdk_ver = obs.get("hatchet_sdk")
        if eng_img != EXPECTED_PINS["hatchet_engine_image_ref"]:
            return False, f"{label} observed hatchet_engine_image does not match the reviewed immutable digest"
        if pg_img != EXPECTED_PINS["postgres_image_ref"]:
            return False, f"{label} observed postgres_image does not match the reviewed immutable digest"
        if sdk_ver != EXPECTED_PINS["hatchet_sdk"]:
            return False, f"{label} observed hatchet_sdk does not match {EXPECTED_PINS['hatchet_sdk']}"

    return True, "ok"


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


def _has_more_pages(pagination: Any, fetched_count: int, page_size: int) -> bool:
    if pagination is not None:
        cur = getattr(pagination, "current_page", None)
        num = getattr(pagination, "num_pages", None)
        if type(cur) is int and type(num) is int:
            return cur < num
    return fetched_count >= page_size


def _fetch_task_events(
    hatchet: Any,
    task_external_id: str,
    *,
    page_size: int = PAGE_SIZE,
    max_pages: int = MAX_TASK_EVENT_PAGES,
) -> list[dict[str, Any]]:
    """Read all task events using official TaskApi.v1_task_event_list with bounded complete pagination."""
    from hatchet_sdk.clients.rest.api.task_api import TaskApi

    bounded_limit = max(1, min(int(page_size), PAGE_SIZE))
    events: list[dict[str, Any]] = []
    offset = 0
    with hatchet.runs.client() as api_client:
        api = TaskApi(api_client)
        for page in range(max_pages):
            event_list = api.v1_task_event_list(
                task_external_id, offset=offset, limit=bounded_limit
            )
            rows = getattr(event_list, "rows", None) or []
            for ev in rows:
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
            more = _has_more_pages(getattr(event_list, "pagination", None), len(rows), bounded_limit)
            if not more:
                return events
            if not rows:
                raise RuntimeError(
                    f"task event pagination reported more pages but returned an empty page for {task_external_id}"
                )
            offset += len(rows)
            if page == max_pages - 1:
                raise RuntimeError(
                    f"task event pagination cap exceeded for {task_external_id}; refusing truncated events"
                )
    return events


def _read_schedule_runs(
    hatchet: Any,
    schedule_id: str,
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    page_size: int = PAGE_SIZE,
    max_pages: int = MAX_PAGES_PER_SCHEDULE,
    task_event_reader: Any = None,
) -> tuple[list[dict[str, Any]], bool]:
    """Complete bounded pagination of native workflow runs and task events for one schedule_id.

    Hitting ``max_pages`` while more pages remain raises ``RuntimeError`` rather than
    silently truncating fire history.
    """
    bounded_limit = max(1, min(int(page_size), PAGE_SIZE))
    reader = task_event_reader or _fetch_task_events
    exported: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    offset = 0

    for page in range(max_pages):
        listing = hatchet.runs.list(
            since=since,
            until=until,
            additional_metadata={"autonomy_schedule_id": schedule_id},
            limit=bounded_limit,
            offset=offset,
            include_payloads=True,
        )
        summaries = getattr(listing, "rows", None) or []
        for summary in summaries:
            native_run_id = getattr(summary, "workflow_run_external_id", None) or getattr(
                getattr(summary, "metadata", None), "id", None
            )
            if not isinstance(native_run_id, str) or not native_run_id:
                raise RuntimeError(f"Hatchet listing returned a run without native_run_id for schedule {schedule_id}")
            if native_run_id in seen_ids:
                raise RuntimeError(f"Hatchet listing returned duplicate native_run_id {native_run_id} for schedule {schedule_id}")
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
            # Require actual workflow identity from SDK readback — NO fallback to expected name.
            workflow_name = getattr(run_meta, "workflow_name", None) or getattr(
                run, "workflow_name", None
            )
            if len(tasks) > 10:
                raise RuntimeError(
                    f"native run {native_run_id} has {len(tasks)} tasks (> 10); refusing truncated task inventory"
                )
            for task in tasks:
                ext_id = getattr(task, "task_external_id", None)
                if not workflow_name:
                    workflow_name = getattr(task, "workflow_name", None)
                if isinstance(ext_id, str) and ext_id:
                    task_events.extend(reader(hatchet, ext_id))
            if not workflow_name:
                wf_id = getattr(run, "workflow_id", None)
                workflows_api = getattr(hatchet, "workflows", None)
                if isinstance(wf_id, str) and wf_id and workflows_api is not None and hasattr(workflows_api, "get"):
                    wf_obj = workflows_api.get(wf_id)
                    workflow_name = getattr(wf_obj, "name", None)
            if not workflow_name:
                workflow_name = getattr(run, "display_name", None)
            created_at = getattr(run, "created_at", None)
            started_at = getattr(run, "started_at", None)
            finished_at = getattr(run, "finished_at", None)
            exported.append(
                {
                    "schedule_id": schedule_id,
                    "native_run_id": native_run_id,
                    "workflow_name": workflow_name,
                    "status": _status_str(getattr(run, "status", None)),
                    "input": unwrapped_input,
                    "additional_metadata": filtered_meta,
                    "created_at": _iso_z(created_at) if created_at is not None else None,
                    "started_at": _iso_z(started_at) if started_at is not None else None,
                    "finished_at": _iso_z(finished_at) if finished_at is not None else None,
                    "task_events": task_events,
                }
            )
        more = _has_more_pages(getattr(listing, "pagination", None), len(summaries), bounded_limit)
        if not more:
            return exported, True
        if not summaries:
            raise RuntimeError(
                f"native run listing reported more pages but returned an empty page for schedule {schedule_id}"
            )
        offset += len(summaries)
        if page == max_pages - 1:
            raise RuntimeError(
                f"native run history pagination cap ({max_pages} pages) exceeded for schedule {schedule_id}; refusing truncated evidence"
            )
    return exported, True


def inspect_native_trigger_state(
    hatchet: Any,
    native_trigger_id: str,
    *,
    schedule_id: str | None = None,
) -> dict[str, Any]:
    """Authenticate exact trigger state; ONLY a definite HTTP 404 or an HTTP 200 empty
    scoped cron listing (after Hatchet Lite 0.120.24's 500 on deleted cron GET) is
    treated as deleted.

    Timeout, auth (401/403), unverified 5xx, or other transport errors return
    ``unknown_error`` and NEVER pass as deleted or disabled.
    """
    kind, sep, ident = native_trigger_id.partition(":")
    if not sep or kind not in {"once", "cron"} or not ident.strip():
        raise ValueError("invalid native_trigger_id")
    client = hatchet.cron if kind == "cron" else hatchet.scheduled
    try:
        ref = client.get(ident)
    except Exception as exc:
        if _is_definite_404(exc):
            return {"state": "deleted_404", "http_status": 404, "error_type": None}
        status = _http_status_from_exception(exc)
        if kind == "cron" and status == 500 and isinstance(schedule_id, str) and schedule_id.strip():
            # Hatchet Lite 0.120.24 returns HTTP 500 on cron.get(deleted_id).
            # Verify absence via an authenticated HTTP-200 scoped cron.list readback.
            try:
                listing = client.list(
                    additional_metadata={"autonomy_schedule_id": schedule_id},
                    limit=PAGE_SIZE,
                )
                rows = getattr(listing, "rows", None) or []
                more = _has_more_pages(getattr(listing, "pagination", None), len(rows), PAGE_SIZE)
                if not more and not any(
                    getattr(getattr(row, "metadata", None), "id", None) == ident for row in rows
                ):
                    return {"state": "deleted_verified_absent", "http_status": 200, "error_type": None}
            except Exception:
                pass
        return {
            "state": "unknown_error",
            "http_status": status,
            "error_type": type(exc).__name__,
        }
    if ref is None:
        return {"state": "unknown_error", "http_status": None, "error_type": "EmptyResponse"}
    enabled = getattr(ref, "enabled", None)
    if kind == "cron" and enabled is False:
        return {"state": "disabled", "http_status": 200, "error_type": None}
    return {"state": "active", "http_status": 200, "error_type": None}


def reconcile_schedule_by_command_id(
    hatchet: Any,
    *,
    kind: str,
    command_id: str,
    max_pages: int = MAX_PAGES_PER_SCHEDULE,
) -> dict[str, Any] | None:
    """Bounded READ-ONLY operator reconciliation hook by durable request_key/autonomy_command_id.

    Used when every create ACK was lost so the journal can recover the exact committed
    ``schedule_id`` and ``native_trigger_id`` without blindly recreating schedules.
    """
    if kind not in {"once", "cron"}:
        raise ValueError("kind must be once or cron")
    if not isinstance(command_id, str) or not command_id.strip():
        raise ValueError("command_id must be a non-empty string")
    client = hatchet.cron if kind == "cron" else hatchet.scheduled
    matches: list[dict[str, Any]] = []
    offset = 0
    list_kwargs: dict[str, Any] = {}
    if command_id.startswith("autonomy-schedule:"):
        sid_candidate = command_id.split(":", 1)[1]
        if sid_candidate and ":" not in sid_candidate:
            list_kwargs["additional_metadata"] = {"autonomy_schedule_id": sid_candidate}
    elif ":" not in command_id:
        list_kwargs["additional_metadata"] = {"autonomy_command_id": command_id}
    for page in range(max_pages):
        listing = client.list(
            offset=offset,
            limit=PAGE_SIZE,
            **list_kwargs,
        )
        rows = getattr(listing, "rows", None) or []
        for row in rows:
            meta = getattr(row, "additional_metadata", None) or {}
            if meta.get("autonomy_command_id") != command_id:
                continue
            sid = meta.get("autonomy_schedule_id")
            trig_meta = getattr(row, "metadata", None)
            trig_id = getattr(trig_meta, "id", None)
            if isinstance(sid, str) and sid.strip() and isinstance(trig_id, str) and trig_id.strip():
                matches.append(
                    {
                        "schedule_id": sid,
                        "native_trigger_id": f"{kind}:{trig_id}",
                        "enabled": getattr(row, "enabled", True),
                        "next_fire_at": (
                            _iso_z(row.trigger_at) if getattr(row, "trigger_at", None) is not None else None
                        ),
                    }
                )
        more = _has_more_pages(getattr(listing, "pagination", None), len(rows), PAGE_SIZE)
        if not more or not rows:
            break
        offset += len(rows)
        if page == max_pages - 1:
            raise RuntimeError("read-only trigger reconciliation exceeded pagination cap")
    if not matches:
        return None
    unique_ids = {(m["schedule_id"], m["native_trigger_id"]) for m in matches}
    if len(unique_ids) > 1:
        raise RuntimeError(
            f"read-only reconciliation found conflicting triggers for command_id {command_id}"
        )
    return matches[0]


def classify_restart_misfire(
    native_runs: list[dict[str, Any]],
    *,
    restart_schedule_id: str,
    engine_stopped_at: datetime,
    engine_started_at: datetime,
    post_restart_observed_until: datetime,
    dispatch_deadline_seconds: int,
) -> dict[str, Any]:
    """Deterministically classify engine restart/misfire outcome from actual COMPLETED native runs."""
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
        if run.get("status") != "COMPLETED":
            continue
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
    restart_provenance: dict[str, Any],
    since: datetime | None = None,
    until: datetime | None = None,
    task_event_reader: Any = None,
) -> dict[str, Any]:
    """Read complete bounded native Hatchet history and export a digest-bound Q4 evidence object."""
    schedule_ids = [once_schedule_id, cron_schedule_id]
    restart_schedule_id = str(restart_window.get("restart_schedule_id") or cron_schedule_id)
    if restart_schedule_id not in schedule_ids:
        schedule_ids.append(restart_schedule_id)

    native_runs: list[dict[str, Any]] = []
    pagination_complete = True
    for sid in schedule_ids:
        runs_for_sid, complete = _read_schedule_runs(
            hatchet, sid, since=since, until=until, task_event_reader=task_event_reader
        )
        pagination_complete = pagination_complete and complete
        native_runs.extend(runs_for_sid)

    once_trig = inspect_native_trigger_state(hatchet, once_native_trigger_id, schedule_id=once_schedule_id)
    cron_trig = inspect_native_trigger_state(hatchet, cron_native_trigger_id, schedule_id=cron_schedule_id)
    schedules: dict[str, dict[str, Any]] = {
        once_schedule_id: {
            "kind": "once",
            "native_trigger_id": once_native_trigger_id,
            "once_at": _iso_z(once_at),
            "trigger_state": once_trig["state"],
            "trigger_http_status": once_trig["http_status"],
            "trigger_error_type": once_trig["error_type"],
        },
        cron_schedule_id: {
            "kind": "cron",
            "native_trigger_id": cron_native_trigger_id,
            "cron": "* * * * *",
            "timezone": "UTC",
            "disabled_at": _iso_z(disabled_at),
            "trigger_state": cron_trig["state"],
            "trigger_http_status": cron_trig["http_status"],
            "trigger_error_type": cron_trig["error_type"],
        },
    }
    if restart_schedule_id not in schedules:
        restart_trigger_id = str(restart_window.get("restart_native_trigger_id") or "")
        if not restart_trigger_id:
            raise ValueError("restart_window.restart_native_trigger_id is required")
        r_trig = inspect_native_trigger_state(hatchet, restart_trigger_id, schedule_id=restart_schedule_id)
        schedules[restart_schedule_id] = {
            "kind": "cron",
            "native_trigger_id": restart_trigger_id,
            "cron": "* * * * *",
            "timezone": "UTC",
            "trigger_state": r_trig["state"],
            "trigger_http_status": r_trig["http_status"],
            "trigger_error_type": r_trig["error_type"],
        }

    restart_misfire = classify_restart_misfire(
        native_runs,
        restart_schedule_id=restart_schedule_id,
        engine_stopped_at=restart_window["engine_stopped_at"],
        engine_started_at=restart_window["engine_started_at"],
        post_restart_observed_until=restart_window["post_restart_observed_until"],
        dispatch_deadline_seconds=dispatch_deadline_seconds,
    )

    # Derive observed pins from actual operator provenance rather than hardcoded defaults.
    after_obs = (
        restart_provenance.get("after", {}).get("observed_versions", {})
        if isinstance(restart_provenance, dict)
        else {}
    )
    observed_pins = {
        "hatchet_engine_image": after_obs.get("hatchet_engine_image"),
        "postgres_image": after_obs.get("postgres_image"),
        "hatchet_sdk": after_obs.get("hatchet_sdk"),
    }

    evidence: dict[str, Any] = {
        "schema_version": EVIDENCE_SCHEMA_VERSION,
        "source": "native_engine_fire_history",
        "fixture_only": True,
        "captured_at": _iso_z(datetime.now(timezone.utc)),
        "pagination_complete": pagination_complete,
        "observed_pins": observed_pins,
        "schedules": schedules,
        "native_runs": native_runs,
        "restart_misfire": restart_misfire,
        "restart_provenance": restart_provenance,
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
    expected_bindings: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Strictly validate genuine native-engine fire history, trigger disablement, and operator restart provenance."""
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
        "ok" if schema_ok else f"missing or invalid {EVIDENCE_SCHEMA_VERSION} header",
    )

    pag_ok = native_evidence.get("pagination_complete") is True
    add(
        "native_pagination_complete",
        pag_ok,
        "ok" if pag_ok else "native history pagination was incomplete or unverified",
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

    if bindings_ok and expected_bindings:
        exp_once_trig = expected_bindings.get("once_native_trigger_id")
        exp_cron_trig = expected_bindings.get("cron_native_trigger_id")
        if exp_once_trig and once_sched.get("native_trigger_id") != exp_once_trig:
            bindings_ok = False
        if exp_cron_trig and cron_sched.get("native_trigger_id") != exp_cron_trig:
            bindings_ok = False

    add(
        "native_schedule_bindings",
        bindings_ok,
        "ok" if bindings_ok else "once/cron native trigger bindings are incomplete or do not match journal",
    )

    # Verify BOTH original cron and restart-test cron are actually disabled or deleted (definite 404).
    rm = native_evidence.get("restart_misfire")
    restart_sid = rm.get("restart_schedule_id") if isinstance(rm, dict) else None
    restart_sched = schedules.get(restart_sid) if isinstance(restart_sid, str) else None

    def _trigger_disabled_ok(sched_obj: Any) -> bool:
        if not isinstance(sched_obj, dict):
            return False
        state = sched_obj.get("trigger_state")
        if state == "deleted_404":
            return sched_obj.get("trigger_http_status") == 404
        if state in {"deleted_verified_absent", "disabled"}:
            return sched_obj.get("trigger_http_status") == 200
        return False

    cron_disabled_ok = _trigger_disabled_ok(cron_sched)
    restart_disabled_ok = _trigger_disabled_ok(restart_sched)
    add(
        "native_cron_triggers_disabled",
        cron_disabled_ok and restart_disabled_ok,
        "ok"
        if (cron_disabled_ok and restart_disabled_ok)
        else (
            f"cron trigger_state={cron_sched.get('trigger_state') if isinstance(cron_sched, dict) else None}, "
            f"restart trigger_state={restart_sched.get('trigger_state') if isinstance(restart_sched, dict) else None}"
        ),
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
    once_native_count = 0
    cron_native_nominals: list[datetime] = []

    exp_once_cmd = (expected_bindings or {}).get("once_command_id")
    exp_cron_cmd = (expected_bindings or {}).get("cron_command_id")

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
        # Actual workflow identity required — no fallback.
        if run.get("workflow_name") != SCHEDULE_ENTRY_WORKFLOW:
            run_errors.append(
                f"run {idx}: workflow_name {run.get('workflow_name')!r} != {SCHEDULE_ENTRY_WORKFLOW!r}"
            )
            continue
        if run.get("status") != "COMPLETED":
            run_errors.append(f"run {idx}: status {run.get('status')!r} != 'COMPLETED'")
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
        if sid == once_schedule_id and exp_once_cmd and meta.get("autonomy_command_id") != exp_once_cmd:
            run_errors.append(f"run {idx}: once autonomy_command_id does not match journal")
            continue
        if sid == cron_schedule_id and exp_cron_cmd and meta.get("autonomy_command_id") != exp_cron_cmd:
            run_errors.append(f"run {idx}: cron autonomy_command_id does not match journal")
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
            key = (sid, _iso_z(utc_once))
            if key in native_by_schedule_nominal:
                run_errors.append(f"run {idx}: duplicate native fire for {sid}@{key[1]}")
            else:
                native_by_schedule_nominal[key] = nid
            if sid == once_schedule_id:
                once_native_count += 1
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
            key = (sid, _iso_z(nominal))
            if key in native_by_schedule_nominal:
                run_errors.append(f"run {idx}: duplicate native fire for {sid}@{key[1]}")
            else:
                native_by_schedule_nominal[key] = nid
            if sid == cron_schedule_id:
                cron_native_nominals.append(nominal)

        events = run.get("task_events")
        if not isinstance(events, list) or not events:
            event_errors.append(f"run {nid}: missing v1_task_event_list task_events")
        else:
            has_finished = False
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
                if ev["event_type"] == "FINISHED":
                    has_finished = True
            else:
                if not has_finished:
                    event_errors.append(f"run {nid}: task_events lacks a FINISHED completion event")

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

    # Exact cardinality parity: 1 once + 2 consecutive distinct cron fires.
    cron_sorted = sorted(cron_native_nominals)
    cardinality_ok = (
        once_native_count == 1
        and len(cron_sorted) == 2
        and (cron_sorted[1] - cron_sorted[0] == timedelta(minutes=1))
    )
    add(
        "native_fire_cardinality",
        cardinality_ok,
        "ok"
        if cardinality_ok
        else f"expected 1 once + 2 consecutive cron fires, observed once={once_native_count}, cron={len(cron_sorted)}",
    )

    # Cross-check MCP observer rows against native runs (exact 1:1 parity for once+cron).
    observed_keys: set[tuple[str, str]] = set()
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
            observed_keys.add((sid, norm_nom))
            if (sid, norm_nom) not in native_by_schedule_nominal:
                missing_native_matches.append(f"{sid}@{norm_nom}")
    primary_native_keys = {
        k for k in native_by_schedule_nominal if k[0] in {once_schedule_id, cron_schedule_id}
    }
    extra_native = sorted(
        f"{sid}@{nom}" for (sid, nom) in (primary_native_keys - observed_keys)
    )
    parity_ok = not missing_native_matches and not extra_native
    add(
        "native_matches_observed_occurrences",
        parity_ok,
        "ok"
        if parity_ok
        else f"missing_native={missing_native_matches}, unobserved_native={extra_native}",
    )

    # Validate restart/misfire observation against actual native runs + trusted operator provenance.
    if not isinstance(rm, dict) or not isinstance(restart_sid, str) or restart_sid not in schedules:
        add("native_restart_misfire_evidence", False, "restart_misfire observation is missing")
        add("native_restart_provenance", False, "restart_misfire observation is missing")
        return {"passed": False, "checks": checks}

    try:
        stopped_dt = _utc(rm.get("engine_stopped_at"), "engine_stopped_at")
        started_dt = _utc(rm.get("engine_started_at"), "engine_started_at")
        recomputed = classify_restart_misfire(
            native_runs,
            restart_schedule_id=restart_sid,
            engine_stopped_at=stopped_dt,
            engine_started_at=started_dt,
            post_restart_observed_until=rm.get("post_restart_observed_until"),
            dispatch_deadline_seconds=dispatch_deadline_seconds,
        )
    except ValueError as exc:
        add("native_restart_misfire_evidence", False, f"invalid restart timestamps: {exc}")
        add("native_restart_provenance", False, f"invalid restart timestamps: {exc}")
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

    prov_ok, prov_detail = validate_restart_provenance(
        native_evidence.get("restart_provenance"),
        engine_stopped_at=stopped_dt,
        engine_started_at=started_dt,
    )
    add("native_restart_provenance", prov_ok, prov_detail)

    return {"passed": all(c["passed"] for c in checks), "checks": checks}


def build_restart_misfire_plan(
    *,
    isolated_engine_unit: str,
    unit_scope: str = "system",
    project_id: str,
    schedule_id: str,
    dispatch_deadline_seconds: int = 120,
    missed_minutes_count: int = 2,
) -> dict[str, Any]:
    """Build a reproducible, read-only plan for a NEW isolated pilot engine restart/misfire test."""
    unit = _validate_isolated_unit_name(isolated_engine_unit)
    if unit_scope not in {"user", "system"}:
        raise ValueError("unit_scope must be 'user' or 'system'")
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
        "unit_scope": unit_scope,
        "project_id": project_id,
        "schedule_id": schedule_id,
        "missed_minutes_count": missed_minutes_count,
        "dispatch_deadline_seconds": dispatch_deadline_seconds,
        "steps": [
            f"1. Generate a fresh correlation_id and capture trusted operator BEFORE probe via q4_native_evidence.py --probe-unit --isolated-engine-unit {unit} --unit-scope {unit_scope} (records unit ID, scope, MainPID, InvocationID, ActiveEnterTimestamp, immutable image refs, and SDK version outside attempt sandbox).",
            "2. Confirm at least one pre-restart native cron occurrence has fired for schedule_id.",
            f"3. Stop ONLY the isolated engine unit ({unit}) mid-minute (e.g. :20Z) and record exact UTC engine_stopped_at.",
            f"4. Keep {unit} stopped across at least {missed_minutes_count} full UTC minute boundaries.",
            f"5. Start {unit} mid-minute (e.g. :20Z), record exact UTC engine_started_at, and capture trusted operator AFTER probe with the same correlation_id.",
            f"6. Observe passively through at least one full post-restart UTC minute plus {dispatch_deadline_seconds}s dispatch deadline; disable/delete the restart-test cron trigger and verify 404/disabled.",
            "7. Run q4_native_evidence.py --export with --before-probe and --after-probe to write the digest-bound evidence JSON.",
            "8. Pass the exported evidence JSON to q4_mcp_schedule_fixture.py qualify() — never fabricate booleans.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Q4 native Hatchet evidence planner, trusted operator unit probe, and read-only exporter (dry-run by default)"
    )
    parser.add_argument(
        "--probe-unit",
        action="store_true",
        help="Run fixed read-only systemctl [--user]/container inspect probe for an isolated pilot unit",
    )
    parser.add_argument(
        "--export",
        action="store_true",
        help="Read-only export from authenticated TLS Hatchet API (requires explicit schedule IDs, restart timestamps, and before/after probe files)",
    )
    parser.add_argument("--correlation-id", default="")
    parser.add_argument("--engine-container", default="")
    parser.add_argument("--postgres-container", default="")
    parser.add_argument("--container-runtime", choices=("podman", "docker"), default="podman")
    parser.add_argument("--before-probe", default="")
    parser.add_argument("--after-probe", default="")
    parser.add_argument("--once-schedule-id", default="")
    parser.add_argument("--cron-schedule-id", default="")
    parser.add_argument("--once-native-trigger-id", default="")
    parser.add_argument("--cron-native-trigger-id", default="")
    parser.add_argument("--once-at", default="")
    parser.add_argument("--disabled-at", default="")
    parser.add_argument("--dispatch-deadline-seconds", type=int, default=120)
    parser.add_argument("--restart-schedule-id", default="")
    parser.add_argument("--restart-native-trigger-id", default="")
    parser.add_argument("--engine-stopped-at", default="")
    parser.add_argument("--engine-started-at", default="")
    parser.add_argument("--post-restart-observed-until", default="")
    parser.add_argument("--isolated-engine-unit", default="hatchet-isolated-pilot.service")
    parser.add_argument("--unit-scope", choices=("user", "system"), default="system")
    parser.add_argument("--project-id", default="synthetic-garden-dry-run")
    parser.add_argument("--output", default="")
    args = parser.parse_args(argv)

    def _emit(obj: dict[str, Any]) -> None:
        if args.output:
            import importlib.util

            journal_path = Path(__file__).resolve().with_name("q4_journal.py")
            spec = importlib.util.spec_from_file_location("q4_journal", journal_path)
            assert spec and spec.loader
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            mod.atomic_write_json(Path(args.output), obj)
        else:
            print(json.dumps(obj, sort_keys=True, indent=2))

    if args.probe_unit:
        if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") != "1":
            raise RuntimeError("trusted unit probe requires AUTONOMY_Q4_FIXTURE_ONLY=1")
        corr = args.correlation_id.strip() or str(uuid4())
        probe = probe_isolated_engine_state(
            args.isolated_engine_unit,
            correlation_id=corr,
            unit_scope=args.unit_scope,
            engine_container=args.engine_container or None,
            postgres_container=args.postgres_container or None,
            container_runtime=args.container_runtime,
        )
        _emit(probe)
        return 0

    if not args.export:
        plan = build_restart_misfire_plan(
            isolated_engine_unit=args.isolated_engine_unit,
            unit_scope=args.unit_scope,
            project_id=args.project_id,
            schedule_id=args.cron_schedule_id or "00000000-0000-4000-8000-000000000000",
            dispatch_deadline_seconds=args.dispatch_deadline_seconds,
        )
        _emit(plan)
        return 0

    if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") != "1":
        raise RuntimeError("native evidence export requires AUTONOMY_Q4_FIXTURE_ONLY=1")
    if not args.before_probe or not args.after_probe:
        raise RuntimeError("--before-probe and --after-probe trusted operator probe files are required")
    before_probe = json.loads(Path(args.before_probe).read_text(encoding="utf-8"))
    after_probe = json.loads(Path(args.after_probe).read_text(encoding="utf-8"))
    corr = args.correlation_id.strip() or str(before_probe.get("correlation_id", ""))
    provenance = build_restart_provenance(before_probe, after_probe, correlation_id=corr)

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
            "restart_native_trigger_id": args.restart_native_trigger_id or args.cron_native_trigger_id,
            "engine_stopped_at": _utc(args.engine_stopped_at, "engine_stopped_at"),
            "engine_started_at": _utc(args.engine_started_at, "engine_started_at"),
            "post_restart_observed_until": _utc(
                args.post_restart_observed_until, "post_restart_observed_until"
            ),
        },
        restart_provenance=provenance,
    )
    _emit(evidence)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
