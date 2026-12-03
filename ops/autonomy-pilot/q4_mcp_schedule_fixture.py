"""Bounded Q4 native scheduling qualification harness.

Default mode is a dry run. Live mode is restricted to an explicitly opted-in
synthetic garden project and requires distinct operator and observer tokens.
Passing occurrence checks alone is not a Q4 pass: native restart/misfire
history and dispatch-deadline evidence must also be captured.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import time
import uuid

import httpx

CHECKER = Path("/home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/schedule_occurrence_checks.py")
NATIVE_REQUIRED = {"restart_observed", "misfire_policy_observed", "native_fire_history_ref"}


def _checker():
    spec = importlib.util.spec_from_file_location("schedule_occurrence_checks", CHECKER)
    if spec is None or spec.loader is None:
        raise RuntimeError("canonical schedule occurrence checker is unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _rpc(client: httpx.Client, method: str, params: dict | None = None):
    packet = {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method}
    if params is not None:
        packet["params"] = params
    response = client.post(str(client.base_url).rstrip("/"), json=packet)
    response.raise_for_status()
    body = response.json()
    if "error" in body:
        raise RuntimeError(f"MCP {method} returned JSON-RPC error")
    return body["result"]


def _call(client, name: str, arguments: dict, *, allow_error: bool = False) -> dict:
    result = _rpc(client, "tools/call", {"name": name, "arguments": arguments})
    if result.get("isError") and not allow_error:
        raise RuntimeError(f"MCP {name} failed")
    return result.get("structuredContent") or {}


def _dry_run(now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now must be timezone aware")
    at = now.astimezone(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1, seconds=1)
    return {"mode": "dry_run", "fixture_only": True,
            "one_shot": {"at": at.isoformat().replace("+00:00", "Z")},
            "cron": {"cron": "* * * * *", "timezone": "UTC"},
            "required": ["duplicate schedule_id", "one one-shot", "two cron occurrences",
                         "disable and full-minute dispatch-deadline observation",
                         "native restart/misfire history"],
            "passed": False}


def qualify(rows: list[dict], *, once_schedule_id: str, cron_schedule_id: str,
            once_at: datetime, disabled_at: datetime, observation_end: datetime,
            dispatch_deadline_seconds: int, native_evidence: dict) -> dict:
    """Combine canonical occurrence checks with independently captured engine evidence."""
    occurrence = _checker().verify_occurrences(rows, once_schedule_id=once_schedule_id,
        cron_schedule_id=cron_schedule_id, once_at=once_at, disabled_at=disabled_at,
        observation_end=observation_end, dispatch_deadline_seconds=dispatch_deadline_seconds)
    native_ok = (isinstance(native_evidence, dict)
        and native_evidence.get("source") == "native_engine_fire_history"
        and native_evidence.get("fixture_only") is True
        and native_evidence.get("restart_observed") is True
        and native_evidence.get("misfire_policy_observed") is True
        and isinstance(native_evidence.get("native_fire_history_ref"), str)
        and bool(native_evidence["native_fire_history_ref"].strip()))
    checks = occurrence["checks"] + [{"name": "native_restart_misfire_evidence", "passed": native_ok,
        "detail": "native fire history and restart/misfire evidence present" if native_ok else
                  "native-engine restart/misfire history is missing or not fixture-scoped"}]
    return {"passed": all(row["passed"] for row in checks), "checks": checks}


def _utc(value) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError("timestamp is missing")
    if parsed.tzinfo is None:
        raise ValueError("timestamp is timezone naive")
    return parsed.astimezone(timezone.utc)


def _schedule_rows(observer, project_id: str, schedule_ids: set[str]) -> list[dict]:
    """Use list_runs for candidate IDs, then status for native schedule fields."""
    rows = []
    cursor = None
    cursors: set[str] = set()
    for _ in range(10):  # at most 1,000 project rows in this bounded fixture
        arguments = {"project_id": project_id, "limit": 100}
        if cursor:
            arguments["cursor"] = cursor
        listing = _call(observer, "list_runs", arguments)
        items = listing.get("items")
        if not isinstance(items, list):
            raise RuntimeError("observer list_runs returned no item list")
        for item in items:
            run_id = item.get("run_id") if isinstance(item, dict) else None
            # The native occurrence adapter gives scheduled roots this stable
            # task ID shape. Filter before status calls to keep polling small.
            if not isinstance(run_id, str) or item.get("task_id") != "schedule-" + run_id:
                continue
            status = _call(observer, "get_run_status", {"run_id": run_id})
            if status.get("schedule_id") not in schedule_ids:
                continue
            if status.get("project_id") != project_id:
                raise RuntimeError("schedule occurrence escaped the qualified project")
            nominal = status.get("occurrence_at")
            accepted = status.get("accepted_at")
            # started_at is the trusted logical dispatch/start observation. A
            # not-yet-dispatched occurrence is retained as None and fails closed.
            dispatched = status.get("started_at")
            rows.append({"schedule_id": status["schedule_id"], "run_id": run_id,
                         "nominal_at": _utc(nominal).isoformat().replace("+00:00", "Z") if nominal else None,
                         "accepted_at": _utc(accepted).isoformat().replace("+00:00", "Z") if accepted else None,
                         "dispatched_at": _utc(dispatched).isoformat().replace("+00:00", "Z") if dispatched else None})
        cursor = listing.get("next_cursor")
        if not cursor:
            return rows
        if not isinstance(cursor, str) or cursor in cursors:
            raise RuntimeError("observer list_runs returned an invalid repeated cursor")
        cursors.add(cursor)
    raise RuntimeError("observer list_runs exceeded the 1,000-row Q4 fixture bound")


def _wait_for_occurrences(observer, project_id: str, once_id: str, cron_id: str,
                          deadline: float) -> list[dict]:
    latest = []
    while time.monotonic() < deadline:
        latest = _schedule_rows(observer, project_id, {once_id, cron_id})
        once_count = sum(row["schedule_id"] == once_id for row in latest)
        cron_count = sum(row["schedule_id"] == cron_id for row in latest)
        if once_count >= 1 and cron_count >= 2 and all(row["dispatched_at"] for row in latest):
            return latest
        time.sleep(1)
    raise TimeoutError("one-shot and two dispatched cron occurrences were not observed before the bounded deadline")


def _live() -> dict:
    if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") != "1":
        raise RuntimeError("live scheduling requires AUTONOMY_Q4_FIXTURE_ONLY=1")
    required = ("AUTONOMY_MCP_URL", "AUTONOMY_PILOT_TLS_CA_FILE", "AUTONOMY_Q4_GARDEN_PROJECT_ID",
                "AUTONOMY_Q4_FIXTURE_PERSONA", "AUTONOMY_Q4_OPERATOR_TOKEN", "AUTONOMY_Q4_OBSERVER_TOKEN",
                "AUTONOMY_Q4_NATIVE_EVIDENCE_FILE")
    env = {key: os.environ.get(key, "").strip() for key in required}
    if any(not value for value in env.values()):
        raise RuntimeError("Q4 fixture opt-in, garden project, separate tokens and native evidence are required")
    if env["AUTONOMY_Q4_OPERATOR_TOKEN"] == env["AUTONOMY_Q4_OBSERVER_TOKEN"]:
        raise RuntimeError("Q4 operator and observer tokens must be distinct")
    ca = env["AUTONOMY_PILOT_TLS_CA_FILE"]
    base = env["AUTONOMY_MCP_URL"]
    project = env["AUTONOMY_Q4_GARDEN_PROJECT_ID"]
    persona = env["AUTONOMY_Q4_FIXTURE_PERSONA"]
    op_headers = {"Authorization": "Bearer " + env["AUTONOMY_Q4_OPERATOR_TOKEN"]}
    read_headers = {"Authorization": "Bearer " + env["AUTONOMY_Q4_OBSERVER_TOKEN"]}
    task_id = str(uuid.uuid4())
    task = {"task_id": task_id, "parent_id": None,
            "objective": "Q4 synthetic schedule fixture; no provider or creative work",
            "repository": "fixture/synthetic-garden", "branch": "main", "base_commit": "0" * 40,
            "hydration_mode": "conversation", "deliverable": "synthetic bounded receipt",
            "acceptance_criteria": ["exercise native scheduling only"]}
    now = datetime.now(timezone.utc)
    plan = _dry_run(now)
    once_at = plan["one_shot"]["at"]
    with httpx.Client(base_url=base, headers=op_headers, verify=ca, timeout=15, trust_env=False) as operator:
        tool_names = {row.get("name") for row in _rpc(operator, "tools/list").get("tools", [])}
        if not {"schedule_task", "disable_schedule"} <= tool_names:
            raise RuntimeError("Q4 MCP endpoint lacks native schedule operations")
        common = {"project_id": project, "persona": persona, "task": task}
        one = _call(operator, "schedule_task", {**common, "when": {"at": once_at},
                         "request_key": "q4-once-" + task_id})
        cron_args = {**common, "when": {"cron": "* * * * *", "timezone": "UTC"},
                     "request_key": "q4-cron-" + task_id}
        cron = _call(operator, "schedule_task", cron_args)
        replay = _call(operator, "schedule_task", cron_args)
        if not cron.get("schedule_id") or replay.get("schedule_id") != cron["schedule_id"]:
            raise RuntimeError("idempotent cron creation did not return the same schedule_id")
        once_id, cron_id = one.get("schedule_id"), cron["schedule_id"]
        if not once_id:
            raise RuntimeError("one-shot schedule response omitted schedule_id")
        disable_key = "q4-disable-" + task_id
        disabled = False
        try:
            # Reconnect observer independently after schedule writes. list_runs
            # omits schedule_id/occurrence_at by contract, so status readback for
            # each project run supplies those exact binding fields.
            with httpx.Client(base_url=base, headers=read_headers, verify=ca,
                              timeout=15, trust_env=False) as observer:
                deadline_seconds = int(os.environ.get("AUTONOMY_Q4_DISPATCH_DEADLINE_SECONDS", "120"))
                if not 1 <= deadline_seconds <= 300:
                    raise RuntimeError("Q4 dispatch deadline must be between 1 and 300 seconds")
                before_disable = _wait_for_occurrences(observer, project, once_id, cron_id,
                    time.monotonic() + 180)
            disabled_at = datetime.now(timezone.utc)
            _call(operator, "disable_schedule", {"schedule_id": cron_id, "request_key": disable_key})
            disabled = True
            observation_end = _checker().required_observation_end(disabled_at, deadline_seconds)
            while datetime.now(timezone.utc) < observation_end:
                with httpx.Client(base_url=base, headers=read_headers, verify=ca,
                                  timeout=15, trust_env=False) as observer:
                    after_disable = _schedule_rows(observer, project, {once_id, cron_id})
                time.sleep(min(1, max(0.05, (observation_end - datetime.now(timezone.utc)).total_seconds())))
            native_path = Path(env["AUTONOMY_Q4_NATIVE_EVIDENCE_FILE"])
            try:
                native_evidence = json.loads(native_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise RuntimeError("native restart/misfire evidence file is unavailable") from exc
            qualified = qualify(after_disable, once_schedule_id=once_id, cron_schedule_id=cron_id,
                once_at=_utc(once_at), disabled_at=disabled_at, observation_end=observation_end,
                dispatch_deadline_seconds=deadline_seconds, native_evidence=native_evidence)
            return {"mode": "live_fixture", "fixture_only": True, "task_id": task_id,
                    "once_schedule_id": once_id, "cron_schedule_id": cron_id,
                    "once_at": once_at, "disabled_at": disabled_at.isoformat().replace("+00:00", "Z"),
                    "observation_end": observation_end.isoformat().replace("+00:00", "Z"),
                    "pre_disable_occurrences": before_disable, "occurrences": after_disable,
                    "qualification": qualified, "passed": qualified["passed"]}
        except BaseException:
            if not disabled:
                try:
                    _call(operator, "disable_schedule", {"schedule_id": cron_id, "request_key": disable_key})
                except Exception as disable_error:
                    raise RuntimeError("Q4 failed and the created cron schedule could not be disabled") from disable_error
            raise


def main() -> int:
    result = _live() if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") == "1" else _dry_run()
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
