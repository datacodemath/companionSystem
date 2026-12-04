"""Bounded, native Hatchet status observation and DB-row queue projection.

This module deliberately has no polling loop and never returns Hatchet message,
error, output, or input payload text.  Heartbeat staleness is this observer's
configured policy (30 seconds by default), not a claim about an engine TTL.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping


def _value(obj: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if isinstance(obj, Mapping) and name in obj:
            return obj[name]
        if hasattr(obj, name):
            return getattr(obj, name)
    return default


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _when(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        try:
            result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result.astimezone(timezone.utc)


def _enum(value: Any) -> str | None:
    return getattr(value, "value", value) if value is not None else None


def read_scoped_task_events(hatchet: Any, details: Any) -> list[Any]:
    """Use the pinned task-event endpoint when workflow details omit events.

    Task IDs come only from the already identity-checked workflow response.
    No payload/message text is exported by callers. Older test/read clients
    without the generated SDK connection retain their supplied event list.
    """
    events = list(_value(details, "task_events", "taskEvents", default=[]) or [])
    if events:
        return events[-100:]
    connect = getattr(getattr(hatchet, "runs", None), "client", None)
    if not callable(connect):
        return events
    tasks = list(_value(details, "tasks", default=[]) or [])
    if len(tasks) > 8:
        raise ValueError("native workflow exceeds bounded task-event observation")
    from hatchet_sdk.clients.rest.api.task_api import TaskApi
    with connect() as client:
        api = TaskApi(client)
        for task in tasks:
            task_id = _value(task, "task_external_id", "taskExternalId")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError("native task lacks its event identity")
            page = api.v1_task_event_list(task_id, offset=0, limit=100, _request_timeout=5.0)
            events.extend(_value(page, "rows", default=[]) or [])
    return events


@dataclass(frozen=True)
class WorkerHealth:
    worker_id: str
    status: str | None
    last_heartbeat_at: str | None
    health: str
    heartbeat_age_seconds: float | None = None
    heartbeat_threshold_seconds: float | None = None


class NativeStatusObserver:
    """Observe one known native run through the supplied configured SDK client."""

    def __init__(self, hatchet: Any, *, heartbeat_threshold_seconds: float = 30.0,
                 clock: Callable[[], datetime] | None = None) -> None:
        if heartbeat_threshold_seconds < 0:
            raise ValueError("heartbeat threshold must be non-negative")
        self.hatchet = hatchet
        self.heartbeat_threshold_seconds = heartbeat_threshold_seconds
        self.clock = clock or (lambda: datetime.now(timezone.utc))

    def observe(self, native_run_id: str, *, logical_run_id: str | None = None) -> dict[str, Any]:
        details = self.hatchet.runs.get(native_run_id)
        run = _value(details, "run")
        if run is None:
            raise ValueError("Hatchet response did not contain a workflow run")
        metadata = _value(run, "metadata")
        observed_native_id = _value(metadata, "id")
        if observed_native_id is None or str(observed_native_id) != str(native_run_id):
            raise ValueError("native run identity mismatch")

        # Hatchet V1 wraps the submitted envelope as {input, parents, triggers}.
        wrapped = _value(run, "input", default={}) or {}
        inner = _value(wrapped, "input", default=wrapped) or {}
        if logical_run_id is not None:
            found = _value(inner, "run_id", "logical_run_id")
            if found is None:
                raise ValueError("native/logical run binding unknown")
            if str(found) != str(logical_run_id):
                raise ValueError("native/logical run identity mismatch")

        events = []
        worker_ids: set[str] = set()
        raw_events = read_scoped_task_events(self.hatchet, details)
        for event in raw_events:
            worker_id = _value(event, "worker_id", "workerId")
            if worker_id:
                worker_ids.add(str(worker_id))
            events.append({
                "id": _value(event, "id"),
                "task_id": _value(event, "task_id", "taskId"),
                "worker_id": worker_id,
                "timestamp": _iso(_value(event, "timestamp")),
                "event_type": _enum(_value(event, "event_type", "eventType")),
            })
        events.sort(key=lambda e: (e["timestamp"] or "", e["id"] if e["id"] is not None else -1))

        # A long run can contain thousands of historical worker IDs.  Worker
        # health is bounded to the last eight event observations.
        # The API may return newest events first. Select from the explicitly
        # ordered observations, so an older healthy worker cannot mask a stale
        # worker that received the latest dispatch.
        recent_worker_ids = {event["worker_id"] for event in events[-8:] if event["worker_id"]}
        last_worker = next((event["worker_id"] for event in reversed(events) if event["worker_id"]), None)
        workers = []
        for worker_id in sorted(recent_worker_ids):
            try:
                worker = self.hatchet.workers.get(worker_id)
            except Exception:
                workers.append(WorkerHealth(worker_id, None, None, "unknown").__dict__)
                continue
            status = _enum(_value(worker, "status"))
            heartbeat = _value(worker, "last_heartbeat_at", "lastHeartbeatAt")
            heartbeat_dt = _when(heartbeat)
            age = max(0.0, (self.clock() - heartbeat_dt).total_seconds()) if heartbeat_dt else None
            if status is not None and str(status).upper() == "INACTIVE":
                health = "offline"
            elif str(status).upper() != "ACTIVE":
                health = "unknown"
            elif heartbeat is None:
                health = "unknown"
            else:
                heartbeat_dt = _when(heartbeat)
                if heartbeat_dt is None:
                    health = "unknown"
                else:
                    age = (self.clock() - heartbeat_dt).total_seconds()
                    health = "stale" if age > self.heartbeat_threshold_seconds else "healthy"
            workers.append(WorkerHealth(worker_id, status, _iso(heartbeat), health,
                                        age, self.heartbeat_threshold_seconds).__dict__)

        started = next((e for e in events if e["event_type"] == "STARTED"), None)
        return {
            "native_run_id": str(native_run_id),
            "logical_run_id": logical_run_id,
            "engine": "hatchet",
            "engine_state": _enum(_value(run, "status")),
            "events": events,
            "dispatch_event_id": started["id"] if started else None,
            "workers": workers,
            "last_observed_worker_id": last_worker,
        }


def project_queue(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Project eligibility/FIFO/counts from already-authorized DB rows."""
    records = [dict(row) for row in rows]
    eligible, waiting, running, cancelling = [], [], [], []
    by_state: dict[str, int] = {}
    terminal = {"succeeded", "completed", "partial", "blocked", "uncertain", "failed", "cancelled", "canceled", "timed_out", "timeout"}
    eligible_states = {"accepted", "queued", "ready", "waiting"}
    for row in records:
        state = str(row.get("state", "queued"))
        by_state[state] = by_state.get(state, 0) + 1
        if state in terminal:
            continue
        if state in {"running", "cancelling"}:
            (running if state == "running" else cancelling).append({"run_id": row.get("run_id")})
            continue
        reason = None
        deadline = _when(row.get("deadline_at"))
        now = _when(row.get("now")) or datetime.now(timezone.utc)
        if row.get("admission_closed"):
            reason = "admission_closed"
        elif deadline is not None and deadline < now:
            reason = "deadline"
        elif row.get("prereq_satisfied") is False or row.get("prereq_state") == "failed":
            reason = "failed_prereq"
        elif row.get("prereq_state") in {"pending", "waiting"}:
            reason = "pending_prereq"
        elif row.get("children_pending"):
            reason = "children"
        elif row.get("host_slot_available") is False:
            reason = "hostslot"
        elif row.get("worker_id") and row.get("worker_health") in {"offline", "stale", "unknown", None}:
            reason = "nativeworkerunknown"
        if reason or state not in eligible_states:
            waiting.append({"run_id": row.get("run_id"), "waiting_reason": reason or "unknown"})
        else:
            eligible.append(row)
    eligible.sort(key=lambda r: (-int(r.get("priority", 0)),
                                _iso(r.get("accepted_at")) or "",
                                str(r.get("run_id", ""))))
    ranked = [{"run_id": r.get("run_id"), "queue_rank": i + 1} for i, r in enumerate(eligible)]
    return {"eligible": ranked, "waiting": waiting, "running": running, "cancelling": cancelling,
            "counts": {"total": len(records), "eligible": len(eligible), "waiting": len(waiting),
                       "running": len(running), "cancelling": len(cancelling),
                       "by_state": by_state}}


def selected_observed_worker(observation: Mapping[str, Any] | None) -> dict[str, Any]:
    """Select the last event owner, retaining ambiguity as unknown health."""
    if not observation:
        return {}
    workers = observation.get("workers", [])
    last_id = observation.get("last_observed_worker_id")
    if last_id:
        return next((worker for worker in workers if worker.get("worker_id") == last_id), {})
    return workers[0] if len(workers) == 1 else {}


__all__ = ["NativeStatusObserver", "WorkerHealth", "project_queue", "selected_observed_worker"]
