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


def _enum(value: Any) -> str | None:
    return getattr(value, "value", value) if value is not None else None


@dataclass(frozen=True)
class WorkerHealth:
    worker_id: str
    status: str | None
    last_heartbeat_at: str | None
    health: str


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

        # Hatchet V1 wraps the submitted envelope as {input, parents, triggers}.
        wrapped = _value(run, "input", default={}) or {}
        inner = _value(wrapped, "input", default=wrapped) or {}
        if logical_run_id is not None:
            found = _value(inner, "run_id", "logical_run_id", "root_run_id")
            if found is not None and str(found) != str(logical_run_id):
                raise ValueError("native/logical run identity mismatch")

        events = []
        worker_ids: set[str] = set()
        for event in (_value(details, "task_events", "taskEvents", default=[]) or []):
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

        workers = []
        for worker_id in sorted(worker_ids):
            try:
                worker = self.hatchet.workers.get(worker_id)
            except Exception:
                workers.append(WorkerHealth(worker_id, None, None, "unknown").__dict__)
                continue
            status = _enum(_value(worker, "status"))
            heartbeat = _value(worker, "last_heartbeat_at", "lastHeartbeatAt")
            if status is not None and str(status).upper() == "INACTIVE":
                health = "offline"
            elif heartbeat is None:
                health = "unknown"
            else:
                heartbeat_dt = heartbeat
                if isinstance(heartbeat_dt, str):
                    heartbeat_dt = datetime.fromisoformat(heartbeat_dt.replace("Z", "+00:00"))
                if heartbeat_dt.tzinfo is None:
                    heartbeat_dt = heartbeat_dt.replace(tzinfo=timezone.utc)
                age = (self.clock() - heartbeat_dt.astimezone(timezone.utc)).total_seconds()
                health = "stale" if age > self.heartbeat_threshold_seconds else "healthy"
            workers.append(WorkerHealth(worker_id, status, _iso(heartbeat), health).__dict__)

        started = next((e for e in events if e["event_type"] == "STARTED"), None)
        return {
            "native_run_id": str(native_run_id),
            "logical_run_id": logical_run_id,
            "engine": "hatchet",
            "engine_state": _enum(_value(run, "status")),
            "events": events,
            "dispatch_event_id": started["id"] if started else None,
            "workers": workers,
        }


def project_queue(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Project eligibility/FIFO/counts from already-authorized DB rows."""
    records = [dict(row) for row in rows]
    eligible, waiting = [], []
    for row in records:
        if row.get("state", "queued") not in {"queued", "waiting", "ready"}:
            continue
        reason = None
        if row.get("prereq_satisfied") is False:
            reason = "failed_prereq"
        elif row.get("children_pending"):
            reason = "children"
        elif row.get("host_slot_available") is False:
            reason = "hostslot"
        elif row.get("worker_id") and row.get("worker_health") in {"offline", "unknown", None}:
            reason = "nativeworkerunknown"
        if reason:
            waiting.append({"run_id": row.get("run_id"), "waiting_reason": reason})
        else:
            eligible.append(row)
    eligible.sort(key=lambda r: (-int(r.get("priority", 0)), r.get("created_at", ""), str(r.get("run_id", ""))))
    ranked = [{"run_id": r.get("run_id"), "queue_rank": i + 1} for i, r in enumerate(eligible)]
    return {"eligible": ranked, "waiting": waiting,
            "counts": {"total": len(records), "eligible": len(eligible), "waiting": len(waiting)}}


__all__ = ["NativeStatusObserver", "WorkerHealth", "project_queue"]
