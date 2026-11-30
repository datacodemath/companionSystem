"""Owner-scoped control requests and route-scoped worker delivery."""

import json
from uuid import uuid4

ACTIONS = ("pause", "resume", "stop", "cancel", "skip", "reorder")
ROUTE_ACTIONS = {"pause", "resume"}
OUTCOMES = {
    "pause": {"paused"},
    "resume": {"resumed"},
    "stop": {"stop_requested", "not_running", "unknown_binding"},
    "cancel": {"cancelled", "not_queued", "unknown_binding"},
    "skip": {"skipped", "not_queued", "unknown_binding"},
    "reorder": {"reordered", "not_queued", "unknown_binding"},
}


def initialize(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS relay_controls (
            seq INTEGER PRIMARY KEY,
            control_id TEXT NOT NULL UNIQUE,
            owner TEXT NOT NULL,
            request_id TEXT NOT NULL,
            route TEXT NOT NULL,
            action TEXT NOT NULL,
            job_id TEXT,
            bridge_id TEXT,
            priority INTEGER,
            outcome TEXT,
            UNIQUE (owner, request_id)
        )
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS relay_pending_controls
        ON relay_controls (route, seq) WHERE outcome IS NULL
    """)


def receipt(row):
    outcome = row["outcome"]
    return {
        "control_id": row["control_id"],
        "request_id": row["request_id"],
        "action": row["action"],
        "queue_route": row["route"],
        "job_id": row["job_id"],
        "priority": row["priority"],
        "outcome": outcome,
        "state": ("pending" if outcome is None else
                  "rejected" if outcome in {"not_queued", "not_running", "unknown_binding"}
                  else "applied"),
    }


def withdraw(db, target, action, now):
    outcome = "cancelled" if action == "cancel" else "skipped"
    priority = target["admission_priority"]
    if priority is None:
        priority = json.loads(target["payload"]).get("priority", 0)
    snapshot = {
        "id": None, "priority": priority,
        "state": "failed", "attempts": 0, "finished": now,
        "result": {
            "status": "interrupted",
            "error": {"code": f"queue_{outcome}", "message": f"Job {outcome} before execution."},
        },
    }
    db.execute("""
        UPDATE relay_requests
        SET delivery='withdrawn', terminal=1, snapshot=?, observed_at=?
        WHERE seq=?
    """, (json.dumps(snapshot), now, target["seq"]))
    return outcome
