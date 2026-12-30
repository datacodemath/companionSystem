"""Pull-based Remote Pickup over MCP/HTTP for external worker nodes (Muse, Claude Free, etc.).

Workers connect outbound, claim one eligible task with an opaque lease_token + TTL,
optionally heartbeat, and deliver structured results + telemetry. Expired leases
reclaim cleanly; wrong-worker or forged lease_tokens fail closed.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import secrets
import sqlite3
import time
from typing import Any
from uuid import uuid4

from .autonomy_telemetry import normalize_provider_and_pool

VALID_TERMINAL_STATES = frozenset({"succeeded", "failed", "blocked"})
DEFAULT_LEASE_SECONDS = 600
MAX_LEASE_SECONDS = 3600
REMOTE_PICKUP_WORKERS = frozenset({"google(web)", "claude(web)", "muse(web)"})
REMOTE_WORKER_ALIASES = {
    "gemini": "google(web)",
    "gemini(web)": "google(web)",
    "google": "google(web)",
    "google(web)": "google(web)",
    "claude": "claude(web)",
    "claude-free": "claude(web)",
    "claude(web)": "claude(web)",
    "muse": "muse(web)",
    "muse(web)": "muse(web)",
}


def worker_match_candidates(canonical_worker: str) -> tuple[str, ...]:
    """Return canonical + legacy alias tokens that share the same pickup lane."""
    aliases = [k for k, v in REMOTE_WORKER_ALIASES.items() if v == canonical_worker]
    return tuple(sorted(set([canonical_worker, *aliases, "any"])))


def normalize_remote_worker(value: str | None, *, allow_any: bool = False) -> str:
    """Map gemini/muse/claude aliases to canonical (web) worker IDs."""
    raw = (value or "").strip().lower()
    if allow_any and raw == "any":
        return "any"
    if raw in REMOTE_WORKER_ALIASES:
        return REMOTE_WORKER_ALIASES[raw]
    allowed = sorted(REMOTE_PICKUP_WORKERS | ({"any"} if allow_any else set()))
    raise RemotePickupError(
        "invalid_request",
        f"unsupported remote worker {value!r}; expected one of {allowed}",
    )


class RemotePickupError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class RemotePickupStore:
    def __init__(self, db_path: Path | str):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._tx() as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS remote_tasks (
                    task_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    target_worker TEXT NOT NULL,
                    persona TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    state TEXT NOT NULL,
                    claimed_by TEXT,
                    lease_token TEXT,
                    lease_expires_at REAL,
                    result_json TEXT,
                    usage_json TEXT,
                    artifacts_json TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )"""
            )

    @contextmanager
    def _tx(self):
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def enqueue(
        self,
        *,
        project_id: str,
        target_worker: str,
        persona: str,
        payload: dict[str, Any],
        task_id: str | None = None,
    ) -> dict[str, Any]:
        if not project_id or not target_worker or not persona:
            raise RemotePickupError("invalid_request", "project_id, target_worker, and persona are required")
        canonical_target = normalize_remote_worker(target_worker, allow_any=True)
        tid = task_id or str(uuid4())
        now = time.time()
        with self._tx() as conn:
            existing = conn.execute("SELECT task_id FROM remote_tasks WHERE task_id = ?", (tid,)).fetchone()
            if existing is not None:
                raise RemotePickupError("conflict", f"remote task {tid} already exists")
            conn.execute(
                """INSERT INTO remote_tasks(
                    task_id, project_id, target_worker, persona, payload_json, state, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, 'queued', ?, ?)""",
                (tid, project_id, canonical_target, persona, json.dumps(payload), now, now),
            )
        return {"task_id": tid, "project_id": project_id, "target_worker": canonical_target, "persona": persona, "state": "queued"}

    def pickup(
        self,
        *,
        worker_id: str,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        if not worker_id:
            raise RemotePickupError("invalid_request", "worker_id is required")
        canonical_worker = normalize_remote_worker(worker_id, allow_any=False)
        ttl = max(30, min(int(lease_seconds), MAX_LEASE_SECONDS))
        ts = time.time() if now is None else float(now)
        with self._tx() as conn:
            # Reclaim expired leases first
            conn.execute(
                """UPDATE remote_tasks
                   SET state = 'queued', claimed_by = NULL, lease_token = NULL,
                       lease_expires_at = NULL, updated_at = ?
                   WHERE state = 'leased' AND lease_expires_at IS not NULL AND lease_expires_at <= ?""",
                (ts, ts),
            )
            candidates = worker_match_candidates(canonical_worker)
            placeholders = ", ".join("?" for _ in candidates)
            row = conn.execute(
                f"""SELECT * FROM remote_tasks
                    WHERE state = 'queued' AND target_worker IN ({placeholders})
                    ORDER BY created_at ASC LIMIT 1""",
                candidates,
            ).fetchone()
            if row is None:
                return None
            token = secrets.token_hex(24)
            expires = ts + ttl
            conn.execute(
                """UPDATE remote_tasks
                   SET state = 'leased', claimed_by = ?, lease_token = ?,
                       lease_expires_at = ?, updated_at = ?
                   WHERE task_id = ?""",
                (canonical_worker, token, expires, ts, row["task_id"]),
            )
            return {
                "task_id": row["task_id"],
                "project_id": row["project_id"],
                "target_worker": row["target_worker"],
                "persona": row["persona"],
                "payload": json.loads(row["payload_json"]),
                "worker_id": canonical_worker,
                "lease_token": token,
                "lease_expires_at": expires,
            }

    def heartbeat(
        self,
        *,
        task_id: str,
        worker_id: str,
        lease_token: str,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        now: float | None = None,
    ) -> dict[str, Any]:
        canonical_worker = normalize_remote_worker(worker_id, allow_any=False)
        ttl = max(30, min(int(lease_seconds), MAX_LEASE_SECONDS))
        ts = time.time() if now is None else float(now)
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM remote_tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                raise RemotePickupError("not_found", "remote task not found")
            if (
                row["state"] != "leased"
                or row["claimed_by"] != canonical_worker
                or not secrets.compare_digest(str(row["lease_token"] or ""), str(lease_token))
                or (row["lease_expires_at"] is not None and row["lease_expires_at"] <= ts)
            ):
                raise RemotePickupError("lease_invalid", "lease is expired, released, or owned by another worker")
            expires = ts + ttl
            conn.execute(
                "UPDATE remote_tasks SET lease_expires_at = ?, updated_at = ? WHERE task_id = ?",
                (expires, ts, task_id),
            )
            return {"task_id": task_id, "worker_id": canonical_worker, "lease_expires_at": expires}

    def deliver(
        self,
        *,
        task_id: str,
        worker_id: str,
        lease_token: str,
        status: str,
        output: dict[str, Any],
        usage: dict[str, Any] | None = None,
        artifacts: list[dict[str, Any]] | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        if status not in VALID_TERMINAL_STATES:
            raise RemotePickupError("invalid_request", f"status must be one of {sorted(VALID_TERMINAL_STATES)}")
        canonical_worker = normalize_remote_worker(worker_id, allow_any=False)
        ts = time.time() if now is None else float(now)
        norm_usage = dict(usage or {})
        provider, pool = normalize_provider_and_pool(norm_usage.get("provider") or canonical_worker, norm_usage.get("model"))
        norm_usage["provider"] = provider
        norm_usage["pool"] = pool

        with self._tx() as conn:
            row = conn.execute("SELECT * FROM remote_tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                raise RemotePickupError("not_found", "remote task not found")
            if (
                row["state"] != "leased"
                or row["claimed_by"] != canonical_worker
                or not secrets.compare_digest(str(row["lease_token"] or ""), str(lease_token))
                or (row["lease_expires_at"] is not None and row["lease_expires_at"] <= ts)
            ):
                raise RemotePickupError("lease_invalid", "lease is expired, released, or owned by another worker")
            conn.execute(
                """UPDATE remote_tasks
                   SET state = ?, lease_token = NULL, lease_expires_at = NULL,
                       result_json = ?, usage_json = ?, artifacts_json = ?, updated_at = ?
                   WHERE task_id = ?""",
                (status, json.dumps(output), json.dumps(norm_usage), json.dumps(artifacts or []), ts, task_id),
            )
            return {
                "task_id": task_id,
                "project_id": row["project_id"],
                "worker_id": canonical_worker,
                "state": status,
                "usage": norm_usage,
            }

    def list_tasks(
        self,
        *,
        project_id: str | None = None,
        target_worker: str | None = None,
        state: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if project_id:
            clauses.append("project_id = ?")
            params.append(project_id)
        if target_worker:
            clauses.append("target_worker = ?")
            params.append(normalize_remote_worker(target_worker, allow_any=True))
        if state:
            clauses.append("state = ?")
            params.append(state)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        lim = max(1, min(int(limit), 200))
        params.append(lim)
        with self._tx() as conn:
            rows = conn.execute(
                f"SELECT * FROM remote_tasks {where} ORDER BY created_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [
            {
                "task_id": row["task_id"],
                "project_id": row["project_id"],
                "target_worker": row["target_worker"],
                "persona": row["persona"],
                "state": row["state"],
                "claimed_by": row["claimed_by"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        ]

    def get(self, task_id: str) -> dict[str, Any] | None:
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM remote_tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                return None
            return {
                "task_id": row["task_id"],
                "project_id": row["project_id"],
                "target_worker": row["target_worker"],
                "persona": row["persona"],
                "state": row["state"],
                "claimed_by": row["claimed_by"],
                "result": json.loads(row["result_json"]) if row["result_json"] else None,
                "usage": json.loads(row["usage_json"]) if row["usage_json"] else None,
                "artifacts": json.loads(row["artifacts_json"]) if row["artifacts_json"] else [],
            }
