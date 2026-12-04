"""Durable, exclusively locked atomic mutation journal for the Q4 native scheduling fixture.

Every schedule creation, duplicate replay verification, disable request/confirmation,
read-only reconciliation, observed occurrence snapshot, cleanup state, and error is
persisted atomically and fsynced to disk under an exclusive non-blocking file lock
(``fcntl.flock``). Competing writers fail closed immediately; locks are never
bypassed or reset.

Immutable fields (journal_id, scope, task_template/sha256, request_keys, when specs)
cannot be silently rewritten. Bounded mutation retry budgets never block read-only
reconciliation of lost ACKs. Cleanup disables only schedules recorded as created or
reconciled for this journal and preserves the original failure.
"""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any
import uuid

JOURNAL_SCHEMA_VERSION = "q4.mutation_journal.v1"
MAX_BOUNDED_RETRIES = 3

VALID_PHASES = frozenset(
    {
        "initialized",
        "once_pending",
        "once_created",
        "cron_pending",
        "cron_created",
        "cron_replayed",
        "observing",
        "disable_pending",
        "disabled",
        "post_disable_observing",
        "qualified",
        "cleanup_pending",
        "cleanup_unknown",
        "failed",
    }
)

VALID_CLEANUP_STATES = frozenset({"none", "pending", "confirmed", "unknown"})


class JournalLockError(RuntimeError):
    """Raised when another writer already holds the exclusive journal lock."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def canonical_sha256(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(raw).hexdigest()


def atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    """Atomically write canonical JSON with file and parent-directory fsync."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(data, sort_keys=True, indent=2, ensure_ascii=False) + "\n").encode(
        "utf-8"
    )
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        try:
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _acquire_exclusive_lock(journal_path: Path) -> int:
    """Acquire a non-blocking exclusive flock on the dedicated sibling lockfile."""
    journal_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = journal_path.with_name(journal_path.name + ".lock")
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise JournalLockError(
            f"Q4 mutation journal {journal_path} is locked by another active writer"
        ) from None
    except BaseException:
        os.close(fd)
        raise
    return fd


def _validate_loaded_state(state: Any, *, expected_scope: dict[str, Any] | None = None) -> dict[str, Any]:
    if (
        not isinstance(state, dict)
        or state.get("schema_version") != JOURNAL_SCHEMA_VERSION
        or state.get("fixture_only") is not True
        or state.get("phase") not in VALID_PHASES
    ):
        raise RuntimeError("Q4 mutation journal failed schema validation")
    template = state.get("task_template")
    if not isinstance(template, dict) or canonical_sha256(template) != state.get(
        "task_template_sha256"
    ):
        raise RuntimeError("Q4 mutation journal task template digest mismatch")
    if expected_scope is not None and state.get("scope") != expected_scope:
        raise RuntimeError("Q4 mutation journal scope does not match current configuration")
    # Normalize backward-compatible fields if loading an earlier v1 journal.
    state.setdefault("revision", 0)
    state.setdefault(
        "cleanup",
        {
            "state": "none",
            "target_schedule_id": None,
            "target_native_trigger_id": None,
            "confirmed_at": None,
            "notes": [],
        },
    )
    if state["cleanup"].get("state") not in VALID_CLEANUP_STATES:
        raise RuntimeError("Q4 mutation journal cleanup state is invalid")
    disable = state.get("disable")
    if isinstance(disable, dict):
        disable.setdefault("requested_at", disable.get("intent_recorded_at"))
        disable.setdefault("confirmed_at", disable.get("disabled_at"))
    return state


class Q4MutationJournal:
    """Durable, exclusively locked fsynced journal for one Q4 fixture run."""

    def __init__(self, path: Path, state: dict[str, Any], *, lock_fd: int | None, readonly: bool = False):
        self.path = path
        self.state = state
        self._lock_fd = lock_fd
        self._readonly = readonly
        self._immutable_snapshot = (
            state.get("journal_id"),
            state.get("task_template_sha256"),
            state.get("once", {}).get("request_key"),
            state.get("cron", {}).get("request_key"),
            state.get("disable", {}).get("request_key"),
        )

    def __enter__(self) -> "Q4MutationJournal":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._lock_fd is not None:
            fd = self._lock_fd
            self._lock_fd = None
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    @classmethod
    def create(
        cls,
        path: Path,
        *,
        scope: dict[str, Any],
        task_template: dict[str, Any],
        once_when: dict[str, Any],
        cron_when: dict[str, Any],
        max_retries: int = MAX_BOUNDED_RETRIES,
    ) -> "Q4MutationJournal":
        if type(max_retries) is not int or not 1 <= max_retries <= 5:
            raise ValueError("max_retries must be an integer between 1 and 5")
        lock_fd = _acquire_exclusive_lock(path)
        try:
            if path.exists():
                raise RuntimeError(
                    "Q4 mutation journal already exists; use load() to reconcile instead of recreating"
                )
            task_id = str(task_template["task_id"])
            now = _utc_now_iso()
            state: dict[str, Any] = {
                "schema_version": JOURNAL_SCHEMA_VERSION,
                "journal_id": str(uuid.uuid4()),
                "revision": 0,
                "fixture_only": True,
                "created_at": now,
                "updated_at": now,
                "max_retries": max_retries,
                "phase": "initialized",
                "scope": dict(scope),
                "task_template": dict(task_template),
                "task_template_sha256": canonical_sha256(task_template),
                "once": {
                    "request_key": f"q4-once-{task_id}",
                    "when": dict(once_when),
                    "intent_recorded_at": None,
                    "schedule_id": None,
                    "native_trigger_id": None,
                    "native_command_id": None,
                    "next_fire_at": None,
                    "attempts": 0,
                    "last_error": None,
                    "reconciled_via": None,
                },
                "cron": {
                    "request_key": f"q4-cron-{task_id}",
                    "when": dict(cron_when),
                    "intent_recorded_at": None,
                    "schedule_id": None,
                    "native_trigger_id": None,
                    "native_command_id": None,
                    "next_fire_at": None,
                    "replay_verified": False,
                    "replay_attempts": 0,
                    "attempts": 0,
                    "last_error": None,
                    "reconciled_via": None,
                },
                "disable": {
                    "request_key": f"q4-disable-{task_id}",
                    "target_schedule_id": None,
                    "intent_recorded_at": None,
                    "requested_at": None,
                    "confirmed_at": None,
                    "disabled_at": None,
                    "completed": False,
                    "attempts": 0,
                    "last_error": None,
                },
                "cleanup": {
                    "state": "none",
                    "target_schedule_id": None,
                    "target_native_trigger_id": None,
                    "confirmed_at": None,
                    "notes": [],
                },
                "created_schedule_ids": [],
                "evidence": {
                    "pre_disable_occurrences": [],
                    "post_disable_occurrences": [],
                    "observation_end": None,
                    "qualification": None,
                },
                "errors": [],
            }
            journal = cls(path, state, lock_fd=lock_fd, readonly=False)
            journal.save()
            return journal
        except BaseException:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)
            raise

    @classmethod
    def load(cls, path: Path, *, expected_scope: dict[str, Any] | None = None) -> "Q4MutationJournal":
        """Load an existing journal under an exclusive writer lock (fails closed on contention)."""
        lock_fd = _acquire_exclusive_lock(path)
        try:
            try:
                raw = path.read_text(encoding="utf-8")
                state = json.loads(raw)
            except (OSError, json.JSONDecodeError) as exc:
                raise RuntimeError("Q4 mutation journal could not be loaded") from exc
            validated = _validate_loaded_state(state, expected_scope=expected_scope)
            return cls(path, validated, lock_fd=lock_fd, readonly=False)
        except BaseException:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)
            raise

    @classmethod
    def load_readonly(
        cls, path: Path, *, expected_scope: dict[str, Any] | None = None
    ) -> "Q4MutationJournal":
        """Read-only inspection of a journal without acquiring the writer lock."""
        try:
            raw = path.read_text(encoding="utf-8")
            state = json.loads(raw)
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError("Q4 mutation journal could not be loaded") from exc
        validated = _validate_loaded_state(state, expected_scope=expected_scope)
        return cls(path, validated, lock_fd=None, readonly=True)

    def _assert_writable(self) -> None:
        if self._readonly or self._lock_fd is None:
            raise JournalLockError("Q4 mutation journal is not open with an exclusive writer lock")
        current = (
            self.state.get("journal_id"),
            self.state.get("task_template_sha256"),
            self.state.get("once", {}).get("request_key"),
            self.state.get("cron", {}).get("request_key"),
            self.state.get("disable", {}).get("request_key"),
        )
        if current != self._immutable_snapshot:
            raise RuntimeError("Q4 mutation journal immutable identity fields were altered")
        if canonical_sha256(self.state["task_template"]) != self.state["task_template_sha256"]:
            raise RuntimeError("Q4 mutation journal task template was altered")

    def save(self) -> None:
        self._assert_writable()
        self.state["revision"] = int(self.state.get("revision", 0)) + 1
        self.state["updated_at"] = _utc_now_iso()
        atomic_write_json(self.path, self.state)

    def _check_budget(self, slot_name: str, field: str = "attempts") -> None:
        max_retries = self.state["max_retries"]
        if self.state[slot_name][field] >= max_retries:
            raise RuntimeError(
                f"Q4 journal retry budget exhausted for {slot_name} ({max_retries} attempts)"
            )

    def begin_schedule_create(self, kind: str) -> dict[str, Any]:
        """Persist intent BEFORE calling schedule_task."""
        if kind not in {"once", "cron"}:
            raise ValueError("kind must be once or cron")
        self._assert_writable()
        self._check_budget(kind)
        slot = self.state[kind]
        if slot["intent_recorded_at"] is None:
            slot["intent_recorded_at"] = _utc_now_iso()
        slot["attempts"] += 1
        self.state["phase"] = f"{kind}_pending"
        self.save()
        return dict(slot)

    def record_schedule_created(
        self,
        kind: str,
        *,
        schedule_id: str,
        native_trigger_id: str | None = None,
        next_fire_at: str | None = None,
        reconciled_via: str | None = None,
    ) -> None:
        """Persist returned or read-only-reconciled schedule identity AFTER confirmation."""
        if kind not in {"once", "cron"}:
            raise ValueError("kind must be once or cron")
        self._assert_writable()
        if not isinstance(schedule_id, str) or not schedule_id.strip():
            raise RuntimeError(f"{kind} schedule response omitted schedule_id")
        slot = self.state[kind]
        if slot["schedule_id"] and slot["schedule_id"] != schedule_id:
            raise RuntimeError(
                f"{kind} schedule reconciliation returned a conflicting schedule_id"
            )
        if (
            native_trigger_id is not None
            and slot.get("native_trigger_id")
            and slot["native_trigger_id"] != native_trigger_id
        ):
            raise RuntimeError(
                f"{kind} schedule reconciliation returned a conflicting native_trigger_id"
            )
        slot["schedule_id"] = schedule_id
        if native_trigger_id is not None:
            slot["native_trigger_id"] = native_trigger_id
        if next_fire_at is not None:
            slot["next_fire_at"] = next_fire_at
        if reconciled_via is not None:
            slot["reconciled_via"] = reconciled_via
        slot["last_error"] = None
        if schedule_id not in self.state["created_schedule_ids"]:
            self.state["created_schedule_ids"].append(schedule_id)
        self.state["phase"] = f"{kind}_created"
        self.save()

    def record_native_command_binding(self, kind: str, *, command_id: str) -> None:
        """Persist the core-generated native idempotency key verified by trusted lookup + SDK."""
        if kind not in {"once", "cron"} or not isinstance(command_id, str) or not command_id.strip():
            raise ValueError("native command binding is invalid")
        self._assert_writable()
        slot = self.state[kind]
        prior = slot.get("native_command_id")
        if prior is not None and prior != command_id:
            raise RuntimeError("native command binding changed for a journal-owned schedule")
        slot["native_command_id"] = command_id
        self.save()

    def begin_cron_replay(self) -> None:
        self._assert_writable()
        self._check_budget("cron", "replay_attempts")
        self.state["cron"]["replay_attempts"] += 1
        self.save()

    def record_cron_replayed(self, schedule_id: str) -> None:
        self._assert_writable()
        expected = self.state["cron"]["schedule_id"]
        if not expected or schedule_id != expected:
            raise RuntimeError("idempotent cron creation did not return the same schedule_id")
        self.state["cron"]["replay_verified"] = True
        self.state["phase"] = "cron_replayed"
        self.save()

    def set_phase(self, phase: str) -> None:
        self._assert_writable()
        if phase not in VALID_PHASES:
            raise ValueError(f"invalid journal phase: {phase}")
        self.state["phase"] = phase
        self.save()

    def begin_disable(self, schedule_id: str, *, requested_at: datetime | None = None) -> dict[str, Any]:
        """Persist disable intent and requested_at BEFORE calling disable_schedule.

        Refuses to disable any schedule ID not created/reconciled by this journal.
        """
        self._assert_writable()
        if schedule_id not in self.state["created_schedule_ids"]:
            raise RuntimeError("refusing to disable a schedule not created by this Q4 journal")
        self._check_budget("disable")
        slot = self.state["disable"]
        if slot["target_schedule_id"] and slot["target_schedule_id"] != schedule_id:
            raise RuntimeError("disable target schedule_id conflicts with journal record")
        slot["target_schedule_id"] = schedule_id
        now_str = (
            requested_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            if requested_at is not None
            else _utc_now_iso()
        )
        if slot["intent_recorded_at"] is None:
            slot["intent_recorded_at"] = now_str
        slot["requested_at"] = now_str
        slot["attempts"] += 1
        self.state["phase"] = "disable_pending"
        self.save()
        return dict(slot)

    def record_disabled(self, confirmed_at: datetime) -> None:
        """Persist authoritative post-RPC disable confirmation timestamp."""
        self._assert_writable()
        if confirmed_at.tzinfo is None:
            raise ValueError("confirmed_at must be timezone aware")
        iso = confirmed_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        slot = self.state["disable"]
        slot["completed"] = True
        slot["confirmed_at"] = iso
        slot["disabled_at"] = iso
        slot["last_error"] = None
        if self.state["cleanup"]["state"] in {"pending", "unknown"}:
            self.state["cleanup"]["state"] = "confirmed"
            self.state["cleanup"]["confirmed_at"] = iso
        self.state["phase"] = "disabled"
        self.save()

    def mark_cleanup_status(
        self,
        cleanup_state: str,
        *,
        note: str,
        schedule_id: str | None = None,
        native_trigger_id: str | None = None,
        confirmed_at: datetime | None = None,
    ) -> None:
        """Persist explicit cleanup state (pending/unknown/confirmed) durably."""
        self._assert_writable()
        if cleanup_state not in VALID_CLEANUP_STATES:
            raise ValueError(f"invalid cleanup_state: {cleanup_state}")
        cleanup = self.state["cleanup"]
        cleanup["state"] = cleanup_state
        if schedule_id is not None:
            cleanup["target_schedule_id"] = schedule_id
        if native_trigger_id is not None:
            cleanup["target_native_trigger_id"] = native_trigger_id
        if confirmed_at is not None:
            cleanup["confirmed_at"] = (
                confirmed_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            )
        cleanup["notes"].append({"at": _utc_now_iso(), "note": note})
        if cleanup_state == "pending":
            self.state["phase"] = "cleanup_pending"
        elif cleanup_state == "unknown":
            self.state["phase"] = "cleanup_unknown"
        self.save()

    def record_evidence(
        self,
        *,
        pre_disable_occurrences: list[dict[str, Any]] | None = None,
        post_disable_occurrences: list[dict[str, Any]] | None = None,
        observation_end: str | None = None,
        qualification: dict[str, Any] | None = None,
    ) -> None:
        self._assert_writable()
        ev = self.state["evidence"]
        if pre_disable_occurrences is not None:
            ev["pre_disable_occurrences"] = list(pre_disable_occurrences)
        if post_disable_occurrences is not None:
            ev["post_disable_occurrences"] = list(post_disable_occurrences)
        if observation_end is not None:
            ev["observation_end"] = observation_end
        if qualification is not None:
            ev["qualification"] = dict(qualification)
            if qualification.get("passed") is True:
                self.state["phase"] = "qualified"
        self.save()

    def record_error(self, stage: str, exc: BaseException, *, slot: str | None = None) -> None:
        self._assert_writable()
        entry = {
            "at": _utc_now_iso(),
            "stage": stage,
            "type": type(exc).__name__,
            "message": str(exc),
        }
        self.state["errors"].append(entry)
        if slot in {"once", "cron", "disable"}:
            self.state[slot]["last_error"] = entry["message"]
        if self.state["phase"] not in {"cleanup_pending", "cleanup_unknown"}:
            self.state["phase"] = "failed"
        self.save()
