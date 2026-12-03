"""Durable atomic mutation journal for the Q4 native scheduling fixture.

Every schedule creation, duplicate replay verification, disable intent,
observed occurrence snapshot, and error is written atomically and fsynced to
disk before and after remote MCP mutations. On client interruption or lost ACK,
reloading the journal reconciles using the exact persisted request keys and
task template rather than blindly recreating schedules. Cleanup disables only
schedules recorded as created by this journal and preserves the original error.
"""
from __future__ import annotations

from datetime import datetime, timezone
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
        "failed",
    }
)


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
            # Directory fsync may be unsupported on some virtual filesystems.
            pass
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


class Q4MutationJournal:
    """Durable, fsynced journal for one Q4 fixture run."""

    def __init__(self, path: Path, state: dict[str, Any]):
        self.path = path
        self.state = state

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
        task_id = str(task_template["task_id"])
        now = _utc_now_iso()
        state: dict[str, Any] = {
            "schema_version": JOURNAL_SCHEMA_VERSION,
            "journal_id": str(uuid.uuid4()),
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
                "next_fire_at": None,
                "attempts": 0,
                "last_error": None,
            },
            "cron": {
                "request_key": f"q4-cron-{task_id}",
                "when": dict(cron_when),
                "intent_recorded_at": None,
                "schedule_id": None,
                "native_trigger_id": None,
                "next_fire_at": None,
                "replay_verified": False,
                "replay_attempts": 0,
                "attempts": 0,
                "last_error": None,
            },
            "disable": {
                "request_key": f"q4-disable-{task_id}",
                "target_schedule_id": None,
                "intent_recorded_at": None,
                "disabled_at": None,
                "completed": False,
                "attempts": 0,
                "last_error": None,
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
        journal = cls(path, state)
        journal.save()
        return journal

    @classmethod
    def load(cls, path: Path, *, expected_scope: dict[str, Any] | None = None) -> "Q4MutationJournal":
        try:
            raw = path.read_text(encoding="utf-8")
            state = json.loads(raw)
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError("Q4 mutation journal could not be loaded") from exc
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
        return cls(path, state)

    def save(self) -> None:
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
    ) -> None:
        """Persist returned schedule identity AFTER schedule_task."""
        if kind not in {"once", "cron"}:
            raise ValueError("kind must be once or cron")
        if not isinstance(schedule_id, str) or not schedule_id.strip():
            raise RuntimeError(f"{kind} schedule response omitted schedule_id")
        slot = self.state[kind]
        if slot["schedule_id"] and slot["schedule_id"] != schedule_id:
            raise RuntimeError(
                f"{kind} schedule reconciliation returned a conflicting schedule_id"
            )
        slot["schedule_id"] = schedule_id
        if native_trigger_id is not None:
            slot["native_trigger_id"] = native_trigger_id
        if next_fire_at is not None:
            slot["next_fire_at"] = next_fire_at
        slot["last_error"] = None
        if schedule_id not in self.state["created_schedule_ids"]:
            self.state["created_schedule_ids"].append(schedule_id)
        self.state["phase"] = f"{kind}_created"
        self.save()

    def begin_cron_replay(self) -> None:
        self._check_budget("cron", "replay_attempts")
        self.state["cron"]["replay_attempts"] += 1
        self.save()

    def record_cron_replayed(self, schedule_id: str) -> None:
        expected = self.state["cron"]["schedule_id"]
        if not expected or schedule_id != expected:
            raise RuntimeError("idempotent cron creation did not return the same schedule_id")
        self.state["cron"]["replay_verified"] = True
        self.state["phase"] = "cron_replayed"
        self.save()

    def set_phase(self, phase: str) -> None:
        if phase not in VALID_PHASES:
            raise ValueError(f"invalid journal phase: {phase}")
        self.state["phase"] = phase
        self.save()

    def begin_disable(self, schedule_id: str) -> dict[str, Any]:
        """Persist disable intent BEFORE calling disable_schedule.

        Refuses to disable any schedule ID not created by this journal.
        """
        if schedule_id not in self.state["created_schedule_ids"]:
            raise RuntimeError("refusing to disable a schedule not created by this Q4 journal")
        self._check_budget("disable")
        slot = self.state["disable"]
        if slot["target_schedule_id"] and slot["target_schedule_id"] != schedule_id:
            raise RuntimeError("disable target schedule_id conflicts with journal record")
        slot["target_schedule_id"] = schedule_id
        if slot["intent_recorded_at"] is None:
            slot["intent_recorded_at"] = _utc_now_iso()
        slot["attempts"] += 1
        self.state["phase"] = "disable_pending"
        self.save()
        return dict(slot)

    def record_disabled(self, disabled_at: datetime) -> None:
        slot = self.state["disable"]
        slot["completed"] = True
        slot["disabled_at"] = disabled_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        slot["last_error"] = None
        self.state["phase"] = "disabled"
        self.save()

    def record_evidence(
        self,
        *,
        pre_disable_occurrences: list[dict[str, Any]] | None = None,
        post_disable_occurrences: list[dict[str, Any]] | None = None,
        observation_end: str | None = None,
        qualification: dict[str, Any] | None = None,
    ) -> None:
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
        entry = {
            "at": _utc_now_iso(),
            "stage": stage,
            "type": type(exc).__name__,
            "message": str(exc),
        }
        self.state["errors"].append(entry)
        if slot in {"once", "cron", "disable"}:
            self.state[slot]["last_error"] = entry["message"]
        self.state["phase"] = "failed"
        self.save()
