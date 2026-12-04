"""Portable Q4 schedule occurrence checks.

Reuses an explicitly available canonical ``schedule_occurrence_checks`` module
when present on ``sys.path`` or via ``AUTONOMY_SCHEDULE_CHECKER_PATH``;
otherwise uses this bundled copy of the exact canonical verification contract
with zero host-specific absolute paths. No application timer or second
scheduler lives here.
"""
from __future__ import annotations

import importlib
import importlib.util
import os
from pathlib import Path
import re
from datetime import datetime, timedelta, timezone
from typing import Any

REQUIRED_ROW_KEYS = frozenset(
    {"schedule_id", "run_id", "nominal_at", "accepted_at", "dispatched_at"}
)


def _require_utc_datetime(value: Any, label: str) -> datetime:
    """Validate that value is a timezone-aware UTC datetime."""
    if not isinstance(value, datetime):
        raise ValueError(f"{label} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")
    if value.utcoffset() != timedelta(0):
        raise ValueError(f"{label} must have UTC offset")
    return value.astimezone(timezone.utc)


def _parse_utc_timestamp(value: Any, label: str) -> datetime:
    """Parse a UTC datetime or RFC3339 Z timestamp string."""
    if isinstance(value, datetime):
        return _require_utc_datetime(value, label)
    if isinstance(value, str) and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z",
        value,
    ):
        try:
            parsed = datetime.fromisoformat(value[:-1] + "+00:00")
        except ValueError as exc:
            raise ValueError(f"{label} is not a valid RFC3339 Z timestamp") from exc
        return _require_utc_datetime(parsed, label)
    raise ValueError(f"{label} must be a UTC datetime or RFC3339 Z string")


def _require_nonempty_str(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a non-empty string")
    return value


def _check(name: str, passed: bool, detail: str) -> dict[str, Any]:
    return {"name": name, "passed": passed, "detail": detail}


def next_once_at(now: datetime) -> datetime:
    """Return the next UTC minute boundary plus one second (strictly future)."""
    utc_now = _require_utc_datetime(now, "now")
    return utc_now.replace(second=0, microsecond=0) + timedelta(minutes=1, seconds=1)


def required_observation_end(
    disabled_at: datetime, dispatch_deadline_seconds: int
) -> datetime:
    """Return minimum observation end covering a full UTC minute after disable plus deadline."""
    utc_disabled = _require_utc_datetime(disabled_at, "disabled_at")
    if (
        isinstance(dispatch_deadline_seconds, bool)
        or not isinstance(dispatch_deadline_seconds, int)
        or dispatch_deadline_seconds < 0
    ):
        raise ValueError("dispatch_deadline_seconds must be a non-negative integer")
    base = utc_disabled.replace(second=0, microsecond=0)
    minutes = 1 if (utc_disabled.second == 0 and utc_disabled.microsecond == 0) else 2
    return base + timedelta(minutes=minutes, seconds=dispatch_deadline_seconds)


def verify_occurrences(
    rows: list[dict[str, Any]],
    *,
    once_schedule_id: str,
    cron_schedule_id: str,
    once_at: datetime,
    disabled_at: datetime,
    observation_end: datetime,
    dispatch_deadline_seconds: int,
) -> dict[str, Any]:
    """Verify bounded one-shot and two-firing cron occurrence records."""
    checks: list[dict[str, Any]] = []
    try:
        once_id = _require_nonempty_str(once_schedule_id, "once_schedule_id")
        cron_id = _require_nonempty_str(cron_schedule_id, "cron_schedule_id")
        if once_id == cron_id:
            raise ValueError("once_schedule_id and cron_schedule_id must differ")
        utc_once_at = _require_utc_datetime(once_at, "once_at")
        utc_disabled_at = _require_utc_datetime(disabled_at, "disabled_at")
        utc_obs_end = _require_utc_datetime(observation_end, "observation_end")
        req_obs_end = required_observation_end(utc_disabled_at, dispatch_deadline_seconds)
        if not isinstance(rows, list):
            raise ValueError("rows must be a list")
    except ValueError as exc:
        checks.append(_check("input_parameters", False, str(exc)))
        return {"passed": False, "checks": checks}

    parsed: list[dict[str, Any]] = []
    row_errors: list[str] = []
    for idx, row in enumerate(rows):
        if not isinstance(row, dict):
            row_errors.append(f"row {idx}: expected dict")
            continue
        if set(row.keys()) != REQUIRED_ROW_KEYS:
            row_errors.append(
                f"row {idx}: keys {sorted(map(str, row.keys()))} != {sorted(REQUIRED_ROW_KEYS)}"
            )
            continue
        try:
            parsed.append(
                {
                    "schedule_id": _require_nonempty_str(
                        row["schedule_id"], f"row {idx}.schedule_id"
                    ),
                    "run_id": _require_nonempty_str(row["run_id"], f"row {idx}.run_id"),
                    "nominal_at": _parse_utc_timestamp(
                        row["nominal_at"], f"row {idx}.nominal_at"
                    ),
                    "accepted_at": _parse_utc_timestamp(
                        row["accepted_at"], f"row {idx}.accepted_at"
                    ),
                    "dispatched_at": _parse_utc_timestamp(
                        row["dispatched_at"], f"row {idx}.dispatched_at"
                    ),
                }
            )
        except ValueError as exc:
            row_errors.append(str(exc))

    checks.append(
        _check("row_schema", not row_errors, "ok" if not row_errors else "; ".join(row_errors))
    )

    foreign = sorted(
        {r["schedule_id"] for r in parsed if r["schedule_id"] not in (once_id, cron_id)}
    )
    checks.append(
        _check("foreign_schedule_ids", not foreign, "ok" if not foreign else f"foreign: {foreign}")
    )

    seen_runs: set[str] = set()
    dup_runs: list[str] = []
    for r in parsed:
        if r["run_id"] in seen_runs:
            dup_runs.append(r["run_id"])
        seen_runs.add(r["run_id"])
    checks.append(
        _check("unique_run_ids", not dup_runs, "ok" if not dup_runs else f"duplicates: {dup_runs}")
    )

    once_rows = [r for r in parsed if r["schedule_id"] == once_id]
    once_ok = len(once_rows) == 1 and once_rows[0]["nominal_at"] == utc_once_at
    checks.append(
        _check("once_occurrence", once_ok, "ok" if once_ok else f"count={len(once_rows)}")
    )

    cron_rows = sorted(
        (r for r in parsed if r["schedule_id"] == cron_id), key=lambda r: r["nominal_at"]
    )
    cron_ok = (
        len(cron_rows) == 2
        and all(r["nominal_at"].second == 0 and r["nominal_at"].microsecond == 0 for r in cron_rows)
        and (cron_rows[1]["nominal_at"] - cron_rows[0]["nominal_at"] == timedelta(minutes=1))
    )
    checks.append(
        _check("cron_occurrences", cron_ok, "ok" if cron_ok else f"count={len(cron_rows)}")
    )

    early = [
        r["run_id"]
        for r in parsed
        if r["accepted_at"] < r["nominal_at"] or r["dispatched_at"] < r["nominal_at"]
    ]
    checks.append(
        _check("no_early_dispatch", not early, "ok" if not early else f"early: {early}")
    )

    inverted = [r["run_id"] for r in parsed if r["dispatched_at"] < r["accepted_at"]]
    checks.append(
        _check(
            "accepted_before_dispatched",
            not inverted,
            "ok" if not inverted else f"dispatched before accepted: {inverted}",
        )
    )

    late_dispatch = [
        r["run_id"]
        for r in parsed
        if r["accepted_at"] > r["nominal_at"] + timedelta(seconds=dispatch_deadline_seconds)
        or r["dispatched_at"] > r["nominal_at"] + timedelta(seconds=dispatch_deadline_seconds)
        or r["accepted_at"] > utc_obs_end
        or r["dispatched_at"] > utc_obs_end
    ]
    checks.append(
        _check(
            "within_dispatch_deadline",
            not late_dispatch,
            "ok" if not late_dispatch else f"outside deadline/observation window: {late_dispatch}",
        )
    )

    post_disable = [r["run_id"] for r in parsed if r["accepted_at"] > utc_disabled_at]
    checks.append(
        _check(
            "no_post_disable_accept",
            not post_disable,
            "ok" if not post_disable else f"late: {post_disable}",
        )
    )

    obs_ok = utc_obs_end >= req_obs_end
    checks.append(
        _check(
            "observation_window",
            obs_ok,
            "ok" if obs_ok else f"{utc_obs_end.isoformat()} < {req_obs_end.isoformat()}",
        )
    )

    return {"passed": all(c["passed"] for c in checks), "checks": checks}


def load_occurrence_checker(explicit_path: str | Path | None = None) -> Any:
    """Resolve the canonical checker portably without hardcoded host paths.

    Resolution order:
    1. Explicit ``explicit_path`` or ``AUTONOMY_SCHEDULE_CHECKER_PATH`` if set.
    2. Importable ``schedule_occurrence_checks`` on ``sys.path`` if installed.
    3. This bundled portable module implementing the exact canonical contract.
    """
    configured = explicit_path or os.environ.get("AUTONOMY_SCHEDULE_CHECKER_PATH", "").strip()
    if configured:
        candidate = Path(configured)
        if not candidate.is_file():
            raise RuntimeError("configured schedule occurrence checker path does not exist")
        spec = importlib.util.spec_from_file_location("schedule_occurrence_checks", candidate)
        if spec is None or spec.loader is None:
            raise RuntimeError("configured schedule occurrence checker could not be loaded")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        for attr in ("next_once_at", "required_observation_end", "verify_occurrences"):
            if not callable(getattr(module, attr, None)):
                raise RuntimeError(f"schedule occurrence checker is missing {attr}")
        return module
    try:
        module = importlib.import_module("schedule_occurrence_checks")
        if all(
            callable(getattr(module, attr, None))
            for attr in ("next_once_at", "required_observation_end", "verify_occurrences")
        ):
            return module
    except ImportError:
        pass
    import sys

    return sys.modules[__name__]
