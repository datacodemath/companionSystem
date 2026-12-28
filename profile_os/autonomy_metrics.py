"""Receipt-bound usage aggregation. Never infer usage from account snapshots.

Callers must scope records before calling aggregate_usage. Invocation IDs are
immutable: a conflicting replay is rejected rather than silently counted.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
from typing import Any, Iterable

DIMENSIONS = ("task_id", "run_id", "project_id", "model", "provider")
REASONS = frozenset({"provider_omitted", "shared_window", "reset_crossed",
                     "not_billable", "price_unknown", "not_started",
                     "incomplete", "not_applicable"})


def observed_usage_provider(usage: dict, attempt: dict) -> str:
    """Project legacy provider tags using bound executor and verified route evidence."""
    agy = (
        attempt.get("provider_kind") == "agy"
        or usage.get("source") == "agy_executor_usage_unavailable"
    )
    if attempt.get("effective_route_verified"):
        model = (attempt.get("effective_route") or "").rsplit("/", 1)[0].lower()
        if model.startswith("gemini-"):
            return "google"
        if model.startswith("claude-") and agy:
            return "anthropic"
    return "agy" if agy else usage["provider"]


def receipt_duration_metric(duration_seconds: Any, *, provider_started: bool | None = None) -> dict:
    """Normalize executor receipt monotonic duration to the public millisecond metric."""
    if provider_started is False:
        return {"value": None, "unavailable": True, "reason": "not_started"}
    if duration_seconds is None:
        return {"value": None, "unavailable": True, "reason": "incomplete"}
    try:
        seconds = Decimal(str(duration_seconds))
    except (InvalidOperation, ValueError):
        seconds = Decimal("NaN")
    if not seconds.is_finite() or seconds < 0:
        return {"value": None, "unavailable": True, "reason": "incomplete"}
    milliseconds = int((seconds * 1000).to_integral_value(rounding=ROUND_HALF_UP))
    return {"value": milliseconds, "unavailable": False,
            "source": "receipt monotonic duration_seconds"}


def validate_measure(m: dict, integer: bool = False) -> Decimal | int | None:
    if m.get("unavailable") is True:
        if m.get("value") is not None or m.get("reason") not in REASONS:
            raise ValueError("invalid unavailable measure")
        return None
    if m.get("unavailable") is not False or not m.get("source"):
        raise ValueError("measure needs availability and source")
    value = m.get("value")
    if integer:
        if type(value) is not int or value < 0:
            raise ValueError("token measure must be a nonnegative integer")
        return value
    if not isinstance(value, str):
        raise ValueError("decimal measure must use a string")
    try:
        parsed = Decimal(value)
    except InvalidOperation as error:
        raise ValueError("invalid decimal") from error
    if not parsed.is_finite() or parsed < 0:
        raise ValueError("invalid decimal range")
    return parsed


def _summary(measures: list[dict], integer: bool = False) -> dict:
    values = [validate_measure(m, integer) for m in measures]
    present = [v for v in values if v is not None]
    if integer:
        subtotal = sum(present, 0)
    else:
        # Decimal's ambient precision must not silently round receipt totals.
        decimals = [v.as_tuple() for v in present]
        min_exp = min((v.exponent for v in decimals), default=0)
        max_end = max((len(v.digits) + v.exponent for v in decimals), default=1)
        with localcontext() as ctx:
            ctx.prec = max(28, max_end - min_exp + len(str(len(present))) + 1)
            subtotal = sum(present, Decimal(0))
    complete = len(present) == len(values)
    render = (lambda v: v) if integer else (lambda v: format(v, "f"))
    return {"observed_subtotal": render(subtotal), "available_count": len(present),
            "unavailable_count": len(values) - len(present), "complete": complete,
            "total": render(subtotal) if complete else None}


def aggregate_usage(rows: Iterable[dict[str, Any]], group_by: list[str]) -> list[dict]:
    """Aggregate already-authorized immutable invocation rows, preserving unknowns."""
    if len(set(group_by)) != len(group_by) or any(d not in DIMENSIONS for d in group_by):
        raise ValueError("invalid grouping dimensions")
    unique: dict[str, dict] = {}
    for row in rows:
        identifier = row.get("invocation_id")
        if not isinstance(identifier, str) or not identifier:
            raise ValueError("missing invocation identity")
        if identifier in unique and unique[identifier] != row:
            raise ValueError("conflicting invocation replay")
        unique[identifier] = row
    buckets: dict[tuple, list[dict]] = {}
    for row in unique.values():
        for dim in DIMENSIONS:
            if dim == "run_id" and dim not in group_by:
                continue
            if not isinstance(row.get(dim), str) or not row[dim]:
                raise ValueError("missing invocation dimension")
        buckets.setdefault(tuple(row[d] for d in group_by), []).append(row)
    result = []
    for key, calls in sorted(buckets.items()):
        metrics = {m: _summary([r[m] for r in calls], integer=m != "cost_usd")
                   for m in ("tokens_in", "tokens_out", "cost_usd")}
        quota: dict[tuple, list[dict]] = {}
        for row in calls:
            if not row.get("quota"):
                raise ValueError("quota availability must be explicit")
            for q in row["quota"]:
                measure = q["consumed"]
                validate_measure(measure)
                if not measure["unavailable"] and (not q.get("quota_bucket") or not q.get("unit")):
                    raise ValueError("observed quota requires bucket and unit")
                # Unknown attribution never merges into an observed bucket.
                qkey = (q.get("quota_bucket"), q.get("unit"), q.get("window_start"),
                        q.get("window_end"), measure.get("reason") if measure["unavailable"] else None)
                quota.setdefault(qkey, []).append(measure)
        metrics["quota"] = [dict(zip(("quota_bucket", "unit", "window_start", "window_end", "reason"), k),
                                 **_summary(v)) for k, v in quota.items()]
        metrics["invocations"] = len(calls)
        result.append({"key": dict(zip(group_by, key)), "metrics": metrics})
    return result
