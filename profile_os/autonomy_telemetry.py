"""Autonomy telemetry rollup, quota-delta attribution, and monthly pool estimation.

Observe-only layer (no hard consumption gate yet) preparing project -> root_run
(conversation) -> subtask spend attribution and pool-level monthly projections.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Any

POOL_LABELS = {
    "google": "agy: Gemini",
    "anthropic": "agy: Claude",
    "openai": "codex: Plus",
    "google(web)": "web: Gemini",
    "claude(web)": "web: Claude",
    "muse(web)": "web: Muse",
}

WEEKS_PER_MONTH = 30.0 / 7.0


def normalize_provider_and_pool(provider: str | None, model: str | None) -> tuple[str, str]:
    """Normalize provider/pool from explicit web pickup tag first, then model name."""
    m = (model or "").strip().lower()
    p = (provider or "").strip().lower()
    if p in {"google(web)", "claude(web)", "muse(web)"}:
        return p, POOL_LABELS[p]
    if p in {"gemini", "gemini(web)"}:
        return "google(web)", POOL_LABELS["google(web)"]
    if p in {"claude", "claude(web)"}:
        return "claude(web)", POOL_LABELS["claude(web)"]
    if p in {"muse", "muse(web)"}:
        return "muse(web)", POOL_LABELS["muse(web)"]
    if any(tok in m for tok in ("gemini", "orchestrator", "helium", "hydrogen", "carbon", "neon")):
        return "google", POOL_LABELS["google"]
    if "claude" in m or "sonnet" in m or "opus" in m or "haiku" in m:
        return "anthropic", POOL_LABELS["anthropic"]
    if any(tok in m for tok in ("gpt-", "codex", "o1", "o3", "o4", "luna", "sol")):
        return "openai", POOL_LABELS["openai"]
    if p in POOL_LABELS:
        return p, POOL_LABELS[p]
    return (p or "unknown"), "unknown"


@dataclass(frozen=True)
class QuotaDelta:
    before_5h_pct: float | None
    after_5h_pct: float | None
    delta_5h_pct: float | None
    before_weekly_pct: float | None
    after_weekly_pct: float | None
    delta_weekly_pct: float | None
    window_reset_crossed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "before_5h_pct": self.before_5h_pct,
            "after_5h_pct": self.after_5h_pct,
            "delta_5h_pct": self.delta_5h_pct,
            "before_weekly_pct": self.before_weekly_pct,
            "after_weekly_pct": self.after_weekly_pct,
            "delta_weekly_pct": self.delta_weekly_pct,
            "window_reset_crossed": self.window_reset_crossed,
        }


def compute_quota_delta(
    quota_before: dict[str, Any] | None,
    quota_after: dict[str, Any] | None,
) -> QuotaDelta:
    """Compute honest quota burn % between pre-turn and post-turn snapshots."""
    qb = quota_before or {}
    qa = quota_after or {}

    def _num(d: dict[str, Any], key: str) -> float | None:
        v = d.get(key)
        return float(v) if isinstance(v, (int, float)) else None

    b5, a5 = _num(qb, "remaining_5h_pct"), _num(qa, "remaining_5h_pct")
    bw, aw = _num(qb, "remaining_weekly_pct"), _num(qa, "remaining_weekly_pct")

    reset_5h = bool(
        qb.get("reset_5h_at") and qa.get("reset_5h_at") and qb.get("reset_5h_at") != qa.get("reset_5h_at")
    ) or (b5 is not None and a5 is not None and a5 > b5 + 0.01)
    reset_w = bool(
        qb.get("reset_weekly_at") and qa.get("reset_weekly_at") and qb.get("reset_weekly_at") != qa.get("reset_weekly_at")
    ) or (bw is not None and aw is not None and aw > bw + 0.01)

    d5 = None if (b5 is None or a5 is None or reset_5h) else round(max(0.0, b5 - a5), 4)
    dw = None if (bw is None or aw is None or reset_w) else round(max(0.0, bw - aw), 4)
    return QuotaDelta(
        before_5h_pct=b5,
        after_5h_pct=a5,
        delta_5h_pct=d5,
        before_weekly_pct=bw,
        after_weekly_pct=aw,
        delta_weekly_pct=dw,
        window_reset_crossed=reset_5h or reset_w,
    )


def estimate_monthly_pool_usage(
    *,
    observed_weekly_burn_pct: float | None,
    observed_days: float,
    sample_runs: int,
) -> dict[str, Any]:
    """Project monthly pool consumption % from observed weekly-bucket burn."""
    if observed_weekly_burn_pct is None or observed_days <= 0 or sample_runs <= 0:
        return {
            "projected_monthly_pool_pct": None,
            "projected_weekly_pool_pct": None,
            "basis": "insufficient_quota_snapshots",
            "sample_runs": sample_runs,
            "confidence": "unavailable",
        }
    daily_weekly_pct = observed_weekly_burn_pct / max(observed_days, 1.0)
    proj_weekly = round(daily_weekly_pct * 7.0, 2)
    proj_monthly = round(daily_weekly_pct * 30.0, 2)
    confidence = "high" if (observed_days >= 7.0 and sample_runs >= 10) else (
        "medium" if (observed_days >= 2.0 and sample_runs >= 3) else "low"
    )
    return {
        "projected_weekly_pool_pct": proj_weekly,
        "projected_monthly_pool_pct": proj_monthly,
        "projected_monthly_weeks_equivalent": round(proj_monthly / 100.0, 3),
        "basis": f"observed {observed_weekly_burn_pct:.2f}% weekly-bucket burn over {observed_days:.2f}d",
        "sample_runs": sample_runs,
        "confidence": confidence,
    }


def build_hierarchical_telemetry(
    records: list[dict[str, Any]],
    *,
    observed_days: float = 1.0,
) -> dict[str, Any]:
    """Roll up turn/run telemetry: project -> root_run (convo) -> subtasks + pools."""
    projects: dict[str, dict[str, Any]] = {}
    pools: dict[str, dict[str, Any]] = {}

    def _empty_bucket() -> dict[str, Any]:
        return {
            "tokens_in": 0,
            "tokens_out": 0,
            "invocations": 0,
            "quota_delta_5h_pct": 0.0,
            "quota_delta_weekly_pct": 0.0,
            "quota_samples": 0,
            "window_resets_crossed": 0,
        }

    def _add(bucket: dict[str, Any], ti: int, to: int, inv: int, qd: QuotaDelta) -> None:
        bucket["tokens_in"] += ti
        bucket["tokens_out"] += to
        bucket["invocations"] += inv
        if qd.delta_5h_pct is not None:
            bucket["quota_delta_5h_pct"] = round(bucket["quota_delta_5h_pct"] + qd.delta_5h_pct, 4)
        if qd.delta_weekly_pct is not None:
            bucket["quota_delta_weekly_pct"] = round(bucket["quota_delta_weekly_pct"] + qd.delta_weekly_pct, 4)
            bucket["quota_samples"] += 1
        if qd.window_reset_crossed:
            bucket["window_resets_crossed"] += 1

    for rec in records:
        project_id = str(rec.get("project_id") or "unknown")
        run_id = str(rec.get("run_id") or "unknown")
        root_run_id = str(rec.get("root_run_id") or run_id)
        provider, pool = normalize_provider_and_pool(rec.get("provider"), rec.get("model"))
        ti = int(rec.get("tokens_in") or 0)
        to = int(rec.get("tokens_out") or 0)
        inv = int(rec.get("invocations") or 1)
        qd = compute_quota_delta(rec.get("quota_before"), rec.get("quota_after"))

        proj = projects.setdefault(
            project_id,
            {
                "project_id": project_id,
                "totals": _empty_bucket(),
                "budget_gate": {"mode": "observe_only", "enforced": False},
                "conversations": {},
            },
        )
        _add(proj["totals"], ti, to, inv, qd)

        convo = proj["conversations"].setdefault(
            root_run_id,
            {
                "root_run_id": root_run_id,
                "totals": _empty_bucket(),
                "subtasks": {},
            },
        )
        _add(convo["totals"], ti, to, inv, qd)

        sub = convo["subtasks"].setdefault(
            run_id,
            {
                "run_id": run_id,
                "parent_run_id": rec.get("parent_run_id"),
                "provider": provider,
                "pool": pool,
                "model": rec.get("model") or "unknown",
                "totals": _empty_bucket(),
                "last_quota_delta": qd.to_dict(),
            },
        )
        _add(sub["totals"], ti, to, inv, qd)
        sub["last_quota_delta"] = qd.to_dict()

        pool_entry = pools.setdefault(
            pool,
            {
                "pool": pool,
                "provider": provider,
                "totals": _empty_bucket(),
                "latest_remaining_5h_pct": None,
                "latest_remaining_weekly_pct": None,
            },
        )
        _add(pool_entry["totals"], ti, to, inv, qd)
        if qd.after_5h_pct is not None:
            pool_entry["latest_remaining_5h_pct"] = qd.after_5h_pct
        if qd.after_weekly_pct is not None:
            pool_entry["latest_remaining_weekly_pct"] = qd.after_weekly_pct

    for pool_entry in pools.values():
        t = pool_entry["totals"]
        pool_entry["monthly_estimate"] = estimate_monthly_pool_usage(
            observed_weekly_burn_pct=t["quota_delta_weekly_pct"] if t["quota_samples"] > 0 else None,
            observed_days=observed_days,
            sample_runs=t["quota_samples"],
        )

    return {
        "gate_mode": "observe_only",
        "pools": pools,
        "projects": projects,
    }
