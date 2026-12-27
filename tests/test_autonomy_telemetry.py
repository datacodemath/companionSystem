"""Unit tests for profile_os.autonomy_telemetry."""
from profile_os.autonomy_telemetry import (
    build_hierarchical_telemetry,
    compute_quota_delta,
    estimate_monthly_pool_usage,
    normalize_provider_and_pool,
)


def test_normalize_provider_and_pool_fixes_mislabeled_gemini_and_uses_faro_labels():
    assert normalize_provider_and_pool("openai", "gemini-4-neon-low") == ("google", "agy: Gemini")
    assert normalize_provider_and_pool("openai", "claude-sonnet-5-5-medium") == ("anthropic", "agy: Claude")
    assert normalize_provider_and_pool("openai", "gpt-6.2-sol") == ("openai", "codex: Plus")
    assert normalize_provider_and_pool(None, "gpt-6-luna") == ("openai", "codex: Plus")


def test_compute_quota_delta_handles_normal_burn_and_window_reset():
    normal = compute_quota_delta(
        {"remaining_5h_pct": 80.0, "remaining_weekly_pct": 70.0, "reset_weekly_at": "2027-01-03T12:00:00Z"},
        {"remaining_5h_pct": 74.5, "remaining_weekly_pct": 68.25, "reset_weekly_at": "2027-01-03T12:00:00Z"},
    )
    assert normal.delta_5h_pct == 5.5
    assert normal.delta_weekly_pct == 1.75
    assert normal.window_reset_crossed is False

    crossed = compute_quota_delta(
        {"remaining_5h_pct": 12.0, "remaining_weekly_pct": 5.0, "reset_weekly_at": "2026-12-27T14:29:00Z"},
        {"remaining_5h_pct": 98.0, "remaining_weekly_pct": 99.0, "reset_weekly_at": "2027-01-03T14:29:00Z"},
    )
    assert crossed.window_reset_crossed is True
    assert crossed.delta_5h_pct is None
    assert crossed.delta_weekly_pct is None


def test_hierarchical_rollup_project_convo_subtasks_and_monthly_estimate():
    records = [
        {
            "project_id": "jobops",
            "root_run_id": "convo-1",
            "run_id": "convo-1",
            "provider": "openai",  # intentionally mislabeled
            "model": "gemini-4-neon-low",
            "tokens_in": 100_000,
            "tokens_out": 5_000,
            "quota_before": {"remaining_5h_pct": 90.0, "remaining_weekly_pct": 95.0},
            "quota_after": {"remaining_5h_pct": 86.0, "remaining_weekly_pct": 93.0},
        },
        {
            "project_id": "jobops",
            "root_run_id": "convo-1",
            "parent_run_id": "convo-1",
            "run_id": "subtask-1a",
            "provider": "openai",
            "model": "gpt-6.2-sol",
            "tokens_in": 250_000,
            "tokens_out": 12_000,
            "quota_before": {"remaining_5h_pct": 83.0, "remaining_weekly_pct": 97.0},
            "quota_after": {"remaining_5h_pct": 80.0, "remaining_weekly_pct": 96.0},
        },
    ]
    out = build_hierarchical_telemetry(records, observed_days=2.0)
    assert out["gate_mode"] == "observe_only"
    jobops = out["projects"]["jobops"]
    assert jobops["totals"]["tokens_in"] == 350_000
    assert jobops["totals"]["tokens_out"] == 17_000
    assert jobops["totals"]["invocations"] == 2
    assert set(jobops["conversations"]["convo-1"]["subtasks"].keys()) == {"convo-1", "subtask-1a"}

    gemini_pool = out["pools"]["agy: Gemini"]
    assert gemini_pool["latest_remaining_weekly_pct"] == 93.0
    assert gemini_pool["monthly_estimate"]["projected_monthly_pool_pct"] == 30.0
    assert gemini_pool["monthly_estimate"]["confidence"] == "low"

    codex_pool = out["pools"]["codex: Plus"]
    assert codex_pool["latest_remaining_weekly_pct"] == 96.0


def test_estimate_monthly_pool_usage_insufficient_data_fails_honestly():
    est = estimate_monthly_pool_usage(observed_weekly_burn_pct=None, observed_days=0.0, sample_runs=0)
    assert est["projected_monthly_pool_pct"] is None
    assert est["confidence"] == "unavailable"
