from copy import deepcopy
from itertools import permutations

import pytest

from profile_os.autonomy_metrics import aggregate_usage, observed_usage_provider, receipt_duration_metric


def known(value):
    return {"unavailable": False, "value": value, "source": "receipt"}


def unknown(reason="provider_omitted"):
    return {"unavailable": True, "value": None, "reason": reason}


def calls():
    a = dict(invocation_id="a", attempt_id="one", task_id="task", project_id="project",
             model="model", provider="provider", tokens_in=known(10), tokens_out=known(4),
             cost_usd=known("0.02000000"), quota=[dict(quota_bucket="X", unit="requests",
             window_start="start", window_end="end", consumed=known("2"))])
    b = dict(a, invocation_id="b", attempt_id="failed-two", tokens_in=known(5),
             tokens_out=unknown(), cost_usd=unknown(), quota=[dict(quota_bucket=None,
             unit=None, consumed=unknown())])
    return a, b


def test_q3_replay_unknowns_and_all_ordered_dimensions():
    a, b = calls()
    for count in range(5):
        for dims in permutations(("task_id", "project_id", "model", "provider"), count):
            groups = aggregate_usage([a, deepcopy(a), b], list(dims))
            assert len(groups) == 1
            m = groups[0]["metrics"]
            assert m["invocations"] == 2
            assert m["tokens_in"]["total"] == 15
            assert m["tokens_out"] == dict(observed_subtotal=4, available_count=1,
                unavailable_count=1, complete=False, total=None)
            assert m["cost_usd"]["observed_subtotal"] == "0.02000000"
            assert m["cost_usd"]["total"] is None
            assert len(m["quota"]) == 2
            assert m["quota"][0]["total"] == "2"


def test_conflicting_replay_rejected():
    a, _ = calls()
    with pytest.raises(ValueError, match="conflicting"):
        aggregate_usage([a, dict(a, tokens_in=known(99))], [])


def test_zero_and_distinct_unknown_causes():
    a, b = calls()
    a["cost_usd"] = known("0")
    a["quota"] = [dict(quota_bucket="X", unit="requests", consumed=unknown("shared_window"))]
    b["quota"] = [dict(quota_bucket="X", unit="requests", consumed=unknown("reset_crossed"))]
    m = aggregate_usage([a, b], [])[0]["metrics"]
    assert m["cost_usd"]["observed_subtotal"] == "0"
    assert {q["reason"] for q in m["quota"]} == {"shared_window", "reset_crossed"}


def test_receipt_monotonic_duration_normalization_and_missing_evidence():
    assert receipt_duration_metric(1.2345) == {
        "value": 1235, "unavailable": False,
        "source": "receipt monotonic duration_seconds"}
    assert receipt_duration_metric(0) == {
        "value": 0, "unavailable": False,
        "source": "receipt monotonic duration_seconds"}
    assert receipt_duration_metric(None, provider_started=False) == {
        "value": None, "unavailable": True, "reason": "not_started"}
    assert receipt_duration_metric(1.0, provider_started=False) == {
        "value": None, "unavailable": True, "reason": "not_started"}
    assert receipt_duration_metric(None, provider_started=True) == {
        "value": None, "unavailable": True, "reason": "incomplete"}
    assert receipt_duration_metric(-1) == {
        "value": None, "unavailable": True, "reason": "incomplete"}

def test_legacy_agy_provider_depends_on_executor_or_verified_route():
    agy = {"provider": "openai", "source": "agy_executor_usage_unavailable"}
    codex = {"provider": "openai", "source": "codex_rollout"}
    attempt = {"effective_route": "gemini-helium/low", "effective_route_verified": True}
    assert observed_usage_provider(agy, attempt) == "google"
    assert observed_usage_provider(agy, {**attempt, "effective_route_verified": False}) == "agy"
    assert observed_usage_provider(codex, {}) == "openai"
    assert agy["provider"] == "openai"


def test_usage_can_group_by_run_id():
    a, b = calls()
    groups = aggregate_usage([dict(a, run_id="first"), dict(b, run_id="second")], ["run_id"])
    assert [group["key"] for group in groups] == [{"run_id": "first"}, {"run_id": "second"}]
