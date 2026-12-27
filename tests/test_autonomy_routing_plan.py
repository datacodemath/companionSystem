"""Unit tests for docs/autonomy/PLAN-DE-ENRUTAMIENTO.md implementation."""
from __future__ import annotations

from profile_os.autonomy_model_registry import (
    ModelEffortEntry,
    ModelRegistry,
    classify_intelligence_index,
    inherit_permissions,
    normalize_effort,
)


def test_effort_alias_normalization():
    assert normalize_effort("mid") == "medium"
    assert normalize_effort("MED") == "medium"
    assert normalize_effort("min") == "minimal"
    assert normalize_effort("low") == "low"
    assert normalize_effort("xhigh") == "xhigh"
    assert normalize_effort(None) is None


def test_intelligence_index_categories():
    assert classify_intelligence_index(54.0) == "high"
    assert classify_intelligence_index(50.0) == "high"
    assert classify_intelligence_index(49.9) == "mid_high"
    assert classify_intelligence_index(42.0) == "mid_high"
    assert classify_intelligence_index(41.9) == "mid"
    assert classify_intelligence_index(35.0) == "mid"
    assert classify_intelligence_index(34.9) == "low"
    assert classify_intelligence_index(24.0) == "low"
    assert classify_intelligence_index(None) == "unknown"


def test_exact_routing_and_pool_unavailability():
    reg = ModelRegistry()
    ok = reg.resolve(model="gpt-6.2-sol", effort="mid", mode="exact", available_pools=["openai_codex"])
    assert not ok.blocked
    assert ok.resolved is not None
    assert ok.resolved.effort == "medium"
    assert not ok.substituted

    blocked = reg.resolve(model="gpt-6.2-sol", effort="mid", mode="exact", available_pools=["agy_gemini"])
    assert blocked.blocked
    assert blocked.resolved is None


def test_equivalent_routing_luna_max_to_helium_low():
    reg = ModelRegistry()
    decision = reg.resolve(
        model="gpt-6-luna",
        effort="max",
        mode="equivalent",
        required_capabilities=["engineering"],
        available_pools=["agy_gemini"],
    )
    assert not decision.blocked
    assert decision.substituted
    assert decision.resolved is not None
    assert decision.resolved.model == "gemini-helium"
    assert decision.resolved.effort == "low"
    assert "gpt-6-luna/max->gemini-helium/low" in decision.reason


def test_category_routing_and_unknown_effort_rejection():
    reg = ModelRegistry([
        ModelEffortEntry("unknown-model", "low", "test", "unknown-model", "p1", "codex", intelligence_index=None),
        ModelEffortEntry("good-mid", "low", "test", "good-mid", "p1", "codex", intelligence_index=38.0),
    ])
    cat = reg.resolve(category="media", mode="category", available_pools=["p1"])
    assert not cat.blocked
    assert cat.resolved is not None
    assert cat.resolved.model == "good-mid"

    sub = reg.resolve(model="unknown-model", effort="low", mode="equivalent", available_pools=["p2"])
    assert sub.blocked
    assert sub.reason == "cannot_substitute_unknown_intelligence"


def test_transitive_permission_inheritance_and_delegate_false():
    root = ["engineering", "publish_engineering", "spawn_subtask"]
    child = inherit_permissions(root, delegate=False)
    assert "spawn_subtask" not in child
    assert "engineering" in child
    # Grandchild cannot regain spawn_subtask even if explicitly requested
    grandchild = inherit_permissions(child, ["engineering", "spawn_subtask"], delegate=True)
    assert grandchild == ["engineering"]
