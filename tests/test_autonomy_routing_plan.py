"""Unit tests for docs/autonomy/PLAN-DE-ENRUTAMIENTO.md implementation."""
from __future__ import annotations

import pytest
from pydantic import BaseModel, Field

from profile_os.autonomy_dispatch import select_dispatch_route
from profile_os.autonomy_commission import is_protected_branch, is_unattended_feature_branch
from profile_os.autonomy_mcp import AutonomyMCPGateway, GatewayError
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


class DispatchTask(BaseModel):
    task_id: str = "child"
    parent_id: str | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    allowed_actions: list[str] = Field(default_factory=list)


def test_dispatch_resolves_default_aliases_and_worker_runtime_id():
    routed, decision = select_dispatch_route(DispatchTask(reasoning_effort="mid"), {
        "default_model": "mid", "default_reasoning_effort": "low",
        "strict_routes": True,
        "allowed_routes": [{"model": "mid", "reasoning_effort": "mid"}],
    })
    assert (routed.model, routed.reasoning_effort) == ("gpt-6.2-sol", "medium")
    assert decision["requested"]["model"] == decision["requested"]["effort"] == "mid"
    routed, decision = select_dispatch_route(DispatchTask(model="gemini-neon", reasoning_effort="low"), {})
    assert routed.model == "gemini-4-neon-low"
    assert decision["resolved"]["model"] == "gemini-neon"


def test_dispatch_exact_error_suggests_only_project_eligible_equivalent():
    task = DispatchTask(model="gpt-6-luna", reasoning_effort="max")
    policy = {
        "available_pools": ["agy_gemini"],
        "strict_routes": True,
        "allowed_routes": [
            {"model": "gpt-6-luna", "reasoning_effort": "max"},
            {"model": "gemini-helium", "reasoning_effort": "low"},
        ],
    }
    with pytest.raises(GatewayError) as caught:
        select_dispatch_route(task, policy)
    error = caught.value.to_dict()
    assert error["code"] == "route_unavailable"
    assert error["routing"]["resolved"] is None
    hint = error["routing"]["fallback_hint"]
    assert hint["routing"] == {"mode": "equivalent"}
    routed, decision = select_dispatch_route(task, policy, hint["routing"])
    assert decision["resolved"] == hint["candidate"]
    assert decision["substituted"]
    assert (routed.model, routed.reasoning_effort) == ("gemini-helium", "low")
    for restricted in ({"allowed_routes": policy["allowed_routes"][:1]}, {"available_pools": []}):
        with pytest.raises(GatewayError) as blocked:
            select_dispatch_route(task, {**policy, **restricted})
        assert "fallback_hint" not in blocked.value.routing
    with pytest.raises(GatewayError) as signed:
        select_dispatch_route(task, policy, signed=True)
    assert "fallback_hint" not in signed.value.routing
    with pytest.raises(GatewayError, match="signed commissions require exact"):
        select_dispatch_route(task, policy, hint["routing"], signed=True)


def test_category_dispatch_selects_from_configured_worker_pools():
    routed, decision = select_dispatch_route(
        DispatchTask(), {"available_pools": ["agy_gemini"]},
        {"mode": "category", "category": "media-alta"},
    )
    assert routed.model == "gemini-neon"
    assert routed.reasoning_effort == "high"
    assert decision["resolved"]["pool"] == "agy_gemini"
    with pytest.raises(GatewayError, match="configure available pools"):
        select_dispatch_route(DispatchTask(), {}, {"mode": "category", "category": "media-alta"})


def test_repo_branch_glob_blocks_only_configured_target(monkeypatch):
    monkeypatch.setenv("AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING", "1")
    policy = {"protected_branches_by_repo": {
        "example/garden": ["refs/heads/Inner-Garden-*"],
    }}
    for repo in ("example/garden", "EXAMPLE/GARDEN", "https://github.com/example/garden.git"):
        assert is_protected_branch("refs/heads/inner-garden-2026", policy, repository=repo)
        assert not is_unattended_feature_branch("inner-garden-2026", policy, repository=repo)
    assert is_unattended_feature_branch("inner-garden-2026", policy, repository="example/other")
    assert is_protected_branch("MAIN", policy, repository="example/other")
    assert is_protected_branch("refs/tags/invalid", policy, repository="example/other")


def test_spawn_mcp_passes_explicit_permissions_narrowing_and_routing():
    class Service:
        def spawn_subtask(self, principal, parent, persona, task, depends_on, key, capability, **options):
            assert principal == "operator"
            assert parent == task.parent_id == "parent"
            assert capability == "test-capability"
            assert "allowed_actions" not in task.model_fields_set
            return options

    gateway = AutonomyMCPGateway(Service(), task_input_model=DispatchTask,
                                 turn_capability=lambda *_: "test-capability")
    args = {
        "parent_run_id": "parent", "persona": "builder", "depends_on": [], "request_key": "test-key",
        "delegate": False, "routing": {"mode": "exact"},
        "task": {"task_id": "child", "parent_id": "parent", "objective": "Verify behavior",
                 "repository": "example/garden", "branch": "work/check", "deliverable": "Test",
                 "acceptance_criteria": ["passes"]},
    }
    assert gateway.call("operator", "spawn_subtask", args) == {
        "delegate": False, "routing": {"mode": "exact"},
    }


def test_spawn_stores_effective_permissions_and_denies_delegation_from_leaf(monkeypatch):
    from profile_os.autonomy_budgets import RootBudgetGuard
    from profile_os.autonomy_store import PostgresAutonomyService

    class SpawnTask(DispatchTask):
        hydration_mode: str = "conversation"
        repository: str = "example/garden"
        branch: str = "work/check"

    parent = SpawnTask(task_id="root", allowed_actions=["spawn_subtask", "read_reference"])
    tasks = {"root": parent.model_dump()}
    runs = {"root-run": "root"}

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, statement, params):
            row = None
            if statement.startswith("SELECT r.project_id,r.root_run_id"):
                task_id = runs[params[0]]
                row = ("garden", "root-run", task_id, "running", 1, task_id, False)
            elif statement.startswith("SELECT canonical_input"):
                row = {"canonical_input": tasks[params[0]], "persona": "builder"}
            elif statement.startswith("SELECT count("):
                row = (len(runs),)
            elif statement.startswith("WITH RECURSIVE"):
                row = (0,)
            elif statement.startswith("SELECT route_policy"):
                row = {"route_policy": {"available_pools": ["agy_gemini"]}}
            elif statement.startswith("SELECT commission"):
                row = {"commission": None}
            elif statement.startswith("SELECT human_interaction"):
                row = {"human_interaction": None}
            elif statement.startswith("INSERT INTO autonomy_runs"):
                runs[str(params[0])] = params[1]
            return type("Cursor", (), {"fetchone": lambda self: row})()

    def insert_task(_conn, *, task_id, task_json, **_kwargs):
        tasks[task_id] = task_json

    monkeypatch.setattr("profile_os.autonomy_store.read_fence", lambda *args, **kwargs: None)
    monkeypatch.setattr("profile_os.autonomy_store.require_open", lambda *_: None)
    monkeypatch.setattr(RootBudgetGuard, "check_child_admission", lambda *_: None)
    service = PostgresAutonomyService(Connection)
    monkeypatch.setattr(service, "_check_turn_capability", lambda *_: {"turn_id": 0, "capability_id": "test"})
    monkeypatch.setattr(service, "_lock_command", lambda *_: None)
    monkeypatch.setattr(service, "_command", lambda *_: None)
    monkeypatch.setattr(service, "authorize", lambda *_: None)
    monkeypatch.setattr(service, "_insert_task_or_conflict", insert_task)
    child = SpawnTask(task_id="leaf", parent_id="root", model="gpt-6-luna", reasoning_effort="max")

    with pytest.raises(GatewayError) as exact:
        service.spawn_subtask("owner", "root-run", "builder", child, [], "leaf", "token")
    assert exact.value.routing["fallback_hint"]["routing"] == {"mode": "equivalent"}
    assert "leaf" not in tasks

    admitted = service.spawn_subtask("owner", "root-run", "builder", child, [], "leaf", "token",
                                    delegate=False, routing={"mode": "equivalent"})
    assert tasks["leaf"]["allowed_actions"] == ["read_reference"]
    assert tasks["leaf"]["model"] == admitted["routing"]["resolved"]["runtime_id"] == "gemini-helium"

    grandchild = SpawnTask(task_id="grandchild", parent_id="leaf", allowed_actions=["spawn_subtask"])
    with pytest.raises(GatewayError, match="parent task has no spawn_subtask permission"):
        service.spawn_subtask("owner", admitted["run_id"], "builder", grandchild, [], "nested", "token")
    assert "grandchild" not in tasks
