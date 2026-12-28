"""Commission policy and broker tests using ephemeral Ed25519 keys."""
import base64
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from runpy import run_path

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from profile_os.autonomy_commission import (
    Commission, authorization_page, authorize_child, reject_unsigned_protected_task,
    signing_bytes, verify_root,
)
from profile_os.autonomy_mcp import GatewayError, build_turn_broker_gateway

TaskInput = run_path(os.environ.get(
    "AUTONOMY_TASK_MODELS",
    str(Path(__file__).resolve().parents[2] / "autonomy-pinned-checkout" / "io_models.py"),
))["TaskInput"]


def example(*, now=None, engineering_root=False):
    now = now or datetime.now(timezone.utc)
    root = TaskInput(task_id="signed-review-001", objective="Confirm the baseline",
        deliverable="Reviewable patch and tests", acceptance_criteria=["Tests pass"],
        repository="example/fixture", branch="review/fixture", base_commit="a" * 40,
        model="gpt-6-sol", reasoning_effort="low",
        allowed_actions=["spawn_subtask", "engineering"] if engineering_root else ["spawn_subtask"],
        constraints=["Keep the prior revision recoverable"])
    engineer = {"model": "gpt-6-luna", "reasoning_effort": "low"}
    manager = {"model": root.model, "reasoning_effort": root.reasoning_effort}
    owner = Ed25519PrivateKey.generate()
    policy = {
        "default_model": root.model, "default_reasoning_effort": root.reasoning_effort,
        "allowed_routes": [manager, engineer],
        "profile_modes": {"coordinator": "workbench", "builder": "workbench", "other": "workbench"},
        "commission_owner_public_key": base64.b64encode(owner.public_key().public_bytes_raw()).decode(),
    }
    data = {
        "version": "autonomy-commission-v1", "project_id": "garden", "environment": "isolated",
        "project_version": 1, "root_persona": "coordinator", "root_task": root.model_dump(mode="json"),
        "deadline_utc": (now + timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "max_tasks": 2, "max_provider_turns": 2,
        "roles": {
            "coordinator": {**manager, "engineering": engineering_root, "delegates_to": ["builder"]},
            "builder": {**engineer, "engineering": True, "delegates_to": []},
            "other": {**manager, "engineering": False, "delegates_to": []},
        },
    }
    return root, policy, data, owner


def signed(data, key):
    approval = Commission.model_validate(data)
    return {"commission": deepcopy(data),
            "signature": base64.b64encode(key.sign(signing_bytes(approval))).decode()}


def verify(root, policy, approval, **scope):
    binding = {"project_id": "garden", "environment": "isolated",
               "project_version": 1, "persona": "coordinator"}
    return verify_root(approval, policy=policy, task=root, **{**binding, **scope})


def child_of(parent, **overrides):
    return TaskInput.model_validate({
        **parent.model_dump(mode="json"), "task_id": "child", "parent_id": parent.task_id,
        "objective": "Prepare the patch", "model": "gpt-6-luna", "allowed_actions": ["engineering"],
        **overrides,
    })


def test_signed_manager_can_delegate_only_effective_authority():
    root, policy, data, owner = example()
    approval = verify(root, policy, signed(data, owner))
    with pytest.raises(GatewayError, match="parent"):
        authorize_child(approval, policy, "coordinator", root, "builder", child_of(root))
    engineering_root = root.model_copy(update={"allowed_actions": ["spawn_subtask", "engineering"]})
    data["root_task"] = engineering_root.model_dump(mode="json")
    data["roles"]["coordinator"]["engineering"] = True
    engineering_approval = verify(engineering_root, policy, signed(data, owner))
    authorize_child(engineering_approval, policy, "coordinator", engineering_root, "builder",
                    child_of(engineering_root))
    page = authorization_page(approval)
    for text in (root.objective, root.deliverable, root.repository, root.base_commit,
                 approval.deadline_utc, "2 provider turns", "gpt-6-luna", "Trusted publication"):
        assert text in page
    assert "engineering" not in root.allowed_actions


@pytest.mark.parametrize("change", ["signature", "owner", "goal", "quota", "deadline",
                                      "repository", "principal-role", "project", "environment", "version"])
def test_signature_and_root_binding_deny_tampering(change):
    root, policy, data, owner = example()
    approval = signed(data, owner)
    scope = {}
    if change == "signature":
        approval["signature"] = "invalid!"
    elif change == "owner":
        approval = signed(data, Ed25519PrivateKey.generate())
    elif change == "goal":
        root = root.model_copy(update={"objective": "Different work"})
    elif change == "quota":
        approval["commission"]["max_provider_turns"] += 1
    elif change == "deadline":
        scope["now"] = datetime.now(timezone.utc) + timedelta(hours=1)
    elif change == "repository":
        root = root.model_copy(update={"repository": "example/elsewhere"})
    elif change == "principal-role":
        scope["persona"] = "builder"
    elif change == "project":
        scope["project_id"] = "different"
    elif change == "environment":
        scope["environment"] = "production"
    elif change == "version":
        scope["project_version"] = 2
    with pytest.raises(GatewayError, match="signature|deadline"):
        verify(root, policy, approval, **scope)


def test_even_a_valid_signature_cannot_promote_a_manager_or_expand_project_acl():
    root, policy, data, owner = example()
    data["roles"]["coordinator"]["engineering"] = True
    with pytest.raises(GatewayError, match="Luna leaf"):
        verify(root, policy, signed(data, owner))
    _, _, data, _ = example()
    del policy["profile_modes"]["builder"]
    with pytest.raises(GatewayError, match="absent from project policy"):
        verify(root, policy, signed(data, owner))


def test_commission_does_not_opt_in_an_agy_route():
    root, policy, data, owner = example()
    root = root.model_copy(update={"model": "gemini-4-neon"})
    data["root_task"] = root.model_dump(mode="json")
    data["roles"]["coordinator"]["model"] = root.model
    policy["allowed_routes"].append({"model": root.model, "reasoning_effort": "low"})
    with pytest.raises(GatewayError, match="absent from project policy"):
        verify(root, policy, signed(data, owner))


@pytest.mark.parametrize("overrides,persona", [
    ({"repository": "example/unrelated"}, "builder"),
    ({"branch": "main"}, "builder"),
    ({"base_commit": "b" * 40}, "builder"),
    ({"constraints": []}, "builder"),
    ({"time_limit_minutes": 16}, "builder"),
    ({"reasoning_effort": "high"}, "builder"),
    ({"allowed_actions": ["engineering", "spawn_subtask"]}, "builder"),
    ({"allowed_actions": ["read_unrelated_secret"]}, "builder"),
    ({"parent_id": "other-parent"}, "builder"),
    ({}, "other"),
])
def test_child_cannot_exceed_approved_parent_target_role_or_operations(overrides, persona):
    root, policy, data, owner = example(engineering_root=True)
    with pytest.raises(GatewayError, match="exceed"):
        authorize_child(verify(root, policy, signed(data, owner)), policy,
                        "coordinator", root, persona, child_of(root, **overrides))


def test_luna_cannot_delegate_and_manager_must_request_delegation():
    root, policy, data, owner = example()
    commission = verify(root, policy, signed(data, owner))
    leaf = child_of(root)
    with pytest.raises(GatewayError, match="parent"):
        authorize_child(commission, policy, "builder", leaf, "builder", child_of(leaf))
    with pytest.raises(GatewayError, match="parent"):
        authorize_child(commission, policy, "coordinator",
                        root.model_copy(update={"allowed_actions": []}), "builder", leaf)


def test_unsigned_engineering_and_unsigned_commission_project_are_denied():
    _, policy, _, _ = example()
    reject_unsigned_protected_task([], {})
    with pytest.raises(GatewayError, match="owner-signed"):
        reject_unsigned_protected_task(["engineering"], {})
    with pytest.raises(GatewayError, match="owner-signed"):
        reject_unsigned_protected_task([], policy)


def test_broker_cannot_write_global_checkpoints_and_pins_checkpoint_reads():
    class Service:
        def broker_context(self, *_):
            return {"commission_bound": True, "profile_mode": "workbench",
                    "project_id": "garden", "project_version_read": 3}

        def authorize(self, *args):
            assert args == ("worker", "garden", "read")

        def get_project(self, principal, project_id, version):
            return {"project_id": project_id, "version": version}

    gateway = build_turn_broker_gateway(Service(), TaskInput)
    caller = ("session", "run", 0, "capability")
    with pytest.raises(GatewayError, match="reads and delegation"):
        gateway.call("worker", "checkpoint_project", {
            "project_id": "garden", "expected_version": 3, "checkpoint": {}, "open_questions": [],
            "next_action": "", "state": "active", "artifact_refs": [], "request_key": "test",
        }, *caller)
    with pytest.raises(GatewayError, match="outside this commission"):
        gateway.call("worker", "get_project", {"project_id": "garden", "version": 4}, *caller)
    assert gateway.call("worker", "get_project", {"project_id": "garden"}, *caller)["version"] == 3


def test_legacy_project_routes_only_restrict_explicitly_strict_projects():
    from profile_os.autonomy_store import PostgresAutonomyService

    root, policy, data, owner = example()
    policy["allowed_routes"] = policy["allowed_routes"][:1]
    child = child_of(root)
    approval = signed(data, owner)
    for overrides in ({}, {"strict_routes": False}, {"allowed_routes": None}):
        current = {**policy, **overrides}
        assert PostgresAutonomyService._resolve_route(child, current) == child
        verify(root, current, approval)

    policy["strict_routes"] = True
    with pytest.raises(GatewayError, match="not approved"):
        PostgresAutonomyService._resolve_route(child, policy)
    with pytest.raises(GatewayError, match="absent from project policy"):
        verify(root, policy, approval)
