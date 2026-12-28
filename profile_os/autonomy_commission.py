"""Verify an owner-approved ceiling before handing work to existing controls."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from datetime import datetime, timedelta, timezone
from fnmatch import fnmatchcase
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_serializer, model_validator

from .autonomy_interaction import project_allows_route
from .autonomy_mcp import GatewayError


ENGINEERING = "engineering"
PUBLISH = "publish_engineering"
V1 = "autonomy-commission-v1"
V2 = "autonomy-commission-v2"
DELEGATE = "spawn_subtask"
LUNA = "gpt-6-luna"
CODEX_COMMISSION_MODELS = frozenset({"gpt-6-sol", LUNA})
CODEX_PROVIDER_DESTINATIONS = ("chatgpt.com:443", "api.openai.com:443", "auth.openai.com:443")
PRIVATE_BROKER_URL = "https://127.0.0.1:30889/broker/mcp"
DEFAULT_PROTECTED_BRANCHES = frozenset({"main", "master"})


def normalize_branch_name(branch: object) -> str:
    """Normalize a valid git branch name or refs/heads/<branch>; return '' on malformed refs (fail-closed)."""
    if not isinstance(branch, str) or not branch:
        return ""
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7f for ch in branch):
        return ""
    if (
        branch.startswith("/")
        or branch.endswith("/")
        or "//" in branch
        or ".." in branch
        or "\\" in branch
        or "@{" in branch
        or any(ch in branch for ch in ("~", "^", ":", "?", "*", "["))
    ):
        return ""
    lowered = branch.lower()
    if lowered.startswith("refs/"):
        if not lowered.startswith("refs/heads/"):
            return ""
        value = lowered[len("refs/heads/"):]
    else:
        value = lowered
    if (
        not value
        or value.startswith("/")
        or value.startswith("-")
        or value.endswith("/")
        or "//" in value
        or value.startswith(".")
        or value.endswith(".")
        or value.endswith(".lock")
        or any(part in {"", ".", ".."} or part.startswith(".") or part.endswith(".lock") for part in value.split("/"))
    ):
        return ""
    return value


def _repository_policy_key(repository: str) -> str:
    value = repository.casefold().rstrip("/")
    for prefix in ("https://github.com/", "ssh://git@github.com/", "git@github.com:"):
        if value.startswith(prefix):
            return value.removeprefix(prefix).removesuffix(".git")
    return value.removesuffix(".git")


def is_protected_branch(
    branch: object, policy: dict | None = None, *, repository: str | None = None,
) -> bool:
    """Match normalized refs against global and repository-scoped protections."""
    normalized = normalize_branch_name(branch)
    if not normalized or normalized in DEFAULT_PROTECTED_BRANCHES:
        return True
    policy = policy or {}
    groups = [policy.get("protected_branches")]
    by_repo = policy.get("protected_branches_by_repo")
    if repository and isinstance(by_repo, dict):
        repo_key = _repository_policy_key(repository)
        groups.extend(patterns for repo, patterns in by_repo.items()
                      if _repository_policy_key(repo) == repo_key)
    for group in groups:
        if not isinstance(group, (list, tuple, set, frozenset)):
            continue
        for pattern in group:
            if not isinstance(pattern, str):
                continue
            # Validate the ref structure independently of the glob tokens.
            if normalize_branch_name(pattern.replace("*", "x").replace("?", "x")):
                glob = pattern.lower().removeprefix("refs/heads/")
                if fnmatchcase(normalized, glob):
                    return True
    return False


def is_unattended_feature_branch(
    branch: object, policy: dict | None = None, *, repository: str | None = None,
) -> bool:
    """Return True only when unattended feature engineering is enabled for a non-protected branch."""
    return (
        os.environ.get("AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING") == "1"
        and not is_protected_branch(branch, policy, repository=repository)
    )


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class CommissionRole(StrictModel):
    model: str
    reasoning_effort: str
    delegates_to: list[str]
    engineering: bool
    publication: bool | None = None


class Commission(StrictModel):
    version: Literal["autonomy-commission-v1", "autonomy-commission-v2"]
    project_id: str
    environment: str
    project_version: int = Field(ge=1)
    root_persona: str
    root_task: dict
    deadline_utc: str
    max_tasks: int = Field(ge=1, le=32)
    max_provider_turns: int = Field(ge=1, le=64)
    roles: dict[str, CommissionRole] = Field(min_length=1, max_length=32)

    @model_validator(mode="after")
    def check_publication_contract(self):
        for role in self.roles.values():
            if self.version == V1:
                if "publication" in role.model_fields_set:
                    raise ValueError("v1 roles cannot specify publication")
            elif role.publication is None or (role.publication and not role.engineering):
                raise ValueError("v2 roles require an explicit publication flag and engineering authority to publish")
        return self

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        value = handler(self)
        if self.version == V1:
            for role in value.get("roles", {}).values():
                role.pop("publication", None)
        return value

    @property
    def deadline(self) -> datetime:
        if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", self.deadline_utc):
            raise ValueError("commission deadline must be an absolute UTC second")
        return datetime.fromisoformat(self.deadline_utc.replace("Z", "+00:00"))


def signing_bytes(commission: Commission) -> bytes:
    canonical = json.dumps(commission.model_dump(mode="json"), ensure_ascii=False,
                           sort_keys=True, separators=(",", ":"), allow_nan=False)
    domain = b"v1" if commission.version == V1 else b"v2"
    return b"datacodemath/autonomy/commission/" + domain + b"\n" + canonical.encode("utf-8")


def reject_unsigned_protected_task(actions, policy, *, branch=None, repository=None):
    if is_unattended_feature_branch(branch, policy, repository=repository):
        return
    if "commission_owner_public_key" in policy or {ENGINEERING, PUBLISH}.intersection(actions):
        raise GatewayError("forbidden", "an owner-signed commission is required")


def authorize_task(commission, policy, persona, task):
    role = commission.roles.get(persona)
    route = {"model": task.model, "reasoning_effort": task.reasoning_effort}
    if (role is None or role.model not in CODEX_COMMISSION_MODELS
            or route != {"model": role.model, "reasoning_effort": role.reasoning_effort}
            or not project_allows_route(policy, route)
            or policy.get("profile_modes", {}).get(persona) != "workbench"
            or task.hydration_mode != "workbench"):
        raise GatewayError("forbidden", "task route or role exceeds the commission")
    root = commission.root_task
    if (any(getattr(task, key) != root[key] for key in ("repository", "branch", "base_commit"))
            or not set(root["constraints"]).issubset(task.constraints)
            or task.time_limit_minutes > root["time_limit_minutes"]):
        raise GatewayError("forbidden", "task target, constraints or duration exceeds the commission")
    if not set(task.allowed_actions).issubset(role_actions(commission, role, task.allowed_actions)):
        raise GatewayError("forbidden", "requested actions exceed the role's authority")


def role_actions(commission, role, requested_actions):
    allowed = set()
    if role.delegates_to:
        allowed.add(DELEGATE)
    if role.engineering:
        allowed.add(ENGINEERING)
        if commission.version == V2 and role.publication and ENGINEERING in requested_actions:
            allowed.add(PUBLISH)
    return allowed


def may_publish(commission, persona, task):
    role = commission.roles[persona]
    return (role.engineering and ENGINEERING in task.allowed_actions
            and (commission.version == V1 or (role.publication and PUBLISH in task.allowed_actions)))


def verify_root(approval, *, policy, project_id, environment, project_version, persona, task, now=None):
    """Intersect the signature with resolved project/task policy at admission."""
    try:
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError as exc:
        raise GatewayError("unavailable", "commission signature verifier is unavailable") from exc
    try:
        commission = Commission.model_validate(approval["commission"])
        key = base64.b64decode(policy["commission_owner_public_key"], validate=True)
        signature = base64.b64decode(approval["signature"], validate=True)
        Ed25519PublicKey.from_public_bytes(key).verify(signature, signing_bytes(commission))
        deadline = commission.deadline
    except (ValueError, KeyError, TypeError, InvalidSignature) as exc:
        raise GatewayError("forbidden", "invalid or unconfigured owner commission signature") from exc
    now = now or datetime.now(timezone.utc)
    if not now < deadline <= now + timedelta(hours=2):
        raise GatewayError("forbidden", "commission deadline is outside the root execution window")
    if (commission.project_id != project_id or commission.environment != environment
            or commission.project_version != project_version
            or commission.root_persona != persona or task.parent_id is not None
            or commission.root_task != task.model_dump(mode="json")):
        raise GatewayError("forbidden", "signature does not match this project version or root task")
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", task.repository):
        raise GatewayError("forbidden", "commission requires a valid repository")
    for role_id, role in commission.roles.items():
        # Trace has an implicit external guide hydration path in the current
        # trusted worker. This commission template covers the pinned repo only.
        if (role_id == "trace" or role.model not in CODEX_COMMISSION_MODELS
                or policy.get("profile_modes", {}).get(role_id) != "workbench"
                or not project_allows_route(policy, {
                    "model": role.model, "reasoning_effort": role.reasoning_effort})):
            raise GatewayError("forbidden", "commission cannot grant a role or route absent from project policy")
        if not set(role.delegates_to).issubset(commission.roles):
            raise GatewayError("forbidden", "delegates_to references unknown role")
    authorize_task(commission, policy, persona, task)
    return commission


def authorize_child(commission, policy, parent_role, parent, persona, child):
    authorize_task(commission, policy, parent_role, parent)
    if (DELEGATE not in parent.allowed_actions or persona not in commission.roles[parent_role].delegates_to
            or not set(child.allowed_actions).issubset(parent.allowed_actions)
            or child.parent_id != parent.task_id
            or child.time_limit_minutes > parent.time_limit_minutes
            or not set(parent.constraints).issubset(child.constraints)):
        raise GatewayError("forbidden", "child exceeds the parent's delegated commission scope")
    authorize_task(commission, policy, persona, child)


def authorization_page(commission: Commission) -> str:
    """Render the signed input without interpreting its prose as a permission."""
    task = commission.root_task
    def display(value):
        return json.dumps(value, ensure_ascii=True)[1:-1].replace("|", r"\u007c")

    target = f"{display(task['repository'])} @ {display(task['branch'])} ({display(task['base_commit'])})"
    lines = [
        "AUTONOMY OWNER AUTHORIZATION", "",
        f"Commission: {display(task['task_id'])} · {display(commission.project_id)} "
        f"v{commission.project_version} · {display(commission.environment)}",
        f"Objective: {display(task['objective'])}", f"Deliverable: {display(task['deliverable'])}",
        f"Ends: {commission.deadline_utc}. Root task limit: {task['time_limit_minutes']} minutes.",
        f"Quota: {commission.max_tasks} tasks and {commission.max_provider_turns} provider turns across the tree.",
        "Provider billing remains governed by the existing account quota. This approval has no currency cap.",
        f"Root role: {display(commission.root_persona)}", "",
        "RESOURCE | OPERATION | REASON",
        f"{target} | Read pinned source | Establish evidence and prepare the requested deliverable",
        "Approved project checkpoint version | Read | Recover the task context and last known good work",
        "Current turn and declared in-tree evidence | Read | Review progress and child results",
        "Signed role graph below | Delegate | Split the approved objective within the same target and quota",
    ]
    if any(role.engineering for role in commission.roles.values()):
        lines += [
            f"{target} | Luna edit in the isolated checkout | Implement the approved deliverable",

        ]
    if any(role.engineering and (commission.version == V1 or role.publication)
           for role in commission.roles.values()):
        lines.append(f"{target} | Trusted publication when effective task authority allows | Retain a recoverable version")
    lines += [
        f"{', '.join(CODEX_PROVIDER_DESTINATIONS)} | Existing Codex provider transport | Run the approved model",
        f"{PRIVATE_BROKER_URL} (container alias autonomy-v1-hatchet:30889 over the private socket)"
        " | Existing private turn broker | Read scoped evidence and delegate",
        "", "Excluded: other repositories, branches, secrets, destinations and deployment.",
        "Revocation: use the existing cancel operation on the root run.",
        "", "ROLE | MODEL / EFFORT | APPROVED CHILD ROLES | ENGINEERING | PUBLICATION",
    ]
    for persona, role in sorted(commission.roles.items()):
        lines.append(f"{display(persona)} | {display(role.model)} / {display(role.reasoning_effort)} | "
                     f"{', '.join(map(display, role.delegates_to)) or 'None'} | {'Yes' if role.engineering else 'No'} | "
                     f"{'Yes' if role.engineering and (commission.version == V1 or role.publication) else 'No'}")
    lines += ["", "Signed constraints:", *[f"• {display(item)}" for item in task["constraints"]],
              "Acceptance:", *[f"• {display(item)}" for item in task["acceptance_criteria"]],
              "", f"Signing payload SHA-256: {hashlib.sha256(signing_bytes(commission)).hexdigest()}"]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    import argparse
    import sys
    from pathlib import Path

    parser = argparse.ArgumentParser(description="Review an unsigned commission or export its signing bytes.")
    parser.add_argument("commission", type=Path)
    parser.add_argument("--signing-bytes", action="store_true")
    args = parser.parse_args()
    value = Commission.model_validate_json(args.commission.read_bytes())
    if args.signing_bytes:
        sys.stdout.buffer.write(signing_bytes(value))
    else:
        sys.stdout.write(authorization_page(value))
