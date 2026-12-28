"""Interactive pause/resume, auto-provisioning, and Companions TOTP approval helpers.

Keeps real external boundaries intact (single Companions TOTP for privileged
gates, fail-closed verification, no secret duplication) while eliminating
bureaucratic dead-end blocks on new projects, open companions, and manual pauses.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import re
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .autonomy_model_registry import normalize_effort, normalize_model


_PROJECT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_COMPANION_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_TOTP_CODE_RE = re.compile(r"^[0-9]{6}$")
_DEFAULT_OPERATIONS = [
    "submit", "spawn", "read", "metrics", "checkpoint", "schedule", "cancel", "approve",
]
DEFAULT_COMPANIONS_TOTP_UNLOCK_URL = "http://127.0.0.1:8000/code/unlock"


def project_allows_route(policy: dict, route: dict) -> bool:
    """Legacy route lists are advisory unless the project explicitly opts in."""
    strict = policy.get("strict_routes", False)
    routes = policy.get("allowed_routes")
    if strict is False:
        return True
    if strict is not True or not isinstance(routes, list):
        return False
    return any(
        isinstance(candidate, dict) and set(candidate) == {"model", "reasoning_effort"}
        and isinstance(candidate["model"], str) and isinstance(candidate["reasoning_effort"], str)
        and normalize_model(candidate["model"]) == normalize_model(route["model"])
        and normalize_effort(candidate["reasoning_effort"]) == normalize_effort(route["reasoning_effort"])
        for candidate in routes
    )


def default_project_route_policy() -> dict[str, Any]:
    """Sensible default route policy for auto-provisioned owner projects."""
    return {
        "default_model": "mid",
        "default_reasoning_effort": "low",
        "strict_routes": False,
        "open_companions": True,
        "profile_modes": {
            "hilo": "workbench",
            "limo": "workbench",
            "rita": "workbench",
            "aster": "workbench",
            "trace": "workbench",
        },
    }


def is_valid_project_id(project_id: str) -> bool:
    return isinstance(project_id, str) and bool(_PROJECT_ID_RE.fullmatch(project_id))


def is_valid_companion_id(persona: str) -> bool:
    return isinstance(persona, str) and bool(_COMPANION_ID_RE.fullmatch(persona))


def persona_allowed(personas: list[str] | tuple[str, ...] | None, persona: str | None) -> bool:
    """Allow explicit persona matches, wildcard '*', or open-companion mode."""
    if not persona:
        return True
    if not is_valid_companion_id(persona):
        return False
    if os.environ.get("AUTONOMY_OPEN_COMPANIONS", "1") == "1":
        return True
    if not personas:
        return False
    return "*" in personas or persona in personas


def build_pause_payload(
    *,
    question: str,
    pause_kind: str = "manual_intervention",
    remaining_work: str = "",
    requires_totp: bool = False,
    receipt_hash: str | None = None,
    blocker_code: str | None = None,
    target_repository: str | None = None,
    target_branch: str | None = None,
) -> dict[str, Any]:
    """Structured interactive pause payload stored on autonomy_runs.human_interaction."""
    return {
        "status": "paused",
        "approved": False,
        "privileged_approved": False,
        "totp_verified": False,
        "pause_kind": pause_kind,
        "question": str(question or "Manual intervention requested")[:2000],
        "remaining_work": str(remaining_work or "")[:2000],
        "requires_totp": bool(requires_totp),
        "receipt_hash": receipt_hash,
        "blocker_code": blocker_code,
        "approved_repository": target_repository,
        "approved_branch": target_branch,
        "paused_at": datetime.now(timezone.utc).isoformat(),
    }


def build_decision_payload(
    prior: dict[str, Any] | None,
    *,
    decision: str,
    approved_by: str,
    reason: str | None = None,
    human_response: str | None = None,
    totp_verified: bool = False,
    target_repository: str | None = None,
    target_branch: str | None = None,
) -> dict[str, Any]:
    """Merge an owner decision/response onto an existing pause payload.

    Non-TOTP manual intervention responses resume a paused run without granting
    privileged (protected-branch / commission-bypass) authority. Privileged
    authority requires explicit TOTP verification and is bound to target repo/branch.
    """
    base = dict(prior) if isinstance(prior, dict) else {}
    approved = decision == "approve"
    eff_totp = bool(base.get("totp_verified") or totp_verified)
    privileged = bool(approved and eff_totp)
    history = list(base.get("history") or [])
    entry = {
        "decision": decision,
        "approved_by": approved_by,
        "reason": (reason or "")[:2000],
        "human_response": (human_response or "")[:4000],
        "totp_verified": bool(totp_verified),
        "privileged_approved": privileged,
        "decided_at": datetime.now(timezone.utc).isoformat(),
    }
    history.append(entry)
    base.update({
        "status": "approved" if approved else "rejected",
        "approved": approved,
        "privileged_approved": privileged,
        "totp_verified": eff_totp,
        "approved_repository": target_repository if target_repository is not None else base.get("approved_repository"),
        "approved_branch": target_branch if target_branch is not None else base.get("approved_branch"),
        "last_decision": entry,
        "human_response": (human_response or reason or "")[:4000],
        "history": history[-10:],
    })
    return base


def is_human_approved(interaction: dict[str, Any] | None) -> bool:
    return isinstance(interaction, dict) and interaction.get("approved") is True


def is_privileged_approved(
    interaction: dict[str, Any] | None,
    *,
    repository: str | None = None,
    branch: str | None = None,
) -> bool:
    """Return True only when TOTP-verified privileged approval matches target repo/branch."""
    if not isinstance(interaction, dict):
        return False
    if interaction.get("privileged_approved") is not True or interaction.get("totp_verified") is not True:
        return False
    bound_repo = interaction.get("approved_repository")
    bound_branch = interaction.get("approved_branch")
    if repository is not None and bound_repo is not None and bound_repo != repository:
        return False
    if branch is not None and bound_branch is not None and bound_branch != branch:
        return False
    return True


def is_totp_already_verified(
    run_interaction: dict[str, Any] | None,
    root_interaction: dict[str, Any] | None = None,
) -> bool:
    """Enforce maximum ONE TOTP per run tree: root verification covers descendants."""
    return bool(
        (isinstance(run_interaction, dict) and run_interaction.get("totp_verified") is True)
        or (isinstance(root_interaction, dict) and root_interaction.get("totp_verified") is True)
    )


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def verify_companions_totp(
    totp_code: str | None,
    *,
    verify_url: str | None = None,
    verifier: Callable[[str], bool] | None = None,
) -> bool:
    """Verify a 6-digit TOTP code against Companions' loopback backend (fail-closed).

    Never reads or copies the TOTP secret; delegates verification and 30s replay
    protection to Companions' existing `/code/unlock` endpoint on 127.0.0.1.
    """
    if not isinstance(totp_code, str) or not _TOTP_CODE_RE.fullmatch(totp_code.strip()):
        return False
    code = totp_code.strip()
    if verifier is not None:
        return bool(verifier(code))

    target = verify_url or os.environ.get("AUTONOMY_TOTP_VERIFY_URL") or DEFAULT_COMPANIONS_TOTP_UNLOCK_URL
    if not isinstance(target, str):
        return False
    try:
        parsed = urlsplit(target)
        _ = parsed.port
    except ValueError:
        return False
    if (parsed.scheme not in {"http", "https"}
            or parsed.hostname not in {"127.0.0.1", "localhost"}
            or parsed.username or parsed.password):
        return False

    body = urlencode({"totp_code": code}).encode("utf-8")
    req = Request(
        target,
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    opener = build_opener(_NoRedirect())
    try:
        with opener.open(req, timeout=5) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
            if status == 204:
                return True
            if status == 200:
                raw = resp.read().decode("utf-8", "replace")
                try:
                    decoded = json.loads(raw)
                except ValueError:
                    return False
                return isinstance(decoded, dict) and decoded.get("verified") is True
            return False
    except HTTPError as exc:
        # Companions /code/unlock returns 303 See Other with Location: /code/
        # strictly on verified TOTP, and 401 Unauthorized on invalid/replayed codes.
        location = (exc.headers.get("Location") if exc.headers else None) or ""
        return exc.code == 303 and location == "/code/"
    except (URLError, TimeoutError, OSError, ValueError):
        return False


def default_grant_operations() -> list[str]:
    return list(_DEFAULT_OPERATIONS)
