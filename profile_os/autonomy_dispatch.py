"""Resolve canonical execution routes at gateway admission."""
from __future__ import annotations

from typing import Any

from .autonomy_interaction import project_allows_route
from .autonomy_mcp import GatewayError
from .autonomy_model_registry import ModelRegistry, normalize_effort, normalize_model


def select_dispatch_route(task: Any, policy: dict[str, Any], routing: dict | None = None,
                          *, signed: bool = False) -> tuple[Any, dict]:
    options = routing or {}
    mode = options.get("mode", "exact")
    category = options.get("category")
    if mode not in {"exact", "equivalent", "category"} or (category is not None and mode != "category"):
        raise GatewayError("invalid_input", "routing.category is only valid in category mode")
    if mode == "category" and (task.model is not None or task.reasoning_effort is not None):
        raise GatewayError("invalid_input", "category routing requires omitting task.model and task.reasoning_effort")
    if signed and mode != "exact":
        raise GatewayError("forbidden", "signed commissions require exact routing")

    model = None if mode == "category" else task.model or policy.get("default_model")
    effort = None if mode == "category" else normalize_effort(
        task.reasoning_effort or policy.get("default_reasoning_effort"))
    # Older auto-provisioned projects stored a model alias as their default.
    requested_model = model
    model = normalize_model(model)
    route = {"model": model, "reasoning_effort": effort}
    pools = policy.get("available_pools")
    engineering = bool({"engineering", "publish_engineering"}.intersection(task.allowed_actions))
    if pools is not None and (not isinstance(pools, list) or not all(isinstance(pool, str) for pool in pools)):
        raise GatewayError("invalid_input", "project available_pools must be a list of pool IDs")
    if mode != "exact" and pools is None:
        raise GatewayError("unavailable", "project must configure available pools for flexible routing")

    registry = ModelRegistry()

    def allowed(entry):
        # The current engineering packet binds Codex provider destinations.
        return (not engineering or entry.executor == "codex") and project_allows_route(
            policy, {"model": entry.runtime_id, "reasoning_effort": entry.effort})

    decision = registry.resolve(
        model=model, effort=effort, category=category, mode=mode,
        available_pools=pools, route_allowed=allowed,
        required_capabilities=("engineering",) if engineering else (),
    )
    receipt = decision.to_dict()
    receipt["requested"].update(model=requested_model, effort=(
        None if mode == "category" else task.reasoning_effort or policy.get("default_reasoning_effort")
    ))
    if decision.resolved is not None:
        route = {"model": decision.resolved.runtime_id, "reasoning_effort": decision.resolved.effort}
    elif (routing is None and pools is None and model and effort and requested_model == model
          and registry.lookup(model, effort) is None and project_allows_route(policy, route)
          and (signed or route in (policy.get("allowed_routes") or []) or route == {
              "model": policy.get("default_model"),
              "reasoning_effort": normalize_effort(policy.get("default_reasoning_effort")),
          })):
        # An explicitly configured legacy route can still run exactly.
        receipt.update(blocked=False, reason="legacy_exact_route",
                       resolved={"model": model, "runtime_id": model, "effort": effort})
    else:
        if mode == "exact" and not signed and pools is not None:
            alternative = registry.resolve(
                model=model, effort=effort, mode="equivalent",
                available_pools=pools, route_allowed=allowed,
                required_capabilities=("engineering",) if engineering else (),
            )
            if alternative.substituted:
                receipt["fallback_hint"] = {
                    "routing": {"mode": "equivalent"},
                    "candidate": alternative.to_dict()["resolved"],
                    "reason": alternative.reason,
                }
        forbidden = mode != "category" and not project_allows_route(policy, route)
        raise GatewayError(
            "forbidden" if forbidden else "route_unavailable",
            "requested model/effort route is not approved for this project" if forbidden
            else f"No eligible model route ({decision.reason}).",
            routing=receipt,
        )
    return task.__class__.model_validate({**task.model_dump(mode="json"), **route}), receipt
