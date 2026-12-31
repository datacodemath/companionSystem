"""Central model, effort, pool, and routing registry for Autonomy.

Implements Sections 1, 2, and 5 of docs/autonomy/PLAN-DE-ENRUTAMIENTO.md:
- Declarative (model, effort) entries with provider, pool, executor, and Intelligence Index.
- Canonical effort alias normalization (e.g. 'mid' -> 'medium').
- Exact, equivalent, and category-based route selection with honest provenance.
- Transitive permission inheritance and `delegate=False` enforcement.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Literal

RoutingMode = Literal["exact", "equivalent", "category"]

EFFORT_ALIASES: dict[str, str] = {
    "min": "minimal",
    "minimal": "minimal",
    "low": "low",
    "med": "medium",
    "mid": "medium",
    "medium": "medium",
    "high": "high",
    "xhigh": "xhigh",
    "max": "max",
}

CATEGORY_ALIASES: dict[str, str] = {
    "alta": "high",
    "high": "high",
    "media-alta": "mid_high",
    "media_alta": "mid_high",
    "mid_high": "mid_high",
    "mid-high": "mid_high",
    "media": "mid",
    "mid": "mid",
    "medium": "mid",
    "baja": "low",
    "low": "low",
}

DELEGATE_ACTION = "spawn_subtask"


@dataclass(frozen=True)
class ModelEffortEntry:
    model: str
    effort: str
    provider: str
    runtime_id: str
    pool: str
    executor: str
    intelligence_index: float | None = None
    source: str = "docs/models/README.md"
    observed_at: str = "2026-12-27"
    capabilities: frozenset[str] = field(default_factory=lambda: frozenset({"reasoning", "coding"}))
    priority: int = 100

    @property
    def category(self) -> str:
        return classify_intelligence_index(self.intelligence_index)


@dataclass(frozen=True)
class RouteDecision:
    requested: dict[str, Any]
    resolved: ModelEffortEntry | None
    mode: RoutingMode
    substituted: bool
    reason: str
    blocked: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested": dict(self.requested),
            "resolved": (
                {
                    "model": self.resolved.model,
                    "effort": self.resolved.effort,
                    "provider": self.resolved.provider,
                    "runtime_id": self.resolved.runtime_id,
                    "pool": self.resolved.pool,
                    "executor": self.resolved.executor,
                    "intelligence_index": self.resolved.intelligence_index,
                    "category": self.resolved.category,
                }
                if self.resolved is not None
                else None
            ),
            "mode": self.mode,
            "substituted": self.substituted,
            "reason": self.reason,
            "blocked": self.blocked,
        }


def normalize_effort(effort: str | None) -> str | None:
    if effort is None:
        return None
    cleaned = effort.strip().lower()
    if not cleaned:
        return None
    return EFFORT_ALIASES.get(cleaned, cleaned)


SUPPORTED_EXECUTOR_PREFIXES: tuple[str, ...] = (
    "gemini-",
    "agy/",
    "gpt-",
    "o1",
    "o3",
    "o4",
    "codex",
)


def is_supported_executor_model(model: str | None) -> bool:
    """Return True if model matches a backend prefix accepted by the worker."""
    if model is None:
        return False
    normalized = str(model).strip().lower()
    return bool(normalized) and normalized.startswith(SUPPORTED_EXECUTOR_PREFIXES)


def available_executor_models(entries: Iterable[ModelEffortEntry] | None = None) -> list[str]:
    """Return unique registry model IDs accepted by the executor backends."""
    source = DEFAULT_REGISTRY if entries is None else entries
    seen: list[str] = []
    for entry in source:
        if is_supported_executor_model(entry.model) and entry.model not in seen:
            seen.append(entry.model)
    return seen


def format_unsupported_model_error(model: str | None, entries: Iterable[ModelEffortEntry] | None = None) -> str:
    """Build an actionable tool error listing available executor models."""
    models = available_executor_models(entries)
    return (
        f"unsupported executor model route: {model!r}. "
        f"Available models: {', '.join(models)}. "
        f"Supported prefixes: {', '.join(SUPPORTED_EXECUTOR_PREFIXES)}. "
        f"Retry with one of these model IDs."
    )


def normalize_category(category: str | None) -> str | None:
    if category is None:
        return None
    cleaned = category.strip().lower()
    if not cleaned:
        return None
    return CATEGORY_ALIASES.get(cleaned)


def classify_intelligence_index(score: float | None) -> str:
    if score is None:
        return "unknown"
    if score >= 50:
        return "high"
    if score >= 42:
        return "mid_high"
    if score >= 35:
        return "mid"
    if score >= 24:
        return "low"
    return "below_low"


DEFAULT_REGISTRY: tuple[ModelEffortEntry, ...] = (
    # OpenAI / Codex pool
    ModelEffortEntry(
        model="gpt-6-luna",
        effort="max",
        provider="openai",
        runtime_id="gpt-6-luna",
        pool="openai_codex",
        executor="codex",
        intelligence_index=54.0,
        capabilities=frozenset({"reasoning", "coding", "engineering", "orchestration"}),
        priority=10,
    ),
    ModelEffortEntry(
        model="gpt-6-luna",
        effort="high",
        provider="openai",
        runtime_id="gpt-6-luna",
        pool="openai_codex",
        executor="codex",
        intelligence_index=51.0,
        capabilities=frozenset({"reasoning", "coding", "engineering", "orchestration"}),
        priority=20,
    ),
    ModelEffortEntry(
        model="gpt-6.2-sol",
        effort="high",
        provider="openai",
        runtime_id="gpt-6.2-sol",
        pool="openai_codex",
        executor="codex",
        intelligence_index=46.0,
        capabilities=frozenset({"reasoning", "coding", "engineering"}),
        priority=30,
    ),
    ModelEffortEntry(
        model="gpt-6.2-sol",
        effort="medium",
        provider="openai",
        runtime_id="gpt-6.2-sol",
        pool="openai_codex",
        executor="codex",
        intelligence_index=43.0,
        capabilities=frozenset({"reasoning", "coding", "engineering"}),
        priority=40,
    ),
    ModelEffortEntry(
        model="gpt-6.2-sol",
        effort="low",
        provider="openai",
        runtime_id="gpt-6.2-sol",
        pool="openai_codex",
        executor="codex",
        intelligence_index=38.0,
        capabilities=frozenset({"reasoning", "coding", "engineering"}),
        priority=50,
    ),
    ModelEffortEntry(
        model="gpt-6-sol",
        effort="low",
        provider="openai",
        runtime_id="gpt-6-sol",
        pool="openai_codex",
        executor="codex",
        intelligence_index=37.0,
        capabilities=frozenset({"reasoning", "coding", "engineering"}),
        priority=55,
    ),
    # AGY / Gemini pool
    ModelEffortEntry(
        model="gemini-helium",
        effort="low",
        provider="google",
        runtime_id="gemini-helium",
        pool="agy_gemini",
        executor="agy",
        intelligence_index=53.0,
        capabilities=frozenset({"reasoning", "coding", "engineering", "orchestration"}),
        priority=15,
    ),
    ModelEffortEntry(
        model="gemini-neon",
        effort="high",
        provider="google",
        runtime_id="gemini-neon",
        pool="agy_gemini",
        executor="agy",
        intelligence_index=47.0,
        capabilities=frozenset({"reasoning", "coding", "engineering", "orchestration"}),
        priority=25,
    ),
    ModelEffortEntry(
        model="gemini-neon",
        effort="low",
        provider="google",
        runtime_id="gemini-neon",
        pool="agy_gemini",
        executor="agy",
        intelligence_index=43.0,
        capabilities=frozenset({"reasoning", "coding", "engineering", "orchestration"}),
        priority=35,
    ),
    # AGY / Anthropic pool (limited capacity)
    ModelEffortEntry(
        model="claude-sonnet-5.6",
        effort="medium",
        provider="anthropic",
        runtime_id="claude-sonnet-5.6",
        pool="agy_anthropic",
        executor="agy",
        intelligence_index=48.0,
        capabilities=frozenset({"reasoning", "coding", "engineering"}),
        priority=60,
    ),
)


class ModelRegistry:
    """In-memory central registry for model/effort routing."""

    def __init__(self, entries: Iterable[ModelEffortEntry] = DEFAULT_REGISTRY) -> None:
        self._entries: tuple[ModelEffortEntry, ...] = tuple(entries)

    @property
    def entries(self) -> tuple[ModelEffortEntry, ...]:
        return self._entries

    def lookup(self, model: str, effort: str) -> ModelEffortEntry | None:
        norm_effort = normalize_effort(effort)
        for entry in self._entries:
            if entry.model == model and entry.effort == norm_effort:
                return entry
        return None

    def resolve(
        self,
        *,
        model: str | None = None,
        effort: str | None = None,
        category: str | None = None,
        mode: RoutingMode = "exact",
        required_capabilities: Iterable[str] = (),
        available_pools: Iterable[str] | None = None,
        equivalence_tolerance: float = 3.0,
    ) -> RouteDecision:
        norm_effort = normalize_effort(effort)
        norm_category = normalize_category(category)
        req_caps = frozenset(required_capabilities)
        avail = set(available_pools) if available_pools is not None else None
        requested = {
            "model": model,
            "effort": norm_effort,
            "category": norm_category,
            "mode": mode,
            "required_capabilities": sorted(req_caps),
        }

        def is_usable(entry: ModelEffortEntry) -> bool:
            if avail is not None and entry.pool not in avail:
                return False
            return req_caps.issubset(entry.capabilities)

        if mode == "category":
            if not norm_category:
                return RouteDecision(requested, None, mode, False, "category_required", blocked=True)
            candidates = [
                e for e in self._entries
                if e.category == norm_category and is_usable(e)
            ]
            if not candidates:
                return RouteDecision(requested, None, mode, False, f"no_available_model_in_category:{norm_category}", blocked=True)
            chosen = sorted(candidates, key=lambda e: (e.priority, -(e.intelligence_index or 0.0)))[0]
            return RouteDecision(requested, chosen, mode, False, f"category_match:{norm_category}")

        if not model or not norm_effort:
            return RouteDecision(requested, None, mode, False, "model_and_effort_required", blocked=True)

        exact = self.lookup(model, norm_effort)
        if exact is not None and is_usable(exact):
            return RouteDecision(requested, exact, mode, False, "exact_match")

        if mode == "exact":
            reason = "model_effort_unregistered" if exact is None else f"pool_or_capability_unavailable:{exact.pool}"
            return RouteDecision(requested, None, mode, False, reason, blocked=True)

        # mode == "equivalent"
        if exact is None or exact.intelligence_index is None:
            return RouteDecision(requested, None, mode, False, "cannot_substitute_unknown_intelligence", blocked=True)

        target_ii = exact.intelligence_index
        candidates = [
            e for e in self._entries
            if e != exact
            and e.intelligence_index is not None
            and abs(e.intelligence_index - target_ii) <= equivalence_tolerance
            and is_usable(e)
        ]
        if not candidates:
            return RouteDecision(requested, None, mode, False, "no_equivalent_available", blocked=True)

        chosen = sorted(
            candidates,
            key=lambda e: (abs((e.intelligence_index or 0.0) - target_ii), e.priority),
        )[0]
        return RouteDecision(
            requested,
            chosen,
            mode,
            True,
            f"equivalent_substitution:{exact.model}/{exact.effort}->{chosen.model}/{chosen.effort}",
        )


def inherit_permissions(
    parent_actions: Iterable[str],
    requested_child_actions: Iterable[str] | None = None,
    *,
    delegate: bool = True,
) -> list[str]:
    """Compute transitive effective permissions for a child task.

    - Child inherits parent's effective permissions when requested_child_actions is None.
    - Child can only narrow permissions (never regain a permission stripped from parent).
    - `delegate=False` strips `spawn_subtask` transitively.
    """
    parent_set = set(parent_actions)
    if requested_child_actions is None:
        effective = set(parent_set)
    else:
        effective = parent_set.intersection(requested_child_actions)
    if not delegate:
        effective.discard(DELEGATE_ACTION)
    return sorted(effective)
