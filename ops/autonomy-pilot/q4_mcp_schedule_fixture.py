"""Bounded Q4 native scheduling qualification harness.

Default mode is a read-only dry run. Live mode is restricted to an explicitly
opted-in synthetic garden project (Limo/workbench) with private HTTPS + CA,
distinct operator and observer tokens, an explicit approved model/effort route,
an exclusively locked durable fsynced mutation journal, and genuine native-engine
fire/restart evidence with trusted operator provenance.

Passing occurrence checks alone is NOT a Q4 pass: genuine native-engine fire
history, confirmed trigger disablement, complete pagination, and trusted operator
restart/misfire provenance are required. Never fabricate a positive record.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Callable
from urllib.parse import urlsplit
import uuid

import httpx

FIXTURE_REPOSITORY = "fixture/synthetic-garden"
FIXTURE_BRANCH = "main"
FIXTURE_BASE_COMMIT = "0" * 40
FIXTURE_OBJECTIVE = "Q4 synthetic schedule fixture; no provider or creative work"
FIXTURE_HYDRATION_MODE = "workbench"
FIXTURE_ALLOWED_PERSONAS = frozenset({"limo"})
PERSONA_REQUIRED_HYDRATION = {"limo": "workbench"}


class Q4NativeBindingUnresolved(RuntimeError):
    """The core native command binding was not proved; schedule mutation must stop."""


def _load_sibling(module_name: str, filename: str) -> Any:
    path = Path(__file__).resolve().with_name(filename)
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Q4 support module {filename} is unavailable")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _checker(explicit_path: str | Path | None = None) -> Any:
    """Load the portable occurrence checker without hardcoded host paths."""
    checks_mod = _load_sibling("q4_schedule_checks", "q4_schedule_checks.py")
    return checks_mod.load_occurrence_checker(explicit_path)


def _bundled_checks() -> Any:
    return _load_sibling("q4_schedule_checks", "q4_schedule_checks.py")


def _journal_module() -> Any:
    return _load_sibling("q4_journal", "q4_journal.py")


def _native_evidence_module() -> Any:
    return _load_sibling("q4_native_evidence", "q4_native_evidence.py")


class Q4LiveConfig:
    """Validated immutable configuration for one bounded Q4 live fixture run."""

    __slots__ = (
        "mcp_url",
        "ca_file",
        "project_id",
        "persona",
        "hydration_mode",
        "model",
        "reasoning_effort",
        "operator_token",
        "operator_principal",
        "observer_token",
        "native_evidence_file",
        "journal_file",
        "dispatch_deadline_seconds",
        "observation_timeout_seconds",
        "max_retries",
    )

    def __init__(
        self,
        *,
        mcp_url: str,
        ca_file: str,
        project_id: str,
        persona: str,
        hydration_mode: str,
        model: str,
        reasoning_effort: str,
        operator_token: str,
        operator_principal: str | None = None,
        observer_token: str,
        native_evidence_file: Path,
        journal_file: Path,
        dispatch_deadline_seconds: int = 120,
        observation_timeout_seconds: int = 180,
        max_retries: int = 3,
    ) -> None:
        self.mcp_url = mcp_url
        self.ca_file = ca_file
        self.project_id = project_id
        self.persona = persona
        self.hydration_mode = hydration_mode
        self.model = model
        self.reasoning_effort = reasoning_effort
        self.operator_token = operator_token
        self.operator_principal = operator_principal
        self.observer_token = observer_token
        self.native_evidence_file = native_evidence_file
        self.journal_file = journal_file
        self.dispatch_deadline_seconds = dispatch_deadline_seconds
        self.observation_timeout_seconds = observation_timeout_seconds
        self.max_retries = max_retries


def validate_https_endpoint(url: str) -> str:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise RuntimeError("AUTONOMY_MCP_URL must be a private HTTPS URL without credentials or query")
    return url


def validate_live_config(environ: dict[str, str] | None = None) -> Q4LiveConfig:
    """Validate canonical fixture scope, HTTPS/CA, auth separation, and explicit route before any mutation."""
    env_map = os.environ if environ is None else environ
    if env_map.get("AUTONOMY_Q4_FIXTURE_ONLY") != "1":
        raise RuntimeError("live scheduling requires AUTONOMY_Q4_FIXTURE_ONLY=1")

    required = (
        "AUTONOMY_MCP_URL",
        "AUTONOMY_PILOT_TLS_CA_FILE",
        "AUTONOMY_Q4_GARDEN_PROJECT_ID",
        "AUTONOMY_Q4_FIXTURE_PERSONA",
        "AUTONOMY_Q4_MODEL",
        "AUTONOMY_Q4_REASONING_EFFORT",
        "AUTONOMY_Q4_OPERATOR_TOKEN",
        "AUTONOMY_Q4_OPERATOR_PRINCIPAL",
        "AUTONOMY_Q4_OBSERVER_TOKEN",
        "AUTONOMY_Q4_NATIVE_EVIDENCE_FILE",
        "AUTONOMY_Q4_JOURNAL_FILE",
    )
    vals = {key: env_map.get(key, "").strip() for key in required}
    missing = [key for key, value in vals.items() if not value]
    if missing:
        raise RuntimeError(
            "Q4 fixture opt-in, HTTPS/CA, garden project, persona, explicit route, "
            f"distinct tokens, journal, and native evidence are required (missing: {', '.join(missing)})"
        )

    mcp_url = validate_https_endpoint(vals["AUTONOMY_MCP_URL"])
    ca_path = Path(vals["AUTONOMY_PILOT_TLS_CA_FILE"])
    if not ca_path.is_file() or ca_path.stat().st_size == 0:
        raise RuntimeError("AUTONOMY_PILOT_TLS_CA_FILE must be an existing non-empty private CA file")

    if vals["AUTONOMY_Q4_OPERATOR_TOKEN"] == vals["AUTONOMY_Q4_OBSERVER_TOKEN"]:
        raise RuntimeError("Q4 operator and observer tokens must be distinct")

    persona = vals["AUTONOMY_Q4_FIXTURE_PERSONA"].lower()
    if persona not in FIXTURE_ALLOWED_PERSONAS:
        raise RuntimeError(
            f"Q4 fixture persona {persona!r} is outside the approved synthetic fixture role scope"
        )
    hydration_mode = env_map.get("AUTONOMY_Q4_HYDRATION_MODE", FIXTURE_HYDRATION_MODE).strip().lower()
    expected_mode = PERSONA_REQUIRED_HYDRATION[persona]
    if hydration_mode != expected_mode:
        raise RuntimeError(
            f"Q4 fixture TaskInput hydration_mode {hydration_mode!r} does not match {persona}/{expected_mode}"
        )

    model = vals["AUTONOMY_Q4_MODEL"]
    effort = vals["AUTONOMY_Q4_REASONING_EFFORT"]
    if len(model) > 128 or len(effort) > 32:
        raise RuntimeError("explicit model/reasoning_effort route exceeds canonical bounds")
    allowed_routes_raw = env_map.get("AUTONOMY_Q4_ALLOWED_ROUTES", "").strip()
    if allowed_routes_raw:
        try:
            allowed_routes = json.loads(allowed_routes_raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError("AUTONOMY_Q4_ALLOWED_ROUTES must be valid JSON") from exc
        if not isinstance(allowed_routes, list) or {"model": model, "reasoning_effort": effort} not in allowed_routes:
            raise RuntimeError("requested Q4 model/effort route is not in AUTONOMY_Q4_ALLOWED_ROUTES")

    repo_override = env_map.get("AUTONOMY_Q4_REPOSITORY", "").strip()
    if repo_override and repo_override != FIXTURE_REPOSITORY:
        raise RuntimeError("Q4 fixture refuses arbitrary repository/workspace overrides")

    try:
        deadline_seconds = int(env_map.get("AUTONOMY_Q4_DISPATCH_DEADLINE_SECONDS", "120"))
    except ValueError as exc:
        raise RuntimeError("AUTONOMY_Q4_DISPATCH_DEADLINE_SECONDS must be an integer") from exc
    if not 1 <= deadline_seconds <= 300:
        raise RuntimeError("Q4 dispatch deadline must be between 1 and 300 seconds")

    try:
        obs_timeout = int(env_map.get("AUTONOMY_Q4_OBSERVATION_TIMEOUT_SECONDS", "180"))
    except ValueError as exc:
        raise RuntimeError("AUTONOMY_Q4_OBSERVATION_TIMEOUT_SECONDS must be an integer") from exc
    if not 1 <= obs_timeout <= 600:
        raise RuntimeError("Q4 observation timeout must be between 1 and 600 seconds")

    return Q4LiveConfig(
        mcp_url=mcp_url,
        ca_file=str(ca_path),
        project_id=vals["AUTONOMY_Q4_GARDEN_PROJECT_ID"],
        persona=persona,
        hydration_mode=hydration_mode,
        model=model,
        reasoning_effort=effort,
        operator_token=vals["AUTONOMY_Q4_OPERATOR_TOKEN"],
        operator_principal=vals["AUTONOMY_Q4_OPERATOR_PRINCIPAL"],
        observer_token=vals["AUTONOMY_Q4_OBSERVER_TOKEN"],
        native_evidence_file=Path(vals["AUTONOMY_Q4_NATIVE_EVIDENCE_FILE"]),
        journal_file=Path(vals["AUTONOMY_Q4_JOURNAL_FILE"]),
        dispatch_deadline_seconds=deadline_seconds,
        observation_timeout_seconds=obs_timeout,
    )


def build_fixture_task(config: Q4LiveConfig, *, task_id: str | None = None) -> dict[str, Any]:
    """Construct the fixed synthetic TaskInput matching Limo/workbench and explicit route."""
    tid = task_id or str(uuid.uuid4())
    return {
        "task_id": tid,
        "parent_id": None,
        "objective": FIXTURE_OBJECTIVE,
        "repository": FIXTURE_REPOSITORY,
        "branch": FIXTURE_BRANCH,
        "base_commit": FIXTURE_BASE_COMMIT,
        "hydration_mode": config.hydration_mode,
        "model": config.model,
        "reasoning_effort": config.reasoning_effort,
        "deliverable": "synthetic bounded receipt",
        "acceptance_criteria": ["exercise native scheduling only"],
    }


def _rpc(client: httpx.Client, method: str, params: dict | None = None) -> dict[str, Any]:
    packet: dict[str, Any] = {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method}
    if params is not None:
        packet["params"] = params
    response = client.post(str(client.base_url).rstrip("/"), json=packet)
    response.raise_for_status()
    body = response.json()
    if "error" in body:
        raise RuntimeError(f"MCP {method} returned JSON-RPC error")
    return body["result"]


def _call(client: Any, name: str, arguments: dict, *, allow_error: bool = False) -> dict[str, Any]:
    result = _rpc(client, "tools/call", {"name": name, "arguments": arguments})
    if result.get("isError") and not allow_error:
        raise RuntimeError(f"MCP {name} failed")
    return result.get("structuredContent") or {}


def _dry_run(now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now must be timezone aware")
    at = _checker().next_once_at(now.astimezone(timezone.utc))
    return {
        "mode": "dry_run",
        "fixture_only": True,
        "hydration_mode": FIXTURE_HYDRATION_MODE,
        "persona": "limo",
        "one_shot": {"at": at.isoformat().replace("+00:00", "Z")},
        "cron": {"cron": "* * * * *", "timezone": "UTC"},
        "required": [
            "duplicate schedule_id",
            "one one-shot",
            "two cron occurrences",
            "disable and full-minute dispatch-deadline observation",
            "native restart/misfire history with trusted operator provenance",
        ],
        "passed": False,
    }


def qualify(
    rows: list[dict[str, Any]],
    *,
    once_schedule_id: str,
    cron_schedule_id: str,
    once_at: datetime,
    disabled_at: datetime,
    observation_end: datetime,
    dispatch_deadline_seconds: int,
    native_evidence: dict[str, Any],
    expected_bindings: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Combine portable canonical occurrence checks with strict native-engine evidence validation."""
    occurrence = _checker().verify_occurrences(
        rows,
        once_schedule_id=once_schedule_id,
        cron_schedule_id=cron_schedule_id,
        once_at=once_at,
        disabled_at=disabled_at,
        observation_end=observation_end,
        dispatch_deadline_seconds=dispatch_deadline_seconds,
    )
    checks = list(occurrence["checks"])
    existing_names = {c["name"] for c in checks}
    # Ensure strict timing bounds (accepted <= dispatched, within dispatch deadline) even if an external checker is loaded.
    if not {"accepted_before_dispatched", "within_dispatch_deadline"} <= existing_names:
        extra = _bundled_checks().verify_occurrences(
            rows,
            once_schedule_id=once_schedule_id,
            cron_schedule_id=cron_schedule_id,
            once_at=once_at,
            disabled_at=disabled_at,
            observation_end=observation_end,
            dispatch_deadline_seconds=dispatch_deadline_seconds,
        )
        for c in extra["checks"]:
            if c["name"] not in existing_names:
                checks.append(c)

    native = _native_evidence_module().validate_native_evidence(
        native_evidence,
        rows=rows,
        once_schedule_id=once_schedule_id,
        cron_schedule_id=cron_schedule_id,
        once_at=once_at,
        disabled_at=disabled_at,
        dispatch_deadline_seconds=dispatch_deadline_seconds,
        expected_bindings=expected_bindings,
    )
    checks.extend(native["checks"])
    return {"passed": all(row["passed"] for row in checks), "checks": checks}


def _utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError("timestamp is missing")
    if parsed.tzinfo is None:
        raise ValueError("timestamp is timezone naive")
    return parsed.astimezone(timezone.utc)


def _schedule_rows(observer: Any, project_id: str, schedule_ids: set[str]) -> list[dict[str, Any]]:
    """Use list_runs for candidate IDs, then get_run_status for native schedule fields."""
    rows: list[dict[str, Any]] = []
    cursor = None
    cursors: set[str] = set()
    for _ in range(10):  # at most 1,000 project rows in this bounded fixture
        arguments: dict[str, Any] = {"project_id": project_id, "limit": 100}
        if cursor:
            arguments["cursor"] = cursor
        listing = _call(observer, "list_runs", arguments)
        items = listing.get("items")
        if not isinstance(items, list):
            raise RuntimeError("observer list_runs returned no item list")
        for item in items:
            run_id = item.get("run_id") if isinstance(item, dict) else None
            if not isinstance(run_id, str) or item.get("task_id") != "schedule-" + run_id:
                continue
            status = _call(observer, "get_run_status", {"run_id": run_id})
            if status.get("schedule_id") not in schedule_ids:
                continue
            if status.get("project_id") != project_id:
                raise RuntimeError("schedule occurrence escaped the qualified project")
            nominal = status.get("occurrence_at")
            accepted = status.get("accepted_at")
            dispatched = status.get("started_at")
            rows.append(
                {
                    "schedule_id": status["schedule_id"],
                    "run_id": run_id,
                    "nominal_at": _utc(nominal).isoformat().replace("+00:00", "Z") if nominal else None,
                    "accepted_at": _utc(accepted).isoformat().replace("+00:00", "Z") if accepted else None,
                    "dispatched_at": _utc(dispatched).isoformat().replace("+00:00", "Z")
                    if dispatched
                    else None,
                }
            )
        cursor = listing.get("next_cursor")
        if not cursor:
            return rows
        if not isinstance(cursor, str) or cursor in cursors:
            raise RuntimeError("observer list_runs returned an invalid repeated cursor")
        cursors.add(cursor)
    raise RuntimeError("observer list_runs exceeded the 1,000-row Q4 fixture bound")


def _wait_for_occurrences(
    observer: Any,
    project_id: str,
    once_id: str,
    cron_id: str,
    deadline_monotonic: float,
    *,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    latest: list[dict[str, Any]] = []
    while monotonic() < deadline_monotonic:
        latest = _schedule_rows(observer, project_id, {once_id, cron_id})
        once_count = sum(row["schedule_id"] == once_id for row in latest)
        cron_count = sum(row["schedule_id"] == cron_id for row in latest)
        if once_count >= 1 and cron_count >= 2 and all(row["dispatched_at"] for row in latest):
            return latest
        sleep(1)
    raise TimeoutError(
        "one-shot and two dispatched cron occurrences were not observed before the bounded deadline"
    )


def _default_client_factory(base_url: str, token: str, ca_file: str) -> httpx.Client:
    return httpx.Client(
        base_url=base_url,
        headers={"Authorization": "Bearer " + token},
        verify=ca_file,
        timeout=15,
        trust_env=False,
    )


def _scope_descriptor(config: Q4LiveConfig) -> dict[str, Any]:
    return {
        "mcp_url": config.mcp_url,
        "project_id": config.project_id,
        "operator_principal": config.operator_principal,
        "persona": config.persona,
        "hydration_mode": config.hydration_mode,
        "requested_route": {
            "model": config.model,
            "reasoning_effort": config.reasoning_effort,
        },
    }


def _try_readonly_reconcile(
    journal: Any,
    kind: str,
    reconciler: Callable[[str, str, dict[str, Any]], dict[str, Any] | None] | None,
    *,
    common: dict[str, Any],
    principal: str | None,
    via: str,
) -> dict[str, Any] | None:
    """Resolve client request identity through a trusted exact-scope operator lookup."""
    if reconciler is None:
        return None
    request_key = journal.state[kind]["request_key"]
    arguments = {
        **common,
        "when": journal.state[kind]["when"],
        "request_key": request_key,
    }
    payload_for_hash = {key: value for key, value in arguments.items() if key != "request_key"}
    binding_context = {
        "project_id": journal.state["scope"]["project_id"],
        "principal": principal,
        "request_key": request_key,
        # Preserve the exact raw TaskInput so an authorized operator lookup can
        # validate it with the core canonical model before matching stored rows.
        "request_payload": payload_for_hash,
        "payload_sha256": _journal_module().canonical_sha256(payload_for_hash),
    }
    try:
        recovered = reconciler(kind, request_key, binding_context)
    except Exception as exc:
        raise Q4NativeBindingUnresolved("trusted operator/native SDK binding verification failed") from exc
    if recovered is None:
        return None
    if not isinstance(recovered, dict) or not recovered.get("schedule_id"):
        raise Q4NativeBindingUnresolved("trusted operator lookup returned an ambiguous or incomplete schedule binding")
    command_id = recovered.get("command_id")
    logical_id = recovered.get("logical_schedule_id")
    if not isinstance(logical_id, str) or not isinstance(command_id, str):
        raise Q4NativeBindingUnresolved("trusted operator lookup did not provide the core native idempotency key")
    try:
        canonical_logical_id = str(uuid.UUID(logical_id))
    except (ValueError, AttributeError):
        raise Q4NativeBindingUnresolved("trusted operator lookup returned an invalid logical schedule UUID") from None
    if canonical_logical_id != logical_id or command_id != f"autonomy-schedule:{logical_id}":
        raise Q4NativeBindingUnresolved("trusted operator lookup did not provide the core native idempotency key")
    if recovered.get("project_id") != binding_context["project_id"] or recovered.get("principal") != principal:
        raise Q4NativeBindingUnresolved("trusted operator lookup returned a binding outside the exact project/principal scope")
    if recovered.get("request_key") != request_key or recovered.get("payload_sha256") != binding_context["payload_sha256"]:
        raise Q4NativeBindingUnresolved("trusted operator lookup returned a binding for a different request or payload")
    if not isinstance(logical_id, str) or recovered["schedule_id"] != logical_id:
        raise Q4NativeBindingUnresolved("trusted operator lookup did not bind the logical schedule ID exactly")
    journal.record_schedule_created(
        kind,
        schedule_id=recovered["schedule_id"],
        native_trigger_id=recovered.get("native_trigger_id"),
        next_fire_at=recovered.get("next_fire_at"),
        reconciled_via=via,
    )
    journal.record_native_command_binding(kind, command_id=command_id)
    return {
        "schedule_id": journal.state[kind]["schedule_id"],
        "native_trigger_id": journal.state[kind].get("native_trigger_id"),
        "next_fire_at": journal.state[kind].get("next_fire_at"),
        "command_id": command_id,
    }


def _reconcile_schedule_create(
    operator: Any,
    journal: Any,
    kind: str,
    common: dict[str, Any],
    *,
    reconciler: Callable[[str, str, dict[str, Any]], dict[str, Any] | None] | None = None,
    principal: str | None = None,
) -> dict[str, Any]:
    """Durably journal intent BEFORE calling schedule_task and reconcile read-only on lost ACK.

    Bounded mutation attempts NEVER prevent read-only reconciliation on resume.
    """
    slot = journal.state[kind]
    if slot["schedule_id"]:
        if not slot.get("native_command_id"):
            recovered = _try_readonly_reconcile(
                journal, kind, reconciler, common=common, principal=principal,
                via="readonly_binding_resume",
            )
            if recovered is None or recovered["schedule_id"] != slot["schedule_id"]:
                journal.mark_cleanup_status(
                    "unknown",
                    note="trusted native command binding is unavailable for journal-owned schedule",
                    schedule_id=slot["schedule_id"],
                    native_trigger_id=slot.get("native_trigger_id"),
                )
                raise Q4NativeBindingUnresolved("trusted operator command binding lookup is required to qualify native scheduling")
        return {
            "schedule_id": slot["schedule_id"],
            "native_trigger_id": slot.get("native_trigger_id"),
            "next_fire_at": slot.get("next_fire_at"),
        }

    # If a previous attempt was made and ACK was lost, reconcile read-only FIRST.
    if slot["attempts"] > 0:
        recovered = _try_readonly_reconcile(journal, kind, reconciler, common=common, principal=principal, via="readonly_resume_reconciler")
        if recovered is not None:
            return recovered
        journal.mark_cleanup_status(
            "unknown",
            note="prior schedule mutation has no trusted native command binding; refusing another create call",
            schedule_id=slot.get("schedule_id"),
            native_trigger_id=slot.get("native_trigger_id"),
        )
        raise Q4NativeBindingUnresolved(
            "prior schedule mutation is unresolved; trusted read-only binding lookup is required before any replay"
        )

    if slot["attempts"] >= journal.state["max_retries"]:
        raise RuntimeError(
            f"Q4 journal retry budget already exhausted for {kind} ({journal.state['max_retries']} attempts); "
            "read-only reconciliation did not find a committed schedule"
        )

    last_exc: Exception | None = None
    while journal.state[kind]["attempts"] < journal.state["max_retries"]:
        recorded = journal.begin_schedule_create(kind)
        arguments = {**common, "when": recorded["when"], "request_key": recorded["request_key"]}
        try:
            response = _call(
                operator,
                "schedule_task",
                arguments,
            )
            journal.record_schedule_created(
                kind,
                schedule_id=response.get("schedule_id", ""),
                native_trigger_id=response.get("native_trigger_id"),
                next_fire_at=response.get("next_fire_at"),
            )
            recovered = _try_readonly_reconcile(journal, kind, reconciler, common=common, principal=principal, via="readonly_binding_lookup")
            if recovered is None or recovered["schedule_id"] != response.get("schedule_id"):
                journal.mark_cleanup_status("unknown", note="trusted native command binding is unavailable or does not match acknowledged schedule", schedule_id=response.get("schedule_id"))
                raise Q4NativeBindingUnresolved("trusted operator command binding lookup is required to qualify native scheduling")
            return response
        except Q4NativeBindingUnresolved:
            raise
        except Exception as exc:
            last_exc = exc
            journal.record_error(f"schedule_create_{kind}", exc, slot=kind)
            # Attempt read-only reconciliation immediately after a lost ACK before retrying!
            recovered = _try_readonly_reconcile(
                journal, kind, reconciler, common=common, principal=principal, via="readonly_post_error_reconciler"
            )
            if recovered is not None:
                return recovered
            journal.mark_cleanup_status(
                "unknown",
                note="schedule create result is unknown and trusted read-only lookup found no binding; refusing replay",
                schedule_id=journal.state[kind].get("schedule_id"),
                native_trigger_id=journal.state[kind].get("native_trigger_id"),
            )
            raise
    if last_exc is not None:
        raise last_exc
    raise RuntimeError(f"Q4 schedule creation for {kind} could not complete within retry budget")


def _reconcile_disable(
    operator: Any,
    journal: Any,
    schedule_id: str,
    *,
    now_utc: Callable[[], datetime],
) -> datetime:
    """Persist requested_at BEFORE RPC, derive confirmed disabled_at ONLY AFTER server commit."""
    if journal.state["disable"]["completed"] and journal.state["disable"].get("confirmed_at"):
        return _utc(journal.state["disable"]["confirmed_at"])
    if journal.state["disable"]["attempts"] >= journal.state["max_retries"]:
        journal.mark_cleanup_status(
            "unknown",
            note="disable retry budget already exhausted; refusing noisy retry",
            schedule_id=schedule_id,
        )
        raise RuntimeError(
            f"Q4 journal disable retry budget already exhausted ({journal.state['max_retries']} attempts)"
        )
    last_exc: Exception | None = None
    while journal.state["disable"]["attempts"] < journal.state["max_retries"]:
        requested_at = now_utc()
        recorded = journal.begin_disable(schedule_id, requested_at=requested_at)
        try:
            response = _call(
                operator,
                "disable_schedule",
                {"schedule_id": schedule_id, "request_key": recorded["request_key"]},
            )
            post_rpc_now = now_utc()
            server_ts = response.get("disabled_at") or response.get("committed_at")
            if server_ts is not None:
                confirmed_at = max(_utc(server_ts), post_rpc_now)
            else:
                confirmed_at = max(requested_at, post_rpc_now)
            journal.record_disabled(confirmed_at)
            return confirmed_at
        except Exception as exc:
            last_exc = exc
            journal.record_error("disable_schedule", exc, slot="disable")
            if journal.state["disable"]["attempts"] >= journal.state["max_retries"]:
                raise
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("Q4 disable_schedule could not complete within retry budget")


def build_default_readonly_reconciler(
    environ: dict[str, str] | None = None,
    *,
    command_binding_lookup: Callable[..., dict[str, Any] | None] | None = None,
    principal: str | None = None,
) -> Callable[[str, str, dict[str, Any]], dict[str, Any] | None] | None:
    """Build SDK verification only when the integrator injects its trusted read-only DB lookup."""
    env = os.environ if environ is None else environ
    if command_binding_lookup is None or not principal or not env.get("HATCHET_SERVER_URL", "").strip() or not env.get("HATCHET_CLIENT_TOKEN", "").strip():
        return None
    ev_mod = _native_evidence_module()
    hatchet = ev_mod.build_authenticated_hatchet_client(env)

    def _reconcile(kind: str, request_key: str, context: dict[str, Any]) -> dict[str, Any] | None:
        binding = command_binding_lookup(
            kind=kind,
            project_id=context["project_id"],
            principal=principal,
            request_key=request_key,
            request_payload=context["request_payload"],
            payload_sha256=context["payload_sha256"],
        )
        if binding is None:
            return None
        if not isinstance(binding, dict):
            raise RuntimeError("trusted operator lookup must return exactly one binding object")
        if any(binding.get(key) != context.get(key) for key in ("project_id", "principal", "request_key", "payload_sha256")):
            raise RuntimeError("trusted operator lookup returned a binding outside the exact request scope")
        if binding.get("kind") != kind:
            raise RuntimeError("trusted operator lookup returned a binding for the wrong schedule kind")
        command_id = binding.get("command_id")
        if not isinstance(command_id, str) or not command_id.strip():
            raise RuntimeError("trusted operator lookup returned an ambiguous or incomplete binding")
        native = ev_mod.reconcile_schedule_by_command_id(hatchet, kind=kind, command_id=command_id)
        if native is None:
            return None
        if native["schedule_id"] != binding.get("logical_schedule_id"):
            raise RuntimeError("Hatchet SDK binding does not match trusted logical schedule ID")
        return {**binding, **native, "command_id": command_id}

    return _reconcile


def run_live_fixture(
    config: Q4LiveConfig,
    *,
    client_factory: Callable[[str, str, str], Any] = _default_client_factory,
    reconciler: Callable[[str, str, dict[str, Any]], dict[str, Any] | None] | None = None,
    now_utc: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute or resume a bounded Q4 live fixture run using an exclusively locked fsynced journal."""
    journal_mod = _journal_module()
    scope = _scope_descriptor(config)

    # Pre-mutation read-only verification of operator & observer capabilities and project scope.
    with client_factory(config.mcp_url, config.operator_token, config.ca_file) as operator:
        op_tools = {row.get("name") for row in _rpc(operator, "tools/list").get("tools", [])}
        if not {"schedule_task", "disable_schedule"} <= op_tools:
            raise RuntimeError("Q4 MCP operator endpoint lacks native schedule operations")

    with client_factory(config.mcp_url, config.observer_token, config.ca_file) as observer:
        obs_tools = {row.get("name") for row in _rpc(observer, "tools/list").get("tools", [])}
        if not {"list_runs", "get_run_status", "get_project"} <= obs_tools:
            raise RuntimeError("Q4 MCP observer endpoint lacks required read-only operations")
        project_info = _call(observer, "get_project", {"project_id": config.project_id})
        if project_info.get("project_id") != config.project_id:
            raise RuntimeError("observer could not verify canonical fixture project scope")
        if project_info.get("state") not in {None, "active"}:
            raise RuntimeError("canonical fixture project is not active")

    if config.journal_file.exists():
        journal = journal_mod.Q4MutationJournal.load(config.journal_file, expected_scope=scope)
    else:
        plan = _dry_run(now_utc())
        task = build_fixture_task(config)
        journal = journal_mod.Q4MutationJournal.create(
            config.journal_file,
            scope=scope,
            task_template=task,
            once_when=plan["one_shot"],
            cron_when=plan["cron"],
            max_retries=config.max_retries,
        )

    with journal:
        common = {
            "project_id": config.project_id,
            "persona": config.persona,
            "task": journal.state["task_template"],
        }
        once_at_str = journal.state["once"]["when"]["at"]

        with client_factory(config.mcp_url, config.operator_token, config.ca_file) as operator:
            try:
                once = _reconcile_schedule_create(
                    operator, journal, "once", common, reconciler=reconciler, principal=config.operator_principal
                )
                cron = _reconcile_schedule_create(
                    operator, journal, "cron", common, reconciler=reconciler, principal=config.operator_principal
                )
                once_id = once["schedule_id"]
                cron_id = cron["schedule_id"]

                if not journal.state["cron"]["replay_verified"]:
                    journal.begin_cron_replay()
                    replay = _call(
                        operator,
                        "schedule_task",
                        {
                            **common,
                            "when": journal.state["cron"]["when"],
                            "request_key": journal.state["cron"]["request_key"],
                        },
                    )
                    journal.record_cron_replayed(replay.get("schedule_id", ""))

                if not journal.state["disable"]["completed"]:
                    journal.set_phase("observing")
                    with client_factory(config.mcp_url, config.observer_token, config.ca_file) as observer:
                        before_disable = _wait_for_occurrences(
                            observer,
                            config.project_id,
                            once_id,
                            cron_id,
                            monotonic() + config.observation_timeout_seconds,
                            monotonic=monotonic,
                            sleep=sleep,
                        )
                    journal.record_evidence(pre_disable_occurrences=before_disable)
                else:
                    before_disable = list(journal.state["evidence"]["pre_disable_occurrences"])

                disabled_at = _reconcile_disable(operator, journal, cron_id, now_utc=now_utc)
                observation_end = _checker().required_observation_end(
                    disabled_at, config.dispatch_deadline_seconds
                )
                journal.set_phase("post_disable_observing")
                after_disable: list[dict[str, Any]] = []
                while True:
                    with client_factory(config.mcp_url, config.observer_token, config.ca_file) as observer:
                        after_disable = _schedule_rows(observer, config.project_id, {once_id, cron_id})
                    remaining = (observation_end - now_utc()).total_seconds()
                    if remaining <= 0:
                        break
                    sleep(min(1.0, max(0.05, remaining)))

                journal.record_evidence(
                    post_disable_occurrences=after_disable,
                    observation_end=observation_end.isoformat().replace("+00:00", "Z"),
                )
                try:
                    native_evidence = json.loads(
                        config.native_evidence_file.read_text(encoding="utf-8")
                    )
                except (OSError, json.JSONDecodeError) as exc:
                    raise RuntimeError("native restart/misfire evidence file is unavailable") from exc

                expected_bindings: dict[str, str] = {}
                if journal.state["once"].get("native_trigger_id"):
                    expected_bindings["once_native_trigger_id"] = journal.state["once"]["native_trigger_id"]
                if journal.state["once"].get("native_command_id"):
                    expected_bindings["once_command_id"] = journal.state["once"]["native_command_id"]
                if journal.state["cron"].get("native_trigger_id"):
                    expected_bindings["cron_native_trigger_id"] = journal.state["cron"]["native_trigger_id"]
                if journal.state["cron"].get("native_command_id"):
                    expected_bindings["cron_command_id"] = journal.state["cron"]["native_command_id"]

                qualified = qualify(
                    after_disable,
                    once_schedule_id=once_id,
                    cron_schedule_id=cron_id,
                    once_at=_utc(once_at_str),
                    disabled_at=disabled_at,
                    observation_end=observation_end,
                    dispatch_deadline_seconds=config.dispatch_deadline_seconds,
                    native_evidence=native_evidence,
                    expected_bindings=expected_bindings or None,
                )
                journal.record_evidence(qualification=qualified)
                return {
                    "mode": "live_fixture",
                    "fixture_only": True,
                    "journal_file": str(config.journal_file),
                    "task_id": journal.state["task_template"]["task_id"],
                    "once_schedule_id": once_id,
                    "cron_schedule_id": cron_id,
                    "once_at": once_at_str,
                    "disable_requested_at": journal.state["disable"].get("requested_at"),
                    "disabled_at": disabled_at.isoformat().replace("+00:00", "Z"),
                    "observation_end": observation_end.isoformat().replace("+00:00", "Z"),
                    "pre_disable_occurrences": before_disable,
                    "occurrences": after_disable,
                    "qualification": qualified,
                    "passed": qualified["passed"],
                }
            except BaseException as original_exc:
                journal.record_error("run_live_fixture", original_exc)
                for unresolved_kind in ("once", "cron"):
                    unresolved = journal.state[unresolved_kind]
                    if unresolved["attempts"] > 0 and unresolved.get("schedule_id") and not unresolved.get("native_command_id"):
                        journal.mark_cleanup_status(
                            "unknown",
                            note=f"{unresolved_kind} native command binding is unresolved; trusted operator lookup required",
                            schedule_id=unresolved["schedule_id"],
                            native_trigger_id=unresolved.get("native_trigger_id"),
                        )
                cron_id = journal.state["cron"].get("schedule_id")
                # If cron create was attempted and all ACKs were lost, attempt read-only reconciliation!
                if not cron_id and journal.state["cron"]["attempts"] > 0:
                    try:
                        recovered = _try_readonly_reconcile(
                            journal, "cron", reconciler, common=common,
                            principal=config.operator_principal, via="readonly_cleanup_reconciler"
                        )
                        if recovered:
                            cron_id = recovered["schedule_id"]
                    except Exception as rec_exc:
                        journal.record_error("cleanup_readonly_reconcile", rec_exc, slot="cron")
                    if not cron_id:
                        journal.mark_cleanup_status(
                            "unknown",
                            note="cron create ACK lost and schedule_id unrecovered; operator read-only reconciliation required",
                        )

                if (
                    cron_id
                    and cron_id in journal.state["created_schedule_ids"]
                    and not journal.state["disable"]["completed"]
                ):
                    if journal.state["disable"]["attempts"] >= journal.state["max_retries"]:
                        journal.mark_cleanup_status(
                            "unknown",
                            note="disable retry budget exhausted; skipping noisy repeat call",
                            schedule_id=cron_id,
                            native_trigger_id=journal.state["cron"].get("native_trigger_id"),
                        )
                    else:
                        journal.mark_cleanup_status(
                            "pending",
                            note="disabling journal-owned cron schedule after failure",
                            schedule_id=cron_id,
                            native_trigger_id=journal.state["cron"].get("native_trigger_id"),
                        )
                        try:
                            _reconcile_disable(operator, journal, cron_id, now_utc=now_utc)
                        except Exception as cleanup_exc:
                            journal.record_error(
                                "cleanup_disable_schedule", cleanup_exc, slot="disable"
                            )
                            journal.mark_cleanup_status(
                                "unknown",
                                note=f"cleanup disable failed: {cleanup_exc}",
                                schedule_id=cron_id,
                                native_trigger_id=journal.state["cron"].get("native_trigger_id"),
                            )
                            if hasattr(original_exc, "add_note"):
                                original_exc.add_note(
                                    f"cleanup also failed to disable cron schedule {cron_id}: {cleanup_exc}"
                                )
                raise


def _live() -> dict[str, Any]:
    config = validate_live_config()
    reconciler = build_default_readonly_reconciler(principal=config.operator_principal)
    if reconciler is None:
        raise RuntimeError(
            "live Q4 mode requires an integrator-injected trusted read-only command binding lookup; "
            "use run_live_fixture(reconciler=...) with the exact operator scope and SDK verification"
        )
    return run_live_fixture(config, reconciler=reconciler)


def main() -> int:
    result = _live() if os.environ.get("AUTONOMY_Q4_FIXTURE_ONLY") == "1" else _dry_run()
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
