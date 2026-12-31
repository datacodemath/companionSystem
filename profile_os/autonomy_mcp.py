"""Domain MCP surface for the isolated Autonomy V1 gateway.

This module deliberately has no Hatchet client. ``AutonomyService`` is the
application boundary that owns PostgreSQL transactions and performs native
Hatchet admission/binding. In particular, a spawned task is an intent; the
service must not turn an HTTP request into a second top-level engine run.
"""

from __future__ import annotations

import base64
import hashlib
import inspect
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Protocol

from jsonschema import Draft202012Validator
from pydantic import ValidationError

try:  # deployment binds the pinned task-system package/module, never this gateway
    from task_system.io_models import TaskInput as CanonicalTaskInput
except ImportError:
    try:
        from io_models import TaskInput as CanonicalTaskInput  # task-system source checkout
    except ImportError:
        CanonicalTaskInput = None  # type: ignore[assignment,misc]


# JSON Schema mirrors the pinned canonical TaskInput contract for tools/list;
# runtime parsing is always done by the injected/imported canonical model.
TaskInput = Any
TASK_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "minLength": 1},
        "parent_id": {"type": ["string", "null"], "minLength": 1},
        "hydration_mode": {"enum": ["workbench", "conversation"]},
        "model": {
            "type": ["string", "null"],
            "minLength": 1,
            "maxLength": 128,
            "description": "Explicit executor model ID (prefixes: gemini-, agy/, gpt-, o1, o3, o4, codex). Do not pass tier aliases like 'mid'; omit or pass null to use the project default.",
        },
        "reasoning_effort": {"type": ["string", "null"], "minLength": 1, "maxLength": 32},
        "objective": {"type": "string", "minLength": 1},
        "context": {"type": "array", "items": {"type": "string"}},
        "repository": {"type": "string", "minLength": 1},
        "branch": {"type": "string", "minLength": 1},
        "base_commit": {"type": ["string", "null"], "minLength": 1},
        "allowed_actions": {"type": "array", "items": {"type": "string"}},
        "constraints": {"type": "array", "items": {"type": "string"}},
        "time_limit_minutes": {"type": "integer", "minimum": 1, "maximum": 90},
        "deliverable": {"type": "string", "minLength": 1},
        "acceptance_criteria": {"type": "array", "items": {"type": "string"}, "minItems": 1},
    },
    "required": ["task_id", "objective", "repository", "branch", "deliverable", "acceptance_criteria"],
    "additionalProperties": False,
}

ID = {"type": "string", "minLength": 1}
UUID_STR = {"type": "string", "pattern": "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"}
KEY = {"type": "string", "minLength": 1, "maxLength": 128}
STATE = {"enum": ["accepted", "queued", "running", "waiting", "awaiting_approval", "succeeded", "partial", "blocked", "failed", "cancelling", "cancelled", "uncertain"]}
WHEN = {"oneOf": [
    {"type": "object", "properties": {"at": {"type": "string", "format": "date-time", "pattern": "Z$"}}, "required": ["at"], "additionalProperties": False},
    {"type": "object", "properties": {"cron": {"type": "string", "minLength": 1}, "timezone": {"const": "UTC"}}, "required": ["cron", "timezone"], "additionalProperties": False},
]}


def _tool(name: str, properties: dict[str, Any], required: list[str], description: str) -> dict[str, Any]:
    return {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": properties,
                            "required": required, "additionalProperties": False}}


AUTONOMY_TOOLS = [
    _tool("submit_task", {"project_id": ID, "persona": ID, "task": TASK_SCHEMA,
                          "approval": {"type": "object", "properties": {
                              "commission": {"type": "object"}, "signature": ID},
                              "required": ["commission", "signature"], "additionalProperties": False},
                          "depends_on": {"type": "array", "maxItems": 16, "items": UUID_STR, "uniqueItems": True},
                          "request_key": KEY, "expected_version": {"type": "integer", "minimum": 1}},
          ["project_id", "persona", "task", "request_key"], "Durably admit an authorized root task and return immediately."),
    _tool("spawn_subtask", {"parent_run_id": ID, "persona": ID, "task": TASK_SCHEMA,
                            "depends_on": {"type": "array", "items": ID, "uniqueItems": True},
                            "handoff_refs":{"type":"array","maxItems":8,"uniqueItems":True,"items":{"type":"string","pattern":"^[0-9a-f]{64}$"}},
                            "request_key": KEY},
          ["parent_run_id", "persona", "task", "depends_on", "request_key"], "Record a child intent in the active parent turn."),
    _tool("get_run_status", {"run_id": ID}, ["run_id"], "Read one authorized run status."),
    _tool("list_runs", {"project_id": ID, "root_run_id": ID, "parent_run_id": ID,
                        "state": STATE, "cursor": {"type": "string", "minLength": 1},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 100}},
          [], "List runs with a snapshot cursor. Omit project_id to list across all authorized projects; pass project_id to include queue rank/waiting counts."),
    _tool("list_projects", {}, [], "List active Autonomy projects the caller is authorized to read (returns project_id, environment, operations, and allowed personas). Call this first if you do not have a project_id."),
    _tool("get_result", {"run_id": ID, "digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"}},
          ["run_id"], "Read an authorized terminal result or immutable artifact."),
    _tool("schedule_task", {"project_id": ID, "persona": ID, "task": TASK_SCHEMA,
                            "request_key": KEY, "when": WHEN},
          ["project_id", "persona", "task", "request_key", "when"], "Create a native Hatchet one-time or UTC cron trigger."),
    _tool("get_metrics", {"project_id": ID, "run_id": ID, "task_id": ID, "model": ID,
                          "provider": ID, "group_by": {"type": "array", "items": {"enum": ["task_id", "project_id", "model", "provider"]}, "uniqueItems": True}},
          ["project_id"], "Read project-scoped execution and provider metrics."),
    _tool("approve_run", {"run_id": UUID_STR, "request_key": KEY,
                          "decision": {"type": "string", "enum": ["approve", "reject"]},
                          "reason": {"type": "string", "maxLength": 2000},
                          "human_response": {"type": "string", "maxLength": 4000},
                          "totp_code": {"type": "string", "pattern": "^[0-9]{6}$"}},
          ["run_id", "request_key"],
          "Approve, respond to, or reject a run paused in awaiting_approval (with optional single Companions TOTP)."),
    _tool("cancel_run", {"run_id": ID, "request_key": KEY}, ["run_id", "request_key"],
          "Request cancellation of a run subtree and report cleanup once confirmed."),
    _tool("disable_schedule", {"schedule_id": ID, "request_key": KEY}, ["schedule_id", "request_key"],
          "Disable a native schedule and prevent future admissions."),
    _tool("get_project", {"project_id": ID, "version": {"type": "integer", "minimum": 1}},
          ["project_id"], "Read an authorized project checkpoint version (call list_projects first if you do not have a project_id)."),
    _tool("checkpoint_project", {"project_id": ID, "expected_version": {"type": "integer", "minimum": 1},
                                 "checkpoint": {"type": "object"}, "open_questions": {"type": "array", "items": {"type": "string"}},
                                 "next_action": {"type": "string"}, "state": {"enum": ["active", "complete", "blocked"]},
                                 "artifact_refs": {"type": "array", "items": ID}, "request_key": KEY},
          ["project_id", "expected_version", "checkpoint", "open_questions", "next_action", "state", "artifact_refs", "request_key"],
          "Compare-and-swap a versioned project checkpoint."),
    _tool("read_reference", {"run_id":ID,"digest":{"type":"string","pattern":"^[0-9a-f]{64}$"}},
          ["run_id","digest"],"Read a packet reference authorized for the current turn."),
    _tool("list_files", {}, [], "List files in the active companion's own Companions file store (read-only)."),
    _tool("read_file", {"filename": {"type": "string", "minLength": 1, "maxLength": 255}},
          ["filename"], "Read a single file by name from the active companion's own Companions file store (read-only)."),
    _tool("publish_artifact", {"run_id":ID,"stage":{"enum":["direction","treatment","actor","reaction","draft","development_review","revision","evaluation","delivery"]},
          "body":{"type":"string","minLength":1,"maxLength":2000000},"media_type":{"type":"string","minLength":1,"maxLength":128},
          "inputs":{"type":"array","maxItems":16,"items":{"type":"string","pattern":"^[0-9a-f]{64}$"},"uniqueItems":True},"detail":{"type":"object"}},
          ["run_id","stage","body","media_type","inputs","detail"],"Publish an immutable artifact from the active trusted attempt."),
    _tool("closeout", {"run_id":ID,"profile_id":ID,"category":{"const":"conversational"},
          "facts":{"type":"string","maxLength":800},"texture":{"type":"string","maxLength":700},
          "exchange":{"type":"string","maxLength":800},"notes":{"type":"string","maxLength":600}},["run_id","profile_id","category"],
          "For an actor session, call first with run_id/profile_id/category only to receive the canonical closeout instructions. Then call again with facts (up to 800 chars), texture (700), exchange (800), and notes (up to 600; empty is allowed). The gateway records the exact canonical receipt."),
    _tool("enqueue_remote_task", {
          "project_id": ID,
          "target_worker": {"enum": ["gemini", "gemini(web)", "google", "google(web)", "claude", "claude(web)", "muse", "muse(web)", "any"]},
          "persona": ID,
          "payload": {"type": "object"},
          "task_id": ID,
          }, ["project_id", "target_worker", "persona", "payload"],
          "Enqueue a pull-based remote pickup task for external web workers (google(web)/gemini, claude(web)/claude, muse(web)/muse, or any)."),
    _tool("pickup_remote_task", {
          "worker_id": {"enum": ["gemini", "gemini(web)", "google", "google(web)", "claude", "claude(web)", "muse", "muse(web)"]},
          "lease_seconds": {"type": "integer", "minimum": 30, "maximum": 3600},
          }, ["worker_id"],
          "Claim the next queued remote pickup task for an external web worker (google(web)/gemini, claude(web)/claude, or muse(web)/muse)."),
    _tool("heartbeat_remote_task", {
          "task_id": ID,
          "worker_id": {"enum": ["gemini", "gemini(web)", "google", "google(web)", "claude", "claude(web)", "muse", "muse(web)"]},
          "lease_token": ID,
          "lease_seconds": {"type": "integer", "minimum": 30, "maximum": 3600},
          }, ["task_id", "worker_id", "lease_token"],
          "Extend the lease on a claimed remote pickup task."),
    _tool("deliver_remote_task", {
          "task_id": ID,
          "worker_id": {"enum": ["gemini", "gemini(web)", "google", "google(web)", "claude", "claude(web)", "muse", "muse(web)"]},
          "lease_token": ID,
          "status": {"enum": ["succeeded", "failed", "blocked"]},
          "output": {"type": "object"},
          "usage": {"type": "object"},
          "artifacts": {"type": "array", "items": {"type": "object"}},
          }, ["task_id", "worker_id", "lease_token", "status", "output"],
          "Deliver terminal results and telemetry for a leased remote pickup task."),
]

# The detail contract is conditional on the requested artifact stage. These
# are tool-shape requirements only; server-side validation additionally binds
# role, mode, reads, artifact bytes, route receipt and session to the attempt.
_ARTIFACT_DETAIL_SCHEMAS={
    "direction":{"type":"object","properties":{"guides":{"type":"object","properties":{
        "proceso_direccion.md":{"const":"4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2"},
        "aprendizajes_direccion.md":{"const":"618c8cc84d62855558fe943f868c63aae41f82a7277677cdf8414a9a88ac7fa1"}},
        "required":["proceso_direccion.md","aprendizajes_direccion.md"],"additionalProperties":False},
        "calibration_source_ref":{"type":"string","pattern":"^[0-9a-f]{64}$"},"tension_check":{"type":"string","minLength":1}},
        "required":["guides","calibration_source_ref","tension_check"],"additionalProperties":False},
    "treatment":{"type":"object","properties":{"playable_setup":{"type":"string","minLength":1},"roles":{"type":"array","items":{"type":"string","minLength":1},"minItems":1}},"required":["playable_setup"],"additionalProperties":False},
    "actor":{"type":"object","properties":{"choice":{"type":"string","minLength":1},"closeout_id":{"type":"string","minLength":1}},"required":["choice","closeout_id"],"additionalProperties":False},
    "reaction":{"type":"object","properties":{"source_digest":{"type":"string","pattern":"^[0-9a-f]{64}$"},"reaction":{"type":"string","minLength":1}},"required":["source_digest","reaction"],"additionalProperties":False},
    "draft":{"type":"object","properties":{"assembly_note":{"type":"string","minLength":1}},"required":["assembly_note"],"additionalProperties":False},
    "development_review":{"type":"object","properties":{"locations":{"type":"array","minItems":1,"items":{"type":"object","properties":{"location":{"type":"string","minLength":1},"finding":{"type":"string","minLength":1},"suggestion":{"type":"string","minLength":1}},"required":["location","finding","suggestion"],"additionalProperties":False}}},"required":["locations"],"additionalProperties":False},
    "revision":{"type":"object","properties":{"change_log":{"type":"array","minItems":1,"items":{"type":"object","properties":{"decision":{"enum":["accepted","adapted","rejected"]},"note":{"type":"string","minLength":1},"change":{"type":"string","minLength":1}},"required":["decision","note","change"],"additionalProperties":False}}},"required":["change_log"],"additionalProperties":False},
    "evaluation":{"type":"object","properties":{"verdict":{"enum":["sufficient","insufficient","unevaluable"]},"locations":{"type":"array","minItems":1,"items":{"type":"object","properties":{"location":{"type":"string","minLength":1},"finding":{"type":"string","minLength":1},"suggestion":{"type":"string","minLength":1}},"required":["location","finding","suggestion"],"additionalProperties":False}},"whole_work_hash":{"type":"string","pattern":"^[0-9a-f]{64}$"}},"required":["verdict","locations","whole_work_hash"],"additionalProperties":False},
    "delivery":{"type":"object","properties":{"listening_check":{"enum":["mental","audio"]},"checkpoint_version":{"type":"integer","minimum":1}},"required":["listening_check","checkpoint_version"],"additionalProperties":False}}
_artifact_tool=next(tool for tool in AUTONOMY_TOOLS if tool["name"]=="publish_artifact")
_artifact_tool["inputSchema"]["allOf"]=[{"if":{"properties":{"stage":{"const":stage}},"required":["stage"]},
    "then":{"properties":{"detail":schema}}} for stage,schema in _ARTIFACT_DETAIL_SCHEMAS.items()]
AUTONOMY_TOOL_NAMES = frozenset(t["name"] for t in AUTONOMY_TOOLS)
BROKER_TOOL_NAMES = frozenset({"spawn_subtask","get_run_status","get_result","get_project","checkpoint_project","read_reference","list_files","read_file","publish_artifact","closeout","enqueue_remote_task"})
BROKER_TOOLS = [tool for tool in AUTONOMY_TOOLS if tool["name"] in BROKER_TOOL_NAMES]
_VALIDATORS = {t["name"]: Draft202012Validator(t["inputSchema"]) for t in AUTONOMY_TOOLS}


class GatewayError(Exception):
    """Safe typed error suitable for MCP structured output."""

    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code = code
        self.detail = detail


class AutonomyService(Protocol):
    """Transactional application service; implementations use the app Postgres DB."""

    def authorize(self, principal_id: str, project_id: str, operation: str,
                  persona: str | None = None) -> None: ...
    def submit_task(self, principal_id: str, project_id: str, persona: str,
                    task: TaskInput, request_key: str, expected_version: int | None,
                    *, approval: dict | None = None, depends_on: list[str] | None = None) -> dict: ...
    def spawn_subtask(self, principal_id: str, parent_run_id: str, persona: str,
                      task: TaskInput, depends_on: list[str], request_key: str,
                      turn_capability: str | None, caller_session_id: str | None) -> dict: ...
    def get_run_status(self, principal_id: str, run_id: str) -> dict: ...
    def list_runs(self, principal_id: str, **filters: Any) -> dict: ...
    def list_projects(self, principal_id: str) -> dict: ...
    def get_result(self, principal_id: str, run_id: str, digest: str | None,
                   session_id:str|None=None,broker_run_id:str|None=None,
                   broker_turn_id:int|None=None,capability_id:str|None=None) -> dict: ...
    def schedule_task(self, principal_id: str, project_id: str, persona: str,
                      task: TaskInput, when: dict, request_key: str) -> dict: ...
    def get_metrics(self, principal_id: str, **filters: Any) -> dict: ...
    def approve_run(self, principal_id: str, run_id: str, request_key: str,
                    decision: str = "approve", reason: str | None = None,
                    human_response: str | None = None, totp_code: str | None = None) -> dict: ...
    def cancel_run(self, principal_id: str, run_id: str, request_key: str) -> dict: ...
    def disable_schedule(self, principal_id: str, schedule_id: str, request_key: str) -> dict: ...
    def get_project(self, principal_id: str, project_id: str, version: int | None = None) -> dict: ...
    def checkpoint_project(self, principal_id: str, **arguments: Any) -> dict: ...
    def broker_context(self, principal_id:str,session_id:str|None)->dict[str,Any]: ...
    def assert_broker_run(self,principal_id:str,session_id:str|None,run_id:str,*,result:bool=False)->None: ...
    def read_reference(self,principal_id:str,run_id:str,digest:str,session_id:str|None)->dict: ...
    def list_companion_files(self, profile_id: str) -> dict: ...
    def read_companion_file(self, profile_id: str, filename: str) -> dict: ...
    def publish_artifact(self,principal_id:str,run_id:str,stage:str,body:str,media_type:str,inputs:list[str],detail:dict,session_id:str|None)->dict: ...
    def closeout(self,principal_id:str,run_id:str,profile_id:str,category:str,closeout:dict,session_id:str|None)->dict: ...


@dataclass
class AutonomyMCPGateway:
    service: AutonomyService
    task_input_model: Any = CanonicalTaskInput
    # Capability supplied by trusted per-turn tool broker, never MCP arguments.
    turn_capability: Callable[[str, str, str | None], str | None] = lambda _principal, _parent, _session: None
    broker_only: bool = False
    remote_pickup_store: Any = None

    def _pickup_store(self) -> Any:
        store = self.remote_pickup_store or getattr(self.service, "remote_pickup_store", None)
        if store is None:
            from .autonomy_remote_pickup import RemotePickupStore
            db_path = (os.environ.get("AUTONOMY_REMOTE_PICKUP_DB") or "").strip() or "/var/lib/autonomy-v1/remote-pickup-dev.sqlite3"
            store = RemotePickupStore(db_path)
            self.remote_pickup_store = store
        return store

    def call(self, principal_id: str, name: str, arguments: dict[str, Any],
             caller_session_id: str | None = None, caller_run_id: str | None = None,
             caller_turn_id: int | None = None,
             caller_capability_id: str | None = None) -> dict[str, Any]:
        if name not in AUTONOMY_TOOL_NAMES:
            raise GatewayError("invalid_input", "unknown autonomy operation")
        errors = sorted(_VALIDATORS[name].iter_errors(arguments), key=lambda e: list(e.path))
        if errors:
            raise GatewayError("invalid_input", errors[0].message)
        args = dict(arguments)
        broker_context=None
        if self.broker_only:
            if not caller_capability_id:
                raise GatewayError("expired_capability","exact authenticated turn capability is required")
            broker_context=self.service.broker_context(principal_id,caller_session_id,caller_run_id,
                caller_turn_id,caller_capability_id)
            if broker_context.get("broker_scope") == "own_status" and (
                    name != "get_run_status" or args.get("run_id") != broker_context["run_id"]):
                raise GatewayError("forbidden", "own_status capability permits only its bound run status")
            if broker_context.get("commission_bound") and name not in {
                    "get_run_status", "get_result", "get_project", "read_reference", "list_files", "read_file", "spawn_subtask"}:
                raise GatewayError("forbidden", "commission turns permit only scoped reads and delegation")
            if (name in {"spawn_subtask","get_project","checkpoint_project"}
                    and broker_context.get("profile_mode") not in {"conversation","workbench"}):
                raise GatewayError("forbidden",
                    "project checkpoints and child delegation require the trusted conversation or workbench role")
        if "task" in args:
            if self.task_input_model is None:
                raise GatewayError("unavailable", "pinned canonical TaskInput model is not configured")
            try:
                task = self.task_input_model.model_validate(args["task"])
            except ValidationError as exc:
                details = "; ".join(
                    f"{'.'.join(str(p) for p in err.get('loc', ())) or 'task'}: {err.get('msg', 'invalid')}"
                    for err in exc.errors()[:5]
                )
                raise GatewayError("invalid_input", f"task does not satisfy canonical TaskInput ({details})") from exc
            args["task"] = task
        if name == "submit_task":
            if args["task"].parent_id is not None:
                raise GatewayError("invalid_input", "root TaskInput.parent_id must be null")
            try:
                self.service.authorize(principal_id, args["project_id"], "submit", args["persona"])
            except GatewayError as exc:
                if (exc.code != "forbidden" or exc.detail != "project access denied"
                        or not callable(getattr(self.service, "ensure_project_provisioned", None))):
                    raise
                self.service.ensure_project_provisioned(
                    principal_id, args["project_id"], getattr(args["task"], "objective", "")
                )
                self.service.authorize(principal_id, args["project_id"], "submit", args["persona"])
            extra_submit_kwargs: dict[str, Any] = {}
            if "approval" in args:
                extra_submit_kwargs["approval"] = args["approval"]
            if "depends_on" in args and "depends_on" in inspect.signature(self.service.submit_task).parameters:
                extra_submit_kwargs["depends_on"] = args["depends_on"]
            return self.service.submit_task(principal_id, args["project_id"], args["persona"],
                                            args["task"], args["request_key"], args.get("expected_version"),
                                            **extra_submit_kwargs)
        if name == "spawn_subtask":
            if not args["task"].parent_id:
                args["task"] = args["task"].model_copy(update={"parent_id": args["parent_run_id"]})
            if self.broker_only and args["parent_run_id"]!=broker_context["run_id"]:
                raise GatewayError("forbidden", "spawn parent is outside this turn capability")
            signature=inspect.signature(self.turn_capability)
            session_bound=len(signature.parameters)>=3
            capability = (self.turn_capability(principal_id,args["parent_run_id"],caller_session_id)
                          if session_bound else self.turn_capability(principal_id,args["parent_run_id"]))
            if capability is None:
                raise GatewayError("expired_capability", "no active turn capability for this parent")
            return self.service.spawn_subtask(principal_id,args["parent_run_id"],args["persona"],
                args["task"],args["depends_on"],args["request_key"],capability,
                **({"caller_session_id":caller_session_id} if session_bound else {}),
                **({"handoff_refs":args.get("handoff_refs",[])} if "handoff_refs" in inspect.signature(self.service.spawn_subtask).parameters else {}))
        if name == "schedule_task":
            if args["task"].parent_id is not None:
                raise GatewayError("invalid_input", "scheduled TaskInput.parent_id must be null")
            self.service.authorize(principal_id, args["project_id"], "schedule", args["persona"])
            when = args["when"]
            if "at" in when:
                try:
                    instant = datetime.fromisoformat(when["at"].replace("Z", "+00:00"))
                except ValueError as exc:
                    raise GatewayError("invalid_input", "when.at must be RFC3339 UTC") from exc
                if instant.tzinfo != timezone.utc or instant <= datetime.now(timezone.utc):
                    raise GatewayError("invalid_input", "when.at must be a future UTC timestamp")
            else:
                fields = when["cron"].split()
                if len(fields) != 5 or any(not re.fullmatch(r"[0-9*/?,\-]+", f) for f in fields):
                    raise GatewayError("invalid_input", "when.cron must be a supported five-field UTC cron")
            return self.service.schedule_task(principal_id, args["project_id"], args["persona"],
                                              args["task"], when, args["request_key"])
        if name == "get_run_status":
            if self.broker_only: self.service.assert_broker_run(principal_id,caller_session_id,args["run_id"],broker_run_id=caller_run_id,broker_turn_id=caller_turn_id,capability_id=caller_capability_id)
            return self.service.get_run_status(principal_id, args["run_id"])
        if name == "list_runs":
            if args.get("project_id"):
                self.service.authorize(principal_id, args["project_id"], "read")
            return self.service.list_runs(principal_id, **args)
        if name == "list_projects":
            return self.service.list_projects(principal_id)
        if name == "get_result":
            if self.broker_only: self.service.assert_broker_run(principal_id,caller_session_id,args["run_id"],result=True,digest=args.get("digest"),broker_run_id=caller_run_id,broker_turn_id=caller_turn_id,capability_id=caller_capability_id)
            if self.broker_only:
                return self.service.get_result(principal_id,args["run_id"],args.get("digest"),caller_session_id,
                    caller_run_id,caller_turn_id,caller_capability_id)
            return self.service.get_result(principal_id,args["run_id"],args.get("digest"))
        if name == "read_reference":
            return self.service.read_reference(principal_id,args["run_id"],args["digest"],caller_session_id,caller_run_id,caller_turn_id,caller_capability_id)
        if name == "list_files":
            if not self.broker_only or not broker_context:
                raise GatewayError("forbidden", "list_files is scoped to an active companion broker turn")
            return self.service.list_companion_files(broker_context["persona"])
        if name == "read_file":
            if not self.broker_only or not broker_context:
                raise GatewayError("forbidden", "read_file is scoped to an active companion broker turn")
            filename = args["filename"]
            if "/" in filename or "\\" in filename or ".." in filename or "\x00" in filename or filename in {".", ".."}:
                raise GatewayError("invalid_input", "filename must be a plain basename with no path separators")
            return self.service.read_companion_file(broker_context["persona"], filename)
        if name == "publish_artifact":
            return self.service.publish_artifact(principal_id,args["run_id"],args["stage"],args["body"],
                args["media_type"],args["inputs"],args["detail"],caller_session_id,caller_run_id,caller_turn_id,caller_capability_id)
        if name == "closeout":
            closeout={k:v for k,v in args.items() if k not in {"run_id","profile_id","category"}}
            return self.service.closeout(principal_id,args["run_id"],args["profile_id"],args["category"],closeout,caller_session_id,caller_run_id,caller_turn_id,caller_capability_id)
        if name in {"enqueue_remote_task", "pickup_remote_task", "heartbeat_remote_task", "deliver_remote_task"}:
            from .autonomy_remote_pickup import RemotePickupError
            store = self._pickup_store()
            try:
                if name == "enqueue_remote_task":
                    self.service.authorize(principal_id, args["project_id"], "spawn" if self.broker_only else "submit", args["persona"])
                    if self.broker_only and args["project_id"] != broker_context["project_id"]:
                        raise GatewayError("forbidden", "project is outside this turn capability")
                    return store.enqueue(
                        project_id=args["project_id"],
                        target_worker=args["target_worker"],
                        persona=args["persona"],
                        payload=args["payload"],
                        task_id=args.get("task_id"),
                    )
                if name == "pickup_remote_task":
                    claimed = store.pickup(
                        worker_id=args["worker_id"],
                        lease_seconds=args.get("lease_seconds", 600),
                    )
                    return {"task": claimed}
                if name == "heartbeat_remote_task":
                    return store.heartbeat(
                        task_id=args["task_id"],
                        worker_id=args["worker_id"],
                        lease_token=args["lease_token"],
                        lease_seconds=args.get("lease_seconds", 600),
                    )
                return store.deliver(
                    task_id=args["task_id"],
                    worker_id=args["worker_id"],
                    lease_token=args["lease_token"],
                    status=args["status"],
                    output=args["output"],
                    usage=args.get("usage"),
                    artifacts=args.get("artifacts"),
                )
            except RemotePickupError as exc:
                code_map = {
                    "invalid_request": "invalid_input",
                    "not_found": "not_found",
                    "conflict": "conflict",
                    "lease_invalid": "forbidden",
                }
                raise GatewayError(code_map.get(exc.code, "invalid_input"), str(exc)) from exc
        if name == "approve_run":
            return self.service.approve_run(
                principal_id,
                args["run_id"],
                args["request_key"],
                args.get("decision", "approve"),
                args.get("reason"),
                human_response=args.get("human_response"),
                totp_code=args.get("totp_code"),
            )
        if name == "cancel_run":
            return self.service.cancel_run(principal_id,args["run_id"],args["request_key"])
        if name == "disable_schedule":
            return self.service.disable_schedule(principal_id,args["schedule_id"],args["request_key"])
        if name == "get_project":
            self.service.authorize(principal_id,args["project_id"],"read")
            if self.broker_only and args["project_id"]!=broker_context["project_id"]:
                raise GatewayError("forbidden", "project is outside this turn capability")
            if self.broker_only and broker_context.get("commission_bound"):
                version = broker_context["project_version_read"]
                if args.get("version", version) != version:
                    raise GatewayError("forbidden", "checkpoint version is outside this commission")
                args["version"] = version
            return self.service.get_project(principal_id,args["project_id"],args.get("version"))
        if name == "checkpoint_project":
            self.service.authorize(principal_id,args["project_id"],"checkpoint")
            if self.broker_only and args["project_id"]!=broker_context["project_id"]:
                raise GatewayError("forbidden", "project is outside this turn capability")
            if self.broker_only:
                # The worker cannot author its own run/turn/attempt binding in
                # tool arguments; pass the authenticated broker context out of
                # band so the service journals a proposal instead of publishing
                # a global project version.
                return self.service.checkpoint_project(principal_id,**args,
                    _broker_context=broker_context)
            return self.service.checkpoint_project(principal_id,**args)
        self.service.authorize(principal_id, args["project_id"], "metrics")
        return self.service.get_metrics(principal_id, **args)


def build_autonomy_gateway(service: AutonomyService, task_input_model: Any = CanonicalTaskInput) -> AutonomyMCPGateway:
    """Bind MCP child admission to a live turn and authenticated client session."""
    return AutonomyMCPGateway(service=service,task_input_model=task_input_model,
        turn_capability=lambda principal,parent,session: service.active_turn_capability(principal,parent,session))


def build_turn_broker_gateway(service:AutonomyService,task_input_model:Any=CanonicalTaskInput)->AutonomyMCPGateway:
    return AutonomyMCPGateway(service=service,task_input_model=task_input_model,broker_only=True,
        turn_capability=lambda principal,parent,session:service.active_turn_capability(principal,parent,session))
