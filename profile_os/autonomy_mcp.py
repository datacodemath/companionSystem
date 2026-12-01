"""Domain MCP surface for the isolated Autonomy V1 gateway.

This module deliberately has no Hatchet client. ``AutonomyService`` is the
application boundary that owns PostgreSQL transactions and performs native
Hatchet admission/binding. In particular, a spawned task is an intent; the
service must not turn an HTTP request into a second top-level engine run.
"""

from __future__ import annotations

import base64
import hashlib
import json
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
        "model": {"type": ["string", "null"], "minLength": 1, "maxLength": 128},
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
KEY = {"type": "string", "minLength": 1, "maxLength": 128}
STATE = {"enum": ["accepted", "queued", "running", "waiting", "succeeded", "partial", "blocked", "failed", "cancelling", "cancelled", "uncertain"]}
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
                          "request_key": KEY, "expected_version": {"type": "integer", "minimum": 1}},
          ["project_id", "persona", "task", "request_key"], "Durably admit an authorized root task and return immediately."),
    _tool("spawn_subtask", {"parent_run_id": ID, "persona": ID, "task": TASK_SCHEMA,
                            "depends_on": {"type": "array", "items": ID, "uniqueItems": True},
                            "request_key": KEY},
          ["parent_run_id", "persona", "task", "depends_on", "request_key"], "Record a child intent in the active parent turn."),
    _tool("get_run_status", {"run_id": ID}, ["run_id"], "Read one authorized run status."),
    _tool("list_runs", {"project_id": ID, "root_run_id": ID, "parent_run_id": ID,
                        "state": STATE, "cursor": {"type": "string", "minLength": 1},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 100}},
          ["project_id"], "List scoped runs with a snapshot cursor."),
    _tool("get_result", {"run_id": ID, "digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"}},
          ["run_id"], "Read an authorized terminal result or immutable artifact."),
    _tool("schedule_task", {"project_id": ID, "persona": ID, "task": TASK_SCHEMA,
                            "request_key": KEY, "when": WHEN},
          ["project_id", "persona", "task", "request_key", "when"], "Create a native Hatchet one-time or UTC cron trigger."),
    _tool("get_metrics", {"project_id": ID, "run_id": ID, "task_id": ID, "model": ID,
                          "provider": ID, "group_by": {"type": "array", "items": {"enum": ["task_id", "project_id", "model", "provider"]}, "uniqueItems": True}},
          ["project_id"], "Read project-scoped execution and provider metrics."),
    _tool("cancel_run", {"run_id": ID, "request_key": KEY}, ["run_id", "request_key"],
          "Request cancellation of a run subtree and report cleanup once confirmed."),
    _tool("disable_schedule", {"schedule_id": ID, "request_key": KEY}, ["schedule_id", "request_key"],
          "Disable a native schedule and prevent future admissions."),
    _tool("get_project", {"project_id": ID, "version": {"type": "integer", "minimum": 1}},
          ["project_id"], "Read an authorized project checkpoint version."),
    _tool("checkpoint_project", {"project_id": ID, "expected_version": {"type": "integer", "minimum": 1},
                                 "checkpoint": {"type": "object"}, "open_questions": {"type": "array", "items": {"type": "string"}},
                                 "next_action": {"type": "string"}, "state": {"enum": ["active", "complete", "blocked"]},
                                 "artifact_refs": {"type": "array", "items": ID}, "request_key": KEY},
          ["project_id", "expected_version", "checkpoint", "open_questions", "next_action", "state", "artifact_refs", "request_key"],
          "Compare-and-swap a versioned project checkpoint."),
]
AUTONOMY_TOOL_NAMES = frozenset(t["name"] for t in AUTONOMY_TOOLS)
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
                    task: TaskInput, request_key: str, expected_version: int | None) -> dict: ...
    def spawn_subtask(self, principal_id: str, parent_run_id: str, persona: str,
                      task: TaskInput, depends_on: list[str], request_key: str,
                      turn_capability: str | None) -> dict: ...
    def get_run_status(self, principal_id: str, run_id: str) -> dict: ...
    def list_runs(self, principal_id: str, **filters: Any) -> dict: ...
    def get_result(self, principal_id: str, run_id: str, digest: str | None) -> dict: ...
    def schedule_task(self, principal_id: str, project_id: str, persona: str,
                      task: TaskInput, when: dict, request_key: str) -> dict: ...
    def get_metrics(self, principal_id: str, **filters: Any) -> dict: ...
    def cancel_run(self, principal_id: str, run_id: str, request_key: str) -> dict: ...
    def disable_schedule(self, principal_id: str, schedule_id: str, request_key: str) -> dict: ...
    def get_project(self, principal_id: str, project_id: str, version: int | None = None) -> dict: ...
    def checkpoint_project(self, principal_id: str, **arguments: Any) -> dict: ...


@dataclass
class AutonomyMCPGateway:
    service: AutonomyService
    task_input_model: Any = CanonicalTaskInput
    # Capability supplied by trusted per-turn tool broker, never MCP arguments.
    turn_capability: Callable[[str, str], str | None] = lambda _principal, _parent: None

    def call(self, principal_id: str, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name not in AUTONOMY_TOOL_NAMES:
            raise GatewayError("invalid_input", "unknown autonomy operation")
        errors = sorted(_VALIDATORS[name].iter_errors(arguments), key=lambda e: list(e.path))
        if errors:
            raise GatewayError("invalid_input", errors[0].message)
        args = dict(arguments)
        if "task" in args:
            if self.task_input_model is None:
                raise GatewayError("unavailable", "pinned canonical TaskInput model is not configured")
            try:
                task = self.task_input_model.model_validate(args["task"])
            except ValidationError as exc:
                raise GatewayError("invalid_input", "task does not satisfy canonical TaskInput") from exc
            args["task"] = task
        if name == "submit_task":
            if args["task"].parent_id is not None:
                raise GatewayError("invalid_input", "root TaskInput.parent_id must be null")
            self.service.authorize(principal_id, args["project_id"], "submit", args["persona"])
            return self.service.submit_task(principal_id, args["project_id"], args["persona"],
                                            args["task"], args["request_key"], args.get("expected_version"))
        if name == "spawn_subtask":
            if not args["task"].parent_id:
                raise GatewayError("invalid_input", "child TaskInput.parent_id is required")
            capability = self.turn_capability(principal_id, args["parent_run_id"])
            if capability is None:
                raise GatewayError("expired_capability", "no active turn capability for this parent")
            return self.service.spawn_subtask(principal_id, args["parent_run_id"], args["persona"],
                                              args["task"], args["depends_on"], args["request_key"], capability)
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
            return self.service.get_run_status(principal_id, args["run_id"])
        if name == "list_runs":
            self.service.authorize(principal_id, args["project_id"], "read")
            return self.service.list_runs(principal_id, **args)
        if name == "get_result":
            return self.service.get_result(principal_id, args["run_id"], args.get("digest"))
        if name == "cancel_run":
            return self.service.cancel_run(principal_id,args["run_id"],args["request_key"])
        if name == "disable_schedule":
            return self.service.disable_schedule(principal_id,args["schedule_id"],args["request_key"])
        if name == "get_project":
            self.service.authorize(principal_id,args["project_id"],"read")
            return self.service.get_project(principal_id,args["project_id"],args.get("version"))
        if name == "checkpoint_project":
            self.service.authorize(principal_id,args["project_id"],"checkpoint")
            return self.service.checkpoint_project(principal_id,**args)
        self.service.authorize(principal_id, args["project_id"], "metrics")
        return self.service.get_metrics(principal_id, **args)
