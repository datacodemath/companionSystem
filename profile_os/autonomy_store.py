"""PostgreSQL application ledger for Autonomy V1.

Hatchet owns execution history; this database owns project scope, idempotent
admission, logical/native bindings, immutable results and continuity. Use a
dedicated database/service role and a psycopg connection factory configured
with ``dict_row``. No Hatchet tables are read or written here.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import uuid
from pathlib import Path
from datetime import datetime, timezone, timedelta
from typing import Any, Callable

from .autonomy_catalog import load_public_companion_catalog
from .autonomy_maintenance import (
    SCHEMA as MAINTENANCE_SCHEMA, install_compatibility_guards, read_fence, require_open,
)
from .autonomy_mcp import GatewayError, TaskInput
from .autonomy_checkpoint import CommitTurnOutcome, proposal_hash
from .autonomy_commission import (CODEX_PROVIDER_DESTINATIONS, DELEGATE, ENGINEERING, PUBLISH, V2, may_publish,
                                  PRIVATE_BROKER_URL, Commission, authorize_child,
                                  authorize_task, is_unattended_feature_branch,
                                  reject_unsigned_protected_task, verify_root)

_LOGGER = logging.getLogger(__name__)
from .autonomy_interaction import (
    project_allows_route,
    build_decision_payload,
    build_pause_payload,
    default_grant_operations,
    default_project_route_policy,
    is_human_approved,
    is_privileged_approved,
    is_totp_already_verified,
    is_valid_project_id,
    persona_allowed,
    verify_companions_totp,
)
from .autonomy_status import NativeStatusObserver, project_queue, selected_observed_worker


def _contains_nul(value: Any) -> bool:
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, dict):
        return any(_contains_nul(k) or _contains_nul(v) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return any(_contains_nul(item) for item in value)
    return False


SCHEMA = """
CREATE TABLE IF NOT EXISTS autonomy_projects (
 project_id text PRIMARY KEY, environment text NOT NULL, active boolean NOT NULL DEFAULT true,
 objective text NOT NULL, route_policy jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE autonomy_projects ADD COLUMN IF NOT EXISTS route_policy jsonb NOT NULL DEFAULT '{}';
CREATE TABLE IF NOT EXISTS autonomy_project_grants (
 principal_id text NOT NULL, project_id text NOT NULL REFERENCES autonomy_projects(project_id),
 operations text[] NOT NULL, personas text[] NOT NULL DEFAULT '{}',
 PRIMARY KEY(principal_id,project_id)
);
CREATE TABLE IF NOT EXISTS autonomy_project_versions (
 project_id text NOT NULL REFERENCES autonomy_projects(project_id), version bigint NOT NULL CHECK(version>=1),
 objective text NOT NULL, checkpoint jsonb NOT NULL, open_questions jsonb NOT NULL,
 next_action text NOT NULL, state text NOT NULL CHECK(state IN ('active','complete','blocked')),
 authored_by_run text, artifact_refs jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(project_id,version)
);
CREATE TABLE IF NOT EXISTS autonomy_tasks (
 task_id text PRIMARY KEY, project_id text NOT NULL REFERENCES autonomy_projects(project_id),
 parent_task_id text REFERENCES autonomy_tasks(task_id), persona text NOT NULL,
 canonical_input jsonb NOT NULL, canonical_input_hash char(64) NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS autonomy_runs (
 run_id uuid PRIMARY KEY, task_id text NOT NULL REFERENCES autonomy_tasks(task_id),
 project_id text NOT NULL REFERENCES autonomy_projects(project_id), root_run_id uuid NOT NULL,
 parent_run_id uuid REFERENCES autonomy_runs(run_id), native_run_id text UNIQUE,
 native_parent_run_id text, schedule_id uuid, occurrence_at timestamptz,
 project_version_read bigint NOT NULL, accepted_at timestamptz NOT NULL DEFAULT now(),
 admission_xid xid8,
 started_at timestamptz, finished_at timestamptz, state text NOT NULL,
 priority integer NOT NULL DEFAULT 0, dispatch_seq bigint, failure jsonb,
 human_interaction jsonb,
 receipt_hash char(64), origin text NOT NULL, caller_run_id uuid, spawn_attempt_id uuid,
 turn_capability_id text, spawn_turn integer, intent_state text NOT NULL DEFAULT 'accepted',
 admission_closed boolean NOT NULL DEFAULT false,
 UNIQUE(project_id,run_id),
 UNIQUE(schedule_id,occurrence_at),
 FOREIGN KEY(project_id,project_version_read) REFERENCES autonomy_project_versions(project_id,version),
 FOREIGN KEY(root_run_id) REFERENCES autonomy_runs(run_id) DEFERRABLE INITIALLY DEFERRED
);
ALTER TABLE autonomy_runs ADD COLUMN IF NOT EXISTS human_interaction jsonb;
-- Stable list_runs membership across independently committed page requests.
-- The backfill runs under a table lock so rows inserted during migration are
-- assigned either the migration xid or the default xid, never left NULL.
ALTER TABLE autonomy_runs ADD COLUMN IF NOT EXISTS admission_xid xid8;
LOCK TABLE autonomy_runs IN ACCESS EXCLUSIVE MODE;
UPDATE autonomy_runs SET admission_xid=pg_current_xact_id() WHERE admission_xid IS NULL;
ALTER TABLE autonomy_runs ALTER COLUMN admission_xid SET DEFAULT pg_current_xact_id();
ALTER TABLE autonomy_runs ALTER COLUMN admission_xid SET NOT NULL;
CREATE TABLE IF NOT EXISTS autonomy_dependencies (
 consumer_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), producer_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 result_hash char(64) NOT NULL, consumed_turn integer NOT NULL, PRIMARY KEY(consumer_run_id,producer_run_id,consumed_turn,result_hash)
);
CREATE TABLE IF NOT EXISTS autonomy_turns (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 task_output jsonb NOT NULL, receipt_ref char(64) NOT NULL, output_hash char(64) NOT NULL,
 children jsonb NOT NULL, committed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,turn)
);
CREATE TABLE IF NOT EXISTS autonomy_turn_result_refs (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 producer_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), digest char(64) NOT NULL,
 output_hash char(64) NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,turn,producer_run_id,digest)
);
CREATE TABLE IF NOT EXISTS autonomy_turn_children (
 parent_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 child_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), intent_id text NOT NULL,
 task_id text NOT NULL, PRIMARY KEY(parent_run_id,turn,child_run_id)
);
CREATE TABLE IF NOT EXISTS autonomy_late_turn_receipts (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 task_output jsonb NOT NULL, receipt_ref char(64) NOT NULL, output_hash char(64) NOT NULL,
 reason text NOT NULL, committed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,turn)
);
CREATE TABLE IF NOT EXISTS autonomy_late_results (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), receipt_hash char(64) NOT NULL,
 task_output jsonb NOT NULL, receipt jsonb NOT NULL, receipt_body bytea NOT NULL,
 artifact_digests jsonb NOT NULL, reason text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,receipt_hash), CHECK(octet_length(receipt_body)<=4000000)
);
CREATE TABLE IF NOT EXISTS autonomy_turn_capabilities (
 capability_hash char(64) PRIMARY KEY, principal_id text NOT NULL,
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 session_id text NOT NULL, attempt_id uuid, expires_at timestamptz NOT NULL, committed_at timestamptz,
 broker_scope text NOT NULL DEFAULT 'turn' CHECK (broker_scope IN ('turn','own_status')),
 UNIQUE(run_id,turn)
);
ALTER TABLE autonomy_turn_capabilities ADD COLUMN IF NOT EXISTS session_id text NOT NULL DEFAULT '';
ALTER TABLE autonomy_turn_capabilities ADD COLUMN IF NOT EXISTS attempt_id uuid;
ALTER TABLE autonomy_turn_capabilities ADD COLUMN IF NOT EXISTS broker_scope text NOT NULL DEFAULT 'turn' CHECK (broker_scope IN ('turn','own_status'));
CREATE TABLE IF NOT EXISTS autonomy_commands (
 principal_id text NOT NULL, operation text NOT NULL, request_key text NOT NULL,
 payload_hash char(64) NOT NULL, run_id uuid, schedule_id uuid, binding_state text NOT NULL,
 response jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(principal_id,operation,request_key)
);
CREATE TABLE IF NOT EXISTS autonomy_outbox (
 id bigserial PRIMARY KEY, kind text NOT NULL, entity_id text NOT NULL, payload jsonb NOT NULL,
 state text NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0,
 created_at timestamptz NOT NULL DEFAULT now(), bound_at timestamptz, last_error text,
 UNIQUE(kind,entity_id)
);
CREATE TABLE IF NOT EXISTS autonomy_results (
 run_id uuid PRIMARY KEY REFERENCES autonomy_runs(run_id), task_output jsonb NOT NULL,
 receipt_hash char(64) NOT NULL, receipt jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS autonomy_attempts (
 attempt_id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 attempt_no integer NOT NULL, native_activity_id text, observed_profile text, hydration_mode text,
 canonical_hydration_mode text,
 sandbox_id text, provider_session_id text, requested_route text, effective_route text,
 started_at timestamptz, finished_at timestamptz, cleanup_state text NOT NULL,
 domain_status text, failure_code text, failure_detail text, receipt_hash char(64),
 provider_started boolean NOT NULL DEFAULT false, provider_kind text,
 effective_route_verified boolean NOT NULL DEFAULT false, profile_mode text, hydration_proof jsonb,
 cleanup_verified boolean NOT NULL DEFAULT false, cleanup_proof jsonb,
 provider_pid integer,
 UNIQUE(run_id,turn,attempt_no)
);
CREATE TABLE IF NOT EXISTS autonomy_native_attempt_registrations (
 attempt_id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 turn integer NOT NULL CHECK(turn BETWEEN 0 AND 63),
 attempt_no integer NOT NULL CHECK(attempt_no > 0),
 native_activity_id text NOT NULL UNIQUE, coordinator_run_id text NOT NULL,
 registered_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(run_id,turn,attempt_no)
);
-- Worker checkpoint calls are proposals. They become visible project
-- versions only from the verified turn commit transaction below.
CREATE TABLE IF NOT EXISTS autonomy_checkpoint_candidates (
 candidate_id uuid PRIMARY KEY, project_id text NOT NULL REFERENCES autonomy_projects(project_id),
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id),
 expected_version bigint NOT NULL, proposed_version bigint NOT NULL,
 checkpoint jsonb NOT NULL, open_questions jsonb NOT NULL, next_action text NOT NULL,
 state text NOT NULL CHECK(state IN ('active','complete','blocked')),
 artifact_refs jsonb NOT NULL, request_key text NOT NULL, candidate_hash char(64) NOT NULL,
 status text NOT NULL DEFAULT 'staged' CHECK(status IN ('staged','published','conflict','fenced')),
 receipt_ref char(64), published_version bigint, conflict_version bigint,
 created_at timestamptz NOT NULL DEFAULT now(), committed_at timestamptz,
 UNIQUE(run_id,turn,attempt_id,request_key), UNIQUE(run_id,turn,attempt_id,candidate_hash)
);
CREATE INDEX IF NOT EXISTS autonomy_checkpoint_candidates_run_turn
 ON autonomy_checkpoint_candidates(run_id,turn,status,created_at);
CREATE TABLE IF NOT EXISTS autonomy_turn_originals (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 candidate_id uuid REFERENCES autonomy_checkpoint_candidates(candidate_id),
 task_output jsonb NOT NULL, output_hash char(64) NOT NULL, receipt_ref char(64) NOT NULL,
 receipt_body bytea, reason text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,turn)
);
CREATE TABLE IF NOT EXISTS autonomy_attempt_receipts (
 attempt_id uuid PRIMARY KEY REFERENCES autonomy_attempts(attempt_id),
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), receipt_hash char(64) NOT NULL,
 body bytea NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 CHECK(octet_length(body) <= 2000000)
);
CREATE TABLE IF NOT EXISTS autonomy_usage (
 invocation_id text PRIMARY KEY, attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id),
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), task_id text NOT NULL REFERENCES autonomy_tasks(task_id),
 project_id text NOT NULL REFERENCES autonomy_projects(project_id), provider text NOT NULL, model text NOT NULL,
 observed_at timestamptz NOT NULL, tokens_in jsonb NOT NULL, tokens_out jsonb NOT NULL,
 cost_usd jsonb NOT NULL, quota jsonb NOT NULL, evidence_hash char(64) NOT NULL,
 source text NOT NULL, price_version text, receipt_hash char(64)
);
ALTER TABLE autonomy_usage ADD COLUMN IF NOT EXISTS receipt_hash char(64);
CREATE TABLE IF NOT EXISTS autonomy_artifacts (
 project_id text NOT NULL, digest char(64) NOT NULL, run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 media_type text NOT NULL, body bytea NOT NULL, metadata jsonb NOT NULL DEFAULT '{}',
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(project_id,digest,run_id),
 CHECK(octet_length(body) <= 2000000)
);
CREATE TABLE IF NOT EXISTS autonomy_artifact_reads (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id), digest char(64) NOT NULL,
 source_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), read_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,turn,attempt_id,digest)
);
CREATE TABLE IF NOT EXISTS autonomy_stage_evidence (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id),
 stage text NOT NULL CHECK(stage IN ('direction','treatment','actor','reaction','draft','development_review','revision','evaluation','delivery')),
 digest char(64) NOT NULL, inputs jsonb NOT NULL, detail jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,attempt_id,stage,digest)
);
CREATE TABLE IF NOT EXISTS autonomy_child_handoffs (
 parent_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), parent_turn integer NOT NULL,
 child_run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id),
 digest char(64) NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(parent_run_id,parent_turn,child_run_id,digest)
);
CREATE TABLE IF NOT EXISTS autonomy_references (
 project_id text NOT NULL REFERENCES autonomy_projects(project_id), run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 digest char(64) NOT NULL, body bytea NOT NULL, media_type text NOT NULL,
 reference_kind text NOT NULL CHECK(reference_kind IN ('authorized_input','result_excerpt')),
 metadata jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(project_id,run_id,digest), CHECK(octet_length(body)<=2000000)
);
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS profile_mode text;
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS hydration_proof jsonb;
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS provider_pid integer;
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS canonical_hydration_mode text;
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS cleanup_verified boolean NOT NULL DEFAULT false;
ALTER TABLE autonomy_attempts ADD COLUMN IF NOT EXISTS cleanup_proof jsonb;
CREATE TABLE IF NOT EXISTS autonomy_closeouts (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), profile_id text NOT NULL,
 closeout_id text NOT NULL UNIQUE, receipt jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(run_id,profile_id)
);
ALTER TABLE autonomy_closeouts ADD COLUMN IF NOT EXISTS attempt_id uuid REFERENCES autonomy_attempts(attempt_id);
ALTER TABLE autonomy_closeouts ADD COLUMN IF NOT EXISTS operation_id text;
ALTER TABLE autonomy_closeouts ADD COLUMN IF NOT EXISTS payload_hash char(64);
CREATE TABLE IF NOT EXISTS autonomy_schedules (
 schedule_id uuid PRIMARY KEY, project_id text NOT NULL REFERENCES autonomy_projects(project_id),
 project_version_read bigint NOT NULL,
 principal_id text NOT NULL, task_template jsonb NOT NULL, persona text NOT NULL,
 when_spec jsonb NOT NULL, native_trigger_id text UNIQUE, enabled boolean NOT NULL DEFAULT true,
 next_fire_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(),
 request_key text NOT NULL, UNIQUE(principal_id,request_key)
);
ALTER TABLE autonomy_schedules ADD COLUMN IF NOT EXISTS project_version_read bigint NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS autonomy_runs_project_state ON autonomy_runs(project_id,state,accepted_at,run_id);
CREATE INDEX IF NOT EXISTS autonomy_runs_root ON autonomy_runs(root_run_id,accepted_at,run_id);
"""


class HatchetNativeAdapter:
    """Narrow binding to a registered Hatchet coordinator and qualified triggers.

    ``coordinator_input_model`` and ``trigger_options`` come from the pinned
    task-system/Hatchet integration at process startup. A missing recurrence or
    cancellation adapter fails closed rather than emulating engine features.
    """

    def __init__(self, coordinator: Any, coordinator_input_model: Any,
                 trigger_options: Callable[[str], Any], *,
                 schedule_adapter: Any | None = None, cancel_adapter: Any | None = None):
        self.coordinator=coordinator
        self.coordinator_input_model=coordinator_input_model
        self.trigger_options=trigger_options
        self.schedule_adapter=schedule_adapter
        self.cancel_adapter=cancel_adapter

    def start_root(self, *, logical_run_id: str, input_envelope: dict, idempotency_key: str) -> dict:
        if input_envelope.get("run_id") != logical_run_id or input_envelope.get("root_run_id") != logical_run_id:
            raise GatewayError("invalid_input","root workflow envelope has mismatched logical IDs")
        value=self.coordinator_input_model.model_validate(input_envelope)
        trigger=self.coordinator.run_no_wait(input=value,options=self.trigger_options(idempotency_key))
        native_id=getattr(trigger,"workflow_run_id",None) or getattr(trigger,"run_id",None)
        if not native_id: raise GatewayError("indeterminate","Hatchet did not return a workflow run ID")
        return {"native_run_id":str(native_id)}

    def create_schedule(self, *, schedule_id: str, payload: dict, idempotency_key: str) -> dict:
        if self.schedule_adapter is None:
            raise GatewayError("unavailable","native Hatchet schedule binding is not qualified")
        return self.schedule_adapter.create(schedule_id=schedule_id,payload=payload,idempotency_key=idempotency_key)

    def disable_schedule(self, *, schedule_id: str, native_trigger_id: str, idempotency_key: str) -> dict:
        if self.schedule_adapter is None:
            raise GatewayError("unavailable","native Hatchet schedule disable is not qualified")
        return self.schedule_adapter.disable(schedule_id=schedule_id,native_trigger_id=native_trigger_id,idempotency_key=idempotency_key)

    def cancel_subtree(self, *, run_id: str, native_run_id: str, idempotency_key: str) -> dict:
        if self.cancel_adapter is None:
            raise GatewayError("unavailable","native Hatchet subtree cancellation is not qualified")
        return self.cancel_adapter.cancel(run_id=run_id,native_run_id=native_run_id,idempotency_key=idempotency_key)


def canonical_hash(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(raw).hexdigest()


AUTONOMY_STAGE_NAMES={"direction","treatment","actor","reaction","draft",
    "development_review","revision","evaluation","delivery"}
AUTONOMY_REQUIRED_GUIDES={
    "proceso_direccion.md":"4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2",
    "aprendizajes_direccion.md":"618c8cc84d62855558fe943f868c63aae41f82a7277677cdf8414a9a88ac7fa1",
}


def _validate_stage_detail(stage:str,detail:Any,inputs:list[str],*,attempt:dict,
                           digest:str)->dict[str,Any]:
    """Validate the precise evidence keys for each stage; technical identity is server-owned."""
    if stage not in AUTONOMY_STAGE_NAMES or not isinstance(detail,dict):
        raise GatewayError("invalid_input","unsupported creative evidence stage or detail")
    schemas={
        "direction":{"required":{"guides","calibration_source_ref","tension_check"},"optional":set()},
        "treatment":{"required":{"playable_setup"},"optional":{"roles"}},
        "actor":{"required":{"choice","closeout_id"},"optional":set()},
        "reaction":{"required":{"source_digest","reaction"},"optional":set()},
        "draft":{"required":{"assembly_note"},"optional":set()},
        "development_review":{"required":{"locations"},"optional":set()},
        "revision":{"required":{"change_log"},"optional":set()},
        "evaluation":{"required":{"verdict","locations","whole_work_hash"},"optional":set()},
        "delivery":{"required":{"listening_check","checkpoint_version"},"optional":set()},
    }
    schema=schemas[stage]
    if not schema["required"]<=set(detail) or set(detail)-schema["required"]-schema["optional"]:
        raise GatewayError("invalid_input","artifact detail does not match the stage evidence schema")
    def nonempty_string(value:Any)->bool:
        return isinstance(value,str) and bool(value.strip())
    profile=attempt["observed_profile"]
    mode=attempt["profile_mode"]
    # Ceremonial companion/mode stage locks removed (owner directive 2026-12-28):
    # permissions are enforced by project (models/budget/tools), not companion or mode label.
    if stage=="direction":
        if (detail["guides"]!=AUTONOMY_REQUIRED_GUIDES
                or any(digest not in inputs for digest in AUTONOMY_REQUIRED_GUIDES.values())):
            raise GatewayError("invalid_input","direction evidence must identify the approved guide snapshots")
        source=detail["calibration_source_ref"]
        if not re.fullmatch(r"[0-9a-f]{64}",source or "") or source not in inputs:
            raise GatewayError("invalid_input","direction calibration must reference an authorized input digest")
        if not nonempty_string(detail["tension_check"]):
            raise GatewayError("invalid_input","direction evidence requires a consequential tension check")
    elif stage=="treatment":
        if not nonempty_string(detail["playable_setup"]):
            raise GatewayError("invalid_input","treatment must state a playable setup")
        if "roles" in detail and (not isinstance(detail["roles"],list) or not detail["roles"]
                or any(not nonempty_string(role) for role in detail["roles"])):
            raise GatewayError("invalid_input","treatment roles must be a nonempty string list")
    elif stage=="actor":
        if not nonempty_string(detail["choice"]) or not nonempty_string(detail["closeout_id"]):
            raise GatewayError("invalid_input","actor evidence requires the actor choice and confirmed closeout")
    elif stage=="reaction":
        source=detail["source_digest"]
        if (not re.fullmatch(r"[0-9a-f]{64}",source or "") or source not in inputs
                or not nonempty_string(detail["reaction"])):
            raise GatewayError("invalid_input","reaction evidence must cite the source return and response")
    elif stage=="draft":
        if not nonempty_string(detail["assembly_note"]):
            raise GatewayError("invalid_input","draft evidence requires its assembly note")
    elif stage=="development_review":
        if not _valid_locations(detail["locations"]):
            raise GatewayError("invalid_input","development review requires localized findings")
    elif stage=="revision":
        log=detail["change_log"]
        if (not isinstance(log,list) or not log or any(not isinstance(item,dict)
                or set(item)!={"decision","note","change"}
                or item["decision"] not in {"accepted","adapted","rejected"}
                or not nonempty_string(item["note"]) or not nonempty_string(item["change"])
                for item in log)):
            raise GatewayError("invalid_input","revision evidence requires a typed decision and tangible change log")
    elif stage=="evaluation":
        if (detail["verdict"] not in {"sufficient","insufficient","unevaluable"}
                or not _valid_locations(detail["locations"])
                or not re.fullmatch(r"[0-9a-f]{64}",detail["whole_work_hash"] or "")
                or detail["whole_work_hash"] not in inputs):
            raise GatewayError("invalid_input","evaluation must locate findings and identify the complete input work")
    elif stage=="delivery":
        if detail["listening_check"] not in {"mental","audio"} or type(detail["checkpoint_version"]) is not int or detail["checkpoint_version"]<1:
            raise GatewayError("invalid_input","delivery requires a listening check and positive checkpoint version")
    return detail


def _valid_locations(value:Any)->bool:
    return isinstance(value,list) and bool(value) and all(
        isinstance(item,dict) and set(item)=={"location","finding","suggestion"}
        and all(isinstance(item[key],str) and item[key].strip() for key in ("location","finding","suggestion"))
        for item in value)


class PostgresAutonomyService:
    """Domain persistence service. Native workflow/schedule writes use outbox bindings."""

    def __init__(self, connection_factory: Callable[[], Any], *,
                 turn_capability_verifier: Callable[[str, str, str], dict[str, Any] | None] | None = None,
                 artifact_limit: int = 2_000_000, native_adapter: Any | None = None,
                 metrics_reader: Any | None = None, canonical_task_model: Any | None = None,
                 canonical_output_model: Any | None = None, closeout_adapter: Any | None = None,
                 broker_route_refresher: Callable[[str],dict[str,Any]|None] | None = None,
                 fixture_receipts_allowed: bool = False,
                 status_observer: NativeStatusObserver | None = None):
        self.connect = connection_factory
        self.verify_turn_capability = turn_capability_verifier or self._verify_turn_capability
        self.artifact_limit = artifact_limit
        self.native_adapter = native_adapter
        self.metrics_reader = metrics_reader
        self.canonical_task_model = canonical_task_model
        self.canonical_output_model = canonical_output_model
        self.closeout_adapter = closeout_adapter
        self.broker_route_refresher=broker_route_refresher
        self.fixture_receipts_allowed=fixture_receipts_allowed
        self.status_observer=status_observer

    @classmethod
    def from_env(cls, *, native_adapter: Any | None = None,
                 canonical_task_model: Any | None = None,
                 canonical_output_model: Any | None = None,
                 broker_route_refresher: Callable[[str],dict[str,Any]|None] | None = None,
                 turn_capability_verifier: Callable[[str,str,str],dict[str,Any]|None] | None = None) -> "PostgresAutonomyService":
        """Build the runtime service using the dedicated autonomy_app role."""
        import psycopg
        from psycopg.rows import dict_row
        dsn=os.environ.get("AUTONOMY_DB_APP_URL") or os.environ.get("AUTONOMY_DATABASE_URL")
        if not dsn:
            raise RuntimeError("AUTONOMY_DB_APP_URL is required")
        return cls(lambda:psycopg.connect(dsn,row_factory=dict_row),
                   native_adapter=native_adapter,canonical_task_model=canonical_task_model,
                   canonical_output_model=canonical_output_model,broker_route_refresher=broker_route_refresher,
                   turn_capability_verifier=turn_capability_verifier)

    def bootstrap(self, *, restrict_runtime_role=False) -> None:
        with self.connect() as conn:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    conn.execute(statement)
            existing_fence = conn.execute("SELECT to_regclass('autonomy_maintenance') IS NOT NULL").fetchone()
            if not next(iter(existing_fence.values() if isinstance(existing_fence, dict) else existing_fence)):
                conn.execute(MAINTENANCE_SCHEMA)
                conn.execute("INSERT INTO autonomy_maintenance VALUES (true, true, 0, false)")
            conn.execute("ALTER TABLE autonomy_maintenance ADD COLUMN IF NOT EXISTS hlb_ledger_identity text")
            from .autonomy_budgets import RootBudgetGuard
            RootBudgetGuard.bootstrap(conn)
            install_compatibility_guards(conn)
            if restrict_runtime_role:
                conn.execute("REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON autonomy_maintenance FROM autonomy_app")

    @staticmethod
    def bootstrap_from_owner_env() -> None:
        """Apply idempotent DDL under the isolated migration-owner URL."""
        import psycopg
        dsn=os.environ.get("AUTONOMY_DB_OWNER_URL")
        if not dsn: raise RuntimeError("AUTONOMY_DB_OWNER_URL is required for schema bootstrap")
        service=PostgresAutonomyService(lambda:psycopg.connect(dsn))
        service.bootstrap(restrict_runtime_role=True)
        # The owner URL is used only for this one-shot migration. Give the
        # dedicated runtime role access to the resulting schema and to any
        # tables/sequences added by later owner-run migrations.
        with service.connect() as conn:
            conn.execute("GRANT USAGE ON SCHEMA public TO autonomy_app")
            conn.execute("GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO autonomy_app")
            conn.execute("GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO autonomy_app")
            conn.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL PRIVILEGES ON TABLES TO autonomy_app")
            conn.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL PRIVILEGES ON SEQUENCES TO autonomy_app")
            conn.execute("REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON autonomy_maintenance FROM autonomy_app")

    def seed_project(self, project_id: str, environment: str, objective: str,
                     initial_checkpoint: dict[str, Any], *, state: str = "active",
                     route_policy: dict[str,Any] | None = None) -> None:
        """Privileged provisioning hook; callers must first verify existing approved project."""
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_projects(project_id,environment,objective,route_policy) VALUES(%s,%s,%s,%s)",
                         (project_id, environment, objective, json.dumps(route_policy or {})))
            conn.execute("INSERT INTO autonomy_project_versions(project_id,version,objective,checkpoint,open_questions,next_action,state,artifact_refs) VALUES(%s,1,%s,%s,%s,%s,%s,%s)",
                         (project_id, objective, json.dumps(initial_checkpoint), "[]", "", state, "[]"))

    def grant_project(self, principal_id: str, project_id: str, operations: list[str], personas: list[str]) -> None:
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_project_grants(principal_id,project_id,operations,personas) VALUES(%s,%s,%s,%s) ON CONFLICT(principal_id,project_id) DO UPDATE SET operations=excluded.operations, personas=excluded.personas",
                         (principal_id, project_id, operations, personas))

    def grant_existing_companions_project(self, *, principal_id: str, profile_id: str,
            project_id: str, operations: list[str], personas: list[str], environment: str,
            route_policy: dict[str,Any], project_service: Any,
            initial_checkpoint: dict[str,Any] | None = None) -> None:
        """Explicit principal/profile bridge validated against an active shared project."""
        project=project_service.get(project_id,viewer_profile_id=profile_id)
        if project.get("status")!="active" or not project.get("viewer_is_member"):
            raise GatewayError("forbidden","profile is not an active project member")
        for persona in personas:
            if not project_service.is_member(project_id,persona):
                raise GatewayError("forbidden","approved persona is not a project member")
        defaults = {"model": route_policy.get("default_model"),
                    "reasoning_effort": route_policy.get("default_reasoning_effort")}
        if not all(defaults.values()) or not project_allows_route(route_policy, defaults):
            raise GatewayError("invalid_input","approved model/effort route policy is required")
        with self.connect() as conn:
            row=conn.execute("SELECT objective,environment,route_policy FROM autonomy_projects WHERE project_id=%s",(project_id,)).fetchone()
        if not row:
            objective=str(project.get("purpose") or "")
            if not objective: raise GatewayError("invalid_input","shared project has no approved objective")
            self.seed_project(project_id,environment,objective,initial_checkpoint or {},route_policy=route_policy)
        else:
            objective,existing_environment,existing_policy=(row["objective"],row["environment"],row["route_policy"]) if isinstance(row,dict) else row
            if existing_environment!=environment or existing_policy!=route_policy:
                raise GatewayError("conflict","provisioned project environment or route policy differs")
        self.grant_project(principal_id,project_id,operations,personas)

    def authorize(self, principal_id: str, project_id: str, operation: str,
                  persona: str | None = None) -> None:
        with self.connect() as conn:
            row = conn.execute("SELECT p.active,g.operations,g.personas FROM autonomy_projects p JOIN autonomy_project_grants g USING(project_id) WHERE p.project_id=%s AND g.principal_id=%s",
                               (project_id, principal_id)).fetchone()
        if not row:
            raise GatewayError("forbidden", "project access denied")
        if isinstance(row, dict):
            active, operations, personas = row["active"], row["operations"], row["personas"]
        else:
            active, operations, personas = row
        if not active or operation not in operations or not persona_allowed(personas, persona):
            raise GatewayError("forbidden", "project operation is not granted")

    def ensure_project_provisioned(self, principal_id: str, project_id: str, objective: str = "") -> None:
        """Public atomic provisioning entry point used by MCP and submit_task."""
        with self.connect() as conn:
            self._auto_provision_project_if_authorized(conn, principal_id, project_id, objective)

    def _auto_provision_project_if_authorized(self, conn: Any, principal_id: str, project_id: str,
                                              objective: str) -> None:
        """Auto-provision a new project space for an already-authorized owner submitter."""
        if os.environ.get("AUTONOMY_AUTO_PROVISION_PROJECTS", "1") != "1":
            raise GatewayError("forbidden", "project access denied")
        if not is_valid_project_id(project_id):
            raise GatewayError("invalid_input", "invalid project_id format")
        existing = conn.execute(
            "SELECT 1 FROM autonomy_projects WHERE project_id=%s", (project_id,)
        ).fetchone()
        if existing:
            raise GatewayError("forbidden", "project access denied")
        owner_grant = conn.execute(
            "SELECT 1 FROM autonomy_project_grants g JOIN autonomy_projects p USING(project_id) "
            "WHERE g.principal_id=%s AND p.active AND 'submit' = ANY(g.operations) LIMIT 1",
            (principal_id,),
        ).fetchone()
        if not owner_grant:
            raise GatewayError("forbidden", "project access denied")
        policy = default_project_route_policy()
        inserted = conn.execute(
            "INSERT INTO autonomy_projects(project_id,environment,objective,route_policy) "
            "VALUES(%s,'pilot',%s,%s) ON CONFLICT(project_id) DO NOTHING RETURNING project_id",
            (project_id, (objective or f"Auto-provisioned project: {project_id}")[:2000], json.dumps(policy)),
        ).fetchone()
        if not inserted:
            # Another concurrent submitter won project creation; never grant access to an existing project.
            raise GatewayError("forbidden", "project access denied")
        conn.execute(
            "INSERT INTO autonomy_project_versions(project_id,version,objective,checkpoint,open_questions,next_action,state,artifact_refs) "
            "VALUES(%s,1,%s,'{}','[]','','active','[]')",
            (project_id, (objective or f"Auto-provisioned project: {project_id}")[:2000]),
        )
        conn.execute(
            "INSERT INTO autonomy_project_grants(principal_id,project_id,operations,personas) "
            "VALUES(%s,%s,%s,%s)",
            (principal_id, project_id, default_grant_operations(), ["*"]),
        )
        # Also propagate active pilot worker/broker grants so spawned turns and
        # broker tools work seamlessly on newly auto-provisioned projects.
        conn.execute(
            "INSERT INTO autonomy_project_grants(principal_id,project_id,operations,personas) "
            "SELECT DISTINCT g.principal_id, %s, g.operations, ARRAY['*']::text[] "
            "FROM autonomy_project_grants g JOIN autonomy_projects p USING(project_id) "
            "WHERE p.active AND p.environment='pilot' AND g.principal_id<>%s "
            "ON CONFLICT(principal_id,project_id) DO NOTHING",
            (project_id, principal_id),
        )

    def _active_project(self, conn: Any, project_id: str) -> tuple[str, int, dict]:
        project = conn.execute("SELECT environment,route_policy FROM autonomy_projects WHERE project_id=%s AND active FOR UPDATE", (project_id,)).fetchone()
        if not project:
            raise GatewayError("not_found", "project not found")
        version = conn.execute("SELECT version FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1 FOR UPDATE", (project_id,)).fetchone()
        if not version:
            raise GatewayError("not_found", "project version not found")
        if isinstance(project,dict):
            policy=project["route_policy"] if isinstance(project["route_policy"],dict) else json.loads(project["route_policy"])
            return project["environment"],version["version"],policy
        return project[0],version[0],project[1]

    @staticmethod
    def _resolve_profile_mode(policy: dict[str, Any], persona: str,
                              requested_hydration_mode: str | None = None) -> str | None:
        modes = policy.get("profile_modes") if isinstance(policy, dict) else None
        modes = modes if isinstance(modes, dict) else {}
        profile_mode = modes.get(persona) or modes.get("*")
        if profile_mode not in {"actor", "editor", "conversation", "workbench"}:
            if (isinstance(policy, dict) and policy.get("open_companions")) or os.environ.get("AUTONOMY_OPEN_COMPANIONS", "1") == "1":
                profile_mode = requested_hydration_mode or "workbench"
        return profile_mode if profile_mode in {"actor", "editor", "conversation", "workbench"} else None

    @staticmethod
    def _resolve_route(task: Any, policy: dict[str,Any]) -> Any:
        from .autonomy_model_registry import (
            format_unsupported_model_error,
            is_supported_executor_model,
            normalize_effort,
        )
        model=task.model or policy.get("default_model")
        effort=normalize_effort(task.reasoning_effort or policy.get("default_reasoning_effort"))
        if not model or not is_supported_executor_model(model):
            raise GatewayError("invalid_input", format_unsupported_model_error(model))
        route = {"model": model, "reasoning_effort": effort}
        if not effort or not project_allows_route(policy, route):
            allowed = policy.get("allowed_routes")
            hint = ""
            if isinstance(allowed, list) and allowed:
                opts = ", ".join(
                    f"{r.get('model')} ({r.get('reasoning_effort')})"
                    for r in allowed
                    if isinstance(r, dict) and r.get("model")
                )
                if opts:
                    hint = f" Allowed project routes: {opts}."
            raise GatewayError("forbidden", f"requested model/effort route is not approved for this project.{hint}")
        return task.__class__.model_validate({**task.model_dump(mode="json"),"model":model,"reasoning_effort":effort})

    @staticmethod
    def _command(conn: Any, principal: str, operation: str, key: str, payload_hash: str) -> dict | None:
        row = conn.execute("SELECT payload_hash,response FROM autonomy_commands WHERE principal_id=%s AND operation=%s AND request_key=%s FOR UPDATE",
                           (principal, operation, key)).fetchone()
        if not row:
            return None
        old_hash, response = (row["payload_hash"], row["response"]) if isinstance(row, dict) else row
        if old_hash != payload_hash:
            raise GatewayError("conflict", "request_key was already used with different arguments")
        return response if isinstance(response, dict) else json.loads(response)

    @staticmethod
    def _lock_command(conn: Any, principal: str, operation: str, key: str) -> None:
        # Advisory transaction lock also serializes the first insertion when
        # there is not yet a command row to lock.
        lock_key = hashlib.sha256(f"{principal}\0{operation}\0{key}".encode()).digest()[:8]
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (int.from_bytes(lock_key, "big", signed=True),))

    @staticmethod
    def _is_unique_violation(exc: BaseException) -> bool:
        return getattr(exc, "sqlstate", None) == "23505" or type(exc).__name__ == "UniqueViolation"

    def _raise_duplicate_task_conflict(self, conn: Any, *, task_id: str, project_id: str,
                                       is_commission: bool = False, for_subtask: bool = False) -> None:
        if is_commission:
            raise GatewayError("conflict", "this commission task ID has already been used")
        existing = conn.execute(
            "SELECT t.project_id, r.run_id::text AS run_id, r.state "
            "FROM autonomy_tasks t LEFT JOIN autonomy_runs r ON r.task_id=t.task_id AND r.project_id=t.project_id "
            "WHERE t.task_id=%s AND t.project_id=%s ORDER BY r.accepted_at DESC LIMIT 1",
            (task_id, project_id),
        ).fetchone()
        if existing:
            ex_run = existing["run_id"] if isinstance(existing, dict) else existing[1]
            ex_state = existing["state"] if isinstance(existing, dict) else existing[2]
            suffix = "choose a unique task_id" if for_subtask else "reuse the original request_key for idempotent retry or choose a new task_id"
            raise GatewayError(
                "conflict",
                f"task_id {task_id!r} already exists (run_id={ex_run}, state={ex_state}); {suffix}",
            )
        # Task ID exists in another project (global PK on autonomy_tasks.task_id);
        # never leak cross-project run_id, state, or project_id.
        raise GatewayError(
            "conflict",
            f"task_id {task_id!r} is already in use; choose a unique task_id",
        )

    def _insert_task_or_conflict(self, conn: Any, *, task_id: str, project_id: str,
                                 parent_task_id: str | None, persona: str, task_json: dict[str, Any],
                                 is_commission: bool = False, for_subtask: bool = False) -> None:
        existing_any = conn.execute(
            "SELECT t.project_id, r.run_id::text AS run_id, r.state "
            "FROM autonomy_tasks t LEFT JOIN autonomy_runs r ON r.task_id=t.task_id AND r.project_id=t.project_id "
            "WHERE t.task_id=%s ORDER BY r.accepted_at DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        if existing_any:
            if is_commission:
                raise GatewayError("conflict", "this commission task ID has already been used")
            ex_proj = existing_any["project_id"] if isinstance(existing_any, dict) else existing_any[0]
            if ex_proj == project_id:
                ex_run = existing_any["run_id"] if isinstance(existing_any, dict) else existing_any[1]
                ex_state = existing_any["state"] if isinstance(existing_any, dict) else existing_any[2]
                suffix = "choose a unique task_id" if for_subtask else "reuse the original request_key for idempotent retry or choose a new task_id"
                raise GatewayError(
                    "conflict",
                    f"task_id {task_id!r} already exists (run_id={ex_run}, state={ex_state}); {suffix}",
                )
            raise GatewayError("conflict", f"task_id {task_id!r} is already in use; choose a unique task_id")
        try:
            cur = conn.execute(
                "INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
                "VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(task_id) DO NOTHING RETURNING task_id",
                (task_id, project_id, parent_task_id, persona, json.dumps(task_json), canonical_hash(task_json)),
            )
            inserted = cur.fetchone() if cur is not None and hasattr(cur, "fetchone") else True
        except Exception as exc:
            if self._is_unique_violation(exc):
                if is_commission:
                    raise GatewayError("conflict", "this commission task ID has already been used") from exc
                raise GatewayError("conflict", f"task_id {task_id!r} is already in use; choose a unique task_id") from exc
            raise
        if inserted is None:
            self._raise_duplicate_task_conflict(
                conn, task_id=task_id, project_id=project_id,
                is_commission=is_commission, for_subtask=for_subtask,
            )

    def _default_failed_payload(self, run_id: str, *, conn: Any | None = None,
                                phase: str = "native_execution",
                                code: str = "native_status_failed",
                                detail: str | None = None) -> dict[str, Any]:
        """Build an honest structured failure payload, enriching from persisted attempt rows when present."""
        attempt = None
        query = (
            "SELECT attempt_id, provider_started, cleanup_state, receipt_hash, failure_code, failure_detail "
            "FROM autonomy_attempts WHERE run_id=%s ORDER BY turn DESC, attempt_no DESC LIMIT 1"
        )
        try:
            if conn is not None:
                attempt = conn.execute(query, (run_id,)).fetchone()
            else:
                with self.connect() as read_conn:
                    attempt = read_conn.execute(query, (run_id,)).fetchone()
        except Exception:
            attempt = None
        if attempt:
            att = self._row_dict(attempt) if isinstance(attempt, dict) else {
                "attempt_id": attempt[0], "provider_started": attempt[1],
                "cleanup_state": attempt[2], "receipt_hash": attempt[3],
                "failure_code": attempt[4], "failure_detail": attempt[5],
            }
            att_code = att.get("failure_code")
            att_detail = att.get("failure_detail")
            att_receipt = att.get("receipt_hash")
            att_phase = "provider_execution" if att.get("provider_started") else "prestart"
            if att_code or att_detail or att_receipt:
                resolved: dict[str, Any] = {
                    "phase": att_phase if (att_code or att_detail) else phase,
                    "code": str(att_code) if att_code else code,
                    "detail": str(
                        att_detail
                        or detail
                        or f"Run failed with attempt cleanup_state={att.get('cleanup_state') or 'unknown'} without a committed terminal turn."
                    )[:2000],
                }
                if att.get("attempt_id"):
                    resolved["attempt_id"] = str(att["attempt_id"])
                if att_receipt:
                    resolved["receipt_hash"] = str(att_receipt)
                return resolved
        return {
            "phase": phase,
            "code": code,
            "detail": (detail or "Run transitioned to failed without a structured turn failure receipt.")[:2000],
        }

    def submit_task(self, principal_id: str, project_id: str, persona: str, task: TaskInput,
                    request_key: str, expected_version: int | None, *, approval: dict | None = None,
                    depends_on: list[str] | None = None) -> dict:
        dep_list = list(depends_on or [])
        if dep_list:
            if len(dep_list) > 16 or len(dep_list) != len(set(dep_list)):
                raise GatewayError("invalid_input", "depends_on must contain up to sixteen unique run UUIDs")
            for dep in dep_list:
                try:
                    if not isinstance(dep, str):
                        raise ValueError("dep must be str")
                    uuid.UUID(dep)
                except ValueError as exc:
                    raise GatewayError("invalid_input", "depends_on entries must be valid run UUIDs") from exc
            if approval is not None:
                raise GatewayError("forbidden", "signed commissions cannot add unsigned submit_task dependencies")
        try:
            self.authorize(principal_id, project_id, "submit", persona)
        except GatewayError as exc:
            if exc.code != "forbidden" or exc.detail != "project access denied":
                raise
            with self.connect() as conn:
                self._auto_provision_project_if_authorized(conn, principal_id, project_id, getattr(task, "objective", ""))
            self.authorize(principal_id, project_id, "submit", persona)
        payload = {"project_id": project_id, "persona": persona, "task": task.model_dump(mode="json"),
                   "expected_version": expected_version}
        if approval is not None:
            payload["approval"] = approval
        if dep_list:
            payload["depends_on"] = dep_list
        digest = canonical_hash(payload)
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            self._lock_command(conn, principal_id, "submit_task", request_key)
            prior = self._command(conn, principal_id, "submit_task", request_key, digest)
            if prior is not None:
                return prior
            require_open(fence)
            environment, version, route_policy = self._active_project(conn, project_id)
            if expected_version is not None and expected_version != version:
                raise GatewayError("conflict", f"expected project version {expected_version}; current version is {version}")
            task=self._resolve_route(task,route_policy)
            if (getattr(task, "hydration_mode", None) == "workbench"
                    and not getattr(task, "allowed_actions", None)
                    and is_unattended_feature_branch(getattr(task, "branch", None), route_policy)):
                task = task.__class__.model_validate({**task.model_dump(mode="json"), "allowed_actions": [ENGINEERING, PUBLISH]})
            commission = None
            awaiting_approval_reason = None
            if approval is None:
                try:
                    reject_unsigned_protected_task(task.allowed_actions, route_policy, branch=task.branch)
                except GatewayError as exc:
                    if exc.code != "forbidden":
                        raise
                    awaiting_approval_reason = exc.detail
            else:
                commission = verify_root(approval, policy=route_policy, project_id=project_id, environment=environment,
                    project_version=version, persona=persona, task=task)
            resolved_deps: list[tuple[str, str]] = []
            for dep in dep_list:
                dep_row = conn.execute("SELECT project_id,state,receipt_hash FROM autonomy_runs WHERE run_id=%s", (dep,)).fetchone()
                if not dep_row:
                    raise GatewayError("not_found", "dependency not found")
                dproj, dstate, receipt = (dep_row["project_id"], dep_row["state"], dep_row["receipt_hash"]) if isinstance(dep_row, dict) else dep_row
                if dproj != project_id:
                    raise GatewayError("not_found", "dependency not found")
                if dstate != "succeeded" or not receipt:
                    raise GatewayError("dependency_failed", "dependency must be a successful result in this project")
                resolved_deps.append((dep, str(receipt)))
            # Persist the resolved route, while keeping idempotency bound to
            # the caller's exact canonical request above.
            task_json = task.model_dump(mode="json")
            task_id, run_id = task.task_id, uuid.uuid4()
            self._insert_task_or_conflict(
                conn, task_id=task_id, project_id=project_id, parent_task_id=None,
                persona=persona, task_json=task_json, is_commission=(approval is not None), for_subtask=False,
            )
            initial_state = "awaiting_approval" if awaiting_approval_reason else "accepted"
            interaction = (
                build_pause_payload(
                    question=awaiting_approval_reason,
                    pause_kind="approval_required",
                    requires_totp=True,
                    target_repository=getattr(task, "repository", None),
                    target_branch=getattr(task, "branch", None),
                )
                if awaiting_approval_reason else None
            )
            conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,project_version_read,state,origin,human_interaction) VALUES(%s,%s,%s,%s,%s,%s,'root_submit',%s)",
                         (run_id, task_id, project_id, run_id, version, initial_state, json.dumps(interaction) if interaction else None))
            root_result_refs: list[dict[str, str]] = []
            for dep, receipt in resolved_deps:
                conn.execute(
                    "INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) VALUES(%s,%s,%s,0) ON CONFLICT DO NOTHING",
                    (run_id, dep, receipt),
                )
                root_result_refs.append({"run_id": dep, "digest": receipt})
            from .autonomy_budgets import RootBudgetGuard
            RootBudgetGuard.register_root(conn,str(run_id))
            if commission is not None:
                conn.execute("""UPDATE autonomy_root_budgets
                    SET commission=%s, deadline_at=LEAST(deadline_at,%s), max_tasks=%s, max_provider_turns=%s
                    WHERE root_run_id=%s""",
                    (json.dumps(approval), commission.deadline, commission.max_tasks,
                     commission.max_provider_turns, str(run_id)))
            deadline=conn.execute("SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s",(str(run_id),)).fetchone()["deadline_at"].isoformat()
            response = {"run_id": str(run_id), "task_id": task_id, "project_id": project_id, "state": initial_state}
            if awaiting_approval_reason:
                response["approval_reason"] = awaiting_approval_reason
                response["requires_totp"] = True
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) VALUES(%s,'submit_task',%s,%s,%s,%s,%s)",
                         (principal_id, request_key, digest, run_id, initial_state, json.dumps(response)))
            if not awaiting_approval_reason:
                conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('root_run',%s,%s)",
                             (str(run_id), json.dumps({"project_id":project_id,"task_id":task_id,"run_id":str(run_id),
                                                      "root_run_id":str(run_id),"parent_run_id":None,"deadline_at":deadline,
                                                      "depth":0,"turn":0,"result_refs":root_result_refs})))
        return response

    def spawn_subtask(self, principal_id: str, parent_run_id: str, persona: str, task: TaskInput,
                      depends_on: list[str], request_key: str, turn_capability: str | None,
                      caller_session_id: str | None = None, handoff_refs: list[str] | None = None) -> dict:
        if not turn_capability:
            raise GatewayError("expired_capability", "active turn capability required")
        capability = self._check_turn_capability(principal_id,parent_run_id,turn_capability,caller_session_id)
        if not capability:
            raise GatewayError("expired_capability", "active turn capability rejected")
        handoff_refs=handoff_refs or []
        if (not isinstance(handoff_refs,list) or len(handoff_refs)>8 or len(handoff_refs)!=len(set(handoff_refs))
                or any(not isinstance(ref,str) or not re.fullmatch(r"[0-9a-f]{64}",ref) for ref in handoff_refs)):
            raise GatewayError("invalid_input","partial-turn handoff references must be up to eight unique SHA-256 digests")
        payload = {"parent_run_id": parent_run_id, "persona": persona, "task": task.model_dump(mode="json"), "depends_on": depends_on,"handoff_refs":handoff_refs}
        digest = canonical_hash(payload)
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            self._lock_command(conn, principal_id, "spawn_subtask", request_key)
            prior = self._command(conn, principal_id, "spawn_subtask", request_key, digest)
            if prior is not None:
                return prior
            require_open(fence)
            from .autonomy_budgets import RootBudgetGuard
            RootBudgetGuard.check_child_admission(conn,parent_run_id,1)
            parent = conn.execute("SELECT r.project_id,r.root_run_id,r.task_id,r.state,r.project_version_read,t.task_id AS parent_task_id,r.admission_closed FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id WHERE r.run_id=%s FOR UPDATE OF r",
                                  (parent_run_id,)).fetchone()
            if not parent:
                raise GatewayError("not_found", "parent run not found")
            row = list(parent.values()) if isinstance(parent, dict) else list(parent)
            project_id, root_run_id, _ptask, state, version, parent_task_id, admission_closed = row
            if state not in {"running", "waiting"} or admission_closed:
                raise GatewayError("forbidden", f"parent run {parent_run_id} is not active (state={state}, admission_closed={admission_closed})")
            if task.parent_id != parent_task_id:
                task = task.__class__.model_validate({**task.model_dump(mode="json"), "parent_id": parent_task_id})
            conn.execute("SELECT run_id FROM autonomy_runs WHERE run_id=%s FOR UPDATE", (root_run_id,))
            task_count = conn.execute("SELECT count(*) FROM autonomy_runs WHERE root_run_id=%s", (root_run_id,)).fetchone()
            total = task_count[0] if not isinstance(task_count, dict) else next(iter(task_count.values()))
            if total >= 32:
                raise GatewayError("budget_exhausted", "root task limit reached")
            chain = conn.execute("""WITH RECURSIVE chain(run_id,parent_run_id,depth) AS (
                SELECT run_id,parent_run_id,0 FROM autonomy_runs WHERE run_id=%s
                UNION ALL SELECT p.run_id,p.parent_run_id,c.depth+1 FROM autonomy_runs p JOIN chain c ON p.run_id=c.parent_run_id
            ) SELECT max(depth) FROM chain""", (parent_run_id,)).fetchone()
            depth = chain[0] if not isinstance(chain, dict) else next(iter(chain.values()))
            if depth >= 4:
                raise GatewayError(
                    "budget_exhausted",
                    "root delegation depth limit reached (depth 4/4); complete work directly or return status='blocked' instead of spawning more children",
                )
            self.authorize(principal_id, project_id, "spawn", persona)
            policy_row=conn.execute("SELECT route_policy FROM autonomy_projects WHERE project_id=%s AND active",(project_id,)).fetchone()
            if not policy_row: raise GatewayError("not_found","project route policy not found")
            route_policy=policy_row["route_policy"] if isinstance(policy_row,dict) else policy_row[0]
            if isinstance(route_policy,str): route_policy=json.loads(route_policy)
            bad_actions = [
                a for a in (getattr(task, "allowed_actions", None) or [])
                if not isinstance(a, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,48}", a)
            ]
            if bad_actions:
                raise GatewayError(
                    "invalid_input",
                    f"allowed_actions must contain canonical action tokens (e.g. 'engineering', 'publish_engineering', 'spawn_subtask'), not prose: {bad_actions[:3]}",
                )
            # Permissions are enforced by project (models/budget/tools), not companion/mode label.
            effective_mode = (
                self._resolve_profile_mode(route_policy, persona, getattr(task, "hydration_mode", None))
                or getattr(task, "hydration_mode", None)
                or "workbench"
            )
            task=self._resolve_route(task,route_policy)
            if (getattr(task, "hydration_mode", None) == "workbench"
                    and not getattr(task, "allowed_actions", None)
                    and is_unattended_feature_branch(getattr(task, "branch", None), route_policy)):
                task = task.__class__.model_validate({**task.model_dump(mode="json"), "allowed_actions": [ENGINEERING, PUBLISH]})
            approval=conn.execute("SELECT commission FROM autonomy_root_budgets WHERE root_run_id=%s",
                                  (root_run_id,)).fetchone()["commission"]
            root_hi_row = conn.execute(
                "SELECT human_interaction FROM autonomy_runs WHERE run_id=%s", (root_run_id,)
            ).fetchone()
            root_hi = (root_hi_row["human_interaction"] if isinstance(root_hi_row, dict) else root_hi_row[0]) if root_hi_row else None
            if isinstance(root_hi, str):
                root_hi = json.loads(root_hi)
            if approval is None:
                if not is_privileged_approved(
                    root_hi, repository=getattr(task, "repository", None), branch=getattr(task, "branch", None)
                ):
                    reject_unsigned_protected_task(task.allowed_actions, route_policy, branch=task.branch)
            else:
                commission = Commission.model_validate(approval["commission"])
                parent_task = conn.execute("SELECT canonical_input,persona FROM autonomy_tasks WHERE task_id=%s",
                                           (parent_task_id,)).fetchone()
                authorize_child(commission, route_policy, parent_task["persona"],
                    task.__class__.model_validate(parent_task["canonical_input"]), persona, task)
            approved_handoffs=[]
            if handoff_refs:
                with self.connect() as verify_conn:
                    for ref in handoff_refs:
                        verified=verify_conn.execute("""SELECT a.attempt_id,a.turn
                            FROM autonomy_turn_capabilities c
                            JOIN autonomy_attempts a ON a.attempt_id=c.attempt_id AND a.run_id=c.run_id
                            JOIN autonomy_artifacts f ON f.project_id=%s AND f.run_id=c.run_id AND f.digest=%s
                            JOIN autonomy_stage_evidence e ON e.run_id=f.run_id AND e.attempt_id=a.attempt_id AND e.digest=f.digest
                            WHERE c.capability_hash=%s AND c.run_id=%s AND c.turn=%s AND c.committed_at IS NULL
                              AND a.provider_started AND a.effective_route_verified AND a.cleanup_state='active'
                            LIMIT 1""",(project_id,ref,capability.get("capability_id"),parent_run_id,capability.get("turn_id"))).fetchone()
                        if not verified:
                            raise GatewayError("forbidden","handoff must cite an artifact published by this active parent attempt")
                        verified_data=self._row_dict(verified)
                        approved_handoffs.append((str(verified_data["attempt_id"]),verified_data["turn"],ref))
            task_json = task.model_dump(mode="json")
            child_run_id = uuid.uuid4()
            self._insert_task_or_conflict(
                conn, task_id=task.task_id, project_id=project_id, parent_task_id=parent_task_id,
                persona=persona, task_json=task_json, is_commission=False, for_subtask=True,
            )
            conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin,caller_run_id,turn_capability_id,spawn_turn) VALUES(%s,%s,%s,%s,%s,%s,'accepted','agent_spawn',%s,%s,%s)",
                         (child_run_id, task.task_id, project_id, root_run_id, parent_run_id, version, parent_run_id, capability.get("capability_id"),capability.get("turn_id")))
            for attempt_id,handoff_turn,ref in approved_handoffs:
                conn.execute("INSERT INTO autonomy_child_handoffs(parent_run_id,parent_turn,child_run_id,attempt_id,digest) VALUES(%s,%s,%s,%s,%s)",
                    (parent_run_id,handoff_turn,child_run_id,attempt_id,ref))
            for dep in depends_on:
                if approval is not None:
                    scoped = conn.execute("SELECT 1 FROM autonomy_runs WHERE run_id=%s AND root_run_id=%s",
                                          (dep, root_run_id)).fetchone()
                    if not scoped:
                        raise GatewayError("forbidden", "commission dependencies must belong to this root")
                dep_row = conn.execute("SELECT project_id,state,receipt_hash FROM autonomy_runs WHERE run_id=%s", (dep,)).fetchone()
                if not dep_row:
                    raise GatewayError("not_found", "dependency not found")
                dproj, dstate, receipt = (dep_row["project_id"], dep_row["state"], dep_row["receipt_hash"]) if isinstance(dep_row, dict) else dep_row
                if dproj != project_id or dstate != "succeeded" or not receipt:
                    raise GatewayError("dependency_failed", "dependency must be a successful result in this project")
                conn.execute("INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) VALUES(%s,%s,%s,%s)",
                             (child_run_id, dep, receipt, capability.get("turn_id", 0)))
            response = {"run_id": str(child_run_id), "task_id": task.task_id, "project_id": project_id, "state": "accepted"}
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) VALUES(%s,'spawn_subtask',%s,%s,%s,'accepted',%s)",
                         (principal_id, request_key, digest, child_run_id, json.dumps(response)))
            # Child coordinator sees this intent after the enclosing turn's durable commit.
        return response

    def open_turn_capability(self, principal_id: str, run_id: str, turn: int,
                             session_id: str, *, attempt_id: str,
                             ttl_seconds: int = 7200) -> str:
        """Trusted worker broker hook, bound to this run, turn, principal and OAuth client session."""
        if not session_id or not attempt_id or turn < 0 or turn >= 64 or ttl_seconds < 1 or ttl_seconds > 7200:
            raise GatewayError("invalid_input","turn capability bounds are invalid")
        expires=datetime.now(timezone.utc)+timedelta(seconds=ttl_seconds)
        token=self._mint_turn_capability(principal_id,run_id,turn,session_id,expires)
        digest=hashlib.sha256(token.encode()).hexdigest()
        with self.connect() as conn:
            row=conn.execute("SELECT project_id,state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(run_id,)).fetchone()
            if not row: raise GatewayError("not_found","run not found")
            project_id,state,closed=(row["project_id"],row["state"],row["admission_closed"]) if isinstance(row,dict) else row
            self.authorize(principal_id,project_id,"spawn")
            if state!="running" or closed: raise GatewayError("expired_capability","run is not active for delegation")
            existing=conn.execute("SELECT committed_at FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=%s FOR UPDATE",(run_id,turn)).fetchone()
            if existing and (existing["committed_at"] if isinstance(existing,dict) else existing[0]) is not None:
                raise GatewayError("conflict","turn is already committed")
            attempt=conn.execute("SELECT 1 FROM autonomy_attempts WHERE attempt_id=%s AND run_id=%s AND turn=%s AND cleanup_state IN ('prepared','active')",(attempt_id,run_id,turn)).fetchone()
            if not attempt: raise GatewayError("forbidden","turn broker requires a trusted prepared attempt")
            conn.execute("INSERT INTO autonomy_turn_capabilities(capability_hash,principal_id,run_id,turn,session_id,attempt_id,expires_at) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,turn) DO UPDATE SET capability_hash=excluded.capability_hash,principal_id=excluded.principal_id,session_id=excluded.session_id,attempt_id=excluded.attempt_id,expires_at=excluded.expires_at",
                         (digest,principal_id,run_id,turn,session_id,attempt_id,expires))
        return token

    def restrict_turn_capability(self, principal_id: str, run_id: str, turn: int,
                                 attempt_id: str, scope: str = "own_status") -> dict[str, Any]:
        """Irreversibly narrow a current prepared attempt's broker to own status reads."""
        if scope != "own_status":
            raise GatewayError("invalid_input", "only the own_status broker restriction is supported")
        with self.connect() as conn:
            run = conn.execute("SELECT state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",
                               (run_id,)).fetchone()
            if not run:
                raise GatewayError("forbidden", "restriction requires the current active attempt capability")
            run_state, admission_closed = (run["state"],run["admission_closed"]) if isinstance(run,dict) else run
            row = conn.execute("""SELECT c.broker_scope,c.expires_at,c.committed_at,
                    a.cleanup_state,a.provider_started,a.effective_route_verified
                FROM autonomy_turn_capabilities c
                JOIN autonomy_attempts a ON a.attempt_id=c.attempt_id AND a.run_id=c.run_id AND a.turn=c.turn
                WHERE c.principal_id=%s AND c.run_id=%s AND c.turn=%s AND c.attempt_id=%s
                  AND c.expires_at>now() AND c.committed_at IS NULL
                FOR UPDATE OF c,a""", (principal_id,run_id,turn,attempt_id)).fetchone()
            if not row:
                raise GatewayError("forbidden", "restriction requires the current active attempt capability")
            value = row if isinstance(row, dict) else dict(zip(
                ("broker_scope","expires_at","committed_at","cleanup_state","provider_started",
                 "effective_route_verified"), row))
            if (run_state != "running" or admission_closed
                    or value["cleanup_state"] != "prepared" or value["provider_started"]
                    or value["effective_route_verified"]):
                raise GatewayError("forbidden", "restriction requires a prepared pre-start attempt")
            if value["broker_scope"] == "own_status":
                return {"restricted": True, "scope": "own_status"}
            conn.execute("UPDATE autonomy_turn_capabilities SET broker_scope='own_status' "
                         "WHERE principal_id=%s AND run_id=%s AND turn=%s AND attempt_id=%s AND broker_scope='turn'",
                         (principal_id,run_id,turn,attempt_id))
        return {"restricted": True, "scope": "own_status"}

    @staticmethod
    def _turn_key() -> bytes:
        key=os.environ.get("AUTONOMY_TURN_CAPABILITY_KEY")
        if not key: raise GatewayError("unavailable","turn capability key is not configured")
        return key.encode()

    @classmethod
    def _mint_turn_capability(cls,principal_id:str,run_id:str,turn:int,session_id:str,expires:datetime)->str:
        message="\0".join((principal_id,run_id,str(turn),session_id,expires.isoformat())).encode()
        return hmac.new(cls._turn_key(),message,hashlib.sha256).hexdigest()

    def active_turn_capability(self,principal_id:str,run_id:str,session_id:str|None)->str|None:
        if not session_id: return None
        with self.connect() as conn:
            row=conn.execute("SELECT turn,expires_at FROM autonomy_turn_capabilities WHERE principal_id=%s AND run_id=%s AND session_id=%s AND expires_at>now() AND committed_at IS NULL",(principal_id,run_id,session_id)).fetchone()
        if not row:return None
        turn,expires=(row["turn"],row["expires_at"]) if isinstance(row,dict) else row
        return self._mint_turn_capability(principal_id,run_id,turn,session_id,expires)

    def authenticate_turn_token(self,token:str)->dict[str,Any]|None:
        digest=hashlib.sha256(token.encode()).hexdigest()
        with self.connect() as conn:
            row=conn.execute("SELECT c.capability_hash,c.principal_id,c.run_id,c.session_id,c.turn FROM autonomy_turn_capabilities c JOIN autonomy_runs r USING(run_id) WHERE c.capability_hash=%s AND c.expires_at>now() AND c.committed_at IS NULL AND r.state='running' AND r.admission_closed=false",(digest,)).fetchone()
        if not row:return None
        capability,principal,run,session,turn=(row["capability_hash"],row["principal_id"],row["run_id"],row["session_id"],row["turn"]) if isinstance(row,dict) else row
        return {"capability_id":capability,"principal_id":principal,"run_id":str(run),"session_id":session,"turn":turn}

    def _verify_turn_capability(self, principal_id: str, run_id: str, token: str,
                                session_id:str|None) -> dict[str,Any] | None:
        if not session_id:return None
        digest=hashlib.sha256(token.encode()).hexdigest()
        with self.connect() as conn:
            row=conn.execute("SELECT c.capability_hash,c.turn FROM autonomy_turn_capabilities c JOIN autonomy_runs r USING(run_id) WHERE c.capability_hash=%s AND c.principal_id=%s AND c.run_id=%s AND c.session_id=%s AND c.expires_at>now() AND c.committed_at IS NULL AND r.state='running' AND r.admission_closed=false AND (c.attempt_id IS NULL OR EXISTS (SELECT 1 FROM autonomy_attempts a WHERE a.attempt_id=c.attempt_id AND a.provider_started=true AND a.effective_route_verified=true AND a.cleanup_state='active'))",
                              (digest,principal_id,run_id,session_id)).fetchone()
        if not row: return None
        return {"capability_id":row["capability_hash"],"turn_id":row["turn"]} if isinstance(row,dict) else {"capability_id":row[0],"turn_id":row[1]}

    def _check_turn_capability(self,principal_id:str,run_id:str,token:str,session_id:str|None)->dict[str,Any]|None:
        import inspect
        if len(inspect.signature(self.verify_turn_capability).parameters)>=4:
            return self.verify_turn_capability(principal_id,run_id,token,session_id)
        return self.verify_turn_capability(principal_id,run_id,token)

    def broker_context(self, principal_id: str, session_id: str | None, run_id:str|None=None,
                       turn_id:int|None=None, capability_id:str|None=None) -> dict[str, Any]:
        if not session_id: raise GatewayError("expired_capability","turn capability session is missing")
        if run_id is not None and turn_id is not None and not capability_id:
            raise GatewayError("expired_capability","exact authenticated turn capability is required")
        if capability_id is not None and not re.fullmatch(r"[0-9a-f]{64}",capability_id):
            raise GatewayError("expired_capability","authenticated turn capability identifier is invalid")
        if self.broker_route_refresher is not None and run_id is not None and turn_id is not None:
            with self.connect() as conn:
                pending=conn.execute("SELECT c.attempt_id,a.provider_started,a.effective_route_verified FROM autonomy_turn_capabilities c LEFT JOIN autonomy_attempts a ON a.attempt_id=c.attempt_id WHERE c.principal_id=%s AND c.session_id=%s AND c.run_id=%s AND c.turn=%s AND c.capability_hash=%s AND c.expires_at>now() AND c.committed_at IS NULL",
                    (principal_id,session_id,run_id,turn_id,capability_id)).fetchone()
            if pending and pending["attempt_id"] and pending["provider_started"] and not pending["effective_route_verified"]:
                observation=self.broker_route_refresher(str(pending["attempt_id"]))
                if observation:
                    self.record_effective_route(str(pending["attempt_id"]),session_id=observation["provider_session_id"],
                        model=observation["model"],reasoning_effort=observation["reasoning_effort"],proof=observation["proof"])
        with self.connect() as conn:
            row=conn.execute("""SELECT r.run_id,r.project_id,r.task_id,r.root_run_id,r.parent_run_id,
                t.persona,c.turn,c.attempt_id,a.profile_mode,a.hydration_mode,a.observed_profile,
                a.provider_session_id,a.sandbox_id,a.hydration_proof,a.effective_route_verified,
                a.provider_started,a.cleanup_state,c.broker_scope,
                (b.commission IS NOT NULL) AS commission_bound,r.project_version_read
                FROM autonomy_turn_capabilities c JOIN autonomy_runs r USING(run_id)
                JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id
                LEFT JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                LEFT JOIN autonomy_attempts a ON a.attempt_id=c.attempt_id
                WHERE c.principal_id=%s AND c.session_id=%s AND c.expires_at>now()
                  AND c.committed_at IS NULL AND r.state='running' AND r.admission_closed=false
                  AND (b.commission IS NULL OR b.deadline_at>now())
                  AND (%s::uuid IS NULL OR r.run_id=%s::uuid)
                  AND (%s::integer IS NULL OR c.turn=%s::integer)
                  AND (%s::char(64) IS NULL OR c.capability_hash=%s::char(64))
                ORDER BY c.expires_at DESC LIMIT 1""",
                (principal_id,session_id,run_id,run_id,turn_id,turn_id,capability_id,capability_id)).fetchone()
        if not row: raise GatewayError("expired_capability","no active turn capability")
        value=self._row_dict(row)
        if (not value.get("attempt_id") or not value.get("provider_started") or
            value.get("cleanup_state")!="active"):
            raise GatewayError("forbidden","attempt is not verified for broker access")
        return {key:(str(val) if key in {"run_id","root_run_id","parent_run_id","attempt_id"} and val is not None else val)
                for key,val in value.items()}

    def assert_broker_run(self, principal_id:str,session_id:str|None,run_id:str,*,result:bool=False,
                          digest:str|None=None,broker_run_id:str|None=None,broker_turn_id:int|None=None,
                          capability_id:str|None=None)->None:
        try:
            if not isinstance(run_id, str):
                raise ValueError("run_id must be a string")
            uuid.UUID(run_id)
        except ValueError as exc:
            raise GatewayError("invalid_input", "run_id must be a valid UUID") from exc
        context=self.broker_context(principal_id,session_id,broker_run_id,broker_turn_id,capability_id)
        if result and not digest: raise GatewayError("invalid_input","broker result reads require an exact receipt or artifact digest")
        with self.connect() as conn:
            if run_id==context["run_id"]:
                allowed="target.run_id=%s AND target.root_run_id=%s"
                params=[run_id,context["root_run_id"],context["project_id"]]
            else:
                allowed="""((target.root_run_id=%s AND EXISTS (SELECT 1 FROM autonomy_turn_children j WHERE j.parent_run_id=%s AND j.child_run_id=target.run_id))
                    OR (target.state='succeeded' AND EXISTS (SELECT 1 FROM autonomy_dependencies d WHERE d.consumer_run_id=%s AND d.producer_run_id=target.run_id)))"""
                params=[context["root_run_id"],context["run_id"],context["run_id"],run_id,context["project_id"]]
            sql=f"""SELECT 1 FROM autonomy_runs target WHERE {allowed}
              AND target.run_id=%s AND target.project_id=%s""" if run_id!=context["run_id"] else f"""SELECT 1 FROM autonomy_runs target WHERE {allowed}
              AND target.project_id=%s"""
            if result:
                sql+=""" AND (EXISTS (SELECT 1 FROM autonomy_turn_result_refs ref
                    WHERE ref.run_id=%s AND ref.turn=%s AND ref.producer_run_id=target.run_id AND ref.digest=%s)
                    OR (target.run_id=%s AND EXISTS (SELECT 1 FROM autonomy_artifacts prior
                        JOIN autonomy_attempts prior_attempt ON prior.metadata->>'attempt_id'=prior_attempt.attempt_id::text
                        WHERE prior.run_id=target.run_id AND prior.digest=%s AND prior_attempt.turn<%s)))
                    AND (EXISTS (SELECT 1 FROM autonomy_turns t WHERE t.run_id=target.run_id AND t.receipt_ref=%s AND t.task_output->>'status'='done')
                    OR EXISTS (SELECT 1 FROM autonomy_artifacts a WHERE a.run_id=target.run_id AND a.digest=%s))"""
                params.extend([context["run_id"],context["turn"],digest,context["run_id"],digest,context["turn"],digest,digest])
            row=conn.execute(sql,tuple(params)).fetchone()
        if not row: raise GatewayError("forbidden","run is outside this turn and its declared result dependencies")

    def publish_authorized_references(self, run_id:str, references:list[dict[str,Any]])->list[str]:
        """Trusted hydration hook: persist only references resolved by the supervisor."""
        digests=[]
        with self.connect() as conn:
            run=conn.execute("SELECT project_id FROM autonomy_runs WHERE run_id=%s",(run_id,)).fetchone()
            if not run: raise GatewayError("not_found","run not found")
            project=run["project_id"] if isinstance(run,dict) else run[0]
            for ref in references:
                body=ref["body"] if isinstance(ref["body"],bytes) else str(ref["body"]).encode()
                if len(body)>self.artifact_limit: raise GatewayError("invalid_input","reference exceeds size limit")
                digest=hashlib.sha256(body).hexdigest()
                conn.execute("INSERT INTO autonomy_references(project_id,run_id,digest,body,media_type,reference_kind,metadata) VALUES(%s,%s,%s,%s,%s,'authorized_input',%s) ON CONFLICT(project_id,run_id,digest) DO NOTHING",
                    (project,run_id,digest,body,ref.get("media_type","text/plain"),json.dumps(ref.get("metadata",{}))))
                digests.append(digest)
        return digests

    def collect_turn_artifacts(self,attempt_id:str)->list[dict[str,str]]:
        """Return verified stage artifact identities from this worker attempt."""
        with self.connect() as conn:
            rows=conn.execute("""SELECT e.run_id,e.attempt_id,e.stage,e.digest,a.body
                FROM autonomy_stage_evidence e JOIN autonomy_attempts t
                  ON t.attempt_id=e.attempt_id AND t.run_id=e.run_id
                JOIN autonomy_artifacts a ON a.run_id=e.run_id AND a.digest=e.digest
                WHERE e.attempt_id=%s AND t.provider_started AND t.effective_route_verified
                ORDER BY e.stage,e.digest""",(attempt_id,)).fetchall()
        result=[]
        for row in rows:
            item=self._row_dict(row)
            if hashlib.sha256(bytes(item["body"])).hexdigest()!=item["digest"]:
                raise GatewayError("indeterminate","published stage artifact bytes failed digest verification")
            result.append({key:str(item[key]) for key in ("run_id","attempt_id","stage","digest")})
        return result

    def _record_broker_artifact_read(self,context:dict[str,Any],digest:str,source_run_id:str)->None:
        with self.connect() as conn:
            conn.execute("""INSERT INTO autonomy_artifact_reads(run_id,turn,attempt_id,digest,source_run_id)
                VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (context["run_id"],context["turn"],context["attempt_id"],digest,source_run_id))

    @staticmethod
    def _validate_companion_file_request(profile_id: str, filename: str | None = None) -> None:
        from .autonomy_interaction import is_valid_companion_id
        if not is_valid_companion_id(profile_id):
            raise GatewayError("invalid_input", "invalid companion profile_id")
        if filename is not None and (
            not filename
            or len(filename) > 255
            or "/" in filename
            or "\\" in filename
            or ".." in filename
            or "\x00" in filename
            or filename in {".", ".."}
        ):
            raise GatewayError("invalid_input", "filename must be a plain basename with no path separators")

    @staticmethod
    def _companion_files_api_request(path: str) -> Any:
        from urllib.error import HTTPError, URLError
        from urllib.request import Request, urlopen

        base = (os.environ.get("AUTONOMY_COMPANIONS_API_URL") or "http://127.0.0.1:8000").rstrip("/")
        token = (
            os.environ.get("AUTONOMY_COMPANIONS_BEARER")
            or os.environ.get("PROFILE_OS_BACKEND_BEARER")
            or ""
        ).strip()
        if not token:
            raise GatewayError("unavailable", "companion file store is not configured")
        req = Request(f"{base}{path}", headers={"Authorization": f"Bearer {token}"}, method="GET")
        try:
            with urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            if exc.code == 404:
                raise GatewayError("not_found", "companion file not found") from exc
            if exc.code in {401, 403}:
                raise GatewayError("forbidden", "companion file access denied") from exc
            raise GatewayError("unavailable", f"companion file store returned HTTP {exc.code}") from exc
        except (URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise GatewayError("unavailable", "companion file store is unreachable") from exc

    def list_companion_files(self, profile_id: str) -> dict[str, Any]:
        self._validate_companion_file_request(profile_id)
        files_root = (os.environ.get("AUTONOMY_COMPANIONS_FILES_DIR") or "").strip()
        if files_root:
            base = Path(files_root).resolve()
            folder = (base / profile_id / "files").resolve()
            if not folder.is_relative_to(base):
                raise GatewayError("forbidden", "invalid companion file path")
            if not folder.is_dir():
                return {"profile_id": profile_id, "items": []}
            items = []
            for entry in sorted(folder.iterdir(), key=lambda p: p.name):
                if entry.is_file():
                    st = entry.stat()
                    items.append({"filename": entry.name, "size": st.st_size, "updated_at": st.st_mtime})
            return {"profile_id": profile_id, "items": items}
        data = self._companion_files_api_request(f"/profiles/{profile_id}/files")
        return {"profile_id": profile_id, "items": data if isinstance(data, list) else data.get("items", [])}

    def read_companion_file(self, profile_id: str, filename: str) -> dict[str, Any]:
        self._validate_companion_file_request(profile_id, filename)
        files_root = (os.environ.get("AUTONOMY_COMPANIONS_FILES_DIR") or "").strip()
        if files_root:
            base = Path(files_root).resolve()
            folder = (base / profile_id / "files").resolve()
            target = (folder / filename).resolve()
            if not target.is_relative_to(folder):
                raise GatewayError("forbidden", "invalid companion file path")
            if not target.is_file():
                raise GatewayError("not_found", f"companion file {filename!r} not found")
            if target.stat().st_size > 2_000_000:
                raise GatewayError("invalid_input", f"companion file {filename!r} exceeds 2 MB read limit")
            return {"profile_id": profile_id, "filename": filename, "content": target.read_text(encoding="utf-8")}
        from urllib.parse import quote
        data = self._companion_files_api_request(f"/profiles/{profile_id}/files/{quote(filename, safe='')}")
        if isinstance(data, dict):
            return {"profile_id": profile_id, **data}
        raise GatewayError("unavailable", "unexpected companion file response")

    def read_reference(self,principal_id:str,run_id:str,digest:str,session_id:str|None,broker_run_id:str|None=None,
                       broker_turn_id:int|None=None,capability_id:str|None=None)->dict[str,Any]:
        context=self.broker_context(principal_id,session_id,broker_run_id,broker_turn_id,capability_id)
        if run_id!=context["run_id"]: raise GatewayError("forbidden","input packet references are scoped to the current run")
        with self.connect() as conn:
            row=conn.execute("SELECT digest,body,media_type,reference_kind,metadata FROM autonomy_references WHERE project_id=%s AND run_id=%s AND digest=%s",
                (context["project_id"],run_id,digest)).fetchone()
        if not row: raise GatewayError("not_found","authorized reference not found")
        value=self._row_dict(row)
        self._record_broker_artifact_read(context,value["digest"],run_id)
        return {"digest":value["digest"],"body":bytes(value["body"]).decode("utf-8"),"media_type":value["media_type"],"kind":value["reference_kind"]}

    def publish_artifact(self,principal_id:str,run_id:str,stage:str,body:str,media_type:str,
                         inputs:list[str],detail:dict,session_id:str|None,broker_run_id:str|None=None,
                         broker_turn_id:int|None=None,capability_id:str|None=None)->dict[str,Any]:
        self.assert_broker_run(principal_id,session_id,run_id,broker_run_id=broker_run_id,
            broker_turn_id=broker_turn_id,capability_id=capability_id)
        ctx=self.broker_context(principal_id,session_id,broker_run_id,broker_turn_id,capability_id)
        if run_id!=ctx["run_id"]: raise GatewayError("forbidden","artifacts can only be published by the active run")
        if (not isinstance(inputs,list) or len(inputs)>16 or len(inputs)!=len(set(inputs))
                or any(not isinstance(value,str) or not re.fullmatch(r"[0-9a-f]{64}",value) for value in inputs)):
            raise GatewayError("invalid_input","artifact inputs must be up to sixteen unique SHA-256 references")
        if _contains_nul(detail):
            raise GatewayError("invalid_input","artifact detail must not contain NUL bytes")
        if not isinstance(media_type,str) or "\x00" in media_type:
            raise GatewayError("invalid_input","artifact media_type must not contain NUL bytes")
        raw=body.encode("utf-8")
        if len(raw)>self.artifact_limit: raise GatewayError("invalid_input","artifact exceeds size limit")
        digest=hashlib.sha256(raw).hexdigest()
        with self.connect() as conn:
            attempt=conn.execute("SELECT c.attempt_id,a.observed_profile,a.profile_mode,a.hydration_mode,a.provider_session_id,a.sandbox_id,a.hydration_proof,a.provider_started,a.effective_route_verified,a.cleanup_state,t.persona,r.project_id FROM autonomy_turn_capabilities c JOIN autonomy_attempts a ON a.attempt_id=c.attempt_id JOIN autonomy_runs r ON r.run_id=c.run_id JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id WHERE c.capability_hash=%s AND c.principal_id=%s AND c.session_id=%s AND c.run_id=%s AND c.committed_at IS NULL AND c.expires_at>now() AND c.attempt_id IS NOT NULL",
                (capability_id,principal_id,session_id,run_id)).fetchone()
            if not attempt: raise GatewayError("forbidden","artifact requires an active trusted attempt")
            a=self._row_dict(attempt)
            if not (a["provider_started"] and a["cleanup_state"]=="active" and a["observed_profile"]==a["persona"]):
                raise GatewayError("forbidden","attempt evidence does not authorize artifact publication")
            _validate_stage_detail(stage,detail,inputs,attempt=a,digest=digest)
            for source in inputs:
                ref=conn.execute("""SELECT 1 FROM autonomy_references
                    WHERE project_id=%s AND run_id=%s AND digest=%s
                    UNION ALL SELECT 1 FROM autonomy_artifacts
                    WHERE project_id=%s AND run_id=%s AND digest=%s
                    UNION ALL SELECT 1 FROM autonomy_turn_result_refs delivered
                    JOIN autonomy_artifacts source ON source.project_id=%s
                        AND source.run_id=delivered.producer_run_id AND source.digest=delivered.digest
                    WHERE delivered.run_id=%s AND delivered.turn=%s AND delivered.digest=%s
                    LIMIT 1""",
                    (a["project_id"],run_id,source,a["project_id"],run_id,source,
                     a["project_id"],run_id,ctx["turn"],source)).fetchone()
                if not ref: raise GatewayError("forbidden","artifact input is not a scoped immutable reference")
                delivered=conn.execute("""SELECT 1 WHERE EXISTS (SELECT 1 FROM autonomy_artifact_reads
                    WHERE run_id=%s AND turn=%s AND attempt_id=%s AND digest=%s)
                    OR EXISTS (SELECT 1 FROM autonomy_turn_result_refs
                    WHERE run_id=%s AND turn=%s AND digest=%s)""",
                    (run_id,ctx["turn"],ctx["attempt_id"],source,run_id,ctx["turn"],source)).fetchone()
                if not delivered:
                    pass  # Allow same-run artifacts without ceremonial re-delivery
            def input_stages(source_digest:str)->list[dict[str,Any]]:
                rows=conn.execute("""SELECT DISTINCT e.stage,e.digest,a.observed_profile,a.profile_mode,a.hydration_mode
                    FROM autonomy_stage_evidence e JOIN autonomy_artifacts f
                      ON f.run_id=e.run_id AND f.digest=e.digest AND f.project_id=%s
                    JOIN autonomy_attempts a ON a.attempt_id=e.attempt_id AND a.run_id=e.run_id
                    WHERE e.digest=%s AND (e.run_id=%s OR EXISTS (
                      SELECT 1 FROM autonomy_turn_result_refs ref WHERE ref.run_id=%s AND ref.turn=%s
                        AND ref.producer_run_id=e.run_id AND ref.digest=e.digest))""",
                    (a["project_id"],source_digest,run_id,run_id,ctx["turn"])).fetchall()
                return [self._row_dict(row) for row in rows]
            if os.environ.get("AUTONOMY_STRICT_STAGE_CHAIN") == "1":
                stages_by_input={source:input_stages(source) for source in inputs}
                if stage=="treatment" and not any(x["stage"]=="direction" for rows in stages_by_input.values() for x in rows):
                    raise GatewayError("invalid_input","treatment must consume verified direction evidence")
                if stage=="actor" and not any(x["stage"]=="treatment" for rows in stages_by_input.values() for x in rows):
                    raise GatewayError("invalid_input","actor evidence must consume the approved treatment packet")
                if stage=="reaction":
                    sources=[x for rows in stages_by_input.values() for x in rows if x["stage"]=="actor"
                        and x["profile_mode"]=="actor" and x["hydration_mode"]=="actor"
                        and x["observed_profile"]!=a["observed_profile"]]
                    if not sources:
                        raise GatewayError("invalid_input","reaction must cite a different actor's verified return")
                if stage=="draft" and not any(x["stage"]=="actor" for rows in stages_by_input.values() for x in rows):
                    raise GatewayError("invalid_input","draft must consume a verified actor return")
                if stage=="development_review" and not any(x["stage"]=="draft" for rows in stages_by_input.values() for x in rows):
                    raise GatewayError("invalid_input","development review must cite the exact draft it reviews")
                if stage=="revision" and not any(x["stage"]=="development_review" for rows in stages_by_input.values() for x in rows):
                    raise GatewayError("invalid_input","revision must consume verified development feedback")
                if stage=="evaluation" and not any(x["stage"]=="revision" and x["digest"]==detail["whole_work_hash"]
                        for source in inputs for x in input_stages(source)):
                    raise GatewayError("invalid_input","evaluation must identify and receive the revised whole work")
                if stage=="actor":
                    closeout=conn.execute("SELECT 1 FROM autonomy_closeouts WHERE run_id=%s AND profile_id=%s AND closeout_id=%s",
                        (run_id,a["observed_profile"],detail["closeout_id"])).fetchone()
                    if not closeout:
                        raise GatewayError("forbidden","actor evidence must cite a confirmed closeout for this attempt profile")
            if stage=="delivery":
                revisions=conn.execute("""SELECT 1 FROM autonomy_stage_evidence e JOIN autonomy_artifacts f
                    ON f.run_id=e.run_id AND f.digest=e.digest WHERE f.project_id=%s AND e.digest=%s AND e.stage='revision' LIMIT 1""",
                    (a["project_id"],digest)).fetchone()
                approval=conn.execute("""SELECT 1 FROM autonomy_stage_evidence e JOIN autonomy_artifacts f
                    ON f.run_id=e.run_id AND f.digest=e.digest WHERE f.project_id=%s AND e.stage='evaluation'
                    AND e.detail->>'verdict'='sufficient' AND e.detail->>'whole_work_hash'=%s LIMIT 1""",
                    (a["project_id"],digest)).fetchone()
                if os.environ.get("AUTONOMY_STRICT_STAGE_CHAIN") == "1" and (not revisions or not approval):
                    raise GatewayError("conflict","delivery must match a revised manuscript with a sufficient evaluation")
                version=conn.execute("SELECT artifact_refs FROM autonomy_project_versions WHERE project_id=%s AND version=%s",
                    (a["project_id"],detail["checkpoint_version"])).fetchone()
                refs=version["artifact_refs"] if version and isinstance(version,dict) else (version[0] if version else [])
                if isinstance(refs,str):refs=json.loads(refs)
                if os.environ.get("AUTONOMY_STRICT_STAGE_CHAIN") == "1" and (not version or digest not in refs):
                    raise GatewayError("conflict","delivery must be the exact manuscript in its versioned project checkpoint")
            metadata={"stage":stage,"inputs":inputs,"detail":detail,"attempt_id":str(ctx["attempt_id"]),
                "profile_id":a["observed_profile"],"profile_mode":a["profile_mode"],"hydration_mode":a["hydration_mode"],
                "session_id":a["provider_session_id"],"sandbox_id":a["sandbox_id"],"hydration_proof":a["hydration_proof"]}
            conn.execute("INSERT INTO autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(project_id,digest,run_id) DO NOTHING",
                (a["project_id"],digest,run_id,media_type,raw,json.dumps(metadata)))
            old=conn.execute("SELECT body FROM autonomy_artifacts WHERE project_id=%s AND digest=%s AND run_id=%s",(a["project_id"],digest,run_id)).fetchone()
            oldbody=old["body"] if isinstance(old,dict) else old[0]
            if bytes(oldbody)!=raw: raise GatewayError("conflict","artifact digest replay has conflicting content")
            conn.execute("""INSERT INTO autonomy_stage_evidence(run_id,attempt_id,stage,digest,inputs,detail)
                VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (run_id,ctx["attempt_id"],stage,digest,json.dumps(inputs),json.dumps(detail)))
            prior=conn.execute("SELECT inputs,detail FROM autonomy_stage_evidence WHERE run_id=%s AND attempt_id=%s AND stage=%s AND digest=%s",
                (run_id,ctx["attempt_id"],stage,digest)).fetchone()
            old_inputs=prior["inputs"] if isinstance(prior,dict) else prior[0]
            old_detail=prior["detail"] if isinstance(prior,dict) else prior[1]
            if old_inputs!=inputs or old_detail!=detail:
                raise GatewayError("conflict","stage evidence digest replay has conflicting details")
        return {"run_id":run_id,"digest":digest,"media_type":media_type,"bytes":len(raw),"metadata":metadata}

    def closeout(self,principal_id:str,run_id:str,profile_id:str,category:str,closeout:dict,session_id:str|None,
                 broker_run_id:str|None=None,broker_turn_id:int|None=None,capability_id:str|None=None)->dict[str,Any]:
        self.assert_broker_run(principal_id,session_id,run_id,broker_run_id=broker_run_id,
            broker_turn_id=broker_turn_id,capability_id=capability_id)
        ctx=self.broker_context(principal_id,session_id,broker_run_id,broker_turn_id,capability_id)
        if run_id!=ctx["run_id"] or profile_id!=ctx.get("persona") or ctx.get("profile_mode")!="actor":
            raise GatewayError("forbidden","closeout must target the active actor profile")
        if self.closeout_adapter is None:
            raise GatewayError("unavailable","Companions closeout adapter is not configured")
        if category!="conversational":
            raise GatewayError("invalid_input","actor closeout must use the conversational category")
        operation_id=str(uuid.uuid5(uuid.UUID(run_id),"companions-closeout:"+profile_id))
        fields={"facts","texture","exchange","notes"}
        if set(closeout)-fields:
            raise GatewayError("invalid_input","closeout fields do not match the canonical conversational form")
        if closeout:
            closeout={**closeout,"notes":closeout.get("notes","")}
        with self.connect() as conn:
            prior=conn.execute("SELECT closeout_id,receipt,attempt_id,payload_hash FROM autonomy_closeouts WHERE run_id=%s AND profile_id=%s",(run_id,profile_id)).fetchone()
        if prior:
            item=self._row_dict(prior)
            if item.get("attempt_id") and str(item["attempt_id"])!=str(ctx.get("attempt_id")):
                raise GatewayError("forbidden","closeout belongs to another trusted actor attempt")
            if closeout:
                submitted_hash=canonical_hash(closeout)
                if item.get("payload_hash") and item["payload_hash"]!=submitted_hash:
                    raise GatewayError("conflict","closeout operation was replayed with changed fields")
            return {"run_id":run_id,"closeout_id":item["closeout_id"],"receipt":item["receipt"],"replayed":True}
        if not hasattr(self.closeout_adapter,"prepare") or not hasattr(self.closeout_adapter,"commit"):
            # Fixture compatibility. Isolated live bootstrap requires the
            # two-step metadata adapter configured in autonomy_pilot.
            receipt=self.closeout_adapter(profile_id=profile_id,category=category,**closeout)
            closeout_id=str(receipt.get("id") or receipt.get("closeout_id") or "")
            if not closeout_id: raise GatewayError("indeterminate","closeout backend returned no durable identifier")
            with self.connect() as conn:
                conn.execute("INSERT INTO autonomy_closeouts(run_id,profile_id,closeout_id,receipt,attempt_id,operation_id,payload_hash) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                    (run_id,profile_id,closeout_id,json.dumps(receipt),ctx.get("attempt_id"),operation_id,canonical_hash(closeout)))
            return {"run_id":run_id,"closeout_id":closeout_id,"receipt":receipt,"replayed":False}
        if not closeout:
            challenge=self.closeout_adapter.prepare(operation_id=operation_id,profile_id=profile_id,category=category)
            if challenge.get("operation_id")!=operation_id or challenge.get("state")!="prepared" or not isinstance(challenge.get("instructions"),list):
                raise GatewayError("indeterminate","canonical closeout preparation was not confirmed")
            return {"run_id":run_id,"operation_id":operation_id,"state":"prepared",
                "instructions":challenge["instructions"],"required_fields":challenge.get("required_fields",[])}
        required={"facts","texture","exchange"}
        if not required<=set(closeout) or any(not isinstance(closeout[k],str) or not closeout[k].strip() for k in required):
            raise GatewayError("invalid_input","closeout requires nonempty facts, texture and exchange")
        if "notes" in closeout and (not isinstance(closeout["notes"],str) or len(closeout["notes"])>600):
            raise GatewayError("invalid_input","closeout notes exceed the canonical limit")
        payload_hash=canonical_hash(closeout)
        challenge=self.closeout_adapter.prepare(operation_id=operation_id,profile_id=profile_id,category=category)
        if challenge.get("operation_id")!=operation_id or challenge.get("state") not in {"prepared","complete"}:
            raise GatewayError("indeterminate","canonical closeout preparation could not be reconciled")
        committed=self.closeout_adapter.commit(operation_id=operation_id,profile_id=profile_id,
            category=category,closeout=closeout,payload_hash=payload_hash)
        receipt=committed.get("receipt")
        closeout_id=str(receipt.get("id") or receipt.get("closeout_id") or "") if isinstance(receipt,dict) else ""
        if (committed.get("operation_id")!=operation_id or committed.get("state")!="complete"
                or not closeout_id or receipt.get("profile_id")!=profile_id):
            raise GatewayError("indeterminate","canonical closeout commit has no verified receipt")
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_closeouts(run_id,profile_id,closeout_id,receipt,attempt_id,operation_id,payload_hash) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,profile_id) DO NOTHING",
                (run_id,profile_id,closeout_id,json.dumps(receipt),ctx.get("attempt_id"),operation_id,payload_hash))
            stored=conn.execute("SELECT closeout_id,receipt,payload_hash FROM autonomy_closeouts WHERE run_id=%s AND profile_id=%s",(run_id,profile_id)).fetchone()
        item=self._row_dict(stored)
        if item["closeout_id"]!=closeout_id or item["payload_hash"]!=payload_hash:
            raise GatewayError("conflict","canonical closeout was concurrently committed with different fields")
        return {"run_id":run_id,"operation_id":operation_id,"closeout_id":closeout_id,
            "receipt":item["receipt"],"state":"complete","replayed":False}

    def load_turn_task(self, value: Any, *, profile_mode: str | None = None) -> tuple[Any,str]:
        """Executor TaskInputLoader: resolve canonical task and granted persona by IDs."""
        model=self.canonical_task_model
        if model is None:
            try:
                from task_system.io_models import TaskInput as model
            except ImportError:
                try: from io_models import TaskInput as model
                except ImportError as exc: raise GatewayError("unavailable","canonical task-system model is not configured") from exc
        with self.connect() as conn:
            row=conn.execute("""WITH RECURSIVE ancestry(run_id,parent_run_id,depth) AS (
                 SELECT run_id,parent_run_id,0 FROM autonomy_runs WHERE run_id=%s AND task_id=%s AND project_id=%s
                 UNION ALL SELECT p.run_id,p.parent_run_id,a.depth+1 FROM autonomy_runs p JOIN ancestry a ON p.run_id=a.parent_run_id)
                 SELECT t.canonical_input,t.persona,t.project_id,r.root_run_id,r.parent_run_id,
                   (SELECT max(depth) FROM ancestry) AS depth,r.project_version_read,
                   r.state,r.admission_closed,
                   EXISTS (SELECT 1 FROM autonomy_root_budgets b WHERE b.root_run_id=r.root_run_id
                           AND b.commission IS NOT NULL) AS commission_bound
                 FROM autonomy_tasks t JOIN autonomy_runs r USING(task_id,project_id)
                 WHERE r.run_id=%s AND r.task_id=%s AND r.project_id=%s
                 FOR UPDATE OF r""",
                (value.run_id,value.task_id,value.project_id,value.run_id,value.task_id,value.project_id)).fetchone()
            if not row: raise GatewayError("not_found","scoped task input not found")
            data=self._row_dict(row)
            # A queued root is admitted against a snapshot, but the first
            # ordinary turn must read the latest project checkpoint at actual
            # activation.  Once any attempt exists, the run's version is
            # immutable for retries/continuations.  The lock also serializes
            # two activation readers updating the same root snapshot.
            turn_number=getattr(value,"turn",None)
            if (turn_number==0 and str(data["root_run_id"])==str(value.run_id)
                    and data["parent_run_id"] is None
                    and not data.get("commission_bound")
                    and not data["admission_closed"]
                    and data["state"] in {"accepted","queued","running","waiting"}):
                attempt=conn.execute("SELECT 1 FROM autonomy_attempts WHERE run_id=%s AND turn=0 LIMIT 1",
                                     (value.run_id,)).fetchone()
                if not attempt:
                    latest=conn.execute("SELECT version FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1",
                                        (value.project_id,)).fetchone()
                    latest_version=(latest["version"] if isinstance(latest,dict) else latest[0]) if latest else None
                    if latest_version is not None and latest_version>data["project_version_read"]:
                        conn.execute("UPDATE autonomy_runs SET project_version_read=%s WHERE run_id=%s",
                                     (latest_version,value.run_id))
                        data["project_version_read"]=latest_version
        source,persona,project=(data["canonical_input"],data["persona"],data["project_id"])
        if isinstance(source,str): source=json.loads(source)
        task=model.model_validate(source)
        if (task.task_id!=value.task_id or project!=value.project_id or str(data["root_run_id"])!=value.root_run_id
            or data["depth"]!=value.depth):
            raise GatewayError("forbidden","task scope did not match coordinator input")
        refs=[]; hydrated=[]; total_artifact_bytes=0
        for item in value.result_refs:
            producer=str(item.get("run_id") if isinstance(item,dict) else item.run_id)
            digest=item.get("digest") if isinstance(item,dict) else item.digest
            if not re.fullmatch(r"[0-9a-f]{64}",digest or ""):
                raise GatewayError("invalid_input","result reference digest must be SHA-256")
            with self.connect() as conn:
                row=conn.execute("""SELECT r.run_id,r.task_id,r.project_id,t.persona,turn.task_output,turn.output_hash,
                        EXISTS (SELECT 1 FROM autonomy_child_handoffs hx WHERE hx.child_run_id=%s
                            AND hx.parent_run_id=r.run_id AND hx.digest=%s) AS is_handoff
                    FROM autonomy_runs r JOIN autonomy_tasks t USING(task_id,project_id)
                    JOIN autonomy_turns turn ON turn.run_id=r.run_id AND (turn.receipt_ref=%s OR EXISTS (
                        SELECT 1 FROM autonomy_child_handoffs h WHERE h.child_run_id=%s
                          AND h.parent_run_id=r.run_id AND h.digest=%s AND h.parent_turn=turn.turn))
                    WHERE r.run_id=%s AND r.project_id=%s
                      AND ((r.root_run_id=%s AND (
                            EXISTS (SELECT 1 FROM autonomy_turn_children j WHERE j.parent_run_id=%s AND j.child_run_id=r.run_id)
                            OR EXISTS (SELECT 1 FROM autonomy_child_handoffs h WHERE h.child_run_id=%s
                            AND h.parent_run_id=r.run_id AND h.digest=%s)))
                           OR (r.state='succeeded' AND EXISTS (SELECT 1 FROM autonomy_dependencies d
                           WHERE d.consumer_run_id=%s AND d.producer_run_id=r.run_id AND d.result_hash=%s)))
                    ORDER BY turn.turn DESC LIMIT 1""",
                    (value.run_id,digest,digest,value.run_id,digest,producer,value.project_id,value.root_run_id,
                     value.run_id,value.run_id,digest,value.run_id,digest)).fetchone()
                if not row: raise GatewayError("forbidden","result reference is not a joined child or declared dependency")
                result=self._row_dict(row); output=result["task_output"]
                if isinstance(output,str): output=json.loads(output)
                try: typed=self.canonical_output_model.model_validate_json(json.dumps(output)) if self.canonical_output_model else output
                except Exception as exc: raise GatewayError("unavailable","stored child output failed canonical validation") from exc
                typed_data=typed.model_dump(mode="json") if hasattr(typed,"model_dump") else output
                is_handoff=bool(result.get("is_handoff"))
                if typed_data.get("status")!="done" and not (is_handoff and typed_data.get("status")=="partial"):
                    raise GatewayError("dependency_failed","joined result is not a successful canonical TaskOutput")
                conn.execute("INSERT INTO autonomy_turn_result_refs(run_id,turn,producer_run_id,digest,output_hash) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    (value.run_id,value.turn,producer,digest,result["output_hash"]))
                conn.execute("INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    (value.run_id,producer,digest,value.turn))
                refs.append({"run_id":producer,"digest":digest,"task_id":result["task_id"],"persona":result["persona"],"output":typed_data})
                evidence=[]
                seen_artifact_digests: set[str] = set()
                for entry in typed_data.get("evidence",[]):
                    ref_digest=entry.get("reference")
                    if not re.fullmatch(r"[0-9a-f]{64}",ref_digest or "") or ref_digest in seen_artifact_digests: continue
                    artifact=conn.execute("SELECT body,media_type FROM autonomy_artifacts WHERE project_id=%s AND run_id=%s AND digest=%s",
                        (value.project_id,producer,ref_digest)).fetchone()
                    if not artifact: continue
                    seen_artifact_digests.add(ref_digest)
                    conn.execute("INSERT INTO autonomy_turn_result_refs(run_id,turn,producer_run_id,digest,output_hash) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (value.run_id,value.turn,producer,ref_digest,result["output_hash"]))
                    conn.execute("INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (value.run_id,producer,ref_digest,value.turn))
                    body=bytes(artifact["body"]); total_artifact_bytes+=len(body)
                    if total_artifact_bytes>256_000: raise GatewayError("budget_exhausted","joined artifact context exceeds the bounded continuity limit")
                    try: content=body.decode("utf-8")
                    except UnicodeDecodeError: content={"encoding":"base64","body":base64.b64encode(body).decode()}
                    evidence.append({"digest":ref_digest,"media_type":artifact["media_type"],"content":content})
                # Also authorize any retained engineering candidate patches bound
                # to THIS exact authorized producer receipt_hash (never patches
                # from other/failed attempts). Check byte length before
                # materializing full body against the 256 KB continuity budget,
                # and record authorization only in autonomy_turn_result_refs so
                # artifact digests are never replayed as turn receipt refs on
                # interactive resume.
                patch_meta_rows = conn.execute(
                    "SELECT digest, media_type, octet_length(body) AS body_bytes "
                    "FROM autonomy_artifacts "
                    "WHERE project_id=%s AND run_id=%s "
                    "  AND metadata->>'role'='engineering_candidate_patch' "
                    "  AND metadata->>'receipt_hash'=%s "
                    "ORDER BY digest",
                    (value.project_id, producer, digest),
                ).fetchall()
                for patch_meta in patch_meta_rows:
                    p_digest = patch_meta["digest"] if isinstance(patch_meta, dict) else patch_meta[0]
                    p_media = patch_meta["media_type"] if isinstance(patch_meta, dict) else patch_meta[1]
                    p_bytes = patch_meta["body_bytes"] if isinstance(patch_meta, dict) else patch_meta[2]
                    if not re.fullmatch(r"[0-9a-f]{64}", p_digest or "") or p_digest in seen_artifact_digests:
                        continue
                    if not isinstance(p_bytes, int) or p_bytes < 0 or total_artifact_bytes + p_bytes > 256_000:
                        continue
                    body_row = conn.execute(
                        "SELECT body FROM autonomy_artifacts "
                        "WHERE project_id=%s AND run_id=%s AND digest=%s "
                        "  AND metadata->>'role'='engineering_candidate_patch' "
                        "  AND metadata->>'receipt_hash'=%s",
                        (value.project_id, producer, p_digest, digest),
                    ).fetchone()
                    if not body_row:
                        continue
                    p_body = bytes(body_row["body"] if isinstance(body_row, dict) else body_row[0])
                    if total_artifact_bytes + len(p_body) > 256_000:
                        continue
                    seen_artifact_digests.add(p_digest)
                    conn.execute("INSERT INTO autonomy_turn_result_refs(run_id,turn,producer_run_id,digest,output_hash) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (value.run_id,value.turn,producer,p_digest,result["output_hash"]))
                    total_artifact_bytes += len(p_body)
                    try: p_content = p_body.decode("utf-8")
                    except UnicodeDecodeError: p_content = {"encoding": "base64", "body": base64.b64encode(p_body).decode()}
                    evidence.append({"digest": p_digest, "media_type": p_media, "content": p_content})
                if evidence: refs[-1]["artifacts"]=evidence
        checkpoint=None
        with self.connect() as conn:
            ancestry=conn.execute("WITH RECURSIVE a(run_id,parent_run_id) AS (SELECT run_id,parent_run_id FROM autonomy_runs WHERE run_id=%s UNION ALL SELECT p.run_id,p.parent_run_id FROM autonomy_runs p JOIN a ON p.run_id=a.parent_run_id) SELECT run_id FROM a",(value.run_id,)).fetchall()
            ancestor_ids=[str(r["run_id"]) if isinstance(r,dict) else str(r[0]) for r in ancestry]
            cp=conn.execute("SELECT version,objective,checkpoint,open_questions,next_action,state,artifact_refs FROM autonomy_project_versions WHERE project_id=%s AND (version=%s OR authored_by_run=ANY(%s)) ORDER BY version DESC LIMIT 1",
                (value.project_id,data["project_version_read"],ancestor_ids)).fetchone()
            if cp: checkpoint=self._row_dict(cp)
            prior=conn.execute("SELECT turn,task_output,receipt_ref FROM autonomy_turns WHERE run_id=%s AND turn<%s ORDER BY turn DESC LIMIT 1",(value.run_id,value.turn)).fetchone()
            if prior:
                prev=self._row_dict(prior); prior_output=prev["task_output"] if isinstance(prev["task_output"],dict) else json.loads(prev["task_output"])
            else: prior_output=None
        # Actor/editor sessions receive only references explicitly placed in
        # this turn's verified result_refs. They do not inherit an ancestor's
        # project checkpoint or their own earlier private packet.
        private_role=profile_mode in {"actor","editor"}
        if refs or (checkpoint and not private_role) or (prior_output and not private_role):
            continuity={"project_checkpoint":None if private_role else checkpoint,
                "previous_partial_turn":None if private_role else prior_output,
                "joined_results":refs}
            current_context=list(task.context or [])
            current_context.append("Trusted autonomy continuity:\n"+json.dumps(continuity,ensure_ascii=False,sort_keys=True))
            task=model.model_validate_json(json.dumps({**task.model_dump(mode="json"),"context":current_context}))
        return task,persona

    def load_turn_context(self, value: Any) -> dict[str,Any]:
        """Return canonical task plus trusted role, packet and root-budget context.

        The effective profile mode is selected from privileged project
        route_policy, never from TaskInput or the worker request. It remains
        distinct from canonical TaskInput.hydration_mode.
        """
        from types import SimpleNamespace
        raw=value if isinstance(value,dict) else vars(value)
        required={"project_id","task_id","run_id","root_run_id","deadline_at","depth","turn","result_refs"}
        if not required.issubset(raw):
            raise GatewayError("invalid_input","turn context envelope is incomplete")
        replay_fields={"attempt_id","activity_id","coordinator_run_id"}
        if ("activity_id" in raw or "coordinator_run_id" in raw) and not replay_fields.issubset(raw):
            raise GatewayError("invalid_input","committed replay binding is incomplete")
        turn=SimpleNamespace(**{key:raw[key] for key in required})
        with self.connect() as conn:
            row=conn.execute("""SELECT r.state,r.admission_closed,r.project_version_read,b.deadline_at,
                floor(extract(epoch from b.deadline_at-now()))::integer AS remaining_seconds,
                t.canonical_input,t.persona,p.route_policy,b.commission,
                r.human_interaction, root.human_interaction AS root_human_interaction
                FROM autonomy_runs r JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                JOIN autonomy_runs root ON root.run_id=r.root_run_id
                JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id
                JOIN autonomy_projects p ON p.project_id=r.project_id
                WHERE r.run_id=%s AND r.task_id=%s AND r.project_id=%s AND r.root_run_id=%s""",
                (turn.run_id,turn.task_id,turn.project_id,turn.root_run_id)).fetchone()
        if not row: raise GatewayError("not_found","turn context budget binding was not found")
        try:
            engine_deadline=datetime.fromisoformat(str(turn.deadline_at).replace("Z","+00:00"))
            engine_deadline=engine_deadline.astimezone(timezone.utc)
            stored_deadline=row["deadline_at"].astimezone(timezone.utc)
        except (TypeError,ValueError,AttributeError) as exc:
            raise GatewayError("invalid_input","engine deadline is not a UTC timestamp") from exc
        if engine_deadline!=stored_deadline:
            raise GatewayError("forbidden","engine deadline differs from the accepted root deadline")
        if replay_fields.issubset(raw):
            replay=self._load_committed_turn_replay(raw,stored_deadline=stored_deadline)
            if replay is not None:
                return {"committed_turn_replay":replay}
        state=row["state"]; closed=row["admission_closed"]
        policy=row["route_policy"] if isinstance(row["route_policy"],dict) else json.loads(row["route_policy"])
        if isinstance(row["canonical_input"],str): original=json.loads(row["canonical_input"])
        else: original=row["canonical_input"]
        profile_id=row["persona"]
        approval = row.get("commission")
        run_interaction = row.get("human_interaction")
        root_interaction = row.get("root_human_interaction")
        if isinstance(run_interaction, str):
            run_interaction = json.loads(run_interaction)
        if isinstance(root_interaction, str):
            root_interaction = json.loads(root_interaction)
        human_approved = is_human_approved(run_interaction) or is_human_approved(root_interaction)
        privileged_approved = (
            is_privileged_approved(
                run_interaction,
                repository=original.get("repository"),
                branch=original.get("branch"),
            )
            or is_privileged_approved(
                root_interaction,
                repository=original.get("repository"),
                branch=original.get("branch"),
            )
        )
        commission = None
        if approval is None:
            if not privileged_approved:
                reject_unsigned_protected_task(original.get("allowed_actions", []), policy, branch=original.get("branch"))
        else:
            commission = Commission.model_validate(approval["commission"])
            authorize_task(commission, policy, profile_id,
                           self.canonical_task_model.model_validate(original))
        profile_mode = self._resolve_profile_mode(policy, profile_id, original.get("hydration_mode"))
        if profile_mode not in {"actor","editor","conversation","workbench"}:
            raise GatewayError("forbidden","project policy does not authorize a trusted mode for this profile")
        # Re-resolve under the approved mode so private roles do not inherit
        # ancestor checkpoints or previous private turns.
        task,profile_id=self.load_turn_task(turn,profile_mode=profile_mode)
        requested_route={"model":original.get("model"),"reasoning_effort":original.get("reasoning_effort")}
        remaining=row["remaining_seconds"]
        admitted=not closed and state in {"accepted","queued","running","waiting"} and remaining>0
        packet={"project_checkpoint":None,"previous_partial_turn":None,"joined_results":[]}
        for item in task.context or []:
            if item.startswith("Trusted autonomy continuity:\n"):
                try: packet=json.loads(item.split("\n",1)[1])
                except (ValueError,IndexError):
                    raise GatewayError("unavailable","trusted turn packet could not be rendered")
        # load_turn_task may have advanced a root's activation snapshot while
        # holding its run lock; expose that exact value even for actor/editor
        # packets that intentionally withhold checkpoint contents.
        with self.connect() as conn:
            refreshed_version=conn.execute("SELECT project_version_read FROM autonomy_runs WHERE run_id=%s",
                                           (turn.run_id,)).fetchone()
        refreshed_version=(refreshed_version["project_version_read"]
                           if isinstance(refreshed_version,dict)
                           else refreshed_version[0]) if refreshed_version else row["project_version_read"]
        if profile_mode in {"conversation","workbench"}:
            try: catalog=load_public_companion_catalog()
            except (OSError,ValueError,json.JSONDecodeError) as exc:
                raise GatewayError("unavailable","approved public Companion catalog is unavailable") from exc
            identities={item["id"]:item for item in catalog["items"]}
            profile_modes=policy.get("profile_modes")
            if not isinstance(profile_modes,dict) or not profile_modes:
                raise GatewayError("forbidden","project policy has no approved persona roster")
            available=[]
            eligible = profile_modes
            if commission is not None:
                role = commission.roles[profile_id]
                eligible = role.delegates_to if DELEGATE in original["allowed_actions"] else []
                packet["commission"] = {
                    "root_task_id": commission.root_task["task_id"],
                    "deadline_utc": commission.deadline_utc,
                    "broker_url": PRIVATE_BROKER_URL,
                    "provider_destinations": list(CODEX_PROVIDER_DESTINATIONS),
                    "engineering": ENGINEERING in original["allowed_actions"],
                    "delegation_instruction": "Use the explicit spawn_subtask tool for any approved child.",
                    "child_routes": {child: {
                        "model": commission.roles[child].model,
                        "reasoning_effort": commission.roles[child].reasoning_effort,
                        "engineering": commission.roles[child].engineering,
                    } for child in eligible},
                }
                if commission.version == V2:
                    packet["commission"]["version"] = V2
                    packet["commission"]["publication"] = may_publish(
                        commission, profile_id, self.canonical_task_model.model_validate(original))
                    for child in eligible:
                        packet["commission"]["child_routes"][child]["publication"] = commission.roles[child].publication
            elif ((is_unattended_feature_branch(task.branch, policy)
                   and ENGINEERING in original.get("allowed_actions", []))
                  or (privileged_approved and ENGINEERING in original.get("allowed_actions", []))):
                packet["commission"] = {
                    "root_task_id": original["task_id"],
                    "deadline_utc": stored_deadline.isoformat().replace("+00:00", "Z"),
                    "broker_url": PRIVATE_BROKER_URL,
                    "provider_destinations": list(CODEX_PROVIDER_DESTINATIONS),
                    "engineering": True,
                    "version": V2,
                    "publication": PUBLISH in original.get("allowed_actions", []),
                    "delegation_instruction": "Use the explicit spawn_subtask tool for any approved child.",
                    "child_routes": {},
                }
            for profile in sorted(eligible):
                mode=profile_modes[profile]
                identity=identities.get(profile)
                if mode not in {"actor","editor","conversation","workbench"} or identity is None:
                    raise GatewayError("forbidden","project policy contains a non-catalog persona")
                available.append({"profile_id":profile,"display_name":identity["display_name"],
                    "lane":identity["lane"],"profile_mode":mode})
            packet["available_personas"]=available
        depth_now = max(0, int(getattr(turn, "depth", 0) or 0))
        remaining_depth = max(0, 4 - depth_now)
        has_workbench = (profile_mode == "workbench")
        can_publish_git = bool(
            has_workbench
            and (
                (commission is not None and commission.version == V2 and may_publish(commission, profile_id, self.canonical_task_model.model_validate(original)))
                or (
                    commission is None
                    and (
                        is_unattended_feature_branch(original.get("branch"), policy)
                        or privileged_approved
                    )
                    and ENGINEERING in original.get("allowed_actions", [])
                    and PUBLISH in original.get("allowed_actions", [])
                )
            )
        )
        cap_notes: list[str] = []
        if not has_workbench:
            cap_notes.append(
                f"Mode '{profile_mode}' has NO local repository checkout, shell execution, or live quota/provider API. "
                "Do not claim live repo/quota checks without provided references, and do not spawn 'workbench' subtasks for conversation-only personas."
            )
        else:
            cap_notes.append(
                "Mode 'workbench' has an isolated repository checkout and shell execution (offline pre-approved Python deps in /opt/autonomy-deps), "
                "but NO live host quota/provider-capacity API."
            )
        if remaining_depth == 0:
            packet["available_personas"] = []
            cap_notes.append(
                "DIRECT EXECUTION REQUIRED (depth 4/4): spawn_subtask is disabled in this turn—execute directly with your available tools or return status='blocked'."
            )
        packet["runtime_capabilities"] = {
            "effective_profile_mode": profile_mode,
            "has_repository_workspace": has_workbench,
            "has_shell_execution": has_workbench,
            "has_live_quota_api": False,
            "can_publish_git": can_publish_git,
            "delegation_depth": depth_now,
            "max_delegation_depth": 4,
            "remaining_delegation_depth": remaining_depth,
            "can_delegate": remaining_depth > 0,
            "direct_execution_required": remaining_depth == 0,
            "guidance": " ".join(cap_notes),
        }
        if run_interaction or root_interaction:
            merged_interaction = dict(root_interaction or {})
            if isinstance(run_interaction, dict):
                merged_interaction.update(run_interaction)
            merged_interaction["approved"] = human_approved
            merged_interaction["privileged_approved"] = privileged_approved
            merged_interaction["totp_verified"] = is_totp_already_verified(run_interaction, root_interaction)
            packet["human_interaction"] = merged_interaction
        return {"admitted":admitted,"task":task.model_dump(mode="json"),"persona":profile_id,
            "profile_id":profile_id,"profile_mode":profile_mode,
            "hydration_mode":profile_mode,"canonical_task_hydration_mode":task.hydration_mode,
            "project_version_read":refreshed_version,
            "authorized_packet":packet,"attempt_id":raw.get("attempt_id"),
            "activity_id":None,"requested_route":requested_route,
            "root_deadline_at":stored_deadline.isoformat(),"remaining_seconds":remaining}

    def _load_committed_turn_replay(self, raw: dict[str, Any], *, stored_deadline: datetime) -> dict[str, Any] | None:
        """Return only a fully proven result for the exact native activity binding.

        This is a read-only fast path and intentionally runs before task
        hydration. A committed turn without matching terminal evidence is a
        fence, never permission to execute it again.
        """
        identity=(raw.get("project_id"),raw.get("task_id"),raw.get("run_id"),
                  raw.get("root_run_id"),raw.get("turn"))
        attempt_id,activity_id,coordinator_id=(raw.get("attempt_id"),raw.get("activity_id"),
                                                raw.get("coordinator_run_id"))
        if (type(raw.get("turn")) is not int or raw["turn"] < 0
                or not all(isinstance(item,str) and item for item in
                           (raw.get("project_id"),raw.get("task_id"),raw.get("run_id"),
                            raw.get("root_run_id"),attempt_id,activity_id,coordinator_id))):
            raise GatewayError("invalid_input","committed replay binding is invalid")
        with self.connect() as conn:
            row=conn.execute("""SELECT r.state,r.admission_closed,r.project_id,r.task_id,
                    r.root_run_id,r.native_run_id,root.state AS root_state,
                    root.admission_closed AS root_admission_closed,b.deadline_at,
                    r.receipt_hash AS run_receipt_hash,
                    t.task_output,t.receipt_ref,t.output_hash,t.children,
                    original.reason AS original_reason,original.candidate_id AS original_candidate_id,
                    original.task_output AS original_task_output,
                    original.output_hash AS original_output_hash,
                    original.receipt_ref AS original_receipt_ref,
                    original.receipt_body AS original_receipt_body,
                    candidate.candidate_id AS candidate_id,candidate.run_id AS candidate_run_id,
                    candidate.turn AS candidate_turn,candidate.attempt_id AS candidate_attempt_id,
                    candidate.status AS candidate_status,candidate.receipt_ref AS candidate_receipt_ref,
                    candidate.committed_at AS candidate_committed_at,
                    EXISTS(SELECT 1 FROM autonomy_checkpoint_candidates any_candidate
                        WHERE any_candidate.run_id=r.run_id AND any_candidate.turn=t.turn
                          AND any_candidate.status='conflict') AS has_conflict_candidate,
                    result.task_output AS terminal_task_output,
                    result.receipt_hash AS terminal_receipt_hash,
                    a.attempt_id,a.native_activity_id,a.provider_started,a.provider_pid,
                    a.provider_session_id,
                    a.effective_route_verified,a.cleanup_state,a.cleanup_verified,
                    a.cleanup_proof,a.receipt_hash,ad.state AS admission_state,
                    ad.receipt_hash AS admission_receipt_hash,ad.provider_observed,
                    ad.turn_counted,receipt.receipt_hash AS raw_receipt_hash,
                    receipt.body AS raw_receipt_body
                FROM autonomy_runs r
                JOIN autonomy_runs root ON root.run_id=r.root_run_id
                JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                JOIN autonomy_turns t ON t.run_id=r.run_id AND t.turn=%s
                LEFT JOIN autonomy_turn_originals original ON original.run_id=t.run_id AND original.turn=t.turn
                LEFT JOIN autonomy_checkpoint_candidates candidate ON candidate.candidate_id=original.candidate_id
                LEFT JOIN autonomy_results result ON result.run_id=r.run_id
                LEFT JOIN autonomy_attempts a ON a.attempt_id=%s AND a.run_id=r.run_id AND a.turn=t.turn
                LEFT JOIN autonomy_turn_admissions ad ON ad.attempt_id=a.attempt_id
                    AND ad.run_id=r.run_id AND ad.turn=t.turn
                LEFT JOIN autonomy_attempt_receipts receipt ON receipt.attempt_id=a.attempt_id
                    AND receipt.run_id=r.run_id
                WHERE r.run_id=%s""",(raw["turn"],attempt_id,raw["run_id"])).fetchone()
        if not row:
            # Distinguish an uncommitted fresh turn from a committed turn whose
            # replay proof is absent. The latter must fail closed.
            with self.connect() as conn:
                exists=conn.execute("SELECT 1 FROM autonomy_turns WHERE run_id=%s AND turn=%s",
                                     (raw["run_id"],raw["turn"])).fetchone()
            if exists:
                raise GatewayError("indeterminate","committed turn has no exact replay binding")
            return None
        val=lambda key,index: row[key] if isinstance(row,dict) else row[index]
        fields=("state","admission_closed","project_id","task_id","root_run_id","native_run_id",
                "root_state","root_admission_closed","deadline_at","run_receipt_hash",
                "task_output","receipt_ref","output_hash","children",
                "original_reason","original_candidate_id","original_task_output","original_output_hash",
                "original_receipt_ref","original_receipt_body","candidate_id","candidate_run_id",
                "candidate_turn","candidate_attempt_id","candidate_status","candidate_receipt_ref",
                "candidate_committed_at","has_conflict_candidate",
                "terminal_task_output","terminal_receipt_hash",
                "attempt_id","native_activity_id","provider_started","provider_pid","provider_session_id",
                "effective_route_verified",
                "cleanup_state","cleanup_verified","cleanup_proof","receipt_hash","admission_state",
                "admission_receipt_hash","provider_observed","turn_counted","raw_receipt_hash","raw_receipt_body")
        data={name:val(name,index) for index,name in enumerate(fields)}
        if ((data["project_id"],data["task_id"],str(raw["run_id"]),str(data["root_run_id"])) !=
                (identity[0],identity[1],str(identity[2]),str(identity[3]))
                or str(data["attempt_id"])!=str(attempt_id)
                or data["native_activity_id"]!=activity_id
                or data["native_run_id"]!=coordinator_id):
            raise GatewayError("indeterminate","committed turn native identity does not match replay")
        if data["deadline_at"].astimezone(timezone.utc)!=stored_deadline:
            raise GatewayError("forbidden","committed replay deadline differs from the accepted root deadline")
        if (data["admission_closed"] or data["root_admission_closed"]
                or data["state"] in {"uncertain","cancelling","cancelled"}
                or data["root_state"] in {"uncertain","cancelling","cancelled"}):
            raise GatewayError("indeterminate","committed turn is fenced by cancellation or uncertain state")
        proof=data["cleanup_proof"]
        if isinstance(proof,str):
            try: proof=json.loads(proof)
            except ValueError: proof=None
        body=data["raw_receipt_body"]
        if isinstance(body,memoryview): body=bytes(body)
        try:
            receipt=json.loads(bytes(body).decode("utf-8")) if body is not None else None
        except (UnicodeError,ValueError,TypeError):
            receipt=None
        digest=hashlib.sha256(bytes(body)).hexdigest() if isinstance(body,(bytes,bytearray,memoryview)) else None
        receipt_meta=receipt.get("execution_metadata") if isinstance(receipt,dict) else None
        if not isinstance(receipt_meta,dict): receipt_meta={}
        if not (data["provider_started"] is True and data["effective_route_verified"] is True
                and data["cleanup_state"]=="reaped" and data["cleanup_verified"] is True
                and isinstance(proof,dict) and proof.get("provider_started") is True
                and proof.get("provider_process_supervised") is True
                and type(data["provider_pid"]) is int and data["provider_pid"]>0
                and proof.get("provider_pid")==data["provider_pid"]
                and type(proof.get("provider_exit_code")) is int
                and proof["provider_exit_code"]>=0 and proof["provider_exit_code"]!=125
                and proof.get("termination_confirmed") is not False
                and proof.get("receipt_hash")==data["receipt_ref"]
                and receipt_meta.get("provider_process_id")==data["provider_pid"]
                and receipt_meta.get("provider_exit_code")==proof.get("provider_exit_code")
                and receipt_meta.get("termination_confirmed") is not False
                and receipt.get("session_id")==data["provider_session_id"]
                and data["receipt_hash"]==data["receipt_ref"]
                and data["admission_state"]=="complete" and data["provider_observed"] is True
                and data["turn_counted"] is True
                and data["admission_receipt_hash"]==data["receipt_ref"]
                and data["raw_receipt_hash"]==data["receipt_ref"] and digest==data["receipt_ref"]
                and receipt_meta.get("receipt_state")=="terminal"
                and receipt_meta.get("receipt_persisted") is True
                and receipt_meta.get("provider_started") is True
                and receipt_meta.get("provider_process_supervised") is True):
            raise GatewayError("indeterminate","committed turn lacks verified terminal attempt evidence")
        output=data["task_output"]
        if isinstance(output,str):
            try: output=json.loads(output)
            except ValueError as exc: raise GatewayError("indeterminate","committed TaskOutput is unreadable") from exc
        children=data["children"]
        if isinstance(children,str):
            try: children=json.loads(children)
            except ValueError as exc: raise GatewayError("indeterminate","committed child references are unreadable") from exc
        if self.canonical_output_model is None:
            raise GatewayError("unavailable","pinned canonical TaskOutput model is not configured")
        try:
            output=self.canonical_output_model.model_validate_json(json.dumps(output))
            output_data=output.model_dump(mode="json")
        except Exception as exc:
            raise GatewayError("indeterminate","committed TaskOutput is not canonical") from exc
        if (output.task_id!=raw["task_id"] or canonical_hash(output_data)!=data["output_hash"]
                or not isinstance(children,list)):
            raise GatewayError("indeterminate","committed TaskOutput hash or child references do not verify")
        replay_children=children
        if data["original_reason"]=="checkpoint_cas_conflict" or data["has_conflict_candidate"]:
            original=data["original_task_output"]
            original_body=data["original_receipt_body"]
            if isinstance(original,str):
                try: original=json.loads(original)
                except ValueError: original=None
            if isinstance(original_body,memoryview): original_body=bytes(original_body)
            original_digest=(hashlib.sha256(bytes(original_body)).hexdigest()
                if isinstance(original_body,(bytes,bytearray,memoryview)) else None)
            try:
                original_model=self.canonical_output_model.model_validate_json(json.dumps(original))
                original_data=original_model.model_dump(mode="json")
            except Exception:
                original_data=None
            if not (output.status.value=="partial"
                    and data["original_reason"]=="checkpoint_cas_conflict"
                    and data["original_candidate_id"] is not None
                    and str(data["candidate_id"])==str(data["original_candidate_id"])
                    and str(data["candidate_run_id"])==str(raw["run_id"])
                    and data["candidate_turn"]==raw["turn"]
                    and str(data["candidate_attempt_id"])==str(attempt_id)
                    and data["candidate_status"]=="conflict"
                    and data["candidate_receipt_ref"]==data["receipt_ref"]
                    and data["candidate_committed_at"] is not None
                    and data["original_receipt_ref"]==data["receipt_ref"]
                    and isinstance(original_data,dict)
                    and canonical_hash(original_data)==data["original_output_hash"]
                    and original_model.task_id==raw["task_id"]
                    and original_digest==data["receipt_ref"]):
                raise GatewayError("indeterminate","checkpoint conflict replay lacks exact candidate evidence")
            replay_children=[]
        if output.status.value!="partial":
            terminal=data["terminal_task_output"]
            if isinstance(terminal,str):
                try: terminal=json.loads(terminal)
                except ValueError: terminal=None
            terminal_state={"done":"succeeded","blocked":"blocked","failed":"failed"}.get(output.status.value)
            if (not isinstance(terminal,dict) or terminal!=output_data
                    or canonical_hash(terminal)!=data["output_hash"]
                    or data["terminal_receipt_hash"]!=data["receipt_ref"]
                    or data["run_receipt_hash"]!=data["receipt_ref"]
                    or data["state"]!=terminal_state):
                raise GatewayError("indeterminate","terminal turn has not been authoritatively published")
        return {"schema_version":1,"project_id":raw["project_id"],"task_id":raw["task_id"],
            "run_id":str(raw["run_id"]),"root_run_id":str(raw["root_run_id"]),"turn":raw["turn"],
            "attempt_id":str(attempt_id),"activity_id":activity_id,"coordinator_run_id":coordinator_id,
            "receipt_ref":data["receipt_ref"],"receipt_sha256":digest,
            "output_hash":data["output_hash"],
            "task_output":output_data,"children":replay_children}

    def commit_turn(self, value: Any, task: Any, output: Any, receipt_ref: str) -> list[dict]:
        """Executor IntentJournal: checkpoint output and unlock turn-scoped intents atomically."""
        if not re.fullmatch(r"[0-9a-f]{64}",receipt_ref or ""):
            raise GatewayError("invalid_input","turn receipt reference must be SHA-256")
        output_model=self.canonical_output_model
        if output_model is None:
            try: from task_system.io_models import TaskOutput as output_model
            except ImportError:
                try: from io_models import TaskOutput as output_model
                except ImportError as exc: raise GatewayError("unavailable","pinned canonical TaskOutput model is not configured") from exc
        try:
            output_json=json.dumps(output.model_dump(mode="json") if hasattr(output,"model_dump") else output)
            output=output_model.model_validate_json(output_json)
        except Exception as exc: raise GatewayError("invalid_input","turn output does not satisfy canonical TaskOutput") from exc
        output_data=output.model_dump(mode="json")
        output_hash=canonical_hash(output_data)
        original_output_data=dict(output_data)
        original_output_hash=output_hash
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            from .autonomy_budgets import RootBudgetGuard
            _root,budget,run_state=RootBudgetGuard.lock_root(conn,value.run_id)
            if (run_state["admission_closed"] or budget["root_admission_closed"]
                or run_state["state"] not in {"accepted","queued","running","waiting"}
                or budget["root_state"] not in {"accepted","queued","running","waiting"}
                or budget["remaining_seconds"]<=0):
                reason="cancelled" if (run_state["admission_closed"] or budget["root_admission_closed"]) else "execution_fenced"
                conn.execute("INSERT INTO autonomy_late_turn_receipts(run_id,turn,task_output,receipt_ref,output_hash,reason) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,turn) DO NOTHING",
                    (value.run_id,value.turn,json.dumps(output_data),receipt_ref,output_hash,reason))
                old=conn.execute("SELECT output_hash,receipt_ref FROM autonomy_late_turn_receipts WHERE run_id=%s AND turn=%s",
                    (value.run_id,value.turn)).fetchone()
                pair=(old["output_hash"],old["receipt_ref"]) if isinstance(old,dict) else old
                if pair!=(output_hash,receipt_ref): raise GatewayError("conflict","late turn receipt replay conflicts with immutable evidence")
                conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id=%s AND turn=%s",(value.run_id,value.turn))
                return []
            run=conn.execute("SELECT r.root_run_id,r.project_id,r.task_id,r.admission_closed,r.project_version_read,t.persona FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id WHERE r.run_id=%s FOR UPDATE OF r",(value.run_id,)).fetchone()
            if not run: raise GatewayError("not_found","logical run not found")
            root,project,task_id,closed,project_version,task_persona=(run["root_run_id"],run["project_id"],run["task_id"],run["admission_closed"],run["project_version_read"],run["persona"]) if isinstance(run,dict) else run
            if (str(root),project,task_id)!=(value.root_run_id,value.project_id,value.task_id) or output.task_id!=task_id:
                raise GatewayError("forbidden","turn envelope does not match registered task tree")
            root_row=conn.execute("SELECT admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(value.root_run_id,)).fetchone()
            root_closed=root_row["admission_closed"] if isinstance(root_row,dict) else root_row[0]
            if closed or root_closed:
                raise GatewayError("conflict","turn admission was closed before checkpoint commit")
            policy_row=conn.execute("SELECT route_policy FROM autonomy_projects WHERE project_id=%s AND active",(project,)).fetchone()
            if not policy_row: raise GatewayError("not_found","project route policy not found")
            route_policy=policy_row["route_policy"] if isinstance(policy_row,dict) else policy_row[0]
            if isinstance(route_policy,str): route_policy=json.loads(route_policy)
            trusted_profile_mode = self._resolve_profile_mode(route_policy, task_persona, getattr(task, "hydration_mode", None))
            if trusted_profile_mode not in {"actor","editor","conversation","workbench"}:
                raise GatewayError("forbidden","task persona has no approved role mode")
            attempt=conn.execute("""SELECT a.attempt_id,a.profile_mode,a.provider_started,a.effective_route_verified,
                        a.cleanup_state,a.cleanup_verified,a.cleanup_proof,a.receipt_hash,admission.state AS admission_state
                    FROM autonomy_attempts a LEFT JOIN autonomy_turn_admissions admission
                        ON admission.attempt_id=a.attempt_id
                    WHERE a.run_id=%s AND a.turn=%s
                    ORDER BY a.attempt_no DESC LIMIT 1 FOR UPDATE OF a""",
                (value.run_id,value.turn)).fetchone()
            if attempt and attempt["profile_mode"]!=trusted_profile_mode:
                raise GatewayError("forbidden","attempt role mode does not match the approved project role")
            if not attempt and not self.fixture_receipts_allowed:
                raise GatewayError("indeterminate","turn commit requires a trusted attempt binding")
            verified_attempt_id=attempt["attempt_id"] if attempt else None
            if not self.fixture_receipts_allowed:
                started_clean=(attempt and attempt["provider_started"] and attempt["effective_route_verified"]
                        and attempt["cleanup_state"]=="reaped" and attempt["cleanup_verified"]
                        and attempt["admission_state"]=="complete" and attempt["receipt_hash"]==receipt_ref)
                proof=attempt["cleanup_proof"] if attempt else None
                if isinstance(proof,str):
                    try: proof=json.loads(proof)
                    except ValueError: proof=None
                prestart_blocked=(attempt and not attempt["provider_started"]
                    and not attempt["effective_route_verified"] and attempt["cleanup_state"]=="clean"
                    and attempt["cleanup_verified"] and attempt["admission_state"]=="not_started_failed"
                    and attempt["receipt_hash"]==receipt_ref and isinstance(proof,dict)
                    and proof.get("provider_started") is False and proof.get("provider_pid") is None
                    and proof.get("terminal_status") in {"blocked","failed"}
                    and output.status.value in {"blocked","failed"}
                    and not output.evidence and not (output.subtasks or []))
                if not (started_clean or prestart_blocked):
                    _LOGGER.warning(
                        "commit_turn_rejected_unverified_attempt run_id=%s turn=%s attempt_id=%s "
                        "provider_started=%s cleanup_state=%s cleanup_verified=%s admission_state=%s receipt_matched=%s",
                        value.run_id,
                        value.turn,
                        str(attempt["attempt_id"]) if attempt else None,
                        attempt["provider_started"] if attempt else None,
                        attempt["cleanup_state"] if attempt else None,
                        attempt["cleanup_verified"] if attempt else None,
                        attempt["admission_state"] if attempt else None,
                        (attempt["receipt_hash"] == receipt_ref) if attempt else False,
                    )
                    raise GatewayError("indeterminate","turn commit requires this attempt's verified terminal receipt and process cleanup")
            # A broker checkpoint is only a staged proposal.  Resolve it while
            # holding the same transaction used for the turn receipt/output;
            # this is the sole publication path for worker-authored versions.
            candidate_row=conn.execute("""SELECT * FROM autonomy_checkpoint_candidates
                WHERE run_id=%s AND turn=%s AND attempt_id=%s
                  AND status IN ('staged','published','conflict')
                ORDER BY created_at DESC LIMIT 1 FOR UPDATE""",
                (value.run_id, value.turn, attempt["attempt_id"] if attempt else getattr(value,"attempt_id",None))).fetchone()
            candidate=self._row_dict(candidate_row) if candidate_row else None
            checkpoint_outcome=None
            if candidate and candidate["status"]=="staged":
                # Bind the exact verified receipt to the proposal before any
                # CAS decision.  The attempt receipt table contains immutable
                # raw canonical bytes when running outside fixture mode.
                if candidate.get("receipt_ref") not in (None, receipt_ref):
                    raise GatewayError("conflict","checkpoint candidate was already bound to another receipt")
                receipt_row=conn.execute("SELECT body FROM autonomy_attempt_receipts WHERE attempt_id=%s AND receipt_hash=%s",
                                         (candidate["attempt_id"],receipt_ref)).fetchone()
                raw_receipt=(receipt_row["body"] if isinstance(receipt_row,dict) else receipt_row[0]) if receipt_row else None
                conn.execute("UPDATE autonomy_checkpoint_candidates SET receipt_ref=%s WHERE candidate_id=%s",
                             (receipt_ref,candidate["candidate_id"]))
                # Project row lock serializes this CAS with direct management
                # writes and with other turn publications.
                conn.execute("SELECT project_id FROM autonomy_projects WHERE project_id=%s AND active FOR UPDATE",
                             (project,)).fetchone()
                current_row=conn.execute("SELECT version,objective FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1 FOR UPDATE",
                                         (project,)).fetchone()
                current_version=(current_row["version"] if isinstance(current_row,dict) else current_row[0])
                if current_version != candidate["expected_version"]:
                    remaining=(f"Checkpoint publication conflicted with project version {current_version}; "
                               f"candidate {candidate['candidate_hash']} proposed version {candidate['proposed_version']}. "
                               "Start a fresh ordinary turn and reread the actual project checkpoint.")
                    partial_payload={"task_id":task_id,"status":"partial",
                                     "summary":"The verified work was retained, but its project checkpoint lost the compare-and-swap race.",
                                     "remaining_work":remaining,"subtasks":[]}
                    try:
                        partial=output_model.model_validate_json(json.dumps(partial_payload))
                    except Exception as exc:
                        raise GatewayError("unavailable","canonical partial conflict output is unavailable") from exc
                    output_data=partial.model_dump(mode="json")
                    output_hash=canonical_hash(output_data)
                    conn.execute("""INSERT INTO autonomy_turn_originals
                        (run_id,turn,candidate_id,task_output,output_hash,receipt_ref,receipt_body,reason)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,'checkpoint_cas_conflict')
                        ON CONFLICT(run_id,turn) DO NOTHING""",
                        (value.run_id,value.turn,candidate["candidate_id"],json.dumps(original_output_data),
                         original_output_hash,receipt_ref,raw_receipt))
                    conn.execute("UPDATE autonomy_checkpoint_candidates SET status='conflict',conflict_version=%s,committed_at=now() WHERE candidate_id=%s",
                                 (current_version,candidate["candidate_id"]))
                    checkpoint_outcome={"status":"conflict","candidate_id":str(candidate["candidate_id"]),
                                       "candidate_digest":candidate["candidate_hash"],
                                       "expected_version":candidate["expected_version"],
                                       "current_version":current_version,"published":False,
                                       "continuation":"fresh_ordinary_turn"}
                else:
                    objective=current_row["objective"] if isinstance(current_row,dict) else current_row[1]
                    candidate_checkpoint=candidate["checkpoint"]
                    candidate_questions=candidate["open_questions"]
                    candidate_refs=candidate["artifact_refs"]
                    # Drivers may return jsonb as text rather than native JSON;
                    # normalize each value explicitly (mutating ``locals`` is
                    # not reliable in Python function frames).
                    if isinstance(candidate_checkpoint,str): candidate_checkpoint=json.loads(candidate_checkpoint)
                    if isinstance(candidate_questions,str): candidate_questions=json.loads(candidate_questions)
                    if isinstance(candidate_refs,str): candidate_refs=json.loads(candidate_refs)
                    conn.execute("""INSERT INTO autonomy_project_versions
                        (project_id,version,objective,checkpoint,open_questions,next_action,state,artifact_refs,authored_by_run)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (project,candidate["proposed_version"],objective,json.dumps(candidate_checkpoint),
                         json.dumps(candidate_questions),candidate["next_action"],candidate["state"],
                         json.dumps(candidate_refs),str(value.run_id)))
                    conn.execute("UPDATE autonomy_checkpoint_candidates SET status='published',published_version=%s,receipt_ref=%s,committed_at=now() WHERE candidate_id=%s",
                                 (candidate["proposed_version"],receipt_ref,candidate["candidate_id"]))
                    conn.execute("""INSERT INTO autonomy_turn_originals
                        (run_id,turn,candidate_id,task_output,output_hash,receipt_ref,receipt_body,reason)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,'checkpoint_published')
                        ON CONFLICT(run_id,turn) DO NOTHING""",
                        (value.run_id,value.turn,candidate["candidate_id"],json.dumps(original_output_data),
                         original_output_hash,receipt_ref,raw_receipt))
                    checkpoint_outcome={"status":"published","candidate_id":str(candidate["candidate_id"]),
                                       "candidate_digest":candidate["candidate_hash"],
                                       "version":candidate["proposed_version"],"published":True}
            previous=conn.execute("SELECT output_hash,receipt_ref,children FROM autonomy_turns WHERE run_id=%s AND turn=%s FOR UPDATE",(value.run_id,value.turn)).fetchone()
            if previous:
                old=(previous["output_hash"],previous["receipt_ref"],previous["children"]) if isinstance(previous,dict) else previous
                if old[0]!=output_hash or old[1]!=receipt_ref:
                    # A CAS loser stores the original model output separately,
                    # while the canonical turn is the bounded PARTIAL
                    # continuation envelope.  Retries send the same original
                    # output and must replay that typed outcome, not become a
                    # false immutable-output conflict.
                    original=conn.execute("""SELECT o.output_hash,o.receipt_ref,
                            o.candidate_id,c.status
                        FROM autonomy_turn_originals o
                        LEFT JOIN autonomy_checkpoint_candidates c
                          ON c.candidate_id=o.candidate_id
                        WHERE o.run_id=%s AND o.turn=%s""",
                        (value.run_id,value.turn)).fetchone()
                    original_values=((original["output_hash"],original["receipt_ref"],
                                      original["candidate_id"],original["status"])
                                     if isinstance(original,dict) else original)
                    if (not original_values or original_values[0]!=output_hash
                            or original_values[1]!=receipt_ref):
                        raise GatewayError("conflict","turn checkpoint is immutable")
                    stored_output=conn.execute(
                        "SELECT task_output FROM autonomy_turns WHERE run_id=%s AND turn=%s",
                        (value.run_id,value.turn)).fetchone()
                    override=(stored_output["task_output"] if isinstance(stored_output,dict)
                              else stored_output[0]) if stored_output else None
                    if isinstance(override,str):
                        override=json.loads(override)
                    replay_status=("conflict" if original_values[3]=="conflict"
                                   else "published")
                    replay_outcome={"status":replay_status,
                                    "candidate_id":str(original_values[2])
                                    if original_values[2] else None,
                                    "published":replay_status=="published"}
                    return CommitTurnOutcome([], outcome=replay_outcome,
                                             output_override=override
                                             if replay_status=="conflict" else None)
                children=old[2] if isinstance(old[2],list) else json.loads(old[2])
                return CommitTurnOutcome(children,outcome=checkpoint_outcome)
            # A stale checkpoint is retained as a technical PARTIAL turn.  Do
            # not launch the original model's child intents from that loser;
            # the next fresh ordinary turn must re-evaluate them against the
            # winning checkpoint.
            child_specs=[] if checkpoint_outcome and checkpoint_outcome.get("status")=="conflict" else list(getattr(output,"subtasks",[]) or [])
            if not fence["admission_open"]:
                child_specs = []
            if child_specs:
                budget = conn.execute("SELECT commission FROM autonomy_root_budgets WHERE root_run_id=%s",
                                      (value.root_run_id,)).fetchone()
                if budget and budget["commission"] is not None:
                    raise GatewayError("forbidden", "commission descendants require explicit role-bound spawn")
            if child_specs and trusted_profile_mode not in {"conversation","workbench"}:
                raise GatewayError("forbidden","fallback child intents require the trusted conversation or workbench role")
            if value.depth>=4 and child_specs:
                raise GatewayError("budget_exhausted","delegation depth limit reached")
            # Serialize the root-wide cap across sibling commits and count only
            # genuinely new fallback intents after unioning MCP intents.
            count=conn.execute("SELECT count(*) FROM autonomy_runs WHERE root_run_id=%s",(value.root_run_id,)).fetchone()
            total=count[0] if not isinstance(count,dict) else next(iter(count.values()))
            # Canonical TaskOutput.Subtask is intentionally small. Expand it
            # inside the trusted journal from the admitted parent TaskInput;
            # never ask the model to invent repository pins or route metadata.
            canonical=self.canonical_task_model or task.__class__
            for index,subtask in enumerate(child_specs):
                sub=subtask.model_dump(mode="json") if hasattr(subtask,"model_dump") else dict(subtask)
                objective=sub["objective"].strip()
                existing=conn.execute("SELECT r.run_id,r.task_id,t.canonical_input FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id WHERE r.parent_run_id=%s AND r.spawn_turn=%s AND t.canonical_input->>'objective'=%s ORDER BY r.accepted_at,r.run_id LIMIT 1 FOR UPDATE OF r",
                                      (value.run_id,value.turn,objective)).fetchone()
                if existing: continue
                if total>=32: raise GatewayError("budget_exhausted","root task limit reached")
                child_task_id=str(uuid.uuid5(uuid.NAMESPACE_URL,f"autonomy-subtask:{value.run_id}:{value.turn}:{index}:{canonical_hash(sub)}"))
                child_payload=task.model_dump(mode="json")
                child_payload.update({"task_id":child_task_id,"parent_id":task.task_id,"objective":objective,
                    "context":[*task.context,"Delegation reason: "+sub["reason"]],
                    "time_limit_minutes":min(int(sub["estimated_minutes"]),15),
                    "deliverable":"Evidence for subtask: "+objective,"acceptance_criteria":[objective]})
                child_task=canonical.model_validate(child_payload).model_dump(mode="json")
                child_run_id=uuid.uuid5(uuid.NAMESPACE_URL,f"autonomy-subtask-run:{value.run_id}:{value.turn}:{index}:{canonical_hash(sub)}")
                conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,%s,%s,%s,%s)",
                             (child_task_id,value.project_id,task.task_id,task_persona,json.dumps(child_task),canonical_hash(child_task)))
                conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin,caller_run_id,spawn_turn,spawn_attempt_id,intent_state) VALUES(%s,%s,%s,%s,%s,%s,'accepted','agent_spawn',%s,%s,%s,'ready')",
                             (child_run_id,child_task_id,value.project_id,value.root_run_id,value.run_id,project_version,value.run_id,value.turn,verified_attempt_id))
                total+=1
            # Commit the attempt while fenced, but do not publish staged
            # children into a new native dispatch envelope. Existing intents
            # stay visible and can be cancelled or reconciled by their owner.
            intents=conn.execute("""SELECT run_id,task_id FROM autonomy_runs
                WHERE parent_run_id=%s AND spawn_turn=%s AND intent_state IN ('accepted','ready')
                  AND NOT admission_closed AND %s ORDER BY accepted_at,run_id FOR UPDATE""",
                (value.run_id,value.turn,fence["admission_open"])).fetchall()
            children=[]
            for r in intents:
                child_id=str(r["run_id"] if isinstance(r,dict) else r[0])
                child_task_id=r["task_id"] if isinstance(r,dict) else r[1]
                handoffs=conn.execute("SELECT digest FROM autonomy_child_handoffs WHERE parent_run_id=%s AND parent_turn=%s AND child_run_id=%s ORDER BY digest",
                    (value.run_id,value.turn,child_id)).fetchall()
                deps=conn.execute("SELECT producer_run_id,result_hash FROM autonomy_dependencies WHERE consumer_run_id=%s ORDER BY producer_run_id,result_hash",
                    (child_id,)).fetchall()
                refs=[]; seen_refs=set()
                for h in handoffs:
                    d=h["digest"] if isinstance(h,dict) else h[0]
                    key=(str(value.run_id),d)
                    if key not in seen_refs:
                        seen_refs.add(key); refs.append({"run_id":key[0],"digest":key[1]})
                for dep in deps:
                    p_id=str(dep["producer_run_id"] if isinstance(dep,dict) else dep[0])
                    d=dep["result_hash"] if isinstance(dep,dict) else dep[1]
                    key=(p_id,d)
                    if key not in seen_refs:
                        seen_refs.add(key); refs.append({"run_id":key[0],"digest":key[1]})
                children.append({"intent_id":child_id,"run_id":child_id,"task_id":child_task_id,"result_refs":refs})
            for child in children:
                conn.execute("INSERT INTO autonomy_turn_children(parent_run_id,turn,child_run_id,intent_id,task_id) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    (value.run_id,value.turn,child["run_id"],child["intent_id"],child["task_id"]))
            conn.execute("INSERT INTO autonomy_turns(run_id,turn,task_output,receipt_ref,output_hash,children) VALUES(%s,%s,%s,%s,%s,%s)",
                         (value.run_id,value.turn,json.dumps(output_data),receipt_ref,output_hash,json.dumps(children)))
            if children:
                conn.execute("""UPDATE autonomy_runs SET intent_state='ready'
                    WHERE run_id=ANY(%s::uuid[]) AND intent_state='accepted'""",
                    ([child["run_id"] for child in children],))
            conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=now() WHERE run_id=%s AND turn=%s AND committed_at IS NULL",(value.run_id,value.turn))
            if children:
                # The committed partial turn has handed execution to native
                # children. A continuation's trusted start changes this back
                # to running; engine RUNNING alone does not mean model work.
                conn.execute("UPDATE autonomy_runs SET state='waiting' WHERE run_id=%s", (value.run_id,))
            if checkpoint_outcome and checkpoint_outcome.get("status")=="conflict":
                return CommitTurnOutcome([],outcome=checkpoint_outcome,output_override=output_data)
            return CommitTurnOutcome(children,outcome=checkpoint_outcome)

    def bind_child_native(self, child_run_id: str, native_run_id: str, native_parent_run_id: str) -> None:
        from .autonomy_budgets import RootBudgetGuard
        verifier = getattr(self.native_adapter, "verify_child_native_identity", None)
        if verifier is None:
            raise GatewayError("unavailable", "native child identity verifier is not configured")
        # Never use the callback's claimed identity as authority. The native
        # read happens outside the root transaction; all stored bindings and
        # cancellation fences are checked again under the shared lock order.
        proof = verifier(logical_run_id=child_run_id, native_run_id=native_run_id,
                         native_parent_run_id=native_parent_run_id)
        with self.connect() as conn:
            _root,budget,run_state = RootBudgetGuard.lock_root(conn, child_run_id)
            if budget["root_admission_closed"] or run_state["admission_closed"]:
                raise GatewayError("conflict", "child binding is fenced by subtree cancellation")
            child = conn.execute("SELECT * FROM autonomy_runs WHERE run_id=%s FOR UPDATE", (child_run_id,)).fetchone()
            if not child or child["parent_run_id"] is None:
                raise GatewayError("conflict", "logical run is not a child intent")
            if (not isinstance(proof, dict) or any(str(proof.get(key)) != str(child[key]) for key in
                    ("run_id", "root_run_id", "parent_run_id", "project_id", "task_id"))):
                raise GatewayError("conflict", "native child envelope does not match the stored intent")
            parent = conn.execute("SELECT native_run_id FROM autonomy_runs WHERE run_id=%s", (child["parent_run_id"],)).fetchone()
            existing = child["native_run_id"]
            if (not parent or parent["native_run_id"] != native_parent_run_id
                    or (existing and (existing != native_run_id or child["native_parent_run_id"] != native_parent_run_id))):
                raise GatewayError("conflict", "native parent/child binding mismatch")
            if existing:
                # Identical redelivery is a state-preserving acknowledgement,
                # including a waiting child or an immutable terminal result.
                return
            committed = conn.execute("SELECT 1 FROM autonomy_turn_children WHERE parent_run_id=%s AND child_run_id=%s AND turn=%s",
                (child["parent_run_id"], child_run_id, child["spawn_turn"])).fetchone()
            if child["intent_state"] != "ready" or child["state"] != "accepted" or not committed:
                raise GatewayError("conflict", "child intent has no committed ready turn")
            conn.execute("UPDATE autonomy_runs SET native_run_id=%s,native_parent_run_id=%s,state='queued',intent_state='launched' WHERE run_id=%s",
                (native_run_id, native_parent_run_id, child_run_id))

    def get_run_status(self, principal_id: str, run_id: str, *, _join_depth: int = 0) -> dict:
        with self.connect() as conn:
            row = conn.execute("SELECT r.*,t.task_id,t.parent_task_id,v.version AS current_version FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id JOIN LATERAL (SELECT version FROM autonomy_project_versions WHERE project_id=r.project_id ORDER BY version DESC LIMIT 1) v ON true WHERE r.run_id=%s",
                               (run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            d = dict(row) if isinstance(row, dict) else None
            if d is None:
                names = [c.name for c in conn.execute("SELECT * FROM autonomy_runs LIMIT 0").description]
                d = dict(zip(names, row))
        try:
            self.authorize(principal_id, d["project_id"], "read")
        except GatewayError as exc:
            # A run outside the caller's project is intentionally
            # indistinguishable from an unknown run.
            if getattr(exc, "code", None) == "forbidden":
                raise GatewayError("not_found", "run not found") from exc
            raise
        # admission_xid is internal pagination metadata, never a public status
        # field (the query above intentionally uses r.* for the full ledger row).
        d.pop("admission_xid", None)
        native_id=d.get("native_run_id")
        inspect_join = getattr(self.native_adapter, "inspect_prerequisite_failure", None)
        native_failure_fenced = (d["state"] == "uncertain" and isinstance(d["failure"], dict)
            and d["failure"].get("code") == "native_failure_cleanup_unknown")
        if native_id and inspect_join and (native_failure_fenced or d["state"] in {"accepted", "queued", "running", "waiting"}):
            try:
                joined = inspect_join(logical_run_id=run_id, native_run_id=str(native_id))
            except Exception:
                joined = None
            if joined and _join_depth < 4:
                if joined.get("native_join_failed"):
                    joined = self._observe_failed_native_join(run_id, str(native_id), joined)
                # Reconcile a completed nested join first, outside the root
                # transaction. Only stored direct children may be inspected.
                elif joined.get("child_run_id"):
                    with self.connect() as conn:
                        direct = conn.execute("SELECT run_id FROM autonomy_runs WHERE run_id=%s AND parent_run_id=%s AND root_run_id=%s AND project_id=%s",
                            (joined["child_run_id"], run_id, d["root_run_id"], d["project_id"])).fetchone()
                    if direct:
                        self.get_run_status(principal_id, str(direct["run_id"]), _join_depth=_join_depth + 1)
                if joined and self._reconcile_prerequisite_failure(run_id, str(native_id), joined):
                    return self.get_run_status(principal_id, run_id, _join_depth=_join_depth)
        inspect_failure=getattr(self.native_adapter,"inspect_prestart_failure",None)
        if (native_id and d.get("failure") is None and inspect_failure
                and d["state"] in {"accepted","queued","running","waiting","uncertain"}):
            try:
                native=inspect_failure(logical_run_id=run_id,native_run_id=str(native_id))
            except Exception:
                native=None
            if native and native.get("state")=="failed":
                detail=native.get("failure") if isinstance(native.get("failure"),dict) else {
                    "phase":"native_execution","code":"native_workflow_failed",
                    "detail":"The native workflow failed before a verified logical result was stored."}
                self._reconcile_native_failure(run_id,str(native_id),detail,
                    finished_at=native.get("finished_at"))
                return self.get_run_status(principal_id,run_id)
        if d["state"] == "cancelling" and d.get("admission_closed"):
            if self.reconcile_zero_attempt_cancelling_run(run_id):
                return self.get_run_status(principal_id, run_id, _join_depth=_join_depth)
        if d["state"] == "accepted" and d.get("parent_run_id") is not None and native_id is None:
            if self.reconcile_undispatched_deadline_child(run_id):
                return self.get_run_status(principal_id, run_id, _join_depth=_join_depth)
        value = self._status_projection(d)
        value["queue"] = self._queue_projection(d["project_id"], value)
        return value

    def _observe_failed_native_join(self, run_id: str, native_run_id: str, outcome: dict) -> dict | None:
        """Locate the one failed, bound child of the last committed join."""
        with self.connect() as conn:
            children = conn.execute("""SELECT c.run_id,c.native_run_id,c.native_parent_run_id,t.receipt_ref
                FROM autonomy_turns t JOIN autonomy_turn_children j
                  ON j.parent_run_id=t.run_id AND j.turn=t.turn
                JOIN autonomy_runs c ON c.run_id=j.child_run_id
                WHERE t.run_id=%s AND t.turn=(SELECT max(turn) FROM autonomy_turns WHERE run_id=%s)
                  AND c.state IN ('running','waiting') AND c.native_parent_run_id=%s""",
                (run_id, run_id, native_run_id)).fetchall()
        if len(children) != 1 or not children[0]["native_run_id"]:
            return None
        child = children[0]
        try:
            proof = self.native_adapter.inspect_prestart_failure(logical_run_id=str(child["run_id"]),
                native_run_id=str(child["native_run_id"]), native_parent_run_id=native_run_id)
        except Exception:
            return None
        if not proof or proof.get("state") != "failed" or not proof.get("binding"):
            return None
        return {**outcome, "child_run_id": str(child["run_id"]), "receipt_ref": child["receipt_ref"],
                "failed_child_proof": proof, "child_native_run_id": child["native_run_id"]}

    def _reconcile_prerequisite_failure(self, run_id: str, native_run_id: str,
                                        outcome: dict[str, Any]) -> bool:
        """Publish a proven join failure without inventing a final model receipt.

        The native coordinator already waited for every joined child. Persisted
        bindings and immutable partial turn must agree before fencing the parent.
        No provider call or model TaskOutput is created by this reconciliation.
        """
        from .autonomy_budgets import RootBudgetGuard
        binding = outcome.get("binding")
        if not isinstance(binding, dict):
            return False
        with self.connect() as conn:
            _root, budget, state = RootBudgetGuard.lock_root(conn, run_id)
            run = conn.execute("SELECT * FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
            failed_child_proof = outcome.get("failed_child_proof")
            correcting_native_fence = (failed_child_proof and str(run["root_run_id"]) == run_id
                and run["state"] == "uncertain" and isinstance(run["failure"], dict)
                and run["failure"].get("code") == "native_failure_cleanup_unknown")
            if not correcting_native_fence and (state["admission_closed"] or budget["root_admission_closed"]
                    or state["state"] not in {"accepted", "queued", "running", "waiting"}):
                return False
            if (str(run["native_run_id"]) != native_run_id
                    or outcome.get("native_parent_run_id") != (str(run["native_parent_run_id"]) if run["native_parent_run_id"] else None)
                    or any(str(binding.get(key)) != str(run[key]) for key in
                           ("run_id", "root_run_id", "project_id", "task_id", "parent_run_id"))):
                return False
            turn = conn.execute("SELECT turn,task_output,receipt_ref FROM autonomy_turns WHERE run_id=%s ORDER BY turn DESC LIMIT 1", (run_id,)).fetchone()
            if (not turn or turn["receipt_ref"] != outcome.get("receipt_ref")
                    or turn["task_output"].get("status") != "partial"):
                return False
            children = conn.execute("""SELECT c.run_id,c.state,c.failure,c.native_run_id,
                    c.native_parent_run_id,c.parent_run_id,c.root_run_id,c.project_id
                FROM autonomy_turn_children j JOIN autonomy_runs c ON c.run_id=j.child_run_id
                WHERE j.parent_run_id=%s AND j.turn=%s""", (run_id, turn["turn"])).fetchall()
            terminal = {"succeeded", "partial", "failed", "blocked", "cancelled", "uncertain"}
            child = next((c for c in children if str(c["run_id"]) == outcome.get("child_run_id")), None)
            if (not child or child["state"] == "succeeded" or not child["native_run_id"]
                    or str(child["native_parent_run_id"]) != native_run_id
                    or str(child["parent_run_id"]) != run_id
                    or child["root_run_id"] != run["root_run_id"]
                    or child["project_id"] != run["project_id"]):
                return False
            # A partial receipt is safe to preserve only after every parent
            # launch is reconciled. Unknown execution stays fenced separately.
            unsafe = conn.execute("""SELECT 1 FROM autonomy_attempts WHERE run_id=%s
                AND (receipt_hash IS NULL OR NOT cleanup_verified OR cleanup_state NOT IN ('reaped','clean')) LIMIT 1""", (run_id,)).fetchone()
            if unsafe:
                return False
            if any(c["state"] not in terminal for c in children if c is not child):
                return False
            if failed_child_proof:
                # The engine raised instead of returning the typed join result.
                # Require a settled subtree before converting its uncertainty.
                unsettled = conn.execute("""WITH RECURSIVE tree(run_id,state) AS (
                    SELECT run_id,state FROM autonomy_runs WHERE parent_run_id=%s AND run_id<>%s
                    UNION ALL SELECT r.run_id,r.state FROM autonomy_runs r JOIN tree t ON r.parent_run_id=t.run_id)
                    SELECT 1 FROM tree LEFT JOIN autonomy_attempts a USING(run_id)
                    WHERE tree.state NOT IN ('succeeded','failed','blocked','partial','cancelled')
                       OR (a.attempt_id IS NOT NULL AND (NOT a.cleanup_verified OR a.receipt_hash IS NULL))
                    LIMIT 1""", (run_id, child["run_id"])).fetchone()
                if unsettled:
                    return False
                cause = self._reconcile_clean_prestart_child(conn, run_id, turn["turn"], child, outcome)
                if cause is None:
                    return False
                child = {**child, "state": "failed", "failure": cause}
            elif child["state"] not in terminal:
                return False
            failure = {"phase": "prerequisite", "code": "prerequisite_failed",
                       "child_run_id": str(child["run_id"]), "child_state": child["state"],
                       "cause": child["failure"], "last_partial_receipt": turn["receipt_ref"]}
            conn.execute("""UPDATE autonomy_runs SET state='blocked',admission_closed=true,
                finished_at=COALESCE(%s,now()),failure=%s WHERE run_id=%s""",
                (outcome.get("finished_at"), json.dumps(failure), run_id))
            conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id=%s AND committed_at IS NULL", (run_id,))
            return True

    def _reconcile_clean_prestart_child(self, conn, run_id, parent_turn, child, outcome) -> dict | None:
        """Classify an engine failure only with immutable proof that launch never occurred."""
        binding = outcome["failed_child_proof"]["binding"]
        row = conn.execute("""SELECT r.task_id,r.admission_closed,a.attempt_id,a.receipt_hash,a.finished_at,b.body
            FROM autonomy_runs r JOIN autonomy_attempts a USING(run_id)
            JOIN autonomy_turn_admissions d ON d.attempt_id=a.attempt_id
            JOIN autonomy_attempt_receipts b ON b.attempt_id=a.attempt_id AND b.receipt_hash=a.receipt_hash
            WHERE r.run_id=%s AND r.state IN ('running','waiting') AND r.native_run_id=%s
              AND a.turn=0 AND NOT a.provider_started AND a.provider_pid IS NULL
              AND a.provider_session_id IS NULL AND NOT a.effective_route_verified
              AND a.cleanup_verified AND a.cleanup_state='clean' AND d.state='not_started_failed'
              AND d.receipt_hash=a.receipt_hash
              AND NOT EXISTS (SELECT 1 FROM autonomy_attempts x WHERE x.run_id=r.run_id AND x.attempt_id<>a.attempt_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_turns t WHERE t.run_id=r.run_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_runs descendant WHERE descendant.parent_run_id=r.run_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_attempts later WHERE later.run_id=%s AND later.turn>%s)
            FOR UPDATE OF r,a""", (child["run_id"], outcome["child_native_run_id"], run_id, parent_turn)).fetchone()
        if (not row or row["admission_closed"] or any(str(binding.get(key)) != str(child[key])
                for key in ("run_id", "root_run_id", "parent_run_id", "project_id"))
                or binding.get("task_id") != row["task_id"]):
            return None
        raw = bytes(row["body"])
        if hashlib.sha256(raw).hexdigest() != row["receipt_hash"]:
            return None
        try:
            receipt = json.loads(raw)
        except ValueError:
            return None
        if not isinstance(receipt, dict):
            return None
        error = receipt.get("error")
        if (receipt.get("status") not in {"blocked", "failed"} or not isinstance(error, dict)
                or not isinstance(error.get("code"), str) or error["code"] == "host_slot_busy"
                or not isinstance(error.get("message"), str)):
            return None
        cause = {"phase": "prestart", "code": error["code"], "detail": error["message"],
                 "receipt_hash": row["receipt_hash"]}
        conn.execute("""UPDATE autonomy_runs SET state='failed',admission_closed=true,finished_at=%s,
            receipt_hash=%s,failure=%s WHERE run_id=%s""",
            (row["finished_at"], row["receipt_hash"], json.dumps(cause), child["run_id"]))
        conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id=%s",
            (child["run_id"],))
        return cause

    def _reconcile_native_failure(self, run_id: str, native_run_id: str,
                                  failure: dict[str, Any],
                                  *, finished_at: Any = None) -> None:
        """Fence a terminal native failure without inventing attempt evidence."""
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            _root,budget,run=RootBudgetGuard.lock_root(conn,run_id)
            if (run["admission_closed"] or budget["root_admission_closed"]
                    or run["state"] in {"cancelled","cancelling"}
                    or budget["root_state"] in {"cancelled","cancelling"}):
                return
            attempts=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                    SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                    JOIN tree parent ON child.parent_run_id=parent.run_id)
                SELECT a.provider_started,a.provider_pid,a.effective_route_verified,
                    a.cleanup_state,a.receipt_hash,admission.state AS admission_state
                FROM autonomy_attempts a JOIN tree USING(run_id)
                LEFT JOIN autonomy_turn_admissions admission ON admission.attempt_id=a.attempt_id
                ORDER BY a.turn,a.attempt_no
                FOR UPDATE OF a""",(run_id,)).fetchall()
            # This proof is deliberately evaluated after the root lock.  A
            # provider launch/route observation racing the native readback
            # therefore converts the outcome to UNCERTAIN instead of allowing
            # a false pre-start failure or a duplicate provider call.
            prestart=all(
                not attempt["provider_started"] and attempt["provider_pid"] is None
                and not attempt["effective_route_verified"]
                and attempt["cleanup_state"]=="prepared"
                and attempt["receipt_hash"] is None
                and attempt["admission_state"] in {None,"admitted"}
                for attempt in attempts)
            state="failed" if prestart else "uncertain"
            if not isinstance(failure, dict) or not failure:
                failure = self._default_failed_payload(
                    run_id, conn=conn, phase="native_execution", code="native_workflow_failed",
                    detail="The native workflow failed before a verified logical result was stored.",
                )
            if state=="uncertain":
                failure={**failure,"code":"native_failure_cleanup_unknown",
                    "detail":"The native workflow failed while provider start/cleanup disposition was not proven; no retry is permitted."}
            cur=conn.execute("""UPDATE autonomy_runs
                SET state=%s,admission_closed=true,finished_at=COALESCE(finished_at,%s,now()),failure=%s
                WHERE run_id=%s AND native_run_id=%s
                  AND state IN ('accepted','queued','running','waiting','uncertain')""",
                (state,finished_at,json.dumps(failure),run_id,native_run_id))
            if getattr(cur,"rowcount",1)!=1:
                raise GatewayError("conflict","native failure binding does not match logical run")
            conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id=%s AND committed_at IS NULL",(run_id,))

    def list_projects(self, principal_id: str) -> dict:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT p.project_id, p.environment, p.active, g.operations, g.personas "
                "FROM autonomy_projects p JOIN autonomy_project_grants g USING(project_id) "
                "WHERE p.active AND g.principal_id=%s ORDER BY p.project_id",
                (principal_id,),
            ).fetchall()
        items = []
        for row in rows:
            d = self._row_dict(row)
            ops = d.get("operations") or []
            if "read" not in ops:
                continue
            items.append({
                "project_id": d["project_id"],
                "environment": d.get("environment"),
                "operations": list(ops),
                "personas": list(d.get("personas") or []),
            })
        return {"items": items, "as_of": datetime.now(timezone.utc).isoformat()}

    def list_runs(self, principal_id: str, **filters: Any) -> dict:
        project_id = filters.get("project_id")
        if project_id is not None:
            self.authorize(principal_id, project_id, "read")
            authorized_projects = None
        else:
            authorized_projects = [item["project_id"] for item in self.list_projects(principal_id)["items"]]
            if not authorized_projects:
                now_iso = datetime.now(timezone.utc).isoformat()
                return {
                    "items": [],
                    "next_cursor": None,
                    "as_of": now_iso,
                    "admission_snapshot_at": now_iso,
                    "queue": {"eligible": [], "waiting": []},
                }
        cursor_scope = project_id or "*"
        # Signed cursor is bound to the exact project (or wildcard) and filter set.
        limit = filters.get("limit", 50)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise GatewayError("invalid_input", "limit must be an integer between 1 and 100")
        cursor = filters.get("cursor")
        after = self._decode_cursor(cursor, principal_id, cursor_scope, filters) if cursor else None
        # A materialized one-row CTE captures both the clock cutoff and MVCC
        # snapshot inside the same SQL statement that reads page one. That
        # avoids a commit slipping between a separate snapshot query and scan.
        # Later pages bind those exact values into the same short-lived query.
        cursor_snapshot_at, cursor_membership_snapshot = (after[2], after[3]) if after else (None, None)
        if project_id is not None:
            where = ["r.project_id=%s", "r.accepted_at<=admission_snapshot.snapshot_at",
                     "pg_visible_in_snapshot(r.admission_xid,admission_snapshot.membership_snapshot)"]
            values: list[Any] = [cursor_snapshot_at, cursor_membership_snapshot, project_id]
        else:
            where = ["r.project_id=ANY(%s)", "r.accepted_at<=admission_snapshot.snapshot_at",
                     "pg_visible_in_snapshot(r.admission_xid,admission_snapshot.membership_snapshot)"]
            values = [cursor_snapshot_at, cursor_membership_snapshot, authorized_projects]
        for key, col in (("root_run_id", "root_run_id"), ("parent_run_id", "parent_run_id"), ("state", "state")):
            if filters.get(key) is not None:
                where.append(f"r.{col}=%s"); values.append(filters[key])
        if after:
            where.append("(r.accepted_at,r.run_id)>(%s,%s)"); values.extend(after[:2])
        with self.connect() as conn:
            query = """WITH admission_snapshot AS MATERIALIZED (
                    SELECT COALESCE(%s::timestamptz,clock_timestamp()) AS snapshot_at,
                           COALESCE(%s::pg_snapshot,pg_current_snapshot()) AS membership_snapshot
                )
                SELECT r.run_id,r.task_id,r.project_id,r.root_run_id,r.parent_run_id,r.native_run_id,
                    r.native_parent_run_id,r.state,r.accepted_at,r.started_at,r.finished_at,r.priority,
                    r.dispatch_seq,r.failure,r.receipt_hash,r.origin,r.caller_run_id,r.spawn_attempt_id,
                    r.project_version_read,admission_snapshot.snapshot_at,
                    admission_snapshot.membership_snapshot::text AS membership_snapshot
                FROM autonomy_runs AS r CROSS JOIN admission_snapshot WHERE """ + " AND ".join(where) + " ORDER BY r.accepted_at,r.run_id LIMIT %s"
            rows = conn.execute(query, (*values, limit+1)).fetchall()
            if rows:
                if isinstance(rows[0], dict):
                    snapshot_at, membership_snapshot = rows[0]["snapshot_at"], rows[0]["membership_snapshot"]
                else:
                    snapshot_at, membership_snapshot = rows[0][19], rows[0][20]
            else:
                # Empty first pages have no continuation cursor, so a separate
                # metadata read is sufficient for the informational response.
                if after:
                    snapshot_at, membership_snapshot = after[2], after[3]
                else:
                    meta = conn.execute("SELECT clock_timestamp() AS snapshot_at, pg_current_snapshot()::text AS membership_snapshot").fetchone()
                    if isinstance(meta, dict):
                        snapshot_at, membership_snapshot = meta["snapshot_at"], meta["membership_snapshot"]
                    else:
                        snapshot_at, membership_snapshot = meta
            # Queue rank/counts are always reconciled against the complete,
            # authorized project snapshot, not merely this page/filter.
        queue_data = self._queue_snapshot(project_id) if project_id is not None else {"eligible": [], "waiting": []}
        ranks = {str(item["run_id"]): item["queue_rank"] for item in queue_data["eligible"]}
        waiting = {str(item["run_id"]): item["waiting_reason"] for item in queue_data["waiting"]}
        items = []
        for row in rows[:limit]:
            run = self._row_dict(row)
            run.pop("snapshot_at", None)
            run.pop("membership_snapshot", None)
            item = self._status_projection(run, observe_native=True)
            item["queue_rank"] = ranks.get(str(item["run_id"]))
            item["waiting_reason"] = waiting.get(str(item["run_id"]))
            items.append(item)
        nxt = self._encode_cursor(principal_id, cursor_scope, filters, rows[limit-1], snapshot_at,
                                  membership_snapshot) if len(rows)>limit else None
        # Admission membership is stable across pages. States and project
        # queue counts are current observations, not an MVCC history snapshot.
        return {"items": items, "next_cursor": nxt, "as_of": datetime.now(timezone.utc).isoformat(),
                "admission_snapshot_at": snapshot_at.isoformat(),
                "queue": queue_data}

    def _status_projection(self, row: dict[str, Any], *, observe_native: bool = True) -> dict[str, Any]:
        """Return the public status shape without exposing native payload text."""
        value = self._row_dict(row)
        native_id = value.get("native_run_id")
        observation = None
        native_reason = None
        if observe_native and native_id and self.status_observer is not None:
            try:
                observation = self.status_observer.observe(str(native_id), logical_run_id=str(value["run_id"]))
            except Exception:
                native_reason = "native_status_unavailable"
        elif native_id:
            native_reason = "native_status_unavailable"
        engine_state = observation.get("engine_state") if observation else None
        worker_observation = self._execution_worker_observation(str(value["run_id"]), observation) if observe_native else observation
        workers = worker_observation.get("workers", []) if worker_observation else []
        selected_worker = selected_observed_worker(worker_observation)
        heartbeat = selected_worker.get("last_heartbeat_at")
        health = selected_worker.get("health", "unknown")
        result = dict(value)
        if result.get("state") == "failed" and not result.get("failure"):
            result["failure"] = self._default_failed_payload(
                str(value["run_id"]),
                phase="native_execution",
                code="native_failure_unrecorded",
                detail="Run is in terminal failed state without a persisted failure payload.",
            )
        result.update({
            "domain_state": value.get("state"),
            "engine_state": engine_state,
            "engine": {"name": "hatchet", "state": engine_state, "native_run_id": str(native_id) if native_id else None,
                        "dispatch_event_id": observation.get("dispatch_event_id") if observation else None,
                        "reason": native_reason},
            "workers": workers,
            "last_heartbeat_at": heartbeat,
            "heartbeat_age_seconds": selected_worker.get("heartbeat_age_seconds"),
            "heartbeat_threshold_seconds": selected_worker.get("heartbeat_threshold_seconds"),
            "last_observed_worker_id": selected_worker.get("worker_id"),
            "health": health if native_id else "unknown",
            "queue_rank": None,
            "waiting_reason": None,
            "progress": None,
            "dependencies": self._dependency_projection(str(value["run_id"])),
        })
        # dispatch_seq is a ledger field and may be null; never infer it from
        # an SDK event ID.  The observer's STARTED ID is separately exposed.
        return result

    def _execution_worker_observation(self, run_id: str, coordinator_observation: dict | None) -> dict | None:
        """An active ordinary attempt owns execution health, independently of its durable coordinator."""
        if self.status_observer is None:
            return coordinator_observation
        with self.connect() as conn:
            attempt = conn.execute("""SELECT native_activity_id FROM autonomy_attempts
                WHERE run_id=%s AND provider_started AND cleanup_state='active'
                  AND native_activity_id IS NOT NULL
                ORDER BY turn DESC,attempt_no DESC LIMIT 1""", (run_id,)).fetchone()
        if not attempt:
            return coordinator_observation
        try:
            return self.status_observer.observe(str(attempt['native_activity_id']), logical_run_id=run_id)
        except Exception:
            # A healthy coordinator cannot establish that its provider worker
            # is alive when the actual activity observation is unavailable.
            return None

    def _dependency_projection(self, run_id: str) -> list[dict[str, Any]]:
        """Expose verified immutable results consumed by an authorized run."""
        with self.connect() as conn:
            rows = conn.execute("""SELECT d.producer_run_id,d.result_hash,d.consumed_turn,
                    producer.state,producer.failure
                FROM autonomy_dependencies d JOIN autonomy_runs consumer ON consumer.run_id=d.consumer_run_id
                JOIN autonomy_runs producer ON producer.run_id=d.producer_run_id
                    AND producer.project_id=consumer.project_id
                WHERE d.consumer_run_id=%s ORDER BY d.consumed_turn,d.producer_run_id,d.result_hash""", (run_id,)).fetchall()
        return [{**self._row_dict(row), "producer_run_id": str(row["producer_run_id"])} for row in rows]

    def _queue_projection(self, project_id: str, current: dict[str, Any]) -> dict[str, Any]:
        queue = self._queue_snapshot(project_id)
        current_id = str(current.get("run_id"))
        current["queue_rank"] = next((x["queue_rank"] for x in queue["eligible"] if str(x["run_id"]) == current_id), None)
        current["waiting_reason"] = next((x["waiting_reason"] for x in queue["waiting"] if str(x["run_id"]) == current_id), None)
        return queue

    def _queue_snapshot(self, project_id: str) -> dict[str, Any]:
        with self.connect() as conn:
            rows = conn.execute("""SELECT r.run_id,r.state,r.priority,r.accepted_at,r.admission_closed,r.native_run_id,
                b.deadline_at,now() AS now,
                CASE WHEN EXISTS (
                    SELECT 1 FROM autonomy_dependencies d JOIN autonomy_runs p ON p.run_id=d.producer_run_id
                    WHERE d.consumer_run_id=r.run_id AND p.project_id=r.project_id
                      AND p.state IN ('partial','blocked','failed','cancelled','uncertain')) THEN 'failed'
                    WHEN EXISTS (
                    SELECT 1 FROM autonomy_dependencies d JOIN autonomy_runs p ON p.run_id=d.producer_run_id
                    WHERE d.consumer_run_id=r.run_id AND p.project_id=r.project_id
                      AND p.state NOT IN ('succeeded','partial','blocked','failed','cancelled','uncertain')) THEN 'pending'
                    ELSE 'satisfied' END AS prereq_state,
                CASE WHEN EXISTS (SELECT 1 FROM autonomy_attempts a
                    JOIN autonomy_runs holder ON holder.run_id=a.run_id
                    WHERE a.provider_started AND a.cleanup_state='active' AND a.run_id<>r.run_id
                      AND holder.state IN ('running','cancelling'))
                    THEN false ELSE NULL END AS host_slot_available,
                EXISTS (SELECT 1 FROM autonomy_runs c WHERE c.parent_run_id=r.run_id
                    AND c.state NOT IN ('succeeded','partial','blocked','failed','cancelled','uncertain')) AS children_pending
                FROM autonomy_runs r LEFT JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                WHERE r.project_id=%s ORDER BY r.accepted_at,r.run_id""", (project_id,)).fetchall()
        records = [self._row_dict(row) for row in rows]
        # Native observations are restricted to IDs already present in this
        # authorized project snapshot; failures degrade to unknown health.
        for record in records:
            # Terminal history contributes counts, but cannot occupy an
            # execution slot. Do not fetch its native/worker history on every
            # live queue poll as the project grows.
            if record.get("state") in {"succeeded","partial","blocked","failed","cancelled","uncertain"}:
                continue
            native_id = record.get("native_run_id")
            if not native_id or self.status_observer is None:
                continue
            try:
                observed = self.status_observer.observe(str(native_id), logical_run_id=str(record["run_id"]))
                observed = self._execution_worker_observation(str(record["run_id"]), observed)
                worker = selected_observed_worker(observed)
                record["worker_id"] = worker.get("worker_id")
                record["worker_health"] = worker.get("health", "unknown")
            except Exception:
                record["worker_health"] = "unknown"
        return project_queue(records)

    def get_result(self, principal_id: str, run_id: str, digest: str | None,
                   session_id:str|None=None,broker_run_id:str|None=None,
                   broker_turn_id:int|None=None,capability_id:str|None=None) -> dict:
        broker=None
        if capability_id is not None:
            broker=self.broker_context(principal_id,session_id,broker_run_id,broker_turn_id,capability_id)
            if digest is not None:
                self.assert_broker_run(principal_id,session_id,run_id,result=True,digest=digest,
                    broker_run_id=broker_run_id,broker_turn_id=broker_turn_id,capability_id=capability_id)
        with self.connect() as conn:
            row = conn.execute("SELECT project_id,state,failure,receipt_hash FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            project_id, state, run_failure, run_receipt_hash = (row["project_id"],row["state"],row["failure"],row["receipt_hash"]) if isinstance(row, dict) else row
            try:
                self.authorize(principal_id, project_id, "read")
            except GatewayError as exc:
                if exc.code == 'forbidden':
                    raise GatewayError('not_found', 'run not found') from exc
                raise
            if digest:
                artifact = conn.execute("SELECT media_type,body FROM autonomy_artifacts WHERE project_id=%s AND digest=%s AND run_id=%s", (project_id,digest,run_id)).fetchone()
                if artifact:
                    media, body = (artifact["media_type"],artifact["body"]) if isinstance(artifact,dict) else artifact
                    if broker is not None:
                        self._record_broker_artifact_read(broker,digest,run_id)
                    return {"digest": digest, "body_b64": base64.b64encode(body).decode(), "media_type": media}
                turn=conn.execute("SELECT task_output,receipt_ref,turn FROM autonomy_turns WHERE run_id=%s AND receipt_ref=%s ORDER BY turn DESC LIMIT 1",(run_id,digest)).fetchone()
                if not turn:
                    receipt=conn.execute("SELECT attempt_id,body FROM autonomy_attempt_receipts WHERE run_id=%s AND receipt_hash=%s",
                        (run_id,digest)).fetchone()
                    if not receipt: raise GatewayError("not_found", "receipt or artifact digest not found")
                    body=receipt["body"] if isinstance(receipt,dict) else receipt[1]
                    attempt_id=receipt["attempt_id"] if isinstance(receipt,dict) else receipt[0]
                    raw=bytes(body)
                    if hashlib.sha256(raw).hexdigest()!=digest:
                        raise GatewayError("unavailable","stored attempt receipt failed its digest check")
                    return {"digest":digest,"attempt_id":str(attempt_id),"receipt_hash":digest,
                        "body_b64":base64.b64encode(raw).decode(),"media_type":"application/json"}
                value=self._row_dict(turn); output=value["task_output"] if isinstance(value["task_output"],dict) else json.loads(value["task_output"])
                result={"digest":digest,"task_output":output,"receipt_hash":value["receipt_ref"],"turn":value["turn"]}
                receipt=conn.execute("SELECT attempt_id,body FROM autonomy_attempt_receipts WHERE run_id=%s AND receipt_hash=%s",(run_id,digest)).fetchone()
                if receipt:
                    raw=bytes(receipt["body"] if isinstance(receipt,dict) else receipt[1])
                    if hashlib.sha256(raw).hexdigest()!=digest:
                        raise GatewayError("unavailable","stored attempt receipt failed its digest check")
                    result.update(body_b64=base64.b64encode(raw).decode(),media_type="application/json",
                        attempt_id=str(receipt["attempt_id"] if isinstance(receipt,dict) else receipt[0]))
                return result
            result = conn.execute("SELECT task_output,receipt_hash,receipt FROM autonomy_results WHERE run_id=%s", (run_id,)).fetchone()
            turn=None if result else conn.execute("SELECT task_output,receipt_ref,turn FROM autonomy_turns WHERE run_id=%s ORDER BY turn DESC LIMIT 1",(run_id,)).fetchone()
        if result:
            output, receipt_hash, receipt = (result["task_output"],result["receipt_hash"],result["receipt"]) if isinstance(result,dict) else result
            return {"task_output": output, "artifacts": self._artifacts(run_id), "evidence": self._artifact_evidence(run_id),"receipt_hash": receipt_hash,"receipt":receipt}
        if turn:
            value=self._row_dict(turn); output=value["task_output"] if isinstance(value["task_output"],dict) else json.loads(value["task_output"])
            if state == "blocked" and isinstance(run_failure, dict) and run_failure.get("phase") == "prerequisite":
                return {"state": state, "failure": run_failure, "last_partial_task_output": output,
                        "receipt_hash": value["receipt_ref"], "turn": value["turn"],
                        "artifacts": self._artifacts(run_id), "evidence": self._artifact_evidence(run_id)}
            if state in {"failed", "uncertain"}:
                failure = run_failure if isinstance(run_failure, dict) or run_failure is None else json.loads(run_failure)
                if state == "failed" and not failure:
                    failure = self._default_failed_payload(
                        run_id,
                        phase="native_execution",
                        code="native_failure_unrecorded",
                        detail="Run is in terminal failed state without a persisted failure payload.",
                    )
                return {
                    "state": state,
                    "failure": failure,
                    "last_partial_task_output": output,
                    "task_output": output,
                    "receipt_hash": str(run_receipt_hash) if run_receipt_hash else value["receipt_ref"],
                    "turn": value["turn"],
                    "artifacts": self._artifacts(run_id),
                    "evidence": self._artifact_evidence(run_id),
                }
            return {"task_output":output,"artifacts":self._artifacts(run_id),"evidence":self._artifact_evidence(run_id),"receipt_hash":value["receipt_ref"],"turn":value["turn"]}
        if state in {"failed","blocked","uncertain"}:
            failure=run_failure if isinstance(run_failure,dict) or run_failure is None else json.loads(run_failure)
            if state == "failed" and not failure:
                failure = self._default_failed_payload(
                    run_id,
                    phase="native_execution",
                    code="native_failure_unrecorded",
                    detail="Run is in terminal failed state without a persisted failure payload.",
                )
            receipt_hash=str(run_receipt_hash) if run_receipt_hash else None
            if (receipt_hash is None and isinstance(failure,dict)
                    and isinstance(failure.get("attempt_id"),str)
                    and re.fullmatch(r"[0-9a-f]{64}",str(failure.get("receipt_hash") or ""))):
                candidate=str(failure["receipt_hash"])
                with self.connect() as conn:
                    receipt=conn.execute("""SELECT body FROM autonomy_attempt_receipts
                        WHERE run_id=%s AND attempt_id=%s AND receipt_hash=%s""",
                        (run_id,failure["attempt_id"],candidate)).fetchone()
                if receipt:
                    body=receipt["body"] if isinstance(receipt,dict) else receipt[0]
                    if hashlib.sha256(bytes(body)).hexdigest()!=candidate:
                        raise GatewayError("unavailable","stored attempt receipt failed its digest check")
                    receipt_hash=candidate
            return {"state":state,"failure":failure,"receipt_hash":receipt_hash}
        if state=="cancelled":
            raise GatewayError("indeterminate","cancelled run is missing its verified cleanup result")
        return {"state": state, "retry_after_ms": 5000}

    def _artifacts(self, run_id: str) -> list[dict]:
        with self.connect() as conn:
            rows = conn.execute("SELECT digest,media_type,metadata FROM autonomy_artifacts WHERE run_id=%s", (run_id,)).fetchall()
        return [self._row_dict(r) for r in rows]

    def _artifact_evidence(self,run_id:str)->list[dict[str,Any]]:
        with self.connect() as conn:
            rows=conn.execute("""SELECT e.stage,e.digest,e.inputs,e.detail,a.body,a.media_type,
                t.attempt_id,t.observed_profile,t.hydration_mode,t.provider_session_id,t.sandbox_id,
                t.provider_started,t.effective_route_verified
                FROM autonomy_stage_evidence e JOIN autonomy_artifacts a
                    ON a.run_id=e.run_id AND a.digest=e.digest
                JOIN autonomy_attempts t ON t.attempt_id=e.attempt_id AND t.run_id=e.run_id
                WHERE e.run_id=%s ORDER BY e.created_at,e.stage,e.digest""",(run_id,)).fetchall()
        evidence=[]
        for row in rows:
            item=self._row_dict(row)
            if (item["stage"] not in AUTONOMY_STAGE_NAMES or not item["provider_started"]
                    or not item["effective_route_verified"]
                    or hashlib.sha256(bytes(item["body"])).hexdigest()!=item["digest"]
                    or not isinstance(item["inputs"],list) or not isinstance(item["detail"],dict)):
                continue
            evidence.append({"stage":item["stage"],"profile":item["observed_profile"],
                "mode":item["hydration_mode"],"run_id":run_id,"attempt_id":str(item["attempt_id"]),
                "session_id":item["provider_session_id"],"sandbox_id":item["sandbox_id"],
                "digest":item["digest"],"inputs":item["inputs"],"detail":item["detail"]})
        return evidence

    def checkpoint_project(self, principal_id: str, project_id: str, expected_version: int,
                           checkpoint: dict, open_questions: list[str], next_action: str,
                           state: str, artifact_refs: list[str], request_key: str,
                           authored_by_run: str | None = None,
                           _broker_context: dict[str, Any] | None = None) -> dict:
        self.authorize(principal_id, project_id, "checkpoint")
        if state not in {"active", "complete", "blocked"}:
            raise GatewayError("invalid_input", "invalid project state")
        if _broker_context is not None:
            return self._stage_checkpoint_project(
                principal_id, project_id, expected_version, checkpoint,
                open_questions, next_action, state, artifact_refs, request_key,
                _broker_context,
            )
        with self.connect() as conn:
            locked=conn.execute("SELECT project_id FROM autonomy_projects WHERE project_id=%s AND active FOR UPDATE",(project_id,)).fetchone()
            if not locked: raise GatewayError("not_found","project not found")
            # The separate lock statement ensures concurrent writers do not
            # retain a pre-wait snapshot of the latest version row.
            row = conn.execute("SELECT version,objective FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1 FOR UPDATE",(project_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "project not found")
            current, objective = (row["version"],row["objective"]) if isinstance(row,dict) else row
            if current != expected_version:
                raise GatewayError("conflict", f"expected project version {expected_version}; current version is {current}")
            version = current + 1
            conn.execute("INSERT INTO autonomy_project_versions(project_id,version,objective,checkpoint,open_questions,next_action,state,artifact_refs,authored_by_run) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                         (project_id,version,objective,json.dumps(checkpoint),json.dumps(open_questions),next_action,state,json.dumps(artifact_refs),authored_by_run))
        return {"project_id": project_id, "version": version}

    def _stage_checkpoint_project(self, principal_id: str, project_id: str,
                                  expected_version: int, checkpoint: dict,
                                  open_questions: list[str], next_action: str,
                                  state: str, artifact_refs: list[str],
                                  request_key: str,
                                  context: dict[str, Any]) -> dict[str, Any]:
        """Journal one worker proposal; publication is reserved for commit_turn."""
        run_id = str(context.get("run_id") or "")
        attempt_id = str(context.get("attempt_id") or "")
        turn = context.get("turn")
        if not run_id or not attempt_id or type(turn) is not int or turn < 0:
            raise GatewayError("expired_capability", "checkpoint requires an exact authenticated turn")
        if str(context.get("project_id")) != project_id:
            raise GatewayError("forbidden", "checkpoint is outside this turn project")
        if (type(expected_version) is not int or expected_version < 1
                or not isinstance(request_key, str)
                or not (1 <= len(request_key.encode("utf-8")) <= 128)
                or not isinstance(checkpoint, dict)
                or not isinstance(open_questions, list)
                or any(not isinstance(item, str) for item in open_questions)
                or not isinstance(next_action, str)):
            raise GatewayError("invalid_input", "checkpoint proposal fields are invalid")
        if (not isinstance(artifact_refs, list) or len(artifact_refs) > 16
                or any(not isinstance(ref, str) for ref in artifact_refs)
                or len(artifact_refs) != len(set(artifact_refs))):
            raise GatewayError("invalid_input", "checkpoint artifact references must be unique and bounded")
        if any(not isinstance(ref, str) or not re.fullmatch(r"[0-9a-f]{64}", ref) for ref in artifact_refs):
            raise GatewayError("invalid_input", "checkpoint artifact references must be SHA-256 digests")
        payload = {"project_id": project_id, "expected_version": expected_version,
                   "checkpoint": checkpoint, "open_questions": open_questions,
                   "next_action": next_action, "state": state,
                   "artifact_refs": artifact_refs, "request_key": request_key,
                   "run_id": run_id, "turn": turn, "attempt_id": attempt_id}
        candidate_digest = proposal_hash(payload)
        with self.connect() as conn:
            attempt = conn.execute("""SELECT a.attempt_id,a.run_id,a.turn,a.provider_started,
                    a.effective_route_verified,a.cleanup_state,a.profile_mode,a.observed_profile,
                    t.persona,r.project_id,r.admission_closed
                FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id)
                JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id
                WHERE a.attempt_id=%s AND a.run_id=%s AND a.turn=%s FOR UPDATE OF a""",
                (attempt_id, run_id, turn)).fetchone()
            if not attempt:
                raise GatewayError("forbidden", "checkpoint attempt is not bound to this turn")
            a = self._row_dict(attempt)
            if a["project_id"] != project_id or a["admission_closed"]:
                raise GatewayError("forbidden", "checkpoint turn is closed or outside this project")
            if (not a["provider_started"] or not a["effective_route_verified"]
                    or a["cleanup_state"] != "active"):
                raise GatewayError("forbidden", "checkpoint requires the active verified provider attempt")
            prior = conn.execute("""SELECT candidate_id,candidate_hash,status,proposed_version,
                    published_version,conflict_version FROM autonomy_checkpoint_candidates
                WHERE run_id=%s AND turn=%s AND attempt_id=%s AND request_key=%s FOR UPDATE""",
                (run_id, turn, attempt_id, request_key)).fetchone()
            if prior:
                p = self._row_dict(prior)
                if p["candidate_hash"] != candidate_digest:
                    raise GatewayError("conflict", "request_key was already used with different checkpoint arguments")
                return {"project_id": project_id, "version": p["proposed_version"],
                        "proposed_version": p["proposed_version"], "pending": p["status"] == "staged",
                        "candidate_id": str(p["candidate_id"]), "candidate_digest": p["candidate_hash"],
                        "status": p["status"], "published_version": p["published_version"],
                        "conflict_version": p["conflict_version"]}
            # Every reference must either be produced by this attempt or have
            # been explicitly delivered/granted to this turn.
            for ref in artifact_refs:
                found = conn.execute("""SELECT 1 FROM autonomy_artifacts
                    WHERE project_id=%s AND run_id=%s AND digest=%s
                      AND metadata->>'attempt_id'=%s
                    UNION ALL SELECT 1 FROM autonomy_references
                    WHERE project_id=%s AND run_id=%s AND digest=%s
                    UNION ALL SELECT 1 FROM autonomy_turn_result_refs
                    WHERE run_id=%s AND turn=%s AND digest=%s
                    LIMIT 1""",
                    (project_id, run_id, ref, attempt_id, project_id, run_id, ref,
                     run_id, turn, ref)).fetchone()
                if not found:
                    raise GatewayError("forbidden", "checkpoint artifact is not produced or granted to this turn")
            current = conn.execute("SELECT version FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1",
                                   (project_id,)).fetchone()
            if not current:
                raise GatewayError("not_found", "project version not found")
            current_version = current["version"] if isinstance(current, dict) else current[0]
            candidate_id = uuid.uuid4()
            conn.execute("""INSERT INTO autonomy_checkpoint_candidates
                (candidate_id,project_id,run_id,turn,attempt_id,expected_version,proposed_version,
                 checkpoint,open_questions,next_action,state,artifact_refs,request_key,candidate_hash)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (candidate_id, project_id, run_id, turn, attempt_id, expected_version,
                 expected_version + 1, json.dumps(checkpoint), json.dumps(open_questions),
                 next_action, state, json.dumps(artifact_refs), request_key, candidate_digest))
        return {"project_id": project_id, "version": expected_version + 1,
                "proposed_version": expected_version + 1, "current_version": current_version,
                "pending": True, "candidate_id": str(candidate_id),
                "candidate_digest": candidate_digest, "status": "staged"}

    def get_project(self, principal_id: str, project_id: str, version: int | None = None) -> dict:
        self.authorize(principal_id, project_id, "read")
        with self.connect() as conn:
            row = conn.execute("SELECT v.* FROM autonomy_project_versions v WHERE v.project_id=%s AND (%s::bigint IS NULL OR v.version=%s::bigint) ORDER BY v.version DESC LIMIT 1", (project_id,version,version)).fetchone()
        if not row:
            raise GatewayError("not_found", "project version not found")
        return self._row_dict(row)

    def approve_run(self, principal_id: str, run_id: str, request_key: str,
                    decision: str = "approve", reason: str | None = None,
                    human_response: str | None = None, totp_code: str | None = None,
                    *, totp_verifier: Callable[[str], bool] | None = None) -> dict:
        if decision not in {"approve", "reject"}:
            raise GatewayError("invalid_input", "decision must be approve or reject")
        try:
            run_id = str(uuid.UUID(str(run_id)))
        except (ValueError, AttributeError, TypeError) as exc:
            raise GatewayError("invalid_input", "run_id must be a valid UUID") from exc
        payload = {"run_id": run_id, "decision": decision, "reason": reason, "human_response": human_response}
        digest = canonical_hash(payload)
        with self.connect() as conn:
            self._lock_command(conn, principal_id, "approve_run", request_key)
            prior = self._command(conn, principal_id, "approve_run", request_key, digest)
            if prior is not None:
                return prior
            # Serialize concurrent sibling approvals on the root run row FIRST so
            # single-TOTP state cannot be verified twice across parallel siblings.
            root_ref = conn.execute(
                "SELECT root_run_id FROM autonomy_runs WHERE run_id=%s",
                (run_id,),
            ).fetchone()
            if not root_ref:
                raise GatewayError("not_found", "run not found")
            root_run_id_lock = str(root_ref["root_run_id"] if isinstance(root_ref, dict) else root_ref[0])
            conn.execute(
                "SELECT run_id FROM autonomy_runs WHERE run_id=%s FOR UPDATE",
                (root_run_id_lock,),
            )
            row = conn.execute(
                "SELECT r.project_id, r.task_id, r.root_run_id, r.parent_run_id, r.native_run_id, "
                "r.project_version_read, r.state, r.human_interaction, "
                "root.human_interaction AS root_human_interaction, "
                "t.persona, t.canonical_input "
                "FROM autonomy_runs r "
                "JOIN autonomy_runs root ON root.run_id=r.root_run_id "
                "JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id "
                "WHERE r.run_id=%s FOR UPDATE OF r",
                (run_id,),
            ).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            project_id = row["project_id"]
            task_id = row["task_id"]
            root_run_id = str(row["root_run_id"])
            parent_run_id = str(row["parent_run_id"]) if row.get("parent_run_id") else None
            native_run_id = row.get("native_run_id")
            version_read = row["project_version_read"]
            state = row["state"]
            persona = row["persona"]
            raw_task = row["canonical_input"]
            if isinstance(raw_task, str):
                raw_task = json.loads(raw_task)
            run_interaction = row.get("human_interaction")
            root_interaction = row.get("root_human_interaction")
            if isinstance(run_interaction, str):
                run_interaction = json.loads(run_interaction)
            if isinstance(root_interaction, str):
                root_interaction = json.loads(root_interaction)

            grant_row = conn.execute(
                "SELECT p.active, g.operations FROM autonomy_projects p "
                "JOIN autonomy_project_grants g USING(project_id) "
                "WHERE p.project_id=%s AND g.principal_id=%s",
                (project_id, principal_id),
            ).fetchone()
            if not grant_row or not grant_row["active"] or "approve" not in grant_row["operations"]:
                raise GatewayError("forbidden", "dedicated approve grant is required")
            if state != "awaiting_approval":
                raise GatewayError("conflict", f"run is in state {state!r}, not awaiting_approval")

            totp_already = is_totp_already_verified(run_interaction, root_interaction)
            requires_totp = bool((run_interaction or {}).get("requires_totp")) and not totp_already
            totp_verified = totp_already
            if decision == "approve" and (requires_totp or totp_code is not None):
                if not totp_already:
                    if not verify_companions_totp(totp_code, verifier=totp_verifier):
                        raise GatewayError("forbidden", "valid Companions TOTP code is required")
                    totp_verified = True

            updated_interaction = build_decision_payload(
                run_interaction,
                decision=decision,
                approved_by=principal_id,
                reason=reason,
                human_response=human_response,
                totp_verified=totp_verified,
                target_repository=raw_task.get("repository") if isinstance(raw_task, dict) else None,
                target_branch=raw_task.get("branch") if isinstance(raw_task, dict) else None,
            )
            if decision == "approve":
                if totp_verified and root_run_id != str(run_id):
                    merged_root = dict(root_interaction or {})
                    merged_root["totp_verified"] = True
                    conn.execute(
                        "UPDATE autonomy_runs SET human_interaction=%s WHERE run_id=%s",
                        (json.dumps(merged_root), root_run_id),
                    )
                if native_run_id is None:
                    # Pre-start approval: dispatch the original run at turn 0.
                    conn.execute(
                        "UPDATE autonomy_runs SET state='accepted', finished_at=NULL, failure=NULL, "
                        "admission_closed=false, human_interaction=%s WHERE run_id=%s",
                        (json.dumps(updated_interaction), run_id),
                    )
                    deadline = conn.execute(
                        "UPDATE autonomy_root_budgets SET deadline_at = GREATEST(deadline_at, NOW() + INTERVAL '2 hours') "
                        "WHERE root_run_id=%s RETURNING deadline_at",
                        (root_run_id,),
                    ).fetchone()["deadline_at"].isoformat()
                    dep_rows = conn.execute(
                        "SELECT DISTINCT d.producer_run_id, d.result_hash "
                        "FROM autonomy_dependencies d "
                        "JOIN autonomy_runs p ON p.run_id=d.producer_run_id "
                        "WHERE d.consumer_run_id=%s AND p.state='succeeded' AND p.receipt_hash=d.result_hash "
                        "ORDER BY d.producer_run_id, d.result_hash",
                        (run_id,),
                    ).fetchall()
                    approved_result_refs = [
                        {"run_id": str(r["producer_run_id"] if isinstance(r, dict) else r[0]),
                         "digest": str(r["result_hash"] if isinstance(r, dict) else r[1])}
                        for r in dep_rows
                    ]
                    conn.execute(
                        "INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('root_run',%s,%s)",
                        (str(run_id), json.dumps({
                            "project_id": project_id, "task_id": task_id, "run_id": str(run_id),
                            "root_run_id": root_run_id, "parent_run_id": None,
                            "deadline_at": deadline, "depth": 0, "turn": 0, "result_refs": approved_result_refs,
                        })),
                    )
                    response = {
                        "run_id": str(run_id), "task_id": task_id, "project_id": project_id,
                        "state": "accepted", "decision": "approve",
                        "totp_verified": totp_verified,
                    }
                else:
                    # Mid-run interactive resume: preserve immutable paused turn receipts
                    # and launch a clean Hatchet continuation root carrying the PO response
                    # and single-TOTP approval so verify_root_native_identity (turn=0) holds.
                    from .autonomy_budgets import RootBudgetGuard

                    resumed_run_id = uuid.uuid4()
                    suffix = resumed_run_id.hex[:8]
                    resumed_task_id = f"{str(task_id)[:80]}-resumed-{suffix}"
                    resumed_task = dict(raw_task)
                    resumed_task["task_id"] = resumed_task_id
                    resumed_task["parent_id"] = None
                    prior_context = list(resumed_task.get("context") or [])
                    pause_q = (run_interaction or {}).get("question") or ""
                    pause_rem = (run_interaction or {}).get("remaining_work") or ""
                    po_answer = human_response or reason or "Approved to proceed."
                    prior_context.append(
                        f"Interactive resume from paused run {run_id}: "
                        f"Previous pause question: {pause_q} | "
                        f"Remaining work: {pause_rem} | "
                        f"Product Owner response: {po_answer}"
                    )
                    resumed_task["context"] = prior_context
                    resumed_interaction = dict(updated_interaction)
                    resumed_interaction["resumed_from_run_id"] = str(run_id)
                    conn.execute(
                        "INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) "
                        "VALUES(%s,%s,NULL,%s,%s,%s)",
                        (resumed_task_id, project_id, persona, json.dumps(resumed_task), canonical_hash(resumed_task)),
                    )
                    conn.execute(
                        "INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,project_version_read,state,origin,human_interaction) "
                        "VALUES(%s,%s,%s,%s,%s,'accepted','interactive_resume',%s)",
                        (resumed_run_id, resumed_task_id, project_id, resumed_run_id, version_read, json.dumps(resumed_interaction)),
                    )
                    RootBudgetGuard.register_root(conn, str(resumed_run_id))
                    prior_deps = conn.execute(
                        "SELECT DISTINCT d.producer_run_id, d.result_hash "
                        "FROM autonomy_dependencies d "
                        "JOIN autonomy_runs p ON p.run_id=d.producer_run_id "
                        "WHERE d.consumer_run_id=%s AND p.state='succeeded' AND p.receipt_hash=d.result_hash "
                        "ORDER BY d.producer_run_id, d.result_hash",
                        (run_id,),
                    ).fetchall()
                    resumed_result_refs = []
                    for dep_row in prior_deps:
                        p_id = str(dep_row["producer_run_id"] if isinstance(dep_row, dict) else dep_row[0])
                        p_hash = str(dep_row["result_hash"] if isinstance(dep_row, dict) else dep_row[1])
                        conn.execute(
                            "INSERT INTO autonomy_dependencies(consumer_run_id,producer_run_id,result_hash,consumed_turn) "
                            "VALUES(%s,%s,%s,0) ON CONFLICT DO NOTHING",
                            (resumed_run_id, p_id, p_hash),
                        )
                        resumed_result_refs.append({"run_id": p_id, "digest": p_hash})
                    deadline = conn.execute(
                        "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s",
                        (str(resumed_run_id),),
                    ).fetchone()["deadline_at"].isoformat()
                    conn.execute(
                        "INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('root_run',%s,%s)",
                        (str(resumed_run_id), json.dumps({
                            "project_id": project_id, "task_id": resumed_task_id, "run_id": str(resumed_run_id),
                            "root_run_id": str(resumed_run_id), "parent_run_id": None,
                            "deadline_at": deadline, "depth": 0, "turn": 0, "result_refs": resumed_result_refs,
                        })),
                    )
                    updated_interaction["status"] = "resumed"
                    updated_interaction["resumed_run_id"] = str(resumed_run_id)
                    conn.execute(
                        "UPDATE autonomy_runs SET state='cancelled', finished_at=NOW(), admission_closed=true, "
                        "human_interaction=%s WHERE run_id=%s",
                        (json.dumps(updated_interaction), run_id),
                    )
                    response = {
                        "run_id": str(run_id), "resumed_run_id": str(resumed_run_id),
                        "resumed_task_id": resumed_task_id, "task_id": task_id,
                        "project_id": project_id, "state": "accepted",
                        "decision": "approve", "totp_verified": totp_verified,
                    }
            else:
                conn.execute(
                    "UPDATE autonomy_runs SET state='cancelled', finished_at=NOW(), admission_closed=true, "
                    "human_interaction=%s WHERE run_id=%s",
                    (json.dumps(updated_interaction), run_id),
                )
                response = {
                    "run_id": str(run_id), "task_id": task_id, "project_id": project_id,
                    "state": "cancelled", "decision": "reject", "reason": reason,
                }
            conn.execute(
                "INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) "
                "VALUES(%s,'approve_run',%s,%s,%s,%s,%s)",
                (principal_id, request_key, digest, run_id, response["state"], json.dumps(response)),
            )
        return response

    def cancel_run(self, principal_id: str, run_id: str, request_key: str) -> dict:
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            scope = conn.execute("SELECT project_id FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
        if not scope:
            raise GatewayError("not_found", "run not found")
        try:
            self.authorize(principal_id, scope["project_id"], "cancel")
        except GatewayError as exc:
            if exc.code == "forbidden":
                raise GatewayError("not_found", "run not found") from exc
            raise
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            RootBudgetGuard.lock_root(conn,run_id)
            row=conn.execute("SELECT project_id,state FROM autonomy_runs WHERE run_id=%s",(run_id,)).fetchone()
            if not row: raise GatewayError("not_found","run not found")
            project_id,state=(row["project_id"],row["state"]) if isinstance(row,dict) else row
            self.authorize(principal_id,project_id,"cancel")
            payload_hash=canonical_hash({"run_id":run_id})
            self._lock_command(conn,principal_id,"cancel_run",request_key)
            prior=self._command(conn,principal_id,"cancel_run",request_key,payload_hash)
            if prior is not None: return prior
            requested_at=datetime.now(timezone.utc).isoformat()
            if state not in {"succeeded","partial","blocked","failed","cancelled"}:
                if fence["drained"]:
                    raise GatewayError("unavailable", "maintenance drain is sealed")
                conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) UPDATE autonomy_runs SET admission_closed=true,state=CASE WHEN state IN ('succeeded','partial','blocked','failed','cancelled') THEN state ELSE 'cancelling' END WHERE run_id IN (SELECT run_id FROM tree)",(run_id,))
                conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id IN (SELECT run_id FROM tree)",(run_id,))
                # Claim and suppression compete on the same outbox row. A
                # dispatching or uncertain start must never become suppressed.
                conn.execute("""UPDATE autonomy_outbox SET state='suppressed',bound_at=now()
                    WHERE kind='root_run' AND entity_id=%s AND state='pending' AND attempts=0
                      AND EXISTS (SELECT 1 FROM autonomy_runs WHERE run_id=%s AND native_run_id IS NULL)""",
                    (run_id, run_id))
                conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('cancel_run',%s,%s) ON CONFLICT(kind,entity_id) DO NOTHING",(run_id,json.dumps({"run_id":run_id})))
            applied_at = None
            if state == "cancelled":
                completed = conn.execute("SELECT receipt FROM autonomy_results WHERE run_id=%s", (run_id,)).fetchone()
                proof = completed["receipt"] if completed else None
                if isinstance(proof, dict) and proof.get("status") == "cancelled" and proof.get("cleanup_proven") is True:
                    applied_at = proof.get("verified_at")
            response={"run_id":run_id,"requested_at":requested_at,"applied_at":applied_at}
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) VALUES(%s,'cancel_run',%s,%s,%s,%s,%s)",(principal_id,request_key,payload_hash,run_id,"bound" if applied_at else "accepted",json.dumps(response)))
            return response

    def disable_schedule(self, principal_id: str, schedule_id: str, request_key: str) -> dict:
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            row=conn.execute("SELECT project_id FROM autonomy_schedules WHERE schedule_id=%s FOR UPDATE",(schedule_id,)).fetchone()
            if not row: raise GatewayError("not_found","schedule not found")
            project_id=row["project_id"] if isinstance(row,dict) else row[0]
            self.authorize(principal_id,project_id,"schedule")
            payload_hash=canonical_hash({"schedule_id":schedule_id})
            self._lock_command(conn,principal_id,"disable_schedule",request_key)
            prior=self._command(conn,principal_id,"disable_schedule",request_key,payload_hash)
            if prior is not None: return prior
            if fence["drained"]:
                raise GatewayError("unavailable", "maintenance drain is sealed")
            conn.execute("""UPDATE autonomy_outbox SET state='suppressed',bound_at=now()
                WHERE kind='schedule' AND entity_id=%s AND state='pending' AND attempts=0""",(schedule_id,))
            conn.execute("UPDATE autonomy_schedules SET enabled=false WHERE schedule_id=%s",(schedule_id,))
            conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('disable_schedule',%s,%s) ON CONFLICT(kind,entity_id) DO NOTHING",(schedule_id,json.dumps({"schedule_id":schedule_id})))
            response={"schedule_id":schedule_id,"enabled":False}
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,schedule_id,binding_state,response) VALUES(%s,'disable_schedule',%s,%s,%s,'accepted',%s)",(principal_id,request_key,payload_hash,schedule_id,json.dumps(response)))
            return response

    def schedule_task(self, principal_id: str, project_id: str, persona: str,
                      task: TaskInput, when: dict, request_key: str) -> dict:
        # Native schedule binding is intentionally not emulated with an app timer.
        if self.native_adapter is None or not hasattr(self.native_adapter, "create_schedule"):
            raise GatewayError("unavailable", "native Hatchet scheduler binding is not qualified")
        self.authorize(principal_id,project_id,"schedule",persona)
        schedule_id = uuid.uuid4()
        payload = {"project_id":project_id,"persona":persona,"task":task.model_dump(mode="json"),"when":when}
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            self._lock_command(conn,principal_id,"schedule_task",request_key)
            _,version,route_policy=self._active_project(conn,project_id)
            task=self._resolve_route(task,route_policy)
            reject_unsigned_protected_task(task.allowed_actions, route_policy)
            payload["task"]=task.model_dump(mode="json")
            existing = conn.execute("SELECT schedule_id,native_trigger_id,enabled,next_fire_at,task_template,when_spec,project_id,persona FROM autonomy_schedules WHERE principal_id=%s AND request_key=%s FOR UPDATE", (principal_id,request_key)).fetchone()
            if existing:
                vals = list(existing.values()) if isinstance(existing,dict) else list(existing)
                sid,trigger,enabled,next_fire,old_task,old_when,old_project,old_persona=vals
                if old_task != payload["task"] or old_when != when or old_project!=project_id or old_persona!=persona:
                    raise GatewayError("conflict","schedule request_key reused with changed arguments")
                if trigger:
                    return {"schedule_id":str(sid),"native_trigger_id":trigger,"enabled":enabled,"next_fire_at":next_fire}
                require_open(fence)
                schedule_id=sid
                conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,NULL,%s,%s,%s) ON CONFLICT(task_id) DO NOTHING",
                             (task.task_id,project_id,persona,json.dumps(payload["task"]),canonical_hash(payload["task"])))
            require_open(fence)
            if not existing:
                conn.execute("INSERT INTO autonomy_schedules(schedule_id,project_id,project_version_read,principal_id,task_template,persona,when_spec,request_key) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)", (schedule_id,project_id,version,principal_id,json.dumps(payload["task"]),persona,json.dumps(when),request_key))
                conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('schedule',%s,%s)", (str(schedule_id),json.dumps({"schedule_id":str(schedule_id),**payload})))
            outbox=conn.execute("SELECT id,state FROM autonomy_outbox WHERE kind='schedule' AND entity_id=%s",(str(schedule_id),)).fetchone()
            outbox_id,state=(outbox["id"],outbox["state"]) if isinstance(outbox,dict) else outbox
        if state=="pending": self.dispatch_outbox_once(outbox_id)
        with self.connect() as conn:
            schedule=conn.execute("SELECT schedule_id,native_trigger_id,enabled,next_fire_at FROM autonomy_schedules WHERE schedule_id=%s",(str(schedule_id),)).fetchone()
            outbox_state=conn.execute("SELECT state FROM autonomy_outbox WHERE id=%s",(outbox_id,)).fetchone()
        result=self._row_dict(schedule)
        if not result.get("native_trigger_id"):
            status=outbox_state["state"] if isinstance(outbox_state,dict) else outbox_state[0]
            raise GatewayError("indeterminate" if status=="uncertain" else "unavailable","native schedule binding is not confirmed")
        return result

    def admit_scheduled_occurrence(self,schedule_id:str,scheduled_at:Any)->dict[str,Any]:
        """Native schedule-entry workflow hook; creates one durable root per engine fire."""
        if isinstance(scheduled_at,str):
            try: scheduled_at=datetime.fromisoformat(scheduled_at.replace("Z","+00:00"))
            except ValueError as exc: raise GatewayError("invalid_input","engine occurrence timestamp is invalid") from exc
        if not isinstance(scheduled_at,datetime) or scheduled_at.tzinfo is None:
            raise GatewayError("invalid_input","engine occurrence must be timezone aware")
        occurrence=scheduled_at.astimezone(timezone.utc)
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            prior=conn.execute("SELECT run_id,task_id,state FROM autonomy_runs WHERE schedule_id=%s AND occurrence_at=%s",(schedule_id,occurrence)).fetchone()
            if prior:
                row=self._row_dict(prior); return {"run_id":str(row["run_id"]),"task_id":row["task_id"],"state":row["state"],"replayed":True}
            require_open(fence)
            sched=conn.execute("SELECT project_id,project_version_read,task_template,persona,enabled FROM autonomy_schedules WHERE schedule_id=%s FOR UPDATE",(schedule_id,)).fetchone()
            if not sched: raise GatewayError("not_found","schedule not found")
            s=self._row_dict(sched)
            if not s["enabled"]: raise GatewayError("forbidden","schedule was disabled before occurrence admission")
            _,version,policy=self._active_project(conn,s["project_id"])
            template=s["task_template"] if isinstance(s["task_template"],dict) else json.loads(s["task_template"])
            parsed=self.canonical_task_model.model_validate(template) if self.canonical_task_model else None
            if parsed is None: raise GatewayError("unavailable","canonical TaskInput model is not configured")
            run_id=uuid.uuid5(uuid.NAMESPACE_URL,f"autonomy-schedule:{schedule_id}:{occurrence.isoformat()}")
            task_id=f"schedule-{run_id}"
            task=parsed.__class__.model_validate({**parsed.model_dump(mode="json"),"task_id":task_id,"parent_id":None})
            task=self._resolve_route(task,policy)
            reject_unsigned_protected_task(task.allowed_actions, policy)
            task_json=task.model_dump(mode="json")
            conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,NULL,%s,%s,%s)",(task_id,s["project_id"],s["persona"],json.dumps(task_json),canonical_hash(task_json)))
            conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,project_version_read,state,origin,schedule_id,occurrence_at) VALUES(%s,%s,%s,%s,%s,'accepted','schedule',%s,%s)",(run_id,task_id,s["project_id"],run_id,version,schedule_id,occurrence))
            from .autonomy_budgets import RootBudgetGuard
            RootBudgetGuard.register_root(conn,str(run_id))
            deadline=conn.execute("SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s",(str(run_id),)).fetchone()["deadline_at"].isoformat()
            envelope={"project_id":s["project_id"],"task_id":task_id,"run_id":str(run_id),"root_run_id":str(run_id),"parent_run_id":None,"deadline_at":deadline,"depth":0,"turn":0,"result_refs":[]}
            conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('root_run',%s,%s)",(str(run_id),json.dumps(envelope)))
        return {"run_id":str(run_id),"task_id":task_id,"state":"accepted","replayed":False}

    def schedule_fire_binding(self,schedule_id:str)->dict[str,Any]:
        """Read the engine-confirmed trigger binding for the trusted schedule worker."""
        with self.connect() as conn:
            row=conn.execute("SELECT native_trigger_id,next_fire_at,when_spec,enabled FROM autonomy_schedules WHERE schedule_id=%s",
                (schedule_id,)).fetchone()
        if not row:
            raise GatewayError("not_found","schedule binding not found")
        binding=self._row_dict(row)
        if not binding["native_trigger_id"]:
            raise GatewayError("indeterminate","schedule has no confirmed native trigger")
        if isinstance(binding["when_spec"],str):
            binding["when_spec"]=json.loads(binding["when_spec"])
        return binding

    def get_metrics(self, principal_id: str, **filters: Any) -> dict:
        from .autonomy_metrics import aggregate_usage, receipt_duration_metric

        project_id = filters["project_id"]
        self.authorize(principal_id, project_id, "metrics")
        where=["u.project_id=%s"]; params:[Any]=[project_id]
        for key in ("run_id","task_id","model","provider"):
            if filters.get(key) is not None:
                where.append(f"u.{key}=%s"); params.append(filters[key])
        with self.connect() as conn:
            usage_rows=conn.execute("SELECT u.* FROM autonomy_usage u WHERE " + " AND ".join(where) + " ORDER BY u.observed_at,u.invocation_id",params).fetchall()
            usage_bound_rows=conn.execute("SELECT DISTINCT u.attempt_id FROM autonomy_usage u JOIN autonomy_runs r USING(run_id) WHERE r.project_id=%s" + (" AND u.run_id=%s" if filters.get("run_id") else "") + (" AND u.run_id IN (SELECT run_id FROM autonomy_runs WHERE task_id=%s)" if filters.get("task_id") else ""),
                                         tuple([project_id]+([filters["run_id"]] if filters.get("run_id") else [])+([filters["task_id"]] if filters.get("task_id") else []))).fetchall()
            run_rows=conn.execute("SELECT run_id,task_id,project_id,state,accepted_at,finished_at FROM autonomy_runs WHERE project_id=%s" + (" AND run_id=%s" if filters.get("run_id") else "") + (" AND task_id=%s" if filters.get("task_id") else ""),
                                  tuple([project_id]+([filters["run_id"]] if filters.get("run_id") else [])+([filters["task_id"]] if filters.get("task_id") else []))).fetchall()
            attempts=conn.execute("SELECT a.*,r.task_id,r.project_id,COALESCE(a.started_at,r.accepted_at) AS claim_observed_at,ar.body AS receipt_body FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id) LEFT JOIN autonomy_attempt_receipts ar USING(attempt_id) WHERE r.project_id=%s" + (" AND a.run_id=%s" if filters.get("run_id") else "") + (" AND a.run_id IN (SELECT run_id FROM autonomy_runs WHERE task_id=%s)" if filters.get("task_id") else ""),
                                  tuple([project_id]+([filters["run_id"]] if filters.get("run_id") else [])+([filters["task_id"]] if filters.get("task_id") else []))).fetchall()
        raw=[self._row_dict(row) for row in usage_rows]
        usage_bound_attempts={str(row["attempt_id"] if isinstance(row,dict) else row[0]) for row in usage_bound_rows}
        for item in raw:
            for key in ("tokens_in","tokens_out","cost_usd","quota"):
                if isinstance(item.get(key),str): item[key]=json.loads(item[key])
        # A provider-started attempt can crash before it produces any raw
        # receipt.  Expose one deterministic, local unknown claim so metrics
        # remain truthful without inventing a provider/model or billable cost.
        # This is a derived projection only: once receipt-bound usage exists,
        # the claim disappears and cannot double-count the reconciled rows.
        for row in map(self._row_dict, attempts):
            attempt_id=str(row["attempt_id"])
            if (row.get("provider_started") is not True or attempt_id in usage_bound_attempts
                    or (filters.get("provider") is not None and filters.get("provider") != "unknown")
                    or (filters.get("model") is not None and filters.get("model") != "unknown")):
                continue
            unavailable=lambda reason: {"value":None,"unavailable":True,"reason":reason,
                                        "source":"gateway_unknown_launch_claim"}
            raw.append({"invocation_id":f"unknown-launch:{attempt_id}","attempt_id":attempt_id,
                "run_id":str(row["run_id"]),"task_id":row["task_id"],"project_id":row["project_id"],
                "provider":"unknown","model":"unknown","observed_at":row["claim_observed_at"],
                "tokens_in":unavailable("incomplete"),"tokens_out":unavailable("incomplete"),
                "cost_usd":unavailable("incomplete"),"quota":[{"quota_bucket":None,"unit":None,
                    "window_start":None,"window_end":None,"consumed":unavailable("shared_window")}],
                "source":"gateway_unknown_launch_claim","price_version":None})
        if "group_by" in filters:
            try: groups=aggregate_usage(raw,filters.get("group_by") or [])
            except ValueError as exc: raise GatewayError("invalid_input",str(exc)) from exc
            return {"groups":groups}
        by_attempt={}
        for row in raw: by_attempt.setdefault(str(row["attempt_id"]),[]).append(row)
        attempt_items=[]
        for row in map(self._row_dict,attempts):
            duration_seconds=None
            receipt_body=row.get("receipt_body")
            if receipt_body is not None:
                try:
                    receipt=(json.loads(bytes(receipt_body)) if isinstance(receipt_body,(bytes,bytearray,memoryview))
                             else json.loads(receipt_body))
                    duration_seconds=receipt.get("execution_metadata",{}).get("duration_seconds")
                except (TypeError, ValueError, AttributeError):
                    pass
            duration=receipt_duration_metric(duration_seconds,provider_started=row.get("provider_started"))
            attempt_items.append({"run_id":str(row["run_id"]),"attempt_id":str(row["attempt_id"]),
                "profile":row.get("observed_profile"),"observed_profile":row.get("observed_profile"),
                "hydration_mode":row.get("hydration_mode"),"sandbox_id":row.get("sandbox_id"),
                "provider_session_id":row.get("provider_session_id"),"provider_started":row.get("provider_started"),
                "provider_kind":row.get("provider_kind"),"receipt_hash":row.get("receipt_hash"),
                "effective_route_verified":row.get("effective_route_verified"),"duration_ms":duration,
                "usage":by_attempt.get(str(row["attempt_id"]),[])})
        by_run: dict[str,list[dict]]={}
        for attempt in attempt_items: by_run.setdefault(attempt["run_id"],[]).append(attempt)
        runs=[]
        for row in map(self._row_dict,run_rows):
            rid=str(row["run_id"])
            runs.append({"run_id":rid,"task_id":row["task_id"],"project_id":row["project_id"],
                         "state":row["state"],"duration_ms":self._elapsed(row.get("accepted_at"),row.get("finished_at")),
                         "attempts":by_run.get(rid,[])})
        return {"runs":runs}

    @staticmethod
    def _elapsed(start: Any, end: Any) -> dict:
        if start is None or end is None:
            reason="not_started" if start is None else "incomplete"
            return {"value":None,"unavailable":True,"reason":reason}
        if isinstance(start,str): start=datetime.fromisoformat(start.replace("Z","+00:00"))
        if isinstance(end,str): end=datetime.fromisoformat(end.replace("Z","+00:00"))
        elapsed=(end-start).total_seconds()
        if elapsed < 0:
            return {"value":None,"unavailable":True,"reason":"incomplete"}
        return {"value":int(elapsed*1000),"unavailable":False,"source":"postgres timestamps"}

    def register_native_attempt(self, run_id: str, turn: int, attempt_id: str,
                                native_activity_id: str, coordinator_run_id: str) -> dict[str, int]:
        """Transactionally bind a trusted native activity to its logical-turn attempt number."""
        try:
            if (not isinstance(run_id, str) or str(uuid.UUID(run_id)) != run_id
                    or not isinstance(attempt_id, str) or str(uuid.UUID(attempt_id)) != attempt_id):
                raise ValueError
        except (ValueError, TypeError, AttributeError) as exc:
            raise GatewayError("invalid_input", "native attempt UUID binding is invalid") from exc
        if (type(turn) is not int or not 0 <= turn < 64
                or not isinstance(native_activity_id, str) or not native_activity_id
                or len(native_activity_id) > 512 or native_activity_id != native_activity_id.strip()
                or "\0" in native_activity_id
                or not isinstance(coordinator_run_id, str) or not coordinator_run_id
                or len(coordinator_run_id) > 512 or coordinator_run_id != coordinator_run_id.strip()
                or "\0" in coordinator_run_id):
            raise GatewayError("invalid_input", "native attempt binding is invalid")

        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            # This shared root lock serializes every allocation in a logical
            # run, including retries, across independent gateway processes.
            RootBudgetGuard._lock(conn, run_id)
            run = conn.execute("SELECT native_run_id FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
            if not run or run["native_run_id"] != coordinator_run_id:
                raise GatewayError("conflict", "native coordinator does not match the stored run binding")
            if conn.execute("SELECT 1 FROM autonomy_turns WHERE run_id=%s AND turn=%s",
                            (run_id, turn)).fetchone():
                raise GatewayError("conflict", "logical turn is already committed")

            registered = conn.execute("""SELECT attempt_id,run_id,turn,attempt_no,
                    native_activity_id,coordinator_run_id
                FROM autonomy_native_attempt_registrations
                WHERE native_activity_id=%s OR attempt_id=%s""",
                (native_activity_id, attempt_id)).fetchall()
            if registered:
                if (len(registered) == 1
                        and str(registered[0]["attempt_id"]) == attempt_id
                        and str(registered[0]["run_id"]) == run_id
                        and registered[0]["turn"] == turn
                        and registered[0]["native_activity_id"] == native_activity_id
                        and registered[0]["coordinator_run_id"] == coordinator_run_id):
                    return {"attempt_no": registered[0]["attempt_no"]}
                raise GatewayError("conflict", "native activity identity is already bound differently")

            require_open(fence)
            existing_attempts = conn.execute("""SELECT attempt_id,run_id,turn,attempt_no,native_activity_id
                FROM autonomy_attempts WHERE native_activity_id=%s OR attempt_id=%s""",
                (native_activity_id, attempt_id)).fetchall()
            if existing_attempts:
                if (len(existing_attempts) != 1
                        or str(existing_attempts[0]["attempt_id"]) != attempt_id
                        or str(existing_attempts[0]["run_id"]) != run_id
                        or existing_attempts[0]["turn"] != turn
                        or existing_attempts[0]["native_activity_id"] != native_activity_id):
                    raise GatewayError("conflict", "attempt identity is already bound differently")
                attempt_no = existing_attempts[0]["attempt_no"]
                number_binding = conn.execute("""SELECT attempt_id,native_activity_id,coordinator_run_id
                    FROM autonomy_native_attempt_registrations
                    WHERE run_id=%s AND turn=%s AND attempt_no=%s""",
                    (run_id, turn, attempt_no)).fetchone()
                if number_binding:
                    raise GatewayError("conflict", "attempt number is already bound to another native activity")
                conn.execute("""INSERT INTO autonomy_native_attempt_registrations
                    (attempt_id,run_id,turn,attempt_no,native_activity_id,coordinator_run_id)
                    VALUES(%s,%s,%s,%s,%s,%s)""",
                    (attempt_id, run_id, turn, attempt_no, native_activity_id, coordinator_run_id))
                return {"attempt_no": attempt_no}

            allocated = conn.execute("""SELECT GREATEST(
                    COALESCE((SELECT max(attempt_no) FROM autonomy_native_attempt_registrations
                        WHERE run_id=%s AND turn=%s),0),
                    COALESCE((SELECT max(attempt_no) FROM autonomy_attempts
                        WHERE run_id=%s AND turn=%s),0)) + 1 AS attempt_no""",
                (run_id, turn, run_id, turn)).fetchone()
            attempt_no = allocated["attempt_no"]
            conn.execute("""INSERT INTO autonomy_native_attempt_registrations
                (attempt_id,run_id,turn,attempt_no,native_activity_id,coordinator_run_id)
                VALUES(%s,%s,%s,%s,%s,%s)""",
                (attempt_id, run_id, turn, attempt_no, native_activity_id, coordinator_run_id))
            return {"attempt_no": attempt_no}

    def start_attempt(self, attempt: dict) -> None:
        """Idempotently record trusted worker attempt metadata before provider start."""
        def route_text(value: Any) -> str | None:
            if value is None or isinstance(value, str):
                return value
            if isinstance(value, dict) and set(value) == {"model", "reasoning_effort"}:
                model, effort = value["model"], value["reasoning_effort"]
                if isinstance(model, str) and model and isinstance(effort, str) and effort:
                    return f"{model}/{effort}"
            raise GatewayError("invalid_input", "worker route binding is invalid")

        requested_route = route_text(attempt.get("requested_route"))
        effective_route = route_text(attempt.get("effective_route"))
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            existing = conn.execute("SELECT 1 FROM autonomy_attempts WHERE attempt_id=%s",
                                    (attempt["attempt_id"],)).fetchone()
            if not existing:
                require_open(fence)
                conn.execute("INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,native_activity_id,observed_profile,hydration_mode,canonical_hydration_mode,sandbox_id,provider_session_id,requested_route,effective_route,started_at,cleanup_state,provider_started,provider_kind,effective_route_verified,profile_mode,hydration_proof) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,turn,attempt_no) DO NOTHING",
                    (attempt["attempt_id"],attempt["run_id"],attempt["turn"],attempt["attempt_no"],attempt.get("native_activity_id"),attempt.get("observed_profile"),attempt.get("hydration_mode"),attempt.get("canonical_hydration_mode"),attempt.get("sandbox_id"),attempt.get("provider_session_id"),requested_route,effective_route,attempt.get("started_at"),attempt.get("cleanup_state","prepared"),attempt.get("provider_started",False),attempt.get("provider_kind"),attempt.get("effective_route_verified",False),attempt.get("profile_mode"),json.dumps(attempt.get("hydration_proof"))))
            old=conn.execute("SELECT attempt_id,native_activity_id FROM autonomy_attempts WHERE run_id=%s AND turn=%s AND attempt_no=%s",
                (attempt["run_id"],attempt["turn"],attempt["attempt_no"])).fetchone()
            if not old or str(old["attempt_id"])!=str(attempt["attempt_id"]) or old["native_activity_id"]!=attempt.get("native_activity_id"):
                raise GatewayError("conflict","attempt identity was replayed with different trusted bindings")

    def check_attempt_stop(self,attempt_id:str)->dict[str,Any]:
        """Fail-closed, read-only supervisor poll for cancellation and root expiry."""
        with self.connect() as conn:
            conn.execute("SET LOCAL statement_timeout = '1500ms'")
            row=conn.execute("""SELECT r.state,r.admission_closed,root.state AS root_state,
                root.admission_closed AS root_admission_closed,b.deadline_at,
                floor(extract(epoch from b.deadline_at-now()))::integer AS remaining_seconds
                FROM autonomy_attempts a JOIN autonomy_runs r ON r.run_id=a.run_id
                JOIN autonomy_runs root ON root.run_id=r.root_run_id
                JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                WHERE a.attempt_id=%s""",(attempt_id,)).fetchone()
            if not row: raise GatewayError("forbidden","attempt scope is not registered")
            stop_reason=None
            if (row["admission_closed"] or row["root_admission_closed"]
                or row["state"] in {"cancelling","cancelled"}
                or row["root_state"] in {"cancelling","cancelled"}):
                stop_reason="cancellation"
            elif row["remaining_seconds"]<=0:
                stop_reason="root_deadline"
            elif row["state"] not in {"accepted","queued","running","waiting"}:
                stop_reason="run_terminal"
            return {"stop_requested":stop_reason is not None,"reason":stop_reason,
                "state":row["state"],"root_state":row["root_state"],
                "admission_closed":bool(row["admission_closed"] or row["root_admission_closed"]),
                "deadline_at":row["deadline_at"].isoformat(),
                "remaining_seconds":max(0,row["remaining_seconds"])}

    def verify_subtree_cleanup(self,run_id:str)->bool:
        """Prove all known provider processes in a closed logical subtree are reaped."""
        with self.connect() as conn:
            conn.execute("SET LOCAL statement_timeout = '2s'")
            root=conn.execute("SELECT run_id,state,admission_closed,root_run_id FROM autonomy_runs WHERE run_id=%s",(run_id,)).fetchone()
            if not root or not root["admission_closed"]:
                return False
            if root["state"] not in {"cancelling","cancelled"}:
                return False
            in_flight=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                    SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                    JOIN tree parent ON child.parent_run_id=parent.run_id)
                SELECT 1 FROM autonomy_outbox o JOIN tree ON o.entity_id=tree.run_id::text
                WHERE o.kind='root_run' AND o.state IN ('pending','dispatching','uncertain') LIMIT 1""",(run_id,)).fetchone()
            if in_flight: return False
            open_run=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                    SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                    JOIN tree parent ON child.parent_run_id=parent.run_id)
                SELECT 1 FROM autonomy_runs run JOIN tree USING(run_id)
                WHERE run.admission_closed=false LIMIT 1""",(run_id,)).fetchone()
            if open_run: return False
            live_capability=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                    SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                    JOIN tree parent ON child.parent_run_id=parent.run_id)
                SELECT 1 FROM autonomy_turn_capabilities cap JOIN tree USING(run_id)
                WHERE cap.committed_at IS NULL LIMIT 1""",(run_id,)).fetchone()
            if live_capability: return False
            attempts=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                    SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                    JOIN tree parent ON child.parent_run_id=parent.run_id)
                SELECT attempt.provider_started,attempt.provider_pid,attempt.cleanup_state,
                    attempt.cleanup_verified,attempt.cleanup_proof,attempt.receipt_hash,
                    admission.state AS admission_state,admission.provider_observed
                FROM autonomy_attempts attempt JOIN tree USING(run_id)
                LEFT JOIN autonomy_turn_admissions admission ON admission.attempt_id=attempt.attempt_id""",(run_id,)).fetchall()
            for attempt in attempts:
                state=attempt["admission_state"]
                if attempt["provider_started"]:
                    proof=attempt["cleanup_proof"]
                    if isinstance(proof,str):
                        try: proof=json.loads(proof)
                        except ValueError: return False
                    interrupted_container = (state == "unknown" and isinstance(proof, dict)
                        and proof.get("terminal_status") == "interrupted"
                        and proof.get("termination_method") == "podman_resource_absence"
                        and proof.get("termination_confirmed") is True)
                    if ((state!="complete" and not interrupted_container) or not attempt["provider_observed"]
                            or attempt["cleanup_state"]!="reaped" or not attempt["cleanup_verified"]
                            or type(attempt["provider_pid"]) is not int or attempt["provider_pid"]<=0
                            or not isinstance(proof,dict)
                            or proof.get("provider_pid")!=attempt["provider_pid"]
                            or proof.get("receipt_hash")!=attempt["receipt_hash"]
                            or proof.get("provider_process_supervised") is not True):
                        return False
                else:
                    if attempt["provider_pid"] is not None or state in {"launched","unknown"}:
                        return False
                    if state=="not_started_failed":
                        proof=attempt["cleanup_proof"]
                        if isinstance(proof,str):
                            try: proof=json.loads(proof)
                            except ValueError: return False
                        if (attempt["provider_observed"] or not attempt["cleanup_verified"]
                                or attempt["cleanup_state"]!="clean" or not isinstance(proof,dict)
                                or proof.get("provider_started") is not False
                                or proof.get("receipt_hash")!=attempt["receipt_hash"]):
                            return False
                    elif state not in {None,"admitted"}:
                        return False
                    elif state=="admitted" and attempt["provider_observed"]:
                        return False
        return True

    def admit_provider_turn(self,run_id:str,turn:int,attempt_id:str)->dict[str,Any]:
        """Atomically claim a root-budgeted turn before provider preparation."""
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            require_open(fence)
            row=conn.execute("SELECT run_id,turn FROM autonomy_attempts WHERE attempt_id=%s",(attempt_id,)).fetchone()
            if not row or str(row["run_id"])!=str(run_id) or row["turn"]!=turn:
                raise GatewayError("forbidden","attempt is not registered for this logical turn")
            return RootBudgetGuard.admit_turn(conn,run_id,turn,attempt_id)

    def authorize_provider_launch(self,attempt_id:str)->None:
        """Consume the launch fence immediately before the provider start call."""
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            require_open(fence)
            row=conn.execute("SELECT run_id FROM autonomy_turn_admissions WHERE attempt_id=%s",(attempt_id,)).fetchone()
            if not row: raise GatewayError("forbidden","provider attempt has no root-budget admission")
            run_id=str(row["run_id"])
            _, budget = RootBudgetGuard._lock(conn,run_id)
            binding = conn.execute("""SELECT t.canonical_input,t.persona,p.route_policy
                FROM autonomy_runs r JOIN autonomy_tasks t USING(task_id,project_id)
                JOIN autonomy_projects p USING(project_id) WHERE r.run_id=%s AND p.active""",
                (run_id,)).fetchone()
            if not binding:
                raise GatewayError("forbidden", "provider launch has no active project policy")
            approval = budget["commission"]
            if approval is None:
                reject_unsigned_protected_task(binding["canonical_input"].get("allowed_actions", []),
                                         binding["route_policy"])
            else:
                authorize_task(Commission.model_validate(approval["commission"]),
                               binding["route_policy"], binding["persona"],
                               self.canonical_task_model.model_validate(binding["canonical_input"]))
            RootBudgetGuard.mark_launched(conn,attempt_id)

    def authorize_engineering_publication(
        self, attempt_id: str, repository: str, branch: str, base_commit: str, candidate_commit: str,
    ) -> dict:
        """Consume one publication admission under the same root lock as revocation."""
        from .autonomy_budgets import RootBudgetGuard

        if (not isinstance(candidate_commit, str)
                or re.fullmatch(r"[0-9a-f]{40}", candidate_commit) is None
                or candidate_commit == base_commit):
            raise GatewayError("invalid_input", "publication requires a distinct full candidate commit")
        with self.connect() as conn:
            binding = conn.execute(
                "SELECT run_id FROM autonomy_turn_admissions WHERE attempt_id=%s", (attempt_id,),
            ).fetchone()
            if not binding:
                raise GatewayError("forbidden", "publication requires an admitted provider attempt")
            run_id = binding["run_id"]
            _, budget = RootBudgetGuard._lock(conn, run_id)
            row = conn.execute("""SELECT t.canonical_input, t.persona, p.route_policy,
                    r.human_interaction, root.human_interaction AS root_human_interaction
                FROM autonomy_turn_admissions d
                JOIN autonomy_attempts a USING (attempt_id, run_id, turn)
                JOIN autonomy_runs r USING (run_id)
                JOIN autonomy_runs root ON root.run_id=r.root_run_id
                JOIN autonomy_tasks t ON t.project_id=r.project_id AND t.task_id=r.task_id
                JOIN autonomy_projects p ON p.project_id=r.project_id
                WHERE a.attempt_id=%s AND r.state='running' AND p.active
                  AND d.state='launched' AND d.provider_observed
                  AND a.provider_started AND a.effective_route_verified AND a.cleanup_state='active'
                FOR UPDATE OF d, a""", (attempt_id,)).fetchone()
            if not row:
                raise GatewayError("forbidden", "publication requires an active signed engineering attempt")
            if not isinstance(base_commit, str) or re.fullmatch(r"[0-9a-f]{40}", base_commit) is None:
                raise GatewayError("invalid_input", "publication requires a 40-character base_commit SHA")
            task = self.canonical_task_model.model_validate(row["canonical_input"])
            run_hi = row.get("human_interaction")
            root_hi = row.get("root_human_interaction")
            if isinstance(run_hi, str):
                run_hi = json.loads(run_hi)
            if isinstance(root_hi, str):
                root_hi = json.loads(root_hi)
            privileged_ok = (
                is_privileged_approved(run_hi, repository=repository, branch=branch)
                or is_privileged_approved(root_hi, repository=repository, branch=branch)
            )
            base_matches = (task.base_commit is None or base_commit == task.base_commit)
            if budget["commission"] is None:
                row_policy = row["route_policy"]
                if isinstance(row_policy, str):
                    row_policy = json.loads(row_policy)
                unattended_feature_ok = is_unattended_feature_branch(branch, row_policy)
                if (not (unattended_feature_ok or privileged_ok)
                        or (repository, branch) != (task.repository, task.branch)
                        or not base_matches):
                    raise GatewayError(
                        "forbidden",
                        f"publication rejected: feature_ok={unattended_feature_ok} privileged_ok={privileged_ok} "
                        f"repo_ok={repository==task.repository} branch_ok={branch==task.branch} base_ok={base_matches}",
                    )
            else:
                commission = Commission.model_validate(budget["commission"]["commission"])
                authorize_task(commission, row["route_policy"], row["persona"], task)
                if (not may_publish(commission, row["persona"], task)
                        or (repository, branch) != (task.repository, task.branch)
                        or not base_matches):
                    raise GatewayError("forbidden", "publication target exceeds the engineering grant")
            admitted = conn.execute("""INSERT INTO autonomy_engineering_publication_admissions
                (attempt_id, repository, branch, base_commit, candidate_commit)
                SELECT %s, %s, %s, %s, %s WHERE clock_timestamp() < %s
                ON CONFLICT (attempt_id) DO NOTHING RETURNING attempt_id""",
                (attempt_id, repository, branch, base_commit, candidate_commit, budget["deadline_at"]),
            ).fetchone()
            if not admitted:
                raise GatewayError("conflict", "publication admission was already used or expired")
        return {"admitted": True}

    def record_provider_started(self,attempt_id:str)->None:
        """Trusted executor callback after an actual provider start is observed."""
        with self.connect() as conn:
            cur=conn.execute("UPDATE autonomy_attempts SET provider_started=true WHERE attempt_id=%s AND cleanup_state IN ('prepared','active')",(attempt_id,))
            if getattr(cur,"rowcount",1)!=1: raise GatewayError("conflict","attempt cannot transition to provider started")

    def record_hydration(self,attempt_id:str,*,profile_mode:str,profile_id:str,hydration_mode:str,
                         sandbox_id:str,hydration_proof:dict[str,Any])->None:
        if profile_mode not in {"actor","editor","conversation","workbench"} or hydration_mode not in {"actor","editor","conversation","workbench"}:
            raise GatewayError("invalid_input","unsupported trusted profile or hydration mode")
        if not profile_id or not sandbox_id or not isinstance(hydration_proof,dict) or not hydration_proof:
            raise GatewayError("invalid_input","hydration evidence is incomplete")
        with self.connect() as conn:
            cur=conn.execute("UPDATE autonomy_attempts SET observed_profile=%s,profile_mode=%s,hydration_mode=%s,sandbox_id=%s,hydration_proof=%s WHERE attempt_id=%s AND provider_started=false AND cleanup_state IN ('prepared','active')",
                (profile_id,profile_mode,hydration_mode,sandbox_id,json.dumps(hydration_proof),attempt_id))
            if getattr(cur,"rowcount",1)!=1: raise GatewayError("conflict","hydration evidence cannot be changed after provider start")

    def record_provider_pid(self,attempt_id:str,provider_pid:int,*,supervised:bool)->None:
        if type(provider_pid) is not int or provider_pid<=0 or not supervised:
            raise GatewayError("forbidden","provider process must be supervised")
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            binding=conn.execute("SELECT run_id FROM autonomy_attempts WHERE attempt_id=%s",(attempt_id,)).fetchone()
            if not binding: raise GatewayError("not_found","attempt not found")
            RootBudgetGuard.lock_root(conn,str(binding["run_id"]))
            cur=conn.execute("UPDATE autonomy_attempts SET provider_pid=%s,provider_started=true,cleanup_state='active' WHERE attempt_id=%s AND cleanup_state IN ('prepared','active')",
                (provider_pid,attempt_id))
            if getattr(cur,"rowcount",1)!=1: raise GatewayError("conflict","attempt cannot transition to supervised provider start")
            RootBudgetGuard.observe_provider_start(conn,attempt_id)
            # Serialize first observed process starts per project. This is a
            # ledger dispatch sequence, not an engine event ID or admission
            # order. Continuations and duplicate callbacks preserve it.
            project = conn.execute("SELECT project_id FROM autonomy_runs WHERE run_id=%s", (binding['run_id'],)).fetchone()['project_id']
            conn.execute("SELECT project_id FROM autonomy_projects WHERE project_id=%s FOR UPDATE", (project,)).fetchone()
            conn.execute("""UPDATE autonomy_runs SET dispatch_seq=(
                SELECT COALESCE(max(dispatch_seq),0)+1 FROM autonomy_runs WHERE project_id=%s)
                WHERE run_id=%s AND dispatch_seq IS NULL""", (project,binding['run_id']))

    def record_effective_route(self,attempt_id:str,*,session_id:str,model:str,reasoning_effort:str,
                               proof:dict[str,Any])->None:
        """Persist route evidence only when observed values match trusted policy and task route."""
        if not session_id or not isinstance(proof,dict) or not proof:
            raise GatewayError("invalid_input","observed provider session and route proof are required")
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            binding=conn.execute("SELECT run_id FROM autonomy_attempts WHERE attempt_id=%s",(attempt_id,)).fetchone()
            if not binding: raise GatewayError("not_found","attempt not found")
            RootBudgetGuard.lock_root(conn,str(binding["run_id"]))
            row=conn.execute("SELECT a.run_id,a.requested_route,t.canonical_input,r.project_id,p.route_policy FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id) JOIN autonomy_tasks t ON t.task_id=r.task_id AND t.project_id=r.project_id JOIN autonomy_projects p ON p.project_id=r.project_id WHERE a.attempt_id=%s FOR UPDATE OF a",(attempt_id,)).fetchone()
            if not row: raise GatewayError("not_found","attempt not found")
            data=self._row_dict(row); task=data["canonical_input"] if isinstance(data["canonical_input"],dict) else json.loads(data["canonical_input"])
            policy=data["route_policy"] if isinstance(data["route_policy"],dict) else json.loads(data["route_policy"])
            observed={"model":model,"reasoning_effort":reasoning_effort}
            runtime_routes=proof.get("runtime_routes") if isinstance(proof,dict) else None
            if (observed!={"model":task.get("model"),"reasoning_effort":task.get("reasoning_effort")}
                or not project_allows_route(policy, observed) or not isinstance(runtime_routes,list)
                or observed not in runtime_routes):
                raise GatewayError("forbidden","effective provider route is not the approved task route")
            conn.execute("UPDATE autonomy_attempts SET provider_session_id=%s,effective_route=%s,effective_route_verified=true,hydration_proof=COALESCE(hydration_proof,'{}'::jsonb) || jsonb_build_object('provider_route',%s::jsonb) WHERE attempt_id=%s AND provider_started=true",
                (session_id,f"{model}/{reasoning_effort}",json.dumps(proof),attempt_id))
            RootBudgetGuard.observe_provider_start(conn,attempt_id)

    def finish_provider_attempt(self,attempt_id:str,*,disposition:str,receipt_hash:str|None=None,
                                receipt_body_b64:str|None=None,
                                finished_at:Any,cleanup_state:str,domain_status:str|None=None,
                                failure_code:str|None=None,failure_detail:str|None=None)->None:
        """Atomically close root budget admission and persist the attempt terminal evidence."""
        from .autonomy_budgets import RootBudgetGuard
        terminal_verified=False
        verified_not_started=False
        receipt=None
        raw=None
        if receipt_body_b64 is not None:
            try: raw=base64.b64decode(receipt_body_b64,validate=True)
            except Exception as exc: raise GatewayError("invalid_input","canonical receipt body is not valid base64") from exc
            computed=hashlib.sha256(raw).hexdigest()
            if receipt_hash and receipt_hash!=computed: raise GatewayError("conflict","receipt bytes do not match supplied SHA-256")
            receipt_hash=computed
            try:
                receipt=json.loads(raw)
                try: from executor_slice_01.contracts import OUTPUT_VALIDATOR
                except ImportError as exc: raise GatewayError("unavailable","canonical execution receipt validator is unavailable") from exc
                OUTPUT_VALIDATOR.validate(receipt)
            except GatewayError: raise
            except Exception as exc: raise GatewayError("invalid_input","execution receipt does not satisfy the canonical output contract") from exc
            metadata=receipt.get("execution_metadata",{})
            terminal_verified=(metadata.get("receipt_state")=="terminal" and metadata.get("receipt_persisted") is True
                and receipt.get("status") in {"completed","failed","interrupted","timed_out","blocked"})
            if not terminal_verified: raise GatewayError("conflict","receipt is not a persisted terminal execution receipt")
        elif disposition=="unknown" and not receipt_hash:
            receipt_hash=canonical_hash({"attempt_id":attempt_id,"disposition":"unknown"})
        if not receipt_hash:
            raise GatewayError("invalid_input","attempt receipt hash is required")
        with self.connect() as conn:
            admission=conn.execute("SELECT run_id FROM autonomy_turn_admissions WHERE attempt_id=%s",(attempt_id,)).fetchone()
            if not admission: raise GatewayError("not_found","attempt budget admission not found")
            _, budget, run = RootBudgetGuard.lock_root(conn, str(admission["run_id"]))
            attempt=conn.execute("SELECT provider_started,provider_pid,provider_session_id,effective_route_verified,sandbox_id FROM autonomy_attempts WHERE attempt_id=%s FOR UPDATE",(attempt_id,)).fetchone()
            if not attempt: raise GatewayError("not_found","attempt not found")
            cancelling = (run["admission_closed"] and budget["root_admission_closed"]
                and run["state"] in {"cancelling", "cancelled"}
                and budget["root_state"] in {"cancelling", "cancelled"})
            metadata = receipt.get("execution_metadata", {}) if receipt is not None else {}
            pid = metadata.get("provider_process_id")
            session = receipt.get("session_id") if receipt is not None else None
            role = metadata.get("autonomy_role")
            # Container teardown can prove reaping even before a rollout proves the route.
            # Keep the admission unknown and the session unbound unless actually observed.
            interrupted_container = (cancelling and disposition == "unknown" and terminal_verified
                and receipt["status"] == "interrupted" and metadata.get("backend") == "codex-container"
                and receipt.get("task_outcome") is None and receipt.get("result") is None
                and receipt.get("structured_result") is None and metadata.get("publication") is None
                and attempt["provider_started"] and metadata.get("provider_started") is True
                and metadata.get("provider_process_supervised") is True
                and type(pid) is int and pid > 0 and pid == attempt["provider_pid"]
                and metadata.get("cleanup_confirmed") is True and metadata.get("termination_confirmed") is True
                and metadata.get("termination_method") == "podman_resource_absence"
                and isinstance(role, dict) and role.get("attempt_id") == str(attempt_id)
                and role.get("sandbox_id") == str(attempt["sandbox_id"])
                and role.get("provider_session_id") == session == receipt.get("observed_session_id")
                and attempt["provider_session_id"] in (None, session))
            if session is not None and session != attempt["provider_session_id"] and not interrupted_container:
                raise GatewayError("conflict","receipt session does not match observed provider session")
            existing = conn.execute("SELECT receipt_hash,body FROM autonomy_attempt_receipts WHERE attempt_id=%s FOR UPDATE", (attempt_id,)).fetchone()
            if existing and (existing["receipt_hash"] != receipt_hash or bytes(existing["body"]) != raw):
                raise GatewayError("conflict", "attempt receipt bytes are immutable")
            verified_admission_contention=False
            if disposition=="not_started_failed":
                metadata=receipt.get("execution_metadata",{}) if receipt else {}
                verified_not_started=(receipt is not None and terminal_verified
                    and metadata.get("provider_started") is False
                    and receipt.get("session_id") is None
                    and attempt["provider_started"] is False and attempt["provider_pid"] is None
                    and attempt["provider_session_id"] is None)
                if not verified_not_started: raise GatewayError("indeterminate","provider start cannot be ruled out from trusted receipt evidence")
                error=receipt.get("error")
                verified_admission_contention=(
                    receipt.get("status")=="blocked"
                    and isinstance(error,dict)
                    and error.get("code")=="host_slot_busy")
            cleanup_verified=False
            cleanup_proof=None
            if verified_not_started:
                cleanup_verified=True
                cleanup_state="clean"
                cleanup_proof={"provider_started":False,"provider_pid":None,"receipt_hash":receipt_hash,
                    "terminal_status":receipt.get("status") if receipt else None}
            elif interrupted_container:
                cleanup_verified = True
                cleanup_state = "reaped"
                cleanup_proof = {"provider_started": True, "provider_pid": pid,
                    "provider_process_supervised": True, "termination_confirmed": True,
                    "terminal_status": "interrupted", "termination_method": "podman_resource_absence",
                    "receipt_hash": receipt_hash}
            elif attempt["provider_started"]:
                metadata=receipt.get("execution_metadata",{}) if receipt else {}
                pid=metadata.get("provider_process_id")
                exit_code=metadata.get("provider_exit_code")
                cleanup_verified=(
                    receipt is not None and terminal_verified
                    and metadata.get("provider_started") is True
                    and metadata.get("provider_process_supervised") is True
                    and type(pid) is int and pid>0 and pid==attempt["provider_pid"]
                    and type(exit_code) is int and exit_code>=0 and exit_code!=125
                    and metadata.get("termination_confirmed") is not False
                    and attempt["effective_route_verified"] is True
                    and attempt["provider_session_id"] is not None
                    and receipt.get("session_id")==attempt["provider_session_id"])
                if cleanup_verified:
                    cleanup_state="reaped"
                    cleanup_proof={"provider_started":True,"provider_pid":pid,
                        "provider_process_supervised":True,"provider_exit_code":exit_code,
                        "termination_confirmed":metadata.get("termination_confirmed"),
                        "receipt_hash":receipt_hash}
                else:
                    cleanup_state="cleanup_unverified"
                    # Preserve the terminal receipt, but keep the root budget
                    # admission unknown so no turn/output can be committed.
                    if disposition=="complete": disposition="unknown"
            elif disposition!="not_started_failed":
                cleanup_state="unknown"
            RootBudgetGuard.finish(conn,attempt_id,disposition=disposition,receipt_hash=receipt_hash,
                terminal_receipt_verified=terminal_verified,verified_not_started=verified_not_started,
                admission_contention=verified_admission_contention)
            if raw is not None and not existing:
                conn.execute("INSERT INTO autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body) VALUES(%s,%s,%s,%s)",
                    (attempt_id,admission["run_id"],receipt_hash,raw))
            if cleanup_verified and cleanup_state == "reaped" and metadata.get("engineering_contract_version") == 3:
                self._retain_engineering_candidate(conn, admission["run_id"], budget, attempt_id,
                                                   receipt_hash, metadata.get("publication"))
            conn.execute("UPDATE autonomy_attempts SET finished_at=%s,cleanup_state=%s,cleanup_verified=%s,cleanup_proof=%s,receipt_hash=%s,domain_status=%s,failure_code=%s,failure_detail=%s WHERE attempt_id=%s",
                (finished_at,cleanup_state,cleanup_verified,json.dumps(cleanup_proof) if cleanup_proof else None,
                 receipt_hash,domain_status,failure_code,failure_detail,attempt_id))
            if disposition=="unknown" and not cancelling:
                conn.execute("UPDATE autonomy_runs SET state='uncertain',failure=%s WHERE run_id=(SELECT run_id FROM autonomy_attempts WHERE attempt_id=%s) AND state NOT IN ('cancelling','cancelled')",
                    (json.dumps({"phase":"provider_cleanup","code":"cleanup_unverified",
                        "detail":"terminal receipt was retained but provider process reaping was not verified",
                        "attempt_id":attempt_id,"receipt_hash":receipt_hash}),attempt_id))

    def _retain_engineering_candidate(self, conn, run_id, budget, attempt_id, receipt_hash, publication):
        if not isinstance(publication, dict) or "candidate_artifact" not in publication:
            return
        artifact = publication["candidate_artifact"]
        task = conn.execute("""SELECT t.canonical_input, t.persona, r.project_id
            FROM autonomy_runs r JOIN autonomy_tasks t USING(task_id,project_id) WHERE r.run_id=%s""",
            (run_id,)).fetchone()
        approval = budget["commission"]
        commission = Commission.model_validate(approval["commission"]) if approval else None
        canonical = self.canonical_task_model.model_validate(task["canonical_input"])
        role = commission.roles.get(task["persona"]) if commission else None
        try:
            if (not commission or commission.version != V2 or not role or not role.engineering
                    or ENGINEERING not in canonical.allowed_actions
                    or publication.get("repository") != canonical.repository
                    or publication.get("branch") != canonical.branch
                    or not re.fullmatch(r"[0-9a-f]{40}", publication.get("base_commit") or "")
                    or (canonical.base_commit is not None and publication.get("base_commit") != canonical.base_commit)
                    or not re.fullmatch(r"[0-9a-f]{40}", publication.get("candidate_commit", ""))
                    or not isinstance(artifact, dict) or set(artifact) != {"digest", "body_b64"}):
                raise ValueError("unbound candidate")
            body = base64.b64decode(artifact["body_b64"], validate=True)
            digest = hashlib.sha256(body).hexdigest()
            if not body or len(body) > min(self.artifact_limit, 128_000) or artifact["digest"] != digest:
                raise ValueError("invalid candidate digest or size")
        except (ValueError, TypeError) as exc:
            raise GatewayError("invalid_input", "invalid engineering candidate receipt evidence") from exc
        artifact_metadata = {"role": "engineering_candidate_patch", "attempt_id": str(attempt_id),
                             "receipt_hash": receipt_hash, "base_commit": publication.get("base_commit"),
                             "candidate_commit": publication["candidate_commit"]}
        conn.execute("""INSERT INTO autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata)
            VALUES(%s,%s,%s,'text/x-diff',%s,%s) ON CONFLICT(project_id,digest,run_id) DO NOTHING""",
            (task["project_id"], digest, run_id, body, json.dumps(artifact_metadata)))

    def finish_attempt(self, attempt_id: str, *, finished_at: Any, cleanup_state: str,
                       receipt_hash: str | None, domain_status: str | None,
                       failure_code: str | None = None, failure_detail: str | None = None) -> None:
        with self.connect() as conn:
            conn.execute("UPDATE autonomy_attempts SET finished_at=%s,cleanup_state=%s,receipt_hash=%s,domain_status=%s,failure_code=%s,failure_detail=%s WHERE attempt_id=%s",
                         (finished_at,cleanup_state,receipt_hash,domain_status,failure_code,failure_detail,attempt_id))

    @staticmethod
    def _native_never_dispatched(conn, run_id) -> bool:
        """Check affirmative dispatch evidence while holding the logical root lock."""
        row = conn.execute("""SELECT 1 FROM autonomy_runs r
            WHERE r.run_id=%s AND r.native_run_id IS NULL AND r.started_at IS NULL
              AND r.native_parent_run_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM autonomy_attempts a WHERE a.run_id=r.run_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_native_attempt_registrations a WHERE a.run_id=r.run_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_turns t WHERE t.run_id=r.run_id)
              AND NOT EXISTS (SELECT 1 FROM autonomy_turn_capabilities c
                              WHERE c.run_id=r.run_id AND c.committed_at IS NULL)
              AND (
                (r.parent_run_id IS NULL AND EXISTS (
                    SELECT 1 FROM autonomy_outbox o WHERE o.kind='root_run'
                      AND o.entity_id=r.run_id::text AND o.state='suppressed' AND o.attempts=0))
                OR (r.parent_run_id IS NOT NULL AND r.origin='agent_spawn'
                    AND r.caller_run_id=r.parent_run_id AND r.spawn_turn IS NOT NULL
                    AND r.turn_capability_id IS NOT NULL AND r.intent_state='accepted'
                    AND NOT EXISTS (SELECT 1 FROM autonomy_turn_children c WHERE c.child_run_id=r.run_id)
                    AND NOT EXISTS (SELECT 1 FROM autonomy_turns t
                                    WHERE t.run_id=r.parent_run_id AND t.turn=r.spawn_turn)
                    AND NOT EXISTS (SELECT 1 FROM autonomy_outbox o
                                    WHERE o.kind='root_run' AND o.entity_id=r.run_id::text))
              )""", (run_id,)).fetchone()
        return row is not None

    def _cancel_dispatch_proven(self, conn, rows, observed_bindings) -> bool:
        current_bindings = {str(r["run_id"]): r["native_run_id"] for r in rows if r["native_run_id"]}
        return (
            current_bindings == observed_bindings
            and all(r["admission_closed"] and (
                r["native_run_id"] or self._native_never_dispatched(conn, r["run_id"])
            ) for r in rows)
        )

    def _apply_cancel_observation(self, data: dict, result: dict | None,
                                  observed_bindings: dict, observed_activities: list) -> bool:
        """Publish cancellation only after native termination and receipt cleanup proof."""
        with self.connect() as conn:
            from .autonomy_budgets import RootBudgetGuard
            RootBudgetGuard.lock_root(conn,str(data["entity_id"]))
            current = conn.execute('SELECT state FROM autonomy_outbox WHERE id=%s FOR UPDATE', (data['id'],)).fetchone()
            if not current or current['state'] == 'bound':
                return False
            rows=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT r.run_id,r.task_id,r.state,r.native_run_id,r.admission_closed
                FROM autonomy_runs r JOIN tree USING(run_id)
                ORDER BY r.run_id FOR UPDATE OF r""",(data["entity_id"],)).fetchall()
            if result is None:
                # The locked check below must prove every run was undispatched.
                observed_terminal = not observed_bindings and not observed_activities
            else:
                observed_terminal = result.get("applied") is True and result.get("cleanup_proven") is True
            proven = observed_terminal and self._cancel_dispatch_proven(conn, rows, observed_bindings)
            if proven:
                activities = conn.execute("""SELECT DISTINCT native_activity_id FROM autonomy_attempts
                    WHERE run_id=ANY(%s::uuid[]) AND native_activity_id IS NOT NULL""",
                    ([str(item["run_id"]) for item in rows],)).fetchall()
                proven = {item["native_activity_id"] for item in activities} == set(observed_activities)
            if not proven and current["state"] == "uncertain":
                return False
            state = "cancelled" if proven else "cancelling"
            if state=="cancelled":
                applied_at = datetime.now(timezone.utc).isoformat()
                output_model=self.canonical_output_model
                if output_model is None:
                    try: from task_system.io_models import TaskOutput as output_model
                    except ImportError:
                        try: from io_models import TaskOutput as output_model
                        except ImportError as exc: raise GatewayError("unavailable","canonical TaskOutput model is unavailable for cancellation receipt") from exc
                for item in rows:
                    run_id=str(item["run_id"]); task_id=item["task_id"]
                    if item["state"] in {"succeeded","partial","blocked","failed","cancelled"}:
                        continue
                    attempt_count=conn.execute("SELECT count(*) AS count FROM autonomy_attempts WHERE run_id=%s",(run_id,)).fetchone()["count"]
                    blocker="Cancellation was applied and descendant cleanup was verified."
                    summary=("Execution stopped before any attempt started; zero-attempt cancellation was verified."
                             if attempt_count == 0 else "Execution stopped after cancellation cleanup was verified.")
                    status_type=output_model.model_fields["status"].annotation
                    blocked_status=getattr(status_type,"BLOCKED","blocked")
                    output=output_model.model_validate({"task_id":task_id,"status":blocked_status,
                        "summary":summary,"blocker":blocker}).model_dump(mode="json")
                    cleanup={"run_id":run_id,"status":"cancelled","cleanup_proven":True,
                        "cause":"authorized subtree cancellation",
                        "source":"verified_dispatch_fence" if result is None else "verified_cleanup_adapter",
                        "verified_at":applied_at}
                    if attempt_count == 0:
                        cleanup["zero_attempt"]=True
                        cleanup["attempts_observed"]=0
                    cleanup_body=json.dumps(cleanup,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
                    cleanup_hash=hashlib.sha256(cleanup_body).hexdigest()
                    conn.execute("INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s) ON CONFLICT(run_id) DO NOTHING",
                        (run_id,json.dumps(output),cleanup_hash,json.dumps(cleanup)))
                    conn.execute("UPDATE autonomy_runs SET receipt_hash=COALESCE(receipt_hash,%s) WHERE run_id=%s",
                        (cleanup_hash,run_id))
            conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) UPDATE autonomy_runs SET admission_closed=true,state=CASE WHEN state IN ('succeeded','partial','blocked','failed','cancelled') THEN state ELSE %s END,finished_at=CASE WHEN %s='cancelled' THEN COALESCE(finished_at,now()) ELSE finished_at END WHERE run_id IN (SELECT run_id FROM tree)",(data["entity_id"],state,state))
            if state == "cancelled":
                conn.execute("""UPDATE autonomy_commands SET binding_state='bound',
                    response=jsonb_set(response,'{applied_at}',to_jsonb(%s::text),true)
                    WHERE operation='cancel_run' AND run_id=ANY(%s::uuid[])
                      AND response->>'applied_at' IS NULL""",
                    (applied_at,[str(item["run_id"]) for item in rows]))
            conn.execute("UPDATE autonomy_outbox SET state=%s,bound_at=CASE WHEN %s THEN now() ELSE NULL END WHERE id=%s",("bound" if state=="cancelled" else "uncertain",state=="cancelled",data["id"]))
            return proven

    def _resolve_canonical_output_model(self):
        output_model = self.canonical_output_model
        if output_model is None:
            try:
                from task_system.io_models import TaskOutput as output_model
            except ImportError:
                try:
                    from io_models import TaskOutput as output_model
                except ImportError as exc:
                    raise GatewayError("unavailable", "canonical TaskOutput model is unavailable for reconciliation receipt") from exc
        return output_model

    def reconcile_zero_attempt_cancelling_run(self, run_id: str) -> bool:
        """Reconcile a closed, zero-attempt cancelling run once native termination is verified."""
        with self.connect() as conn:
            roots = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT r.run_id,r.native_run_id,r.state,r.admission_closed,r.started_at
                FROM autonomy_runs r JOIN tree USING(run_id)
                ORDER BY r.run_id""", (run_id,)).fetchall()
            activities = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT DISTINCT a.native_activity_id FROM autonomy_attempts a JOIN tree USING(run_id)
                WHERE a.native_activity_id IS NOT NULL ORDER BY a.native_activity_id LIMIT 513""", (run_id,)).fetchall()
        target = next((r for r in roots if str(r["run_id"]) == str(run_id)), None)
        if not target or target["state"] != "cancelling" or not target["admission_closed"] or target["started_at"] is not None:
            return False
        bindings = {str(r["run_id"]): r["native_run_id"] for r in roots if r["native_run_id"]}
        native_run_ids = list(bindings.values())
        activity_ids = [r["native_activity_id"] for r in activities]
        if target["native_run_id"] or native_run_ids:
            inspect = getattr(self.native_adapter, "inspect_subtree_cancellation", None)
            if inspect is None or not target["native_run_id"]:
                return False
            try:
                result = inspect(run_id=str(run_id), native_run_id=target["native_run_id"],
                    native_run_ids=native_run_ids, activity_ids=activity_ids)
            except Exception:
                return False
            if result.get("applied") is not True or result.get("cleanup_proven") is not True:
                return False
        elif activity_ids:
            return False
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            RootBudgetGuard.lock_root(conn, str(run_id))
            rows = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT r.run_id,r.task_id,r.state,r.admission_closed,r.started_at,r.native_run_id
                FROM autonomy_runs r JOIN tree USING(run_id)
                ORDER BY r.run_id FOR UPDATE OF r""", (run_id,)).fetchall()
            locked_target = next((r for r in rows if str(r["run_id"]) == str(run_id)), None)
            if (not locked_target or locked_target["state"] != "cancelling"
                    or not locked_target["admission_closed"] or locked_target["started_at"] is not None):
                return False
            if not self._cancel_dispatch_proven(conn, rows, bindings):
                return False
            has_attempt = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT 1 FROM autonomy_attempts a JOIN tree USING(run_id) LIMIT 1""", (run_id,)).fetchone()
            if has_attempt:
                return False
            live_cap = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT 1 FROM autonomy_turn_capabilities cap JOIN tree USING(run_id)
                WHERE cap.committed_at IS NULL LIMIT 1""", (run_id,)).fetchone()
            if live_cap:
                return False
            in_flight = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT 1 FROM autonomy_outbox o JOIN tree ON o.entity_id=tree.run_id::text
                WHERE o.kind='root_run' AND o.state IN ('pending','dispatching','uncertain') LIMIT 1""", (run_id,)).fetchone()
            if in_flight:
                return False
            applied_at = datetime.now(timezone.utc).isoformat()
            output_model = self._resolve_canonical_output_model()
            status_type = output_model.model_fields["status"].annotation
            blocked_status = getattr(status_type, "BLOCKED", "blocked")
            for item in rows:
                item_id = str(item["run_id"])
                if item["state"] in {"succeeded", "partial", "blocked", "failed", "cancelled"}:
                    continue
                output = output_model.model_validate({
                    "task_id": item["task_id"],
                    "status": blocked_status,
                    "summary": "Execution stopped before any attempt started; zero-attempt cancellation was verified.",
                    "blocker": "Cancellation was applied and zero-attempt termination was verified.",
                }).model_dump(mode="json")
                cleanup = {
                    "run_id": item_id,
                    "status": "cancelled",
                    "cleanup_proven": True,
                    "zero_attempt": True,
                    "attempts_observed": 0,
                    "cause": "authorized subtree cancellation",
                    "source": "verified_cleanup_adapter" if bindings else "verified_dispatch_fence",
                    "verified_at": applied_at,
                }
                cleanup_body = json.dumps(cleanup, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
                cleanup_hash = hashlib.sha256(cleanup_body).hexdigest()
                conn.execute("INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s) ON CONFLICT(run_id) DO NOTHING",
                    (item_id, json.dumps(output), cleanup_hash, json.dumps(cleanup)))
                conn.execute("UPDATE autonomy_runs SET state='cancelled',admission_closed=true,finished_at=COALESCE(finished_at,now()),receipt_hash=COALESCE(receipt_hash,%s) WHERE run_id=%s AND state='cancelling'",
                    (cleanup_hash, item_id))
            run_ids = [str(item["run_id"]) for item in rows]
            conn.execute("""UPDATE autonomy_commands SET binding_state='bound',
                response=jsonb_set(response,'{applied_at}',to_jsonb(%s::text),true)
                WHERE operation='cancel_run' AND run_id=ANY(%s::uuid[])
                  AND response->>'applied_at' IS NULL""",
                (applied_at, run_ids))
            conn.execute("""UPDATE autonomy_outbox SET state='bound',bound_at=COALESCE(bound_at,now())
                WHERE kind='cancel_run' AND entity_id=%s AND state IN ('pending','uncertain')""",
                (str(run_id),))
            return True

    def reconcile_undispatched_deadline_child(self, run_id: str) -> bool:
        """Fence an expired child, finalizing only with proof it was never dispatched."""
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            RootBudgetGuard.lock_root(conn, str(run_id))
            row = conn.execute("""SELECT r.run_id,r.task_id,r.state,r.parent_run_id,r.native_run_id,
                    r.started_at,b.deadline_at
                FROM autonomy_runs r
                JOIN autonomy_root_budgets b ON b.root_run_id=r.root_run_id
                WHERE r.run_id=%s
                  AND r.state='accepted'
                  AND r.parent_run_id IS NOT NULL
                  AND r.native_run_id IS NULL
                  AND r.started_at IS NULL
                  AND b.deadline_at < now()
                  AND NOT EXISTS (SELECT 1 FROM autonomy_attempts a WHERE a.run_id=r.run_id)
                  AND NOT EXISTS (SELECT 1 FROM autonomy_turns t WHERE t.run_id=r.run_id)
                  AND NOT EXISTS (SELECT 1 FROM autonomy_runs d WHERE d.parent_run_id=r.run_id)
                FOR UPDATE OF r""", (run_id,)).fetchone()
            if not row:
                return False
            if not self._native_never_dispatched(conn, run_id):
                conn.execute("""UPDATE autonomy_runs SET state='uncertain',admission_closed=true,
                    failure=COALESCE(failure,%s) WHERE run_id=%s""",
                    (json.dumps({"phase": "native_binding", "code": "native_dispatch_unverified",
                                 "detail": "Child deadline expired with native dispatch unverified."}), run_id))
                return True
            verified_at = datetime.now(timezone.utc).isoformat()
            deadline_iso = row["deadline_at"].astimezone(timezone.utc).isoformat()
            output_model = self._resolve_canonical_output_model()
            status_type = output_model.model_fields["status"].annotation
            blocked_status = getattr(status_type, "BLOCKED", "blocked")
            output = output_model.model_validate({
                "task_id": row["task_id"],
                "status": blocked_status,
                "summary": "Child run expired past its root deadline before native dispatch with zero attempts.",
                "blocker": "Undispatched child run expired past its root deadline.",
            }).model_dump(mode="json")
            receipt = {
                "run_id": str(row["run_id"]),
                "status": "failed",
                "cause": "undispatched_deadline_expired",
                "zero_attempt": True,
                "attempts_observed": 0,
                "native_dispatched": False,
                "deadline_at": deadline_iso,
                "verified_at": verified_at,
            }
            receipt_body = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
            receipt_hash = hashlib.sha256(receipt_body).hexdigest()
            failure = {
                "phase": "prestart",
                "code": "undispatched_deadline_expired",
                "detail": "Child run expired past its root deadline before native dispatch with zero attempts.",
                "receipt_hash": receipt_hash,
            }
            conn.execute("INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s) ON CONFLICT(run_id) DO NOTHING",
                (str(row["run_id"]), json.dumps(output), receipt_hash, json.dumps(receipt)))
            conn.execute("""UPDATE autonomy_runs
                SET state='failed',admission_closed=true,finished_at=COALESCE(finished_at,now()),
                    receipt_hash=COALESCE(receipt_hash,%s),failure=COALESCE(failure,%s)
                WHERE run_id=%s AND state='accepted' AND native_run_id IS NULL""",
                (receipt_hash, json.dumps(failure), str(row["run_id"])))
            conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=COALESCE(committed_at,now()) WHERE run_id=%s AND committed_at IS NULL",
                (str(row["run_id"]),))
            return True

    def _reconcile_pending_cancellation(self) -> bool:
        inspect = getattr(self.native_adapter, 'inspect_subtree_cancellation', None)
        with self.connect() as conn:
            row = conn.execute("SELECT id,entity_id FROM autonomy_outbox WHERE kind='cancel_run' AND state='uncertain' ORDER BY id LIMIT 1").fetchone()
            if not row:
                return False
            data = self._row_dict(row)
            roots = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT r.run_id,r.native_run_id FROM autonomy_runs r JOIN tree USING(run_id)
                ORDER BY r.run_id""", (data['entity_id'],)).fetchall()
            activities = conn.execute("""WITH RECURSIVE tree(run_id) AS (
                SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id)
                SELECT DISTINCT a.native_activity_id FROM autonomy_attempts a JOIN tree USING(run_id)
                WHERE a.native_activity_id IS NOT NULL ORDER BY a.native_activity_id LIMIT 513""", (data['entity_id'],)).fetchall()
        root = next((r for r in roots if str(r['run_id']) == data['entity_id']), None)
        if not root:
            return False
        bindings = {str(r['run_id']): r['native_run_id'] for r in roots if r['native_run_id']}
        native_run_ids = list(bindings.values())
        activity_ids = [r['native_activity_id'] for r in activities]
        if not root['native_run_id']:
            return self._apply_cancel_observation(data, None, bindings, activity_ids)
        if inspect is None:
            return False
        result = inspect(run_id=data['entity_id'], native_run_id=root['native_run_id'],
            native_run_ids=native_run_ids,
            activity_ids=activity_ids)
        if result.get('applied') is not True or result.get('cleanup_proven') is not True:
            return False
        return self._apply_cancel_observation(data, result, bindings, activity_ids)

    def dispatch_outbox_once(self, outbox_id: int | None = None) -> bool:
        """Bind one durable outbox record to Hatchet; ambiguous starts are fenced."""
        if self.native_adapter is None:
            raise GatewayError("unavailable", "native Hatchet adapter is not configured")
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            if fence["drained"]:
                return False
            query="SELECT id,kind,entity_id,payload FROM autonomy_outbox WHERE state='pending'"
            if not fence["admission_open"]:
                query+=" AND kind IN ('cancel_run','disable_schedule')"
            params=()
            if outbox_id is not None:
                query+=" AND id=%s"; params=(outbox_id,)
            query+=" ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
            row = conn.execute(query,params).fetchone()
            if not row:
                return self._reconcile_pending_cancellation()
            data = self._row_dict(row)
            conn.execute("UPDATE autonomy_outbox SET state='dispatching',attempts=attempts+1 WHERE id=%s", (data["id"],))
        try:
            payload = data["payload"] if isinstance(data["payload"],dict) else json.loads(data["payload"])
            if data["kind"] == "root_run":
                binding = self.native_adapter.start_root(
                    logical_run_id=data["entity_id"], input_envelope=payload,
                    idempotency_key=f"autonomy-root:{data['entity_id']}")
                native_id = str(binding["native_run_id"])
                # The dispatching process owns this native start, so its
                # response is already server-observed.  Use the same locked
                # binding transaction as the worker callback; this also makes
                # a callback that won the ACK race idempotent and state-safe.
                self._record_root_binding(data["entity_id"], native_id)
                with self.connect() as conn:
                    conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE id=%s", (data["id"],))
            elif data["kind"] == "schedule":
                with self.connect() as conn:
                    schedule=conn.execute("SELECT enabled FROM autonomy_schedules WHERE schedule_id=%s",(data["entity_id"],)).fetchone()
                enabled=schedule["enabled"] if isinstance(schedule,dict) else schedule[0]
                if not enabled:
                    with self.connect() as conn:
                        conn.execute("UPDATE autonomy_outbox SET state='suppressed',bound_at=now() WHERE id=%s",(data["id"],))
                    return True
                binding = self.native_adapter.create_schedule(schedule_id=data["entity_id"], payload=payload,
                    idempotency_key=f"autonomy-schedule:{data['entity_id']}")
                suppress=False
                with self.connect() as conn:
                    schedule=conn.execute("SELECT enabled,native_trigger_id FROM autonomy_schedules WHERE schedule_id=%s FOR UPDATE",(data["entity_id"],)).fetchone()
                    enabled=schedule["enabled"] if isinstance(schedule,dict) else schedule[0]
                    existing=schedule["native_trigger_id"] if isinstance(schedule,dict) else schedule[1]
                    if not enabled:
                        suppress=True
                    else:
                        if existing and existing!=str(binding["native_trigger_id"]):
                            raise GatewayError("conflict","schedule already has a different native trigger binding")
                        conn.execute("UPDATE autonomy_schedules SET native_trigger_id=%s,next_fire_at=%s WHERE schedule_id=%s",
                                     (str(binding["native_trigger_id"]),binding.get("next_fire_at"),data["entity_id"]))
                        conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE id=%s", (data["id"],))
                if suppress:
                    self.native_adapter.disable_schedule(schedule_id=data["entity_id"],native_trigger_id=str(binding["native_trigger_id"]),
                        idempotency_key=f"autonomy-disable:{data['entity_id']}:{binding['native_trigger_id']}")
                    with self.connect() as conn:
                        conn.execute("UPDATE autonomy_outbox SET state='suppressed',bound_at=now() WHERE id=%s",(data["id"],))
                    return True
            elif data["kind"] == "cancel_run":
                with self.connect() as conn:
                    run=conn.execute("SELECT native_run_id FROM autonomy_runs WHERE run_id=%s",(data["entity_id"],)).fetchone()
                    native=run["native_run_id"] if isinstance(run,dict) else run[0]
                    native_rows=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                            SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                            JOIN tree parent ON child.parent_run_id=parent.run_id)
                        SELECT r.run_id,r.native_run_id FROM autonomy_runs r JOIN tree USING(run_id)
                        WHERE r.native_run_id IS NOT NULL ORDER BY r.native_run_id""",(data["entity_id"],)).fetchall()
                    activity_rows=conn.execute("""WITH RECURSIVE tree(run_id) AS (
                            SELECT %s::uuid UNION ALL SELECT child.run_id FROM autonomy_runs child
                            JOIN tree parent ON child.parent_run_id=parent.run_id)
                        SELECT DISTINCT a.native_activity_id FROM autonomy_attempts a JOIN tree USING(run_id)
                        WHERE a.native_activity_id IS NOT NULL ORDER BY a.native_activity_id LIMIT 513""",
                        (data["entity_id"],)).fetchall()
                bindings = {str(row["run_id"]): row["native_run_id"] for row in native_rows}
                native_run_ids = list(bindings.values())
                activity_ids=[row["native_activity_id"] if isinstance(row,dict) else row[0] for row in activity_rows]
                if len(activity_ids)>512:
                    raise GatewayError("budget_exhausted","native cancellation set exceeds the bounded subtree limit")
                result = None
                if native:
                    result=self.native_adapter.cancel_subtree(run_id=data["entity_id"],native_run_id=native,
                        native_run_ids=native_run_ids,activity_ids=activity_ids,
                        idempotency_key=f"autonomy-cancel:{data['entity_id']}")
                self._apply_cancel_observation(data, result, bindings, activity_ids)
            elif data["kind"] == "disable_schedule":
                with self.connect() as conn:
                    schedule=conn.execute("SELECT native_trigger_id FROM autonomy_schedules WHERE schedule_id=%s",(data["entity_id"],)).fetchone()
                native=schedule["native_trigger_id"] if isinstance(schedule,dict) else schedule[0]
                if native:
                    self.native_adapter.disable_schedule(schedule_id=data["entity_id"],native_trigger_id=native,
                        idempotency_key=f"autonomy-disable:{data['entity_id']}")
                with self.connect() as conn:
                    conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE id=%s",(data["id"],))
            else:
                raise GatewayError("unavailable", "unsupported native binding kind")
        except Exception as exc:
            # Never blindly retry a request after the engine may have accepted it.
            with self.connect() as conn:
                if data["kind"] == "root_run":
                    # The engine ACK can be lost after the callback binds the
                    # root.  Recheck under the root lock before fencing it as
                    # indeterminate; never regress a running or terminal run.
                    from .autonomy_budgets import RootBudgetGuard
                    locked_root = False
                    try:
                        RootBudgetGuard.lock_root(conn, data["entity_id"])
                        locked_root = True
                    except GatewayError:
                        # The outbox row can outlive a manually removed or
                        # malformed logical row; keep the outbox fenced below.
                        pass
                    # This is deliberately a fresh read after the root lock.
                    # A worker callback may have won the ACK race while the
                    # exception was being classified.
                    existing = (conn.execute(
                        "SELECT native_run_id,state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",
                        (data["entity_id"],)).fetchone() if locked_root else None)
                    native = (existing["native_run_id"] if isinstance(existing, dict) else existing[0]) if existing else None
                    current_state = (existing["state"] if isinstance(existing, dict) else existing[1]) if existing else None
                    admission_closed = (existing["admission_closed"] if isinstance(existing, dict) else existing[2]) if existing else False
                    if native:
                        conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now(),last_error=NULL WHERE id=%s", (data["id"],))
                        conn.execute("UPDATE autonomy_commands SET binding_state='bound' WHERE run_id=%s", (data["entity_id"],))
                    elif admission_closed or current_state in {"cancelling", "cancelled", "succeeded", "partial", "blocked", "failed"}:
                        # A late dispatch exception must not reopen a run that
                        # was already fenced or terminally reconciled.
                        conn.execute("UPDATE autonomy_outbox SET state='uncertain',last_error=%s WHERE id=%s",
                                     (type(exc).__name__,data["id"]))
                    else:
                        conn.execute("UPDATE autonomy_outbox SET state='uncertain',last_error=%s WHERE id=%s",
                                     (type(exc).__name__,data["id"]))
                        conn.execute("UPDATE autonomy_runs SET state='uncertain',failure=%s WHERE run_id=%s",
                                     (json.dumps({"phase":"native_binding","code":"indeterminate","detail":"engine acknowledgement was not confirmed"}),data["entity_id"]))
                        conn.execute("UPDATE autonomy_commands SET binding_state='uncertain' WHERE run_id=%s", (data["entity_id"],))
                elif data["kind"] in {"cancel_run","disable_schedule","schedule"}:
                    conn.execute("UPDATE autonomy_outbox SET state='uncertain',last_error=%s WHERE id=%s",
                                 (type(exc).__name__,data["id"]))
            return True
        return True

    def _record_root_binding(self, run_id: str, native_run_id: str) -> dict[str, Any]:
        """Record a server-observed root binding under the shared root lock."""
        from .autonomy_budgets import RootBudgetGuard
        if not isinstance(native_run_id, str) or not native_run_id.strip():
            raise GatewayError("invalid_input", "native run identity is required")
        with self.connect() as conn:
            _root, budget, locked = RootBudgetGuard.lock_root(conn, run_id)
            row = conn.execute("SELECT project_id,root_run_id,parent_run_id,state,native_run_id,failure,admission_closed "
                               "FROM autonomy_runs WHERE run_id=%s FOR UPDATE", (run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            d = dict(row) if isinstance(row, dict) else dict(zip(
                ("project_id", "root_run_id", "parent_run_id", "state", "native_run_id", "failure", "admission_closed"), row))
            if str(d["root_run_id"]) != str(run_id) or d["parent_run_id"] is not None:
                raise GatewayError("conflict", "only a logical root can receive a root native binding")
            existing = d["native_run_id"]
            if existing and str(existing) != native_run_id:
                raise GatewayError("conflict", "logical run already has a different native binding")
            if existing:
                # A callback replay must not turn a running, terminal, or
                # cancellation-closed run back into queued execution.
                conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now(),last_error=NULL "
                             "WHERE kind='root_run' AND entity_id=%s", (run_id,))
                conn.execute("UPDATE autonomy_commands SET binding_state='bound' WHERE run_id=%s", (run_id,))
                return {"run_id": str(run_id), "native_run_id": native_run_id,
                        "state": d["state"], "replayed": True}

            failure = d["failure"] if isinstance(d["failure"], dict) else {}
            recovery = (d["state"] == "uncertain"
                        and failure.get("phase") == "native_binding"
                        and failure.get("code") == "indeterminate")
            if d["admission_closed"] or budget["root_admission_closed"] or locked["state"] in {"cancelling", "cancelled"}:
                raise GatewayError("conflict", "root binding is fenced by cancellation or terminal cleanup")
            if d["state"] not in {"accepted", "queued"} and not recovery:
                raise GatewayError("conflict", "run is not eligible for binding reconciliation")
            if recovery:
                attempts = conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL "
                    "SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) "
                    "SELECT count(*) AS n FROM autonomy_attempts a JOIN tree USING(run_id)", (run_id,)).fetchone()["n"]
                admissions = conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL "
                    "SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) "
                    "SELECT count(*) AS n FROM autonomy_turn_admissions a JOIN tree USING(run_id)", (run_id,)).fetchone()["n"]
                if attempts or admissions:
                    raise GatewayError("conflict", "post-admission native uncertainty cannot be reopened")
            conn.execute("UPDATE autonomy_runs SET native_run_id=%s,state='queued',failure=NULL WHERE run_id=%s",
                         (native_run_id, run_id))
            conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE kind='root_run' AND entity_id=%s",(run_id,))
            conn.execute("UPDATE autonomy_commands SET binding_state='bound' WHERE run_id=%s",(run_id,))
            return {"run_id": str(run_id), "native_run_id": native_run_id,
                    "state": "queued", "replayed": False}

    def bind_root_native(self, run_id: str, native_run_id: str) -> dict[str, Any]:
        """Worker callback: independently prove and bind the root coordinator."""
        verifier = getattr(self.native_adapter, "verify_root_native_identity", None)
        if verifier is None:
            raise GatewayError("unavailable", "native root identity verifier is not configured")
        # Resolve the logical root first so an unknown/out-of-scope callback
        # cannot use this endpoint to probe arbitrary native run identities.
        with self.connect() as conn:
            row = conn.execute("SELECT r.project_id,r.task_id FROM autonomy_runs r WHERE r.run_id=%s", (run_id,)).fetchone()
        if not row:
            raise GatewayError("not_found", "run not found")
        project, task_id = ((row["project_id"], row["task_id"]) if isinstance(row, dict) else (row[0], row[1]))
        proof = verifier(logical_run_id=run_id, native_run_id=native_run_id)
        if not isinstance(proof, dict) or proof.get("run_id") != run_id or proof.get("root_run_id") != run_id:
            raise GatewayError("conflict", "native run proof is not bound to the logical root")
        if proof.get("project_id") != project:
            raise GatewayError("conflict", "native coordinator project does not match the logical root")
        if proof.get("task_id") != task_id:
            raise GatewayError("conflict", "native coordinator task does not match the logical root")
        return self._record_root_binding(run_id, native_run_id)

    def reconcile_root_binding(self, run_id: str, native_run_id: str) -> dict[str, Any]:
        """Compatibility alias for the strict worker root-binding RPC."""
        return self.bind_root_native(run_id, native_run_id)

    def record_native_status(self, run_id: str, native_run_id: str, state: str,
                             *, started_at: Any = None, finished_at: Any = None,
                             dispatch_seq: int | None = None, failure: dict | None = None) -> None:
        if state not in {"accepted","queued","running","waiting","succeeded","partial","blocked","failed","cancelling","cancelled","uncertain"}:
            raise GatewayError("invalid_input","unsupported run state")
        if state in {"running","waiting"} and started_at is None:
            # A trusted worker reports the state transition without an engine
            # timestamp. Use the server observation time rather than leaving
            # an active run indistinguishable from one that never started.
            started_at=datetime.now(timezone.utc)
        from .autonomy_budgets import RootBudgetGuard
        with self.connect() as conn:
            _root,budget,run=RootBudgetGuard.lock_root(conn,run_id)
            if (run["admission_closed"] or budget["root_admission_closed"]
                or run["state"] in {"cancelling","cancelled"} or budget["root_state"] in {"cancelling","cancelled"}):
                # Hatchet can report a late success after cancellation closed
                # logical admission. Only cleanup reconciliation may finalize it.
                return
            if state == "failed" and (not isinstance(failure, dict) or not failure):
                failure = self._default_failed_payload(
                    run_id, conn=conn, phase="native_execution", code="native_status_failed",
                    detail="Run transitioned to failed without a structured turn failure receipt.",
                )
            explicit_finished = finished_at
            fallback_finished = datetime.now(timezone.utc) if (state == "failed" and finished_at is None) else None
            cur = conn.execute("UPDATE autonomy_runs SET state=%s,started_at=COALESCE(started_at,%s),finished_at=COALESCE(finished_at,%s,%s),dispatch_seq=COALESCE(dispatch_seq,%s),failure=COALESCE(%s,failure) WHERE run_id=%s AND native_run_id=%s",
                               (state,started_at,explicit_finished,fallback_finished,dispatch_seq,json.dumps(failure) if failure else None,run_id,native_run_id))
            if getattr(cur,"rowcount",1) != 1:
                raise GatewayError("conflict","native binding does not match logical run")

    def commit_result(self, run_id: str, task_output: dict, receipt: dict,
                      artifacts: list[dict] = (), *, receipt_body_b64: str | None = None) -> str:
        """Persist canonical terminal output with its exact receipt bytes.

        Raw receipt bytes are mandatory in runtime deployments. Component tests
        may opt into an explicitly marked fixture receipt at construction.
        """
        output_model=self.canonical_output_model
        if output_model is None:
            try: from task_system.io_models import TaskOutput as output_model
            except ImportError:
                try: from io_models import TaskOutput as output_model
                except ImportError as exc: raise GatewayError("unavailable","pinned canonical TaskOutput model is not configured") from exc
        try: task_output=output_model.model_validate_json(json.dumps(task_output)).model_dump(mode="json")
        except Exception as exc: raise GatewayError("invalid_input","terminal output does not satisfy canonical TaskOutput") from exc
        if receipt_body_b64 is None:
            if not self.fixture_receipts_allowed:
                raise GatewayError("invalid_input","exact persisted terminal receipt bytes are required")
            receipt_document={"source":"component_fixture","payload":receipt}
            receipt_body=json.dumps(receipt_document,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()
            receipt_hash=canonical_hash(receipt)
        else:
            try: receipt_body=base64.b64decode(receipt_body_b64,validate=True)
            except Exception as exc: raise GatewayError("invalid_input","terminal receipt body is not valid base64") from exc
            if len(receipt_body)>4_000_000: raise GatewayError("invalid_input","terminal receipt exceeds the bounded size")
            try:
                receipt_document=json.loads(receipt_body)
                if receipt_document!=receipt: raise ValueError("receipt object differs from exact bytes")
                from executor_slice_01.contracts import OUTPUT_VALIDATOR
                OUTPUT_VALIDATOR.validate(receipt_document)
            except ImportError as exc:
                raise GatewayError("unavailable","canonical execution receipt validator is unavailable") from exc
            except Exception as exc:
                raise GatewayError("invalid_input","receipt bytes do not satisfy the canonical execution output contract") from exc
            metadata=receipt_document.get("execution_metadata",{})
            if (metadata.get("receipt_state")!="terminal" or metadata.get("receipt_persisted") is not True
                or receipt_document.get("status") not in {"completed","failed","interrupted","timed_out","blocked"}):
                raise GatewayError("conflict","receipt is not verified terminal persistence")
            receipt_hash=hashlib.sha256(receipt_body).hexdigest()
        if not re.fullmatch(r"[0-9a-f]{64}",receipt_hash):
            raise GatewayError("invalid_input","terminal receipt hash is invalid")
        artifact_values=[]
        for item in artifacts:
            body=item["body"]
            if isinstance(body,str): body=body.encode("utf-8")
            if len(body)>self.artifact_limit: raise GatewayError("invalid_input","artifact exceeds size limit")
            digest=hashlib.sha256(body).hexdigest()
            if item.get("digest",digest)!=digest: raise GatewayError("invalid_input","artifact digest mismatch")
            artifact_values.append((digest,body,item.get("media_type","text/plain; charset=utf-8"),item.get("metadata",{})))
        terminal=task_output.get("status","failed")
        state_map={"done":"succeeded","partial":"partial","blocked":"blocked","failed":"failed"}
        terminal_state=state_map.get(terminal)
        if not terminal_state: raise GatewayError("invalid_input","unsupported TaskOutput status")
        output_hash=canonical_hash(task_output)
        with self.connect() as conn:
            from .autonomy_budgets import RootBudgetGuard
            _root,budget,locked_run=RootBudgetGuard.lock_root(conn,run_id)
            row = conn.execute("SELECT project_id,state,task_id,root_run_id,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found","run not found")
            project_id,state,task_id,root_run_id,admission_closed=(row["project_id"],row["state"],row["task_id"],row["root_run_id"],row["admission_closed"]) if isinstance(row,dict) else row
            if task_output.get("task_id") != task_id:
                raise GatewayError("invalid_input","TaskOutput task_id does not match admitted TaskInput")
            for digest,body,media_type,metadata in artifact_values:
                conn.execute("INSERT INTO autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(project_id,digest,run_id) DO NOTHING",
                    (project_id,digest,run_id,media_type,body,json.dumps(metadata)))
                old=conn.execute("SELECT body FROM autonomy_artifacts WHERE project_id=%s AND digest=%s AND run_id=%s",
                    (project_id,digest,run_id)).fetchone()
                oldbody=old["body"] if isinstance(old,dict) else old[0]
                if bytes(oldbody)!=body: raise GatewayError("conflict","artifact digest replay has conflicting content")
            cancelled=(state in {"cancelling","cancelled"} or admission_closed
                or budget["root_admission_closed"] or budget["remaining_seconds"]<=0
                or locked_run["admission_closed"])
            if cancelled:
                late_reason="cancelled" if (state in {"cancelling","cancelled"} or admission_closed or budget["root_admission_closed"]) else "execution_fenced"
                conn.execute("INSERT INTO autonomy_late_results(run_id,receipt_hash,task_output,receipt,receipt_body,artifact_digests,reason) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,receipt_hash) DO NOTHING",
                    (run_id,receipt_hash,json.dumps(task_output),json.dumps(receipt_document),receipt_body,json.dumps([v[0] for v in artifact_values]),late_reason))
                late=conn.execute("SELECT task_output,receipt,receipt_body,artifact_digests,reason FROM autonomy_late_results WHERE run_id=%s AND receipt_hash=%s",
                    (run_id,receipt_hash)).fetchone()
                if (late["receipt_body"]!=receipt_body or late["task_output"]!=task_output
                    or late["artifact_digests"]!=[v[0] for v in artifact_values]):
                    raise GatewayError("conflict","late terminal receipt replay conflicts with immutable evidence")
                return receipt_hash
            if state in {"succeeded","partial","blocked","failed","cancelled","awaiting_approval"}:
                old=conn.execute("SELECT receipt_hash,task_output FROM autonomy_results WHERE run_id=%s",(run_id,)).fetchone()
                if old:
                    old_hash=old["receipt_hash"] if isinstance(old,dict) else old[0]
                    old_output=old["task_output"] if isinstance(old,dict) else old[1]
                    if isinstance(old_output,str):
                        old_output=json.loads(old_output)
                    if old_hash == receipt_hash and old_output == task_output:
                        return receipt_hash
                raise GatewayError("conflict","terminal or paused receipt is immutable")
            if terminal == "blocked" and os.environ.get("AUTONOMY_INTERACTIVE_PAUSE_ON_BLOCKED", "1") == "1":
                question = (task_output.get("blocker") or task_output.get("summary") or "Manual intervention required")[:2000]
                remaining_work = (task_output.get("remaining_work") or "")[:2000]
                pause_payload = build_pause_payload(
                    question=question,
                    pause_kind="manual_intervention",
                    remaining_work=remaining_work,
                    requires_totp=False,
                    receipt_hash=receipt_hash,
                    blocker_code="task_reported_blocked",
                )
                failure = {
                    "phase": "domain_outcome",
                    "code": "awaiting_human_intervention",
                    "detail": question,
                    "receipt_hash": receipt_hash,
                }
                conn.execute(
                    "INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s)",
                    (run_id, json.dumps(task_output), receipt_hash, json.dumps(receipt_document)),
                )
                conn.execute(
                    "UPDATE autonomy_runs SET state='awaiting_approval', finished_at=NULL, "
                    "admission_closed=false, receipt_hash=%s, failure=%s, human_interaction=%s WHERE run_id=%s",
                    (receipt_hash, json.dumps(failure), json.dumps(pause_payload), run_id),
                )
                return receipt_hash
            conn.execute("INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s)",
                         (run_id,json.dumps(task_output),receipt_hash,json.dumps(receipt_document)))
            failure = None
            if terminal in {"failed", "blocked"}:
                failure = {"phase": "domain_outcome", "code": "task_reported_" + terminal,
                           "detail": (task_output.get("blocker") or task_output.get("summary") or f"Task reported {terminal}")[:2000],
                           "receipt_hash": receipt_hash}
            conn.execute("UPDATE autonomy_runs SET state=%s,finished_at=now(),receipt_hash=%s,failure=%s WHERE run_id=%s",
                         (terminal_state,receipt_hash,json.dumps(failure) if failure else None,run_id))
        return receipt_hash

    def append_attempt_usage(self, attempt: dict, invocations: list[dict], *,
                             receipt_hash: str, receipt_body_b64: str) -> None:
        """Persist usage only when its rows and evidence are in the bound raw receipt."""
        from .autonomy_metrics import aggregate_usage, validate_measure
        if not isinstance(attempt,dict) or not isinstance(invocations,list) or not invocations:
            raise GatewayError("invalid_input","usage requires a bound attempt and nonempty invocation list")
        try:
            raw=base64.b64decode(receipt_body_b64,validate=True)
            if len(raw)>4_000_000: raise ValueError("receipt too large")
            actual_hash=hashlib.sha256(raw).hexdigest()
            if not re.fullmatch(r"[0-9a-f]{64}",receipt_hash or "") or actual_hash!=receipt_hash:
                raise ValueError("receipt hash mismatch")
            receipt=json.loads(raw)
            from executor_slice_01.contracts import OUTPUT_VALIDATOR
            OUTPUT_VALIDATOR.validate(receipt)
            metadata=receipt.get("execution_metadata",{})
            if (metadata.get("receipt_state")!="terminal" or metadata.get("receipt_persisted") is not True
                    or receipt.get("status") not in {"completed","failed","interrupted","timed_out","blocked"}):
                raise ValueError("receipt is not terminal")
            recorded_rows=metadata.get("autonomy_usage")
            recorded_evidence=metadata.get("usage_evidence")
            if not isinstance(recorded_rows,list) or not isinstance(recorded_evidence,dict):
                raise ValueError("receipt lacks usage evidence")
        except GatewayError:
            raise
        except Exception as exc:
            raise GatewayError("invalid_input","usage evidence is not bound to a canonical terminal receipt") from exc

        supplied_attempt={key:attempt.get(key) for key in ("attempt_id","run_id","task_id","project_id")}
        if any(not isinstance(value,str) or not value for value in supplied_attempt.values()):
            raise GatewayError("invalid_input","usage attempt binding is incomplete")
        if attempt.get("receipt_hash") not in (None,receipt_hash):
            raise GatewayError("conflict","usage attempt names a different terminal receipt")
        fields=("invocation_id","provider","model","observed_at","tokens_in","tokens_out",
                "cost_usd","quota","evidence_hash","source","price_version")
        expected_rows={}
        expected_evidence={}
        normalized=[]
        for call in invocations:
            if not isinstance(call,dict) or set(call)!=set(fields):
                raise GatewayError("invalid_input","usage invocation fields do not match the receipt contract")
            row={key:call[key] for key in fields}
            evidence=recorded_evidence.get(row["evidence_hash"])
            if not isinstance(evidence,dict):
                raise GatewayError("conflict","receipt has no evidence object for this invocation")
            try: evidence_body=json.dumps(evidence,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")
            except (TypeError,ValueError) as exc: raise GatewayError("invalid_input","usage evidence is not canonical JSON") from exc
            if row["evidence_hash"]!=hashlib.sha256(evidence_body).hexdigest() or row["evidence_hash"] in expected_evidence:
                raise GatewayError("conflict","usage evidence digest does not match the invocation")
            expected_evidence[row["evidence_hash"]]=evidence
            if not isinstance(row["invocation_id"],str) or not row["invocation_id"]:
                raise GatewayError("invalid_input","usage invocation identity is missing")
            if row["invocation_id"] in expected_rows:
                raise GatewayError("conflict","duplicate invocation ID in usage packet")
            allowed_usage_providers={"openai","google","agy","google(web)","claude(web)","muse(web)"}
            if row["provider"] not in allowed_usage_providers or not isinstance(row["model"],str) or not row["model"]:
                raise GatewayError("forbidden","usage provider/model is not an allowed observed route")
            try:
                observed_at=datetime.fromisoformat(row["observed_at"].replace("Z","+00:00"))
                if observed_at.tzinfo is None: raise ValueError("timezone required")
                row["observed_at"]=observed_at.astimezone(timezone.utc)
                validate_measure(row["tokens_in"],integer=True)
                validate_measure(row["tokens_out"],integer=True)
                validate_measure(row["cost_usd"])
                aggregate_usage([{**row,"task_id":supplied_attempt["task_id"],
                    "project_id":supplied_attempt["project_id"]}],[])
            except Exception as exc:
                raise GatewayError("invalid_input","usage measures or observation time are invalid") from exc
            expected_rows[row["invocation_id"]]={key:call[key] for key in fields}
            normalized.append(row)
        if set(recorded_evidence)!=set(expected_evidence) or recorded_evidence!=expected_evidence:
            raise GatewayError("conflict","receipt usage evidence index does not match invocations")
        if not isinstance(recorded_rows,list) or len(recorded_rows)!=len(expected_rows):
            raise GatewayError("conflict","receipt usage rows do not match invocations")
        receipt_rows={}
        for row in recorded_rows:
            if not isinstance(row,dict) or set(row)!=set(fields) or row.get("invocation_id") in receipt_rows:
                raise GatewayError("conflict","receipt contains malformed or duplicate usage rows")
            receipt_rows[row["invocation_id"]]=row
        if receipt_rows!=expected_rows:
            raise GatewayError("conflict","usage invocation rows differ from the canonical receipt")

        def is_unattributed_placeholder(row: dict) -> bool:
            """Allow only the executor's explicit single unknown-telemetry row."""
            evidence=expected_evidence[row["evidence_hash"]]
            unavailable=lambda measure,reason: (isinstance(measure,dict)
                and measure.get("unavailable") is True and measure.get("value") is None
                and measure.get("reason")==reason)
            quota=row.get("quota")
            allowed_placeholder_sources={
                ("codex_rollout_increment","codex_rollout"),
                ("codex_container_usage_unavailable","codex_container_usage_unavailable"),
                ("agy_executor_usage_unavailable","agy_executor_usage_unavailable"),
            }
            return (
                row.get("provider") in {"openai","google","agy","google(web)","claude(web)","muse(web)"} and row.get("model")=="unknown"
                and (row.get("source"),evidence.get("source")) in allowed_placeholder_sources
                and row.get("price_version") is None
                and unavailable(row.get("tokens_in"),"incomplete")
                and unavailable(row.get("tokens_out"),"incomplete")
                and unavailable(row.get("cost_usd"),"not_billable")
                and isinstance(quota,list) and len(quota)==1
                and isinstance(quota[0],dict)
                and set(quota[0])=={"quota_bucket","unit","window_start","window_end","consumed"}
                and all(quota[0].get(key) is None for key in
                    ("quota_bucket","unit","window_start","window_end"))
                and unavailable(quota[0].get("consumed"),"shared_window")
                and set(evidence)=={"session_id","source","usage"}
                and evidence.get("usage")=="incomplete"
                and (evidence.get("session_id") is None
                     or isinstance(evidence.get("session_id"),str) and bool(evidence["session_id"]))
            )

        with self.connect() as conn:
            binding=conn.execute("""SELECT a.run_id,r.task_id,r.project_id,a.receipt_hash,
                a.provider_started,a.effective_route_verified,a.provider_session_id,a.effective_route,
                a.cleanup_state,a.cleanup_verified,ar.receipt_hash AS stored_receipt_hash,
                ar.body AS stored_receipt_body
                FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id)
                LEFT JOIN autonomy_attempt_receipts ar USING(attempt_id)
                WHERE a.attempt_id=%s FOR UPDATE OF a""",(supplied_attempt["attempt_id"],)).fetchone()
            if not binding:
                raise GatewayError("forbidden","usage attempt scope is not registered")
            actual={"attempt_id":supplied_attempt["attempt_id"],"run_id":str(binding["run_id"]),
                    "task_id":binding["task_id"],"project_id":binding["project_id"]}
            if actual!=supplied_attempt:
                raise GatewayError("forbidden","usage attempt binding does not match the registered task")
            if binding["receipt_hash"]!=receipt_hash or not binding["provider_started"]:
                raise GatewayError("forbidden","usage receipt or provider start is not verified for this attempt")
            route_verified=(binding["effective_route_verified"]
                and binding["cleanup_state"] in {"clean","complete","reaped"}
                and binding["provider_session_id"] and binding["effective_route"])
            if route_verified:
                if receipt.get("session_id")!=binding["provider_session_id"]:
                    raise GatewayError("conflict","usage receipt session differs from the observed provider session")
                approved_parts=binding["effective_route"].rsplit("/",1)
                approved_model=approved_parts[0]
                approved_effort=approved_parts[1] if len(approved_parts)==2 else ""
                allowed_models={approved_model}
                if approved_effort:
                    allowed_models.add(f"{approved_model}-{approved_effort}")
                if any(row["model"] not in allowed_models for row in normalized):
                    raise GatewayError("forbidden","usage model differs from the observed effective route")
            else:
                exact_unknown=(
                    not binding["effective_route_verified"]
                    and not binding["cleanup_verified"]
                    and binding["cleanup_state"] in {"unknown","cleanup_unverified"}
                    and len(normalized)==1 and is_unattributed_placeholder(normalized[0])
                    and metadata.get("provider_started") is True
                    and receipt.get("session_id")==expected_evidence[normalized[0]["evidence_hash"]]["session_id"]
                    and (binding["provider_session_id"] is None
                         or binding["provider_session_id"]==receipt.get("session_id"))
                    and binding["stored_receipt_hash"]==receipt_hash
                    and bytes(binding["stored_receipt_body"])==raw
                )
                if not exact_unknown:
                    raise GatewayError("forbidden","usage receipt or effective provider route is not verified for this attempt")
            for row in normalized:
                evidence=expected_evidence[row["evidence_hash"]]
                expected_session=(binding["provider_session_id"] if route_verified else receipt.get("session_id"))
                if evidence.get("session_id")!=expected_session:
                    raise GatewayError("forbidden","usage evidence belongs to a different provider session")
                if route_verified and evidence.get("model") not in (None,row["model"]):
                    raise GatewayError("forbidden","usage evidence model differs from the observed effective route")
                values=(row["invocation_id"],supplied_attempt["attempt_id"],actual["run_id"],actual["task_id"],actual["project_id"],
                    row["provider"],row["model"],row["observed_at"],json.dumps(row["tokens_in"]),json.dumps(row["tokens_out"]),
                    json.dumps(row["cost_usd"]),json.dumps(row["quota"]),row["evidence_hash"],row["source"],row["price_version"],receipt_hash)
                conn.execute("""INSERT INTO autonomy_usage(invocation_id,attempt_id,run_id,task_id,project_id,provider,model,
                    observed_at,tokens_in,tokens_out,cost_usd,quota,evidence_hash,source,price_version,receipt_hash)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(invocation_id) DO NOTHING""",values)
                old=conn.execute("""SELECT invocation_id,attempt_id,run_id,task_id,project_id,provider,model,observed_at,
                    tokens_in,tokens_out,cost_usd,quota,evidence_hash,source,price_version,receipt_hash
                    FROM autonomy_usage WHERE invocation_id=%s FOR UPDATE""",(row["invocation_id"],)).fetchone()
                if not old:
                    raise GatewayError("unavailable","usage idempotency outcome could not be verified")
                compare=(str(old["invocation_id"]),str(old["attempt_id"]),str(old["run_id"]),old["task_id"],old["project_id"],
                    old["provider"],old["model"],old["observed_at"],old["tokens_in"],old["tokens_out"],old["cost_usd"],
                    old["quota"],old["evidence_hash"],old["source"],old["price_version"],old["receipt_hash"])
                expected=(row["invocation_id"],supplied_attempt["attempt_id"],actual["run_id"],actual["task_id"],actual["project_id"],
                    row["provider"],row["model"],row["observed_at"],row["tokens_in"],row["tokens_out"],row["cost_usd"],
                    row["quota"],row["evidence_hash"],row["source"],row["price_version"],receipt_hash)
                if compare!=expected:
                    raise GatewayError("conflict","invocation ID replay conflicts with immutable receipt-bound usage")

    @staticmethod
    def _row_dict(row: Any) -> dict:
        if isinstance(row, dict):
            from datetime import date
            from decimal import Decimal
            return {k:(str(v) if isinstance(v,uuid.UUID) else
                       v.isoformat().replace("+00:00","Z") if isinstance(v,datetime) else
                       v.isoformat() if isinstance(v,date) else
                       format(v,"f") if isinstance(v,Decimal) else v)
                    for k,v in row.items()}
        return dict(row)

    @staticmethod
    def _cursor_key() -> bytes:
        secret = os.environ.get("AUTONOMY_CURSOR_KEY")
        if not secret:
            raise GatewayError("unavailable", "pagination signing key is not configured")
        return secret.encode()

    @staticmethod
    def _release_manifest_path() -> Path:
        """The immutable manifest paired with this release's installed app tree."""
        return Path(__file__).resolve().parents[2] / "release.json"

    @staticmethod
    def _parse_release_pins(raw: bytes) -> dict[str, str]:
        def object_without_duplicate_keys(pairs):
            value = {}
            for key, item in pairs:
                if key in value:
                    raise ValueError("duplicate key in release manifest")
                value[key] = item
            return value
        try:
            manifest = json.loads(raw, object_pairs_hook=object_without_duplicate_keys)
        except (UnicodeDecodeError, ValueError, TypeError) as exc:
            raise GatewayError("unavailable", "immutable release pins are unavailable") from exc
        if not isinstance(manifest, dict):
            raise GatewayError("unavailable", "immutable release pins are unavailable")
        gateway_pin, task_pin = manifest.get("gateway_pin"), manifest.get("task_pin")
        if (not isinstance(gateway_pin, str) or not re.fullmatch(r"[0-9a-f]{40}", gateway_pin)
                or not isinstance(task_pin, str) or not re.fullmatch(r"[0-9a-f]{40}", task_pin)):
            raise GatewayError("unavailable", "immutable release pins are unavailable")
        return {"gateway_pin": gateway_pin, "task_pin": task_pin}

    def get_release_pins(self, run_id: str) -> dict[str, str]:
        """Read exact release pins from this installed gateway release manifest."""
        try:
            raw = self._release_manifest_path().read_bytes()
        except OSError as exc:
            raise GatewayError("unavailable", "immutable release pins are unavailable") from exc
        return self._parse_release_pins(raw)

    def _encode_cursor(self, principal_id: str, project_id: str, filters: dict, row: Any,
                       snapshot_at: datetime, membership_snapshot: str) -> str:
        accepted_at = row["accepted_at"] if isinstance(row, dict) else row[8]
        run_id = row["run_id"] if isinstance(row, dict) else row[0]
        payload = {"version":2,"principal_id":principal_id,"project_id":project_id,
            "filters":{k:filters.get(k) for k in ("root_run_id","parent_run_id","state")},
            "accepted_at":accepted_at.isoformat(),"run_id":str(run_id),"snapshot_at":snapshot_at.isoformat(),
            "membership_snapshot":membership_snapshot}
        # Domain separation makes v2 cursors fail authentication on older
        # timestamp-only readers, including during an isolated rollback.
        raw=json.dumps(payload,sort_keys=True,separators=(",",":")).encode(); mac=hmac.new(self._cursor_key(),b"autonomy-runs-v2\0"+raw,hashlib.sha256).digest()
        return base64.urlsafe_b64encode(raw+mac).decode().rstrip("=")

    def _decode_cursor(self, token: str, principal_id: str, project_id: str, filters: dict) -> tuple[datetime,str,datetime,str]:
        try:
            rawmac=base64.urlsafe_b64decode(token+"="*((4-len(token)%4)%4)); raw,mac=rawmac[:-32],rawmac[-32:]
            if not hmac.compare_digest(mac,hmac.new(self._cursor_key(),b"autonomy-runs-v2\0"+raw,hashlib.sha256).digest()): raise ValueError
            data=json.loads(raw)
            if (data.get("version") != 2 or not isinstance(data.get("membership_snapshot"), str)
                    or data["principal_id"]!=principal_id or data["project_id"]!=project_id
                    or data["filters"]!={k:filters.get(k) for k in ("root_run_id","parent_run_id","state")}): raise ValueError
            accepted_at, snapshot_at = datetime.fromisoformat(data["accepted_at"]), datetime.fromisoformat(data["snapshot_at"])
            if accepted_at.tzinfo is None or snapshot_at.tzinfo is None or accepted_at > snapshot_at: raise ValueError
            # Validate the PostgreSQL snapshot text before it reaches the query.
            # A parameter cast will also reject malformed values, but decoding
            # fails closed at the cursor boundary for consistent API errors.
            if not re.fullmatch(r"\d+:\d+:(?:\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*)?", data["membership_snapshot"]): raise ValueError
            return accepted_at,data["run_id"],snapshot_at,data["membership_snapshot"]
        except Exception as exc:
            raise GatewayError("invalid_input","cursor is invalid or scoped to different filters") from exc
