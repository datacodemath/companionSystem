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
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

from .autonomy_mcp import GatewayError, TaskInput


SCHEMA = """
CREATE TABLE IF NOT EXISTS autonomy_projects (
 project_id text PRIMARY KEY, environment text NOT NULL, active boolean NOT NULL DEFAULT true,
 objective text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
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
 started_at timestamptz, finished_at timestamptz, state text NOT NULL,
 priority integer NOT NULL DEFAULT 0, dispatch_seq bigint, failure jsonb,
 receipt_hash char(64), origin text NOT NULL, caller_run_id uuid, spawn_attempt_id uuid,
 turn_capability_id text, spawn_turn integer, intent_state text NOT NULL DEFAULT 'accepted',
 admission_closed boolean NOT NULL DEFAULT false,
 UNIQUE(project_id,run_id),
 UNIQUE(schedule_id,occurrence_at),
 FOREIGN KEY(project_id,project_version_read) REFERENCES autonomy_project_versions(project_id,version),
 FOREIGN KEY(root_run_id) REFERENCES autonomy_runs(run_id) DEFERRABLE INITIALLY DEFERRED
);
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
CREATE TABLE IF NOT EXISTS autonomy_turn_capabilities (
 capability_hash char(64) PRIMARY KEY, principal_id text NOT NULL,
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL,
 expires_at timestamptz NOT NULL, committed_at timestamptz,
 UNIQUE(run_id,turn)
);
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
 sandbox_id text, provider_session_id text, requested_route text, effective_route text,
 started_at timestamptz, finished_at timestamptz, cleanup_state text NOT NULL,
 domain_status text, failure_code text, failure_detail text, receipt_hash char(64),
 provider_started boolean NOT NULL DEFAULT false, provider_kind text,
 effective_route_verified boolean NOT NULL DEFAULT false,
 UNIQUE(run_id,turn,attempt_no)
);
CREATE TABLE IF NOT EXISTS autonomy_usage (
 invocation_id text PRIMARY KEY, attempt_id uuid NOT NULL REFERENCES autonomy_attempts(attempt_id),
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), task_id text NOT NULL REFERENCES autonomy_tasks(task_id),
 project_id text NOT NULL REFERENCES autonomy_projects(project_id), provider text NOT NULL, model text NOT NULL,
 observed_at timestamptz NOT NULL, tokens_in jsonb NOT NULL, tokens_out jsonb NOT NULL,
 cost_usd jsonb NOT NULL, quota jsonb NOT NULL, evidence_hash char(64) NOT NULL,
 source text NOT NULL, price_version text
);
CREATE TABLE IF NOT EXISTS autonomy_artifacts (
 project_id text NOT NULL, digest char(64) NOT NULL, run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 media_type text NOT NULL, body bytea NOT NULL, metadata jsonb NOT NULL DEFAULT '{}',
 created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(project_id,digest),
 CHECK(octet_length(body) <= 2000000)
);
CREATE TABLE IF NOT EXISTS autonomy_schedules (
 schedule_id uuid PRIMARY KEY, project_id text NOT NULL REFERENCES autonomy_projects(project_id),
 project_version_read bigint NOT NULL,
 principal_id text NOT NULL, task_template jsonb NOT NULL, persona text NOT NULL,
 when_spec jsonb NOT NULL, native_trigger_id text UNIQUE, enabled boolean NOT NULL DEFAULT true,
 next_fire_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(),
 request_key text NOT NULL, UNIQUE(principal_id,request_key)
);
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


class PostgresAutonomyService:
    """Domain persistence service. Native workflow/schedule writes use outbox bindings."""

    def __init__(self, connection_factory: Callable[[], Any], *,
                 turn_capability_verifier: Callable[[str, str, str], dict[str, Any] | None] | None = None,
                 artifact_limit: int = 2_000_000, native_adapter: Any | None = None,
                 metrics_reader: Any | None = None, canonical_task_model: Any | None = None):
        self.connect = connection_factory
        self.verify_turn_capability = turn_capability_verifier or self._verify_turn_capability
        self.artifact_limit = artifact_limit
        self.native_adapter = native_adapter
        self.metrics_reader = metrics_reader
        self.canonical_task_model = canonical_task_model

    @classmethod
    def from_env(cls, *, native_adapter: Any | None = None,
                 canonical_task_model: Any | None = None,
                 turn_capability_verifier: Callable[[str,str,str],dict[str,Any]|None] | None = None) -> "PostgresAutonomyService":
        """Build the runtime service using the dedicated autonomy_app role."""
        import psycopg
        from psycopg.rows import dict_row
        dsn=os.environ.get("AUTONOMY_DB_APP_URL") or os.environ.get("AUTONOMY_DATABASE_URL")
        if not dsn:
            raise RuntimeError("AUTONOMY_DB_APP_URL is required")
        return cls(lambda:psycopg.connect(dsn,row_factory=dict_row),
                   native_adapter=native_adapter,canonical_task_model=canonical_task_model,
                   turn_capability_verifier=turn_capability_verifier)

    def bootstrap(self) -> None:
        with self.connect() as conn:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    conn.execute(statement)

    @staticmethod
    def bootstrap_from_owner_env() -> None:
        """Apply idempotent DDL under the isolated migration-owner URL."""
        import psycopg
        dsn=os.environ.get("AUTONOMY_DB_OWNER_URL")
        if not dsn: raise RuntimeError("AUTONOMY_DB_OWNER_URL is required for schema bootstrap")
        PostgresAutonomyService(lambda:psycopg.connect(dsn)).bootstrap()

    def seed_project(self, project_id: str, environment: str, objective: str,
                     initial_checkpoint: dict[str, Any], *, state: str = "active") -> None:
        """Privileged provisioning hook; callers must first verify existing approved project."""
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_projects(project_id,environment,objective) VALUES(%s,%s,%s)",
                         (project_id, environment, objective))
            conn.execute("INSERT INTO autonomy_project_versions(project_id,version,objective,checkpoint,open_questions,next_action,state,artifact_refs) VALUES(%s,1,%s,%s,%s,%s,%s,%s)",
                         (project_id, objective, json.dumps(initial_checkpoint), "[]", "", state, "[]"))

    def grant_project(self, principal_id: str, project_id: str, operations: list[str], personas: list[str]) -> None:
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_project_grants(principal_id,project_id,operations,personas) VALUES(%s,%s,%s,%s) ON CONFLICT(principal_id,project_id) DO UPDATE SET operations=excluded.operations, personas=excluded.personas",
                         (principal_id, project_id, operations, personas))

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
        if not active or operation not in operations or (persona and persona not in personas):
            raise GatewayError("forbidden", "project operation is not granted")

    def _active_project(self, conn: Any, project_id: str) -> tuple[str, int]:
        project = conn.execute("SELECT environment FROM autonomy_projects WHERE project_id=%s AND active FOR UPDATE", (project_id,)).fetchone()
        if not project:
            raise GatewayError("not_found", "project not found")
        version = conn.execute("SELECT version FROM autonomy_project_versions WHERE project_id=%s ORDER BY version DESC LIMIT 1 FOR UPDATE", (project_id,)).fetchone()
        if not version:
            raise GatewayError("not_found", "project version not found")
        return (project["environment"], version["version"]) if isinstance(project, dict) else (project[0], version[0])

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

    def submit_task(self, principal_id: str, project_id: str, persona: str, task: TaskInput,
                    request_key: str, expected_version: int | None) -> dict:
        self.authorize(principal_id, project_id, "submit", persona)
        payload = {"project_id": project_id, "persona": persona, "task": task.model_dump(mode="json"),
                   "expected_version": expected_version}
        digest = canonical_hash(payload)
        task_json = task.model_dump(mode="json")
        with self.connect() as conn:
            self._lock_command(conn, principal_id, "submit_task", request_key)
            prior = self._command(conn, principal_id, "submit_task", request_key, digest)
            if prior is not None:
                return prior
            _, version = self._active_project(conn, project_id)
            if expected_version is not None and expected_version != version:
                raise GatewayError("conflict", f"expected project version {expected_version}; current version is {version}")
            task_id, run_id = task.task_id, uuid.uuid4()
            conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,NULL,%s,%s,%s)",
                         (task_id, project_id, persona, json.dumps(task_json), canonical_hash(task_json)))
            conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,project_version_read,state,origin) VALUES(%s,%s,%s,%s,%s,'accepted','root_submit')",
                         (run_id, task_id, project_id, run_id, version))
            response = {"run_id": str(run_id), "task_id": task_id, "project_id": project_id, "state": "accepted"}
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) VALUES(%s,'submit_task',%s,%s,%s,'accepted',%s)",
                         (principal_id, request_key, digest, run_id, json.dumps(response)))
            conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('root_run',%s,%s)",
                         (str(run_id), json.dumps({"project_id":project_id,"task_id":task_id,"run_id":str(run_id),
                                                  "root_run_id":str(run_id),"parent_run_id":None,"depth":0,"turn":0,"result_refs":[]})))
        return response

    def spawn_subtask(self, principal_id: str, parent_run_id: str, persona: str, task: TaskInput,
                      depends_on: list[str], request_key: str, turn_capability: str | None) -> dict:
        if not turn_capability:
            raise GatewayError("expired_capability", "active turn capability required")
        capability = self.verify_turn_capability(principal_id, parent_run_id, turn_capability)
        if not capability:
            raise GatewayError("expired_capability", "active turn capability rejected")
        payload = {"parent_run_id": parent_run_id, "persona": persona, "task": task.model_dump(mode="json"), "depends_on": depends_on}
        digest = canonical_hash(payload)
        with self.connect() as conn:
            self._lock_command(conn, principal_id, "spawn_subtask", request_key)
            prior = self._command(conn, principal_id, "spawn_subtask", request_key, digest)
            if prior is not None:
                return prior
            parent = conn.execute("SELECT r.project_id,r.root_run_id,r.task_id,r.state,r.project_version_read,t.task_id,r.admission_closed FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id WHERE r.run_id=%s FOR UPDATE OF r",
                                  (parent_run_id,)).fetchone()
            if not parent:
                raise GatewayError("not_found", "parent run not found")
            row = list(parent.values()) if isinstance(parent, dict) else list(parent)
            project_id, root_run_id, _ptask, state, version, parent_task_id, admission_closed = row
            if state not in {"running", "waiting"} or admission_closed or task.parent_id != parent_task_id:
                raise GatewayError("forbidden", "parent task or active run does not match")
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
                raise GatewayError("budget_exhausted", "root delegation depth limit reached")
            self.authorize(principal_id, project_id, "spawn", persona)
            task_json = task.model_dump(mode="json")
            child_run_id = uuid.uuid4()
            conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,%s,%s,%s,%s)",
                         (task.task_id, project_id, parent_task_id, persona, json.dumps(task_json), canonical_hash(task_json)))
            conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin,caller_run_id,turn_capability_id,spawn_turn) VALUES(%s,%s,%s,%s,%s,%s,'accepted','agent_spawn',%s,%s,%s)",
                         (child_run_id, task.task_id, project_id, root_run_id, parent_run_id, version, parent_run_id, capability.get("capability_id"),capability.get("turn_id")))
            for dep in depends_on:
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
                             *, ttl_seconds: int = 7200) -> str:
        """Trusted worker broker hook. The opaque token is returned only to that broker."""
        import secrets
        if turn < 0 or turn >= 64 or ttl_seconds < 1 or ttl_seconds > 7200:
            raise GatewayError("invalid_input","turn capability bounds are invalid")
        token=secrets.token_urlsafe(32); digest=hashlib.sha256(token.encode()).hexdigest()
        with self.connect() as conn:
            row=conn.execute("SELECT project_id,state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(run_id,)).fetchone()
            if not row: raise GatewayError("not_found","run not found")
            project_id,state,closed=(row["project_id"],row["state"],row["admission_closed"]) if isinstance(row,dict) else row
            self.authorize(principal_id,project_id,"spawn")
            if state!="running" or closed: raise GatewayError("expired_capability","run is not active for delegation")
            existing=conn.execute("SELECT committed_at FROM autonomy_turn_capabilities WHERE run_id=%s AND turn=%s FOR UPDATE",(run_id,turn)).fetchone()
            if existing and (existing["committed_at"] if isinstance(existing,dict) else existing[0]) is not None:
                raise GatewayError("conflict","turn is already committed")
            conn.execute("INSERT INTO autonomy_turn_capabilities(capability_hash,principal_id,run_id,turn,expires_at) VALUES(%s,%s,%s,%s,now()+(%s * interval '1 second')) ON CONFLICT(run_id,turn) DO UPDATE SET capability_hash=excluded.capability_hash,principal_id=excluded.principal_id,expires_at=excluded.expires_at",
                         (digest,principal_id,run_id,turn,ttl_seconds))
        return token

    def _verify_turn_capability(self, principal_id: str, run_id: str, token: str) -> dict[str,Any] | None:
        digest=hashlib.sha256(token.encode()).hexdigest()
        with self.connect() as conn:
            row=conn.execute("SELECT c.capability_hash,c.turn FROM autonomy_turn_capabilities c JOIN autonomy_runs r USING(run_id) WHERE c.capability_hash=%s AND c.principal_id=%s AND c.run_id=%s AND c.expires_at>now() AND c.committed_at IS NULL AND r.state='running' AND r.admission_closed=false",
                              (digest,principal_id,run_id)).fetchone()
        if not row: return None
        return {"capability_id":row["capability_hash"],"turn_id":row["turn"]} if isinstance(row,dict) else {"capability_id":row[0],"turn_id":row[1]}

    def load_turn_task(self, value: Any) -> tuple[Any,str]:
        """Executor TaskInputLoader: resolve canonical task and granted persona by IDs."""
        model=self.canonical_task_model
        if model is None:
            try:
                from task_system.io_models import TaskInput as model
            except ImportError:
                try: from io_models import TaskInput as model
                except ImportError as exc: raise GatewayError("unavailable","canonical task-system model is not configured") from exc
        with self.connect() as conn:
            row=conn.execute("SELECT t.canonical_input,t.persona,t.project_id FROM autonomy_tasks t JOIN autonomy_runs r USING(task_id,project_id) WHERE r.run_id=%s AND r.task_id=%s AND r.project_id=%s",
                             (value.run_id,value.task_id,value.project_id)).fetchone()
        if not row: raise GatewayError("not_found","scoped task input not found")
        source,persona,project=(row["canonical_input"],row["persona"],row["project_id"]) if isinstance(row,dict) else row
        if isinstance(source,str): source=json.loads(source)
        task=model.model_validate(source)
        if task.task_id!=value.task_id or project!=value.project_id:
            raise GatewayError("forbidden","task scope did not match coordinator input")
        return task,persona

    def commit_turn(self, value: Any, task: Any, output: Any, receipt_ref: str) -> list[dict]:
        """Executor IntentJournal: checkpoint output and unlock turn-scoped intents atomically."""
        if not re.fullmatch(r"[0-9a-f]{64}",receipt_ref or ""):
            raise GatewayError("invalid_input","turn receipt reference must be SHA-256")
        output_data=output.model_dump(mode="json")
        output_hash=canonical_hash(output_data)
        with self.connect() as conn:
            run=conn.execute("SELECT r.root_run_id,r.project_id,r.task_id,r.admission_closed,r.project_version_read,t.persona FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id WHERE r.run_id=%s FOR UPDATE OF r",(value.run_id,)).fetchone()
            if not run: raise GatewayError("not_found","logical run not found")
            root,project,task_id,closed,project_version,task_persona=(run["root_run_id"],run["project_id"],run["task_id"],run["admission_closed"],run["project_version_read"],run["persona"]) if isinstance(run,dict) else run
            if (str(root),project,task_id)!=(value.root_run_id,value.project_id,value.task_id) or output.task_id!=task_id:
                raise GatewayError("forbidden","turn envelope does not match registered task tree")
            previous=conn.execute("SELECT output_hash,receipt_ref,children FROM autonomy_turns WHERE run_id=%s AND turn=%s FOR UPDATE",(value.run_id,value.turn)).fetchone()
            if previous:
                old=(previous["output_hash"],previous["receipt_ref"],previous["children"]) if isinstance(previous,dict) else previous
                if old[0]!=output_hash or old[1]!=receipt_ref:
                    raise GatewayError("conflict","turn checkpoint is immutable")
                children=old[2] if isinstance(old[2],list) else json.loads(old[2])
                return children
            conn.execute("SELECT run_id FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(value.root_run_id,))
            count=conn.execute("SELECT count(*) FROM autonomy_runs WHERE root_run_id=%s",(value.root_run_id,)).fetchone()
            total=count[0] if not isinstance(count,dict) else next(iter(count.values()))
            child_specs=list(getattr(output,"subtasks",[]) or [])
            if value.depth>=4 and child_specs:
                raise GatewayError("budget_exhausted","delegation depth limit reached")
            if total+len(child_specs)>32:
                raise GatewayError("budget_exhausted","root task limit reached")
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
                conn.execute("INSERT INTO autonomy_runs(run_id,task_id,project_id,root_run_id,parent_run_id,project_version_read,state,origin,caller_run_id,spawn_turn,intent_state) VALUES(%s,%s,%s,%s,%s,%s,'accepted','agent_spawn',%s,%s,'ready')",
                             (child_run_id,child_task_id,value.project_id,value.root_run_id,value.run_id,project_version,value.run_id,value.turn))
            intents=conn.execute("SELECT run_id,task_id FROM autonomy_runs WHERE parent_run_id=%s AND spawn_turn=%s AND intent_state IN ('accepted','ready') ORDER BY accepted_at,run_id FOR UPDATE",(value.run_id,value.turn)).fetchall()
            children=[{"intent_id":str(r["run_id"]),"run_id":str(r["run_id"]),"task_id":r["task_id"]} if isinstance(r,dict) else {"intent_id":str(r[0]),"run_id":str(r[0]),"task_id":r[1]} for r in intents]
            conn.execute("INSERT INTO autonomy_turns(run_id,turn,task_output,receipt_ref,output_hash,children) VALUES(%s,%s,%s,%s,%s,%s)",
                         (value.run_id,value.turn,json.dumps(output_data),receipt_ref,output_hash,json.dumps(children)))
            conn.execute("UPDATE autonomy_runs SET intent_state='ready' WHERE parent_run_id=%s AND spawn_turn=%s AND intent_state='accepted'",(value.run_id,value.turn))
            conn.execute("UPDATE autonomy_turn_capabilities SET committed_at=now() WHERE run_id=%s AND turn=%s AND committed_at IS NULL",(value.run_id,value.turn))
            return children

    def bind_child_native(self, child_run_id: str, native_run_id: str, native_parent_run_id: str) -> None:
        with self.connect() as conn:
            child=conn.execute("SELECT parent_run_id,native_run_id,intent_state FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(child_run_id,)).fetchone()
            if not child: raise GatewayError("not_found","child logical run not found")
            parent_id,existing,intent=(child["parent_run_id"],child["native_run_id"],child["intent_state"]) if isinstance(child,dict) else child
            parent=conn.execute("SELECT native_run_id FROM autonomy_runs WHERE run_id=%s",(parent_id,)).fetchone()
            parent_native=parent["native_run_id"] if isinstance(parent,dict) else parent[0]
            if parent_native!=native_parent_run_id or (existing and existing!=native_run_id):
                raise GatewayError("conflict","native parent/child binding mismatch")
            conn.execute("UPDATE autonomy_runs SET native_run_id=%s,native_parent_run_id=%s,state='queued',intent_state='launched' WHERE run_id=%s",(native_run_id,native_parent_run_id,child_run_id))

    def get_run_status(self, principal_id: str, run_id: str) -> dict:
        with self.connect() as conn:
            row = conn.execute("SELECT r.*,t.task_id,t.parent_task_id,v.version AS current_version FROM autonomy_runs r JOIN autonomy_tasks t ON t.task_id=r.task_id JOIN LATERAL (SELECT version FROM autonomy_project_versions WHERE project_id=r.project_id ORDER BY version DESC LIMIT 1) v ON true WHERE r.run_id=%s",
                               (run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            d = dict(row) if isinstance(row, dict) else None
            if d is None:
                names = [c.name for c in conn.execute("SELECT * FROM autonomy_runs LIMIT 0").description]
                d = dict(zip(names, row))
        self.authorize(principal_id, d["project_id"], "read")
        return {k: (str(v) if k.endswith("_id") and v is not None else v) for k,v in d.items()}

    def list_runs(self, principal_id: str, **filters: Any) -> dict:
        project_id = filters["project_id"]
        self.authorize(principal_id, project_id, "read")
        # Signed cursor is bound to the exact project and filter set.
        limit = filters.get("limit", 50)
        cursor = filters.get("cursor")
        after = self._decode_cursor(cursor, project_id, filters) if cursor else None
        where = ["project_id=%s"]
        values: list[Any] = [project_id]
        for key, col in (("root_run_id", "root_run_id"), ("parent_run_id", "parent_run_id"), ("state", "state")):
            if filters.get(key) is not None:
                where.append(f"{col}=%s"); values.append(filters[key])
        if after:
            where.append("(accepted_at,run_id)>(%s,%s)"); values.extend(after)
        with self.connect() as conn:
            rows = conn.execute("SELECT run_id,task_id,project_id,root_run_id,parent_run_id,native_run_id,native_parent_run_id,state,accepted_at,started_at,finished_at,priority,dispatch_seq,failure,receipt_hash,origin,caller_run_id,spawn_attempt_id FROM autonomy_runs WHERE " + " AND ".join(where) + " ORDER BY accepted_at,run_id LIMIT %s", (*values, limit+1)).fetchall()
        items = [self._row_dict(row) for row in rows[:limit]]
        nxt = self._encode_cursor(project_id, filters, rows[limit]) if len(rows)>limit else None
        return {"items": items, "next_cursor": nxt, "as_of": datetime.now(timezone.utc).isoformat()}

    def get_result(self, principal_id: str, run_id: str, digest: str | None) -> dict:
        with self.connect() as conn:
            row = conn.execute("SELECT project_id,state FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found", "run not found")
            project_id, state = (row["project_id"], row["state"]) if isinstance(row, dict) else row
            self.authorize(principal_id, project_id, "read")
            if digest:
                artifact = conn.execute("SELECT media_type,body FROM autonomy_artifacts WHERE project_id=%s AND digest=%s AND run_id=%s", (project_id,digest,run_id)).fetchone()
                if not artifact:
                    raise GatewayError("not_found", "artifact not found")
                media, body = (artifact["media_type"],artifact["body"]) if isinstance(artifact,dict) else artifact
                return {"digest": digest, "body_b64": base64.b64encode(body).decode(), "media_type": media}
            result = conn.execute("SELECT task_output,receipt_hash FROM autonomy_results WHERE run_id=%s", (run_id,)).fetchone()
        if result:
            output, receipt_hash = (result["task_output"],result["receipt_hash"]) if isinstance(result,dict) else result
            return {"task_output": output, "artifacts": self._artifacts(run_id), "receipt_hash": receipt_hash}
        return {"state": state, "retry_after_ms": 5000}

    def _artifacts(self, run_id: str) -> list[dict]:
        with self.connect() as conn:
            rows = conn.execute("SELECT digest,media_type,metadata FROM autonomy_artifacts WHERE run_id=%s", (run_id,)).fetchall()
        return [self._row_dict(r) for r in rows]

    def checkpoint_project(self, principal_id: str, project_id: str, expected_version: int,
                           checkpoint: dict, open_questions: list[str], next_action: str,
                           state: str, artifact_refs: list[str], request_key: str,
                           authored_by_run: str | None = None) -> dict:
        self.authorize(principal_id, project_id, "checkpoint")
        if state not in {"active", "complete", "blocked"}:
            raise GatewayError("invalid_input", "invalid project state")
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

    def get_project(self, principal_id: str, project_id: str, version: int | None = None) -> dict:
        self.authorize(principal_id, project_id, "read")
        with self.connect() as conn:
            row = conn.execute("SELECT v.* FROM autonomy_project_versions v WHERE v.project_id=%s AND (%s IS NULL OR v.version=%s) ORDER BY v.version DESC LIMIT 1", (project_id,version,version)).fetchone()
        if not row:
            raise GatewayError("not_found", "project version not found")
        return self._row_dict(row)

    def cancel_run(self, principal_id: str, run_id: str, request_key: str) -> dict:
        with self.connect() as conn:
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
                conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) UPDATE autonomy_runs SET admission_closed=true,state=CASE WHEN state IN ('succeeded','partial','blocked','failed','cancelled') THEN state ELSE 'cancelling' END WHERE run_id IN (SELECT run_id FROM tree)",(run_id,))
                conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('cancel_run',%s,%s) ON CONFLICT(kind,entity_id) DO NOTHING",(run_id,json.dumps({"run_id":run_id})))
            response={"run_id":run_id,"requested_at":requested_at,"applied_at":None}
            conn.execute("INSERT INTO autonomy_commands(principal_id,operation,request_key,payload_hash,run_id,binding_state,response) VALUES(%s,'cancel_run',%s,%s,%s,'accepted',%s)",(principal_id,request_key,payload_hash,run_id,json.dumps(response)))
            return response

    def disable_schedule(self, principal_id: str, schedule_id: str, request_key: str) -> dict:
        with self.connect() as conn:
            row=conn.execute("SELECT project_id FROM autonomy_schedules WHERE schedule_id=%s FOR UPDATE",(schedule_id,)).fetchone()
            if not row: raise GatewayError("not_found","schedule not found")
            project_id=row["project_id"] if isinstance(row,dict) else row[0]
            self.authorize(principal_id,project_id,"schedule")
            payload_hash=canonical_hash({"schedule_id":schedule_id})
            self._lock_command(conn,principal_id,"disable_schedule",request_key)
            prior=self._command(conn,principal_id,"disable_schedule",request_key,payload_hash)
            if prior is not None: return prior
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
            self._lock_command(conn,principal_id,"schedule_task",request_key)
            _,version=self._active_project(conn,project_id)
            existing = conn.execute("SELECT schedule_id,native_trigger_id,enabled,next_fire_at,task_template,when_spec,project_id,persona FROM autonomy_schedules WHERE principal_id=%s AND request_key=%s FOR UPDATE", (principal_id,request_key)).fetchone()
            if existing:
                vals = list(existing.values()) if isinstance(existing,dict) else list(existing)
                sid,trigger,enabled,next_fire,old_task,old_when,old_project,old_persona=vals
                if old_task != payload["task"] or old_when != when or old_project!=project_id or old_persona!=persona:
                    raise GatewayError("conflict","schedule request_key reused with changed arguments")
                if trigger:
                    return {"schedule_id":str(sid),"native_trigger_id":trigger,"enabled":enabled,"next_fire_at":next_fire}
                schedule_id=sid
                conn.execute("INSERT INTO autonomy_tasks(task_id,project_id,parent_task_id,persona,canonical_input,canonical_input_hash) VALUES(%s,%s,NULL,%s,%s,%s) ON CONFLICT(task_id) DO NOTHING",
                             (task.task_id,project_id,persona,json.dumps(payload["task"]),canonical_hash(payload["task"])))
            if not existing:
                conn.execute("INSERT INTO autonomy_schedules(schedule_id,project_id,project_version_read,principal_id,task_template,persona,when_spec,request_key) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)", (schedule_id,project_id,version,principal_id,json.dumps(payload["task"]),persona,json.dumps(when),request_key))
                conn.execute("INSERT INTO autonomy_outbox(kind,entity_id,payload) VALUES('schedule',%s,%s)", (str(schedule_id),json.dumps({"schedule_id":str(schedule_id),**payload})))
        # Outbox dispatcher calls the native scheduler, then records exact trigger metadata.
        return {"schedule_id":str(schedule_id),"native_trigger_id":None,"enabled":True,"next_fire_at":None}

    def get_metrics(self, principal_id: str, **filters: Any) -> dict:
        from .autonomy_metrics import aggregate_usage

        project_id = filters["project_id"]
        self.authorize(principal_id, project_id, "metrics")
        where=["u.project_id=%s"]; params:[Any]=[project_id]
        for key in ("run_id","task_id","model","provider"):
            if filters.get(key) is not None:
                where.append(f"u.{key}=%s"); params.append(filters[key])
        with self.connect() as conn:
            usage_rows=conn.execute("SELECT u.* FROM autonomy_usage u WHERE " + " AND ".join(where) + " ORDER BY u.observed_at,u.invocation_id",params).fetchall()
            run_rows=conn.execute("SELECT run_id,task_id,project_id,state,started_at,finished_at FROM autonomy_runs WHERE project_id=%s" + (" AND run_id=%s" if filters.get("run_id") else "") + (" AND task_id=%s" if filters.get("task_id") else ""),
                                  tuple([project_id]+([filters["run_id"]] if filters.get("run_id") else [])+([filters["task_id"]] if filters.get("task_id") else []))).fetchall()
            attempts=conn.execute("SELECT a.* FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id) WHERE r.project_id=%s" + (" AND a.run_id=%s" if filters.get("run_id") else "") + (" AND a.run_id IN (SELECT run_id FROM autonomy_runs WHERE task_id=%s)" if filters.get("task_id") else ""),
                                  tuple([project_id]+([filters["run_id"]] if filters.get("run_id") else [])+([filters["task_id"]] if filters.get("task_id") else []))).fetchall()
        raw=[self._row_dict(row) for row in usage_rows]
        for item in raw:
            for key in ("tokens_in","tokens_out","cost_usd","quota"):
                if isinstance(item.get(key),str): item[key]=json.loads(item[key])
        if "group_by" in filters:
            try: groups=aggregate_usage(raw,filters.get("group_by") or [])
            except ValueError as exc: raise GatewayError("invalid_input",str(exc)) from exc
            return {"groups":groups}
        by_attempt: dict[str,list[dict]]={}
        for row in raw: by_attempt.setdefault(str(row["attempt_id"]),[]).append(row)
        attempt_items=[]
        for row in map(self._row_dict,attempts):
            duration=self._elapsed(row.get("started_at"),row.get("finished_at"))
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
                         "state":row["state"],"duration_ms":self._elapsed(row.get("started_at"),row.get("finished_at")),
                         "attempts":by_run.get(rid,[])})
        return {"runs":runs}

    @staticmethod
    def _elapsed(start: Any, end: Any) -> dict:
        if start is None or end is None:
            reason="not_started" if start is None else "incomplete"
            return {"value":None,"unavailable":True,"reason":reason}
        return {"value":max(0,int((end-start).total_seconds()*1000)),"unavailable":False,"source":"postgres timestamps"}

    def start_attempt(self, attempt: dict) -> None:
        """Idempotently record trusted worker attempt metadata before provider start."""
        with self.connect() as conn:
            conn.execute("INSERT INTO autonomy_attempts(attempt_id,run_id,turn,attempt_no,native_activity_id,observed_profile,hydration_mode,sandbox_id,provider_session_id,requested_route,effective_route,started_at,cleanup_state,provider_started,provider_kind,effective_route_verified) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(run_id,turn,attempt_no) DO NOTHING",
                (attempt["attempt_id"],attempt["run_id"],attempt["turn"],attempt["attempt_no"],attempt.get("native_activity_id"),attempt.get("observed_profile"),attempt.get("hydration_mode"),attempt.get("sandbox_id"),attempt.get("provider_session_id"),attempt.get("requested_route"),attempt.get("effective_route"),attempt.get("started_at"),attempt.get("cleanup_state","active"),attempt.get("provider_started",False),attempt.get("provider_kind"),attempt.get("effective_route_verified",False)))

    def finish_attempt(self, attempt_id: str, *, finished_at: Any, cleanup_state: str,
                       receipt_hash: str | None, domain_status: str | None,
                       failure_code: str | None = None, failure_detail: str | None = None) -> None:
        with self.connect() as conn:
            conn.execute("UPDATE autonomy_attempts SET finished_at=%s,cleanup_state=%s,receipt_hash=%s,domain_status=%s,failure_code=%s,failure_detail=%s WHERE attempt_id=%s",
                         (finished_at,cleanup_state,receipt_hash,domain_status,failure_code,failure_detail,attempt_id))

    def dispatch_outbox_once(self, outbox_id: int | None = None) -> bool:
        """Bind one durable outbox record to Hatchet; ambiguous starts are fenced."""
        if self.native_adapter is None:
            raise GatewayError("unavailable", "native Hatchet adapter is not configured")
        with self.connect() as conn:
            query="SELECT id,kind,entity_id,payload FROM autonomy_outbox WHERE state='pending'"
            params=()
            if outbox_id is not None:
                query+=" AND id=%s"; params=(outbox_id,)
            query+=" ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
            row = conn.execute(query,params).fetchone()
            if not row:
                return False
            data = self._row_dict(row)
            conn.execute("UPDATE autonomy_outbox SET state='dispatching',attempts=attempts+1 WHERE id=%s", (data["id"],))
        try:
            payload = data["payload"] if isinstance(data["payload"],dict) else json.loads(data["payload"])
            if data["kind"] == "root_run":
                binding = self.native_adapter.start_root(
                    logical_run_id=data["entity_id"], input_envelope=payload,
                    idempotency_key=f"autonomy-root:{data['entity_id']}")
                native_id = str(binding["native_run_id"])
                with self.connect() as conn:
                    conn.execute("UPDATE autonomy_runs SET native_run_id=%s,state='queued' WHERE run_id=%s AND native_run_id IS NULL",
                                 (native_id,data["entity_id"]))
                    conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE id=%s", (data["id"],))
                    conn.execute("UPDATE autonomy_commands SET binding_state='bound' WHERE run_id=%s", (data["entity_id"],))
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
                with self.connect() as conn:
                    conn.execute("UPDATE autonomy_schedules SET native_trigger_id=%s,next_fire_at=%s WHERE schedule_id=%s",
                                 (str(binding["native_trigger_id"]),binding.get("next_fire_at"),data["entity_id"]))
                    conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE id=%s", (data["id"],))
            elif data["kind"] == "cancel_run":
                with self.connect() as conn:
                    run=conn.execute("SELECT native_run_id FROM autonomy_runs WHERE run_id=%s",(data["entity_id"],)).fetchone()
                native=run["native_run_id"] if isinstance(run,dict) else run[0]
                result=self.native_adapter.cancel_subtree(run_id=data["entity_id"],native_run_id=native,
                    idempotency_key=f"autonomy-cancel:{data['entity_id']}")
                with self.connect() as conn:
                    state="cancelled" if result.get("cleanup_proven") else "cancelling"
                    conn.execute("WITH RECURSIVE tree(run_id) AS (SELECT %s::uuid UNION ALL SELECT c.run_id FROM autonomy_runs c JOIN tree p ON c.parent_run_id=p.run_id) UPDATE autonomy_runs SET state=CASE WHEN state IN ('succeeded','partial','blocked','failed') THEN state ELSE %s END,finished_at=CASE WHEN %s='cancelled' THEN now() ELSE finished_at END WHERE run_id IN (SELECT run_id FROM tree)",(data["entity_id"],state,state))
                    conn.execute("UPDATE autonomy_outbox SET state=%s,bound_at=CASE WHEN %s THEN now() ELSE NULL END WHERE id=%s",("bound" if state=="cancelled" else "uncertain",state=="cancelled",data["id"]))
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
                conn.execute("UPDATE autonomy_outbox SET state='uncertain',last_error=%s WHERE id=%s",
                             (type(exc).__name__,data["id"]))
                if data["kind"] == "root_run":
                    conn.execute("UPDATE autonomy_runs SET state='uncertain',failure=%s WHERE run_id=%s",
                                 (json.dumps({"phase":"native_binding","code":"indeterminate","detail":"engine acknowledgement was not confirmed"}),data["entity_id"]))
                    conn.execute("UPDATE autonomy_commands SET binding_state='uncertain' WHERE run_id=%s", (data["entity_id"],))
                elif data["kind"] in {"cancel_run","disable_schedule","schedule"}:
                    conn.execute("UPDATE autonomy_outbox SET state='uncertain' WHERE id=%s",(data["id"],))
            return True
        return True

    def reconcile_root_binding(self, run_id: str, native_run_id: str) -> None:
        """Authorized reconciliation hook after querying Hatchet by stable child key."""
        with self.connect() as conn:
            row = conn.execute("SELECT state,native_run_id FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found","run not found")
            state, existing = (row["state"],row["native_run_id"]) if isinstance(row,dict) else row
            if existing and existing != native_run_id:
                raise GatewayError("conflict","logical run already has a different native binding")
            if state not in {"uncertain","accepted","queued"}:
                raise GatewayError("conflict","run is not eligible for binding reconciliation")
            conn.execute("UPDATE autonomy_runs SET native_run_id=%s,state='queued' WHERE run_id=%s",(native_run_id,run_id))
            conn.execute("UPDATE autonomy_outbox SET state='bound',bound_at=now() WHERE kind='root_run' AND entity_id=%s",(run_id,))
            conn.execute("UPDATE autonomy_commands SET binding_state='bound' WHERE run_id=%s",(run_id,))

    def record_native_status(self, run_id: str, native_run_id: str, state: str,
                             *, started_at: Any = None, finished_at: Any = None,
                             dispatch_seq: int | None = None, failure: dict | None = None) -> None:
        if state not in {"accepted","queued","running","waiting","succeeded","partial","blocked","failed","cancelling","cancelled","uncertain"}:
            raise GatewayError("invalid_input","unsupported run state")
        with self.connect() as conn:
            cur = conn.execute("UPDATE autonomy_runs SET state=%s,started_at=COALESCE(started_at,%s),finished_at=%s,dispatch_seq=COALESCE(dispatch_seq,%s),failure=%s WHERE run_id=%s AND native_run_id=%s",
                               (state,started_at,finished_at,dispatch_seq,json.dumps(failure) if failure else None,run_id,native_run_id))
            if getattr(cur,"rowcount",1) != 1:
                raise GatewayError("conflict","native binding does not match logical run")

    def commit_result(self, run_id: str, task_output: dict, receipt: dict,
                      artifacts: list[dict] = ()) -> str:
        """Persist validated terminal output, receipt and artifact bytes atomically."""
        receipt_hash = canonical_hash(receipt)
        with self.connect() as conn:
            row = conn.execute("SELECT project_id,state,task_id FROM autonomy_runs WHERE run_id=%s FOR UPDATE",(run_id,)).fetchone()
            if not row:
                raise GatewayError("not_found","run not found")
            project_id,state,task_id=(row["project_id"],row["state"],row["task_id"]) if isinstance(row,dict) else row
            if state in {"succeeded","partial","blocked","failed","cancelled"}:
                old=conn.execute("SELECT receipt_hash FROM autonomy_results WHERE run_id=%s",(run_id,)).fetchone()
                if old and (old["receipt_hash"] if isinstance(old,dict) else old[0]) == receipt_hash:
                    return receipt_hash
                raise GatewayError("conflict","terminal receipt is immutable")
            if task_output.get("task_id") != task_id:
                raise GatewayError("invalid_input","TaskOutput task_id does not match admitted TaskInput")
            for item in artifacts:
                body=item["body"]
                if isinstance(body,str): body=body.encode("utf-8")
                if len(body)>self.artifact_limit: raise GatewayError("invalid_input","artifact exceeds size limit")
                digest=hashlib.sha256(body).hexdigest()
                if item.get("digest",digest)!=digest: raise GatewayError("invalid_input","artifact digest mismatch")
                conn.execute("INSERT INTO autonomy_artifacts(project_id,digest,run_id,media_type,body,metadata) VALUES(%s,%s,%s,%s,%s,%s)",
                             (project_id,digest,run_id,item.get("media_type","text/plain; charset=utf-8"),body,json.dumps(item.get("metadata",{}))))
            conn.execute("INSERT INTO autonomy_results(run_id,task_output,receipt_hash,receipt) VALUES(%s,%s,%s,%s)",
                         (run_id,json.dumps(task_output),receipt_hash,json.dumps(receipt)))
            terminal = task_output.get("status","failed")
            state_map={"done":"succeeded","partial":"partial","blocked":"blocked","failed":"failed"}
            state=state_map.get(terminal)
            if not state: raise GatewayError("invalid_input","unsupported TaskOutput status")
            conn.execute("UPDATE autonomy_runs SET state=%s,finished_at=now(),receipt_hash=%s WHERE run_id=%s",(state,receipt_hash,run_id))
        return receipt_hash

    def append_attempt_usage(self, attempt: dict, invocations: list[dict]) -> None:
        """Append receipt-bound usage rows; exact replay is idempotent, conflicts fail."""
        with self.connect() as conn:
            for call in invocations:
                row={**call,"attempt_id":attempt["attempt_id"],"run_id":attempt["run_id"],"task_id":attempt["task_id"],"project_id":attempt["project_id"]}
                fields=("invocation_id","attempt_id","run_id","task_id","project_id","provider","model","observed_at","tokens_in","tokens_out","cost_usd","quota","evidence_hash","source","price_version")
                vals=[row.get(k) for k in fields]
                old=conn.execute("SELECT invocation_id,attempt_id,run_id,task_id,project_id,provider,model,observed_at,tokens_in,tokens_out,cost_usd,quota,evidence_hash,source,price_version FROM autonomy_usage WHERE invocation_id=%s FOR UPDATE",(row["invocation_id"],)).fetchone()
                if old:
                    def normalize(value: Any) -> Any:
                        if isinstance(value,uuid.UUID): return str(value)
                        if isinstance(value,datetime): return value.isoformat()
                        return value
                    before=tuple(normalize(old[k]) for k in fields) if isinstance(old,dict) else tuple(old)
                    after=tuple(normalize(value) for value in vals)
                    if isinstance(after[7],str):
                        try: after=(*after[:7],datetime.fromisoformat(after[7].replace("Z","+00:00")).isoformat(),*after[8:])
                        except ValueError: pass
                    if before!=after: raise GatewayError("conflict","invocation ID replay conflicts with immutable usage")
                    continue
                conn.execute("INSERT INTO autonomy_usage(invocation_id,attempt_id,run_id,task_id,project_id,provider,model,observed_at,tokens_in,tokens_out,cost_usd,quota,evidence_hash,source,price_version) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",tuple(json.dumps(v) if i in {8,9,10,11} else v for i,v in enumerate(vals)))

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

    def _encode_cursor(self, project_id: str, filters: dict, row: Any) -> str:
        values = list(row.values()) if isinstance(row,dict) else list(row)
        # accepted_at,run_id are the first selected fields in our page row.
        payload = {"project_id":project_id,"filters":{k:filters.get(k) for k in ("root_run_id","parent_run_id","state")},"accepted_at":values[8].isoformat(),"run_id":str(values[0])}
        raw=json.dumps(payload,sort_keys=True,separators=(",",":")).encode(); mac=hmac.new(self._cursor_key(),raw,hashlib.sha256).digest()
        return base64.urlsafe_b64encode(raw+mac).decode().rstrip("=")

    def _decode_cursor(self, token: str, project_id: str, filters: dict) -> tuple[str,str]:
        try:
            rawmac=base64.urlsafe_b64decode(token+"="*((4-len(token)%4)%4)); raw,mac=rawmac[:-32],rawmac[-32:]
            if not hmac.compare_digest(mac,hmac.new(self._cursor_key(),raw,hashlib.sha256).digest()): raise ValueError
            data=json.loads(raw)
            if data["project_id"]!=project_id or data["filters"]!={k:filters.get(k) for k in ("root_run_id","parent_run_id","state")}: raise ValueError
            return datetime.fromisoformat(data["accepted_at"]),data["run_id"]
        except Exception as exc:
            raise GatewayError("invalid_input","cursor is invalid or scoped to different filters") from exc
