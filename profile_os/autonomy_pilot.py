"""Private, isolated Autonomy gateway entrypoint.

This process binds the operator MCP, turn broker MCP and worker RPC to one
PostgreSQL service instance. Database-owner credentials are used only by the
explicit schema command; the HTTP process reads through the app role.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any
import ssl
import urllib.error
import urllib.request

from pydantic import BaseModel, ConfigDict, Field

from .autonomy_native_hatchet import PinnedHatchetAdapter, SCHEDULE_ENTRY_WORKFLOW
from .autonomy_runtime import create_isolated_gateway_app
from .autonomy_store import PostgresAutonomyService
from .autonomy_worker_http import WorkerGrant
from .autonomy_catalog import PUBLIC_CATALOG_SHA256, load_public_companion_catalog


COORDINATOR_WORKFLOW_NAME = "autonomy-coordinator-v1"
PILOT_PORT = 30889
AT_TRACE_PROJECT_NAME="autonomy_at_trace_v1"
AT_TRACE_PROJECT_PURPOSE=("Exclusive isolated AT-TRACE acceptance project. Trace retains all creative choices; do not pre-expand roles or stages.")
AT_TRACE_OBJECTIVE={"brief":"Complete one new short two-voice audio-scene commission under the Autonomy V1 acceptance contract.",
    "objective":"Trace directs the original work; performer, editor and evaluator decisions remain independent and evidence-backed.",
    "state":"active"}
LEGAL_PROFILE_MODES=frozenset({"conversation","editor","actor","workbench"})
DEFAULT_ROLE_MODES={"trace":"conversation","rook":"conversation","noctambulo":"conversation",
    "cobre":"editor","rita":"editor","faro":"editor"}
_ORCHESTRATION_FIXTURE_PROJECT = "autonomy_orchestration_fixture_v1"
_Q1_ROOT_OBJECTIVE = "Q1 fixture node A"
_Q1_ROOT_CONTEXT = "Fixed deterministic provider-free Q1 qualification fixture."


def bootstrap_canonical_project(project_registry:Any,catalog_path:str|Path,*,
        project_name: str | None = None, purpose: str | None = None,
        creator: str | None = None, trusted_profile_modes: dict[str, str] | None = None) -> dict[str,Any]:
    """Create/read the exclusive isolated project through canonical Projects APIs."""
    project_name = AT_TRACE_PROJECT_NAME if project_name is None else project_name.strip()
    purpose = AT_TRACE_PROJECT_PURPOSE if purpose is None else purpose.strip()
    creator = "trace" if creator is None else creator.strip()
    if (not project_name.startswith("autonomy_") or not project_name or len(project_name) > 64
            or any(ch not in "abcdefghijklmnopqrstuvwxyz0123456789_" for ch in project_name)):
        raise ValueError("isolated pilot project names must use the autonomy_ prefix")
    if not purpose or not creator:
        raise ValueError("isolated pilot project purpose and creator are required")
    try: catalog=load_public_companion_catalog(catalog_path)
    except (OSError,ValueError,json.JSONDecodeError) as exc:
        raise RuntimeError("public Companion identity catalog is not approved") from exc
    items=catalog.get("items")
    identities={item["id"]:item for item in items}
    if len(identities)!=21 or "trace" not in identities or {"system_notifier","tool_probe"}&set(identities):
        raise RuntimeError("public catalog has duplicate, missing, or non-companion identities")
    if trusted_profile_modes is not None:
        if not isinstance(trusted_profile_modes, dict):
            raise ValueError("trusted profile modes must be a mapping")
        if set(trusted_profile_modes) - set(identities):
            raise ValueError("trusted profile modes may name approved catalog identities only")
        if any(mode not in LEGAL_PROFILE_MODES for mode in trusted_profile_modes.values()):
            raise ValueError("trusted profile modes contain an unsupported invocation mode")
    if creator not in identities:
        raise ValueError("project creator must be an approved public Companion identity")
    for item in items:
        profile_id=item["id"]
        existing=project_registry.db.execute("SELECT display_name,description,signature,profile_kind FROM profiles WHERE id=?",(profile_id,)).fetchone()
        if existing:
            if (existing["display_name"],existing["description"],existing["signature"],existing["profile_kind"])!=(
                    item["display_name"],item["lane"],item["signature"],"companion"):
                raise RuntimeError("isolated profile identity differs from approved public catalog")
        else:
            # Registry identities deliberately have no canonical prompts or
            # memory. Real content is fetched by trusted live Companions MCP.
            project_registry.store.create_profile(profile_id,item["display_name"],"","",
                description=item["lane"],signature=item["signature"],profile_kind="companion")
    schema={"fields":{"brief":{"type":"string"},"objective":{"type":"string"},
        "state":{"type":"string"}}}
    objective = AT_TRACE_OBJECTIVE if (
        project_name == AT_TRACE_PROJECT_NAME and purpose == AT_TRACE_PROJECT_PURPOSE and creator == "trace"
    ) else {"brief": purpose, "objective": purpose, "state": "active"}
    existing=project_registry.db.execute("SELECT id,purpose,status,schema,created_by_profile_id FROM projects WHERE name=?",(project_name,)).fetchone()
    if not existing:
        proposed=project_registry.propose_create(creator,project_name,purpose,schema)
        project_id=proposed["id"]
        existing=project_registry.db.execute("SELECT id,purpose,status,schema,created_by_profile_id FROM projects WHERE id=?",(project_id,)).fetchone()
    else:
        project_id=existing["id"]
    persisted_schema=json.loads(existing["schema"])
    if (existing["purpose"]!=purpose or persisted_schema!=schema
            or existing["created_by_profile_id"]!=creator):
        raise RuntimeError("canonical pilot project name is already assigned to different project content")
    if existing["status"]=="pending":
        project_registry.approve_create(project_id)
    elif existing["status"]!="active":
        raise RuntimeError("canonical AT-TRACE project is not active")
    current=project_registry.get(project_id)
    member_ids={item["profile_id"] for item in current["members"]}
    if member_ids-set(identities):
        raise RuntimeError("canonical AT-TRACE project has membership outside the public Companion catalog")
    for profile_id in sorted(set(identities)-member_ids):
        project_registry.approve_join(profile_id,project_id)
    record_rows=project_registry.db.execute("SELECT data FROM project_records WHERE project_id=?",(project_id,)).fetchall()
    records=[json.loads(row["data"]) for row in record_rows]
    if not records:
        project_registry.add_record(creator,project_id,objective)
    elif records.count(objective)!=1:
        raise RuntimeError("canonical pilot objective is absent or ambiguous")
    existing=project_registry.db.execute("SELECT id,purpose,status FROM projects WHERE id=?",(project_id,)).fetchone()
    project=project_registry.get(existing["id"])
    member_ids={item["profile_id"] for item in project["members"]}
    record_rows=project_registry.db.execute("SELECT data FROM project_records WHERE project_id=?",(project["id"],)).fetchall()
    records=[json.loads(row["data"]) for row in record_rows]
    if (existing["status"]!="active" or existing["purpose"]!=purpose
            or project["schema"]!=schema or member_ids!=set(identities)
            or records.count(objective)!=1):
        raise RuntimeError("existing canonical pilot project differs from approved objective or membership")
    if trusted_profile_modes is not None:
        if set(trusted_profile_modes) - member_ids:
            raise ValueError("trusted profile modes may name approved project members only")
    return project


class _ResultRef(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    run_id: str
    digest: str = Field(pattern=r"^[0-9a-f]{64}$")


class CoordinatorInput(BaseModel):
    """Pinned opaque schema matching the coordinator workflow's wire contract."""
    model_config = ConfigDict(extra="forbid", strict=True)
    project_id: str
    task_id: str
    run_id: str
    root_run_id: str
    parent_run_id: str | None = None
    deadline_at: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}T.*(?:Z|\+00:00)$")
    depth: int = Field(default=0, ge=0, le=4)
    turn: int = Field(default=0, ge=0, le=64)
    result_refs: list[_ResultRef] = Field(default_factory=list)


class PrivateCloseoutAdapter:
    """Authenticated metadata-only client to the Yoga canonical closeout service."""
    EXPECTED_URL="https://127.0.0.1:30990"

    def __init__(self, url:str, token:str, ca_file:str, timeout:float=130.0):
        if url.rstrip("/")!=self.EXPECTED_URL:
            raise RuntimeError("canonical closeout URL must use the private loopback tunnel")
        self.url=self.EXPECTED_URL
        self.token=token
        self.context=ssl.create_default_context(cafile=ca_file)
        self.timeout=timeout

    @classmethod
    def from_env(cls):
        url=os.environ.get("AUTONOMY_METADATA_URL","").strip()
        token=os.environ.get("AUTONOMY_METADATA_TOKEN","").strip()
        ca_file=os.environ.get("AUTONOMY_METADATA_CA_FILE","").strip()
        if not url or not token or not ca_file or not Path(ca_file).is_file():
            raise RuntimeError("private canonical closeout service credentials and CA are required")
        return cls(url,token,ca_file)

    def _post(self,path:str,payload:dict[str,Any])->dict[str,Any]:
        if path not in {"/v1/closeout/prepare","/v1/closeout/commit"}:
            raise ValueError("unsupported private metadata operation")
        request=urllib.request.Request(self.url+path,
            data=json.dumps(payload,ensure_ascii=False,separators=(",",":")).encode(),
            headers={"Authorization":"Bearer "+self.token,"Content-Type":"application/json"},method="POST")
        try:
            with urllib.request.urlopen(request,context=self.context,timeout=self.timeout) as response:
                result=json.loads(response.read(256_000))
        except urllib.error.HTTPError as exc:
            # Never include response bodies or credentials in logs or client errors.
            if exc.code==403: raise GatewayError("forbidden","canonical closeout service denied the operation") from exc
            if exc.code==409: raise GatewayError("indeterminate","canonical closeout operation requires reconciliation") from exc
            if exc.code==503: raise GatewayError("unavailable","canonical closeout service is unavailable") from exc
            raise GatewayError("unavailable","canonical closeout service rejected the operation") from exc
        except (urllib.error.URLError,TimeoutError,ssl.SSLError,ValueError) as exc:
            raise GatewayError("indeterminate","canonical closeout service response is unknown") from exc
        if not isinstance(result,dict):
            raise GatewayError("indeterminate","canonical closeout service returned an invalid response")
        return result

    def prepare(self,*,operation_id:str,profile_id:str,category:str)->dict[str,Any]:
        return self._post("/v1/closeout/prepare",{"operation_id":operation_id,
            "profile_id":profile_id,"category":category})

    def commit(self,*,operation_id:str,profile_id:str,category:str,closeout:dict,
               payload_hash:str)->dict[str,Any]:
        # payload_hash is validated and persisted locally; the private service
        # idempotency journal hashes the complete canonical request itself.
        del payload_hash
        return self._post("/v1/closeout/commit",{"operation_id":operation_id,
            "profile_id":profile_id,"category":category,"closeout":closeout})


def _insert_source_path() -> Path:
    source = os.environ.get("AUTONOMY_EXECUTOR_SOURCE", "").strip()
    if not source:
        raise RuntimeError("AUTONOMY_EXECUTOR_SOURCE is required")
    root = Path(source).resolve(strict=True)
    if not (root / "io_models.py").is_file() or not (root / "vendor/task-system-executor/executor_slice_01/contracts.py").is_file():
        raise RuntimeError("the pinned task executor source is incomplete")
    for path in (root, root / "vendor/task-system-executor"):
        if str(path) not in sys.path:
            # Keep the executor source behind stdlib and installed packages.
            # Its repository has a top-level `queue.py`; putting it first
            # would shadow Python's standard-library queue module.
            sys.path.append(str(path))
    return root


def _canonical_models() -> tuple[Any, Any]:
    _insert_source_path()
    from io_models import TaskInput, TaskOutput
    return TaskInput, TaskOutput


def _hatchet_client():
    from importlib.metadata import version
    if version("hatchet-sdk") != "1.46.0":
        raise RuntimeError("the isolated gateway requires qualified hatchet-sdk==1.46.0")
    from hatchet_sdk import Hatchet
    from hatchet_sdk.config import ClientConfig, ClientTLSConfig

    def required(name: str) -> str:
        value=os.environ.get(name, "").strip()
        if not value:
            raise RuntimeError(f"{name} is required")
        return value

    token=required("AUTONOMY_CONTROL_HATCHET_TOKEN")
    config=ClientConfig(token=token,
        host_port=required("AUTONOMY_CONTROL_HATCHET_HOST_PORT"),
        server_url=required("AUTONOMY_CONTROL_HATCHET_SERVER_URL"),
        tls_config=ClientTLSConfig(strategy="tls",
            root_ca_file=required("AUTONOMY_CONTROL_HATCHET_CA_FILE"),
            server_name=required("AUTONOMY_CONTROL_HATCHET_SERVER_NAME")))
    return Hatchet(config=config)


def _worker_grants(settings: Any) -> dict[tuple[str,str], WorkerGrant]:
    raw=os.environ.get("AUTONOMY_WORKER_GRANTS_JSON", "")
    try: rows=json.loads(raw)
    except ValueError as exc: raise RuntimeError("AUTONOMY_WORKER_GRANTS_JSON is invalid") from exc
    if not isinstance(rows,list) or not rows:
        raise RuntimeError("AUTONOMY_WORKER_GRANTS_JSON must contain explicit grants")
    bindings={(item.route,item.worker_id) for item in settings.queue_workers}
    result={}
    for item in rows:
        required={"route","worker_id","environment","principal_id","project_ids","operations"}
        if not isinstance(item,dict) or set(item)!=required:
            raise RuntimeError("each worker grant must provide an exact route, identity, project and operation scope")
        key=(item["route"],item["worker_id"])
        if key not in bindings or key in result:
            raise RuntimeError("worker grant has no unique existing Companions worker binding")
        result[key]=WorkerGrant(item["environment"],item["principal_id"],
            frozenset(item["project_ids"]),frozenset(item["operations"]))
    if set(result)!=bindings:
        raise RuntimeError("every private worker binding needs one explicit Autonomy scope grant")
    return result


def _native_ack_fault_scope(service: PostgresAutonomyService, project_id: str, task_id: str) -> bool:
    # Version 1 is seeded from the approved canonical project, before any task
    # can author checkpoints. Read the immutable task actually admitted to it.
    with service.connect() as conn:
        row = conn.execute("""
            SELECT 1 FROM autonomy_projects p
            JOIN autonomy_project_versions v USING (project_id)
            JOIN autonomy_tasks t USING (project_id)
            WHERE p.project_id=%s AND t.task_id=%s
              AND p.active AND p.environment='pilot'
              AND v.version=1 AND v.authored_by_run IS NULL
              AND v.checkpoint->>'canonical_project_name'=%s
              AND t.parent_task_id IS NULL AND t.canonical_input->>'task_id'=t.task_id
              AND t.canonical_input->>'objective'=%s AND t.canonical_input->'context'=%s::jsonb
              AND t.canonical_input->'allowed_actions'='[]'::jsonb
        """, (project_id, task_id, _ORCHESTRATION_FIXTURE_PROJECT,
              _Q1_ROOT_OBJECTIVE, json.dumps([_Q1_ROOT_CONTEXT]))).fetchone()
    return row is not None


def build_isolated_pilot(*, service: PostgresAutonomyService, hatchet: Any,
        canonical_task_model: Any, canonical_output_model: Any, settings: Any,
        worker_grants: dict, start_outbox_dispatcher: bool = True,
        native_ack_fault_file: Path | None = None):
    """Construct the isolated app using one service for all three HTTP surfaces."""
    coordinator=hatchet.workflow(name=COORDINATOR_WORKFLOW_NAME,input_validator=CoordinatorInput)
    native=PinnedHatchetAdapter(hatchet,coordinator,CoordinatorInput,
        schedule_entry_name=SCHEDULE_ENTRY_WORKFLOW,
        cleanup_verifier=service.verify_subtree_cleanup)
    if native_ack_fault_file is not None:
        from .autonomy_native_ack_fault import install_native_ack_fault
        install_native_ack_fault(native, fault_file=native_ack_fault_file,
            namespace=native_ack_fault_file.parent,
            scope_check=lambda project_id, task_id: _native_ack_fault_scope(service, project_id, task_id))
    service.native_adapter=native
    # Status observation is bounded and read-only; it is deliberately wired
    # to the same configured Hatchet client used by the isolated pilot.
    from .autonomy_status import NativeStatusObserver
    service.status_observer=NativeStatusObserver(hatchet)
    app=create_isolated_gateway_app(service=service,canonical_task_model=canonical_task_model,
        canonical_output_model=canonical_output_model,settings=settings,worker_grants=worker_grants,
        start_outbox_dispatcher=start_outbox_dispatcher)
    app.state.autonomy_hatchet=hatchet
    return app


def build_from_env():
    """Load only dedicated pilot credentials and fail closed on missing grants."""
    _canonical_models()
    from .mcp_server import MCPSettings
    settings=MCPSettings.from_env()
    if not settings.auth_required:
        raise RuntimeError("MCP_AUTH_REQUIRED must remain true for the private pilot")
    operators={caller.owner for caller in settings.queue_callers}
    admin=os.environ.get("AUTONOMY_PILOT_ADMIN_PRINCIPAL", "").strip()
    observer=os.environ.get("AUTONOMY_PILOT_OBSERVER_PRINCIPAL", "").strip()
    if not admin or not observer or admin==observer or {admin,observer}-operators:
        raise RuntimeError("separate operator and read-only observer auth principals are required")
    task_model,output_model=_canonical_models()
    service=PostgresAutonomyService.from_env(canonical_task_model=task_model,
        canonical_output_model=output_model)
    service.closeout_adapter=PrivateCloseoutAdapter.from_env()
    grants=_worker_grants(settings)
    hatchet=_hatchet_client()
    fault_file=os.environ.get("AUTONOMY_PILOT_NATIVE_ACK_FAULT_FILE", "").strip()
    return build_isolated_pilot(service=service,hatchet=hatchet,
        canonical_task_model=task_model,canonical_output_model=output_model,
        settings=settings,worker_grants=grants,
        native_ack_fault_file=Path(fault_file) if fault_file else None)


def build_schedule_worker_from_env():
    task_model,_=_canonical_models()
    from .autonomy_native_hatchet import build_schedule_entry_worker
    service=PostgresAutonomyService.from_env(canonical_task_model=task_model)
    hatchet=_hatchet_client()
    return build_schedule_entry_worker(hatchet,service)[1]


def seed_disposable_project(service: PostgresAutonomyService, *, project_id: str,
        environment: str, admin_principal: str, observer_principal: str,
        model: str, reasoning_effort: str, project_registry: Any,
        trusted_profile_modes: dict[str, str] | None = None) -> None:
    """Seed Autonomy only from an already approved canonical isolated project."""
    if environment != "pilot" or not all((project_id,admin_principal,observer_principal)) or admin_principal==observer_principal:
        raise ValueError("an approved isolated pilot project and distinct principals are required")
    canonical=project_registry.get(project_id)
    if (canonical.get("status")!="active" or not canonical.get("name","").startswith("autonomy_")):
        raise ValueError("Autonomy seed requires an active isolated pilot project")
    members=[entry["profile_id"] for entry in canonical.get("members",[])]
    creator=canonical.get("created_by_profile_id")
    if not members or len(members)!=len(set(members)) or creator not in members:
        raise ValueError("the canonical project must have unique approved membership including its creator")
    placeholders=",".join("?" for _ in members)
    profile_rows=project_registry.db.execute(
        f"SELECT id,profile_kind FROM profiles WHERE id IN ({placeholders})",members).fetchall()
    kinds={row["id"]:row["profile_kind"] for row in profile_rows}
    if set(kinds)!=set(members) or {"system_notifier","tool_probe"}&set(members):
        raise ValueError("canonical membership includes a missing or non-companion profile")
    if any(kind!="companion" for kind in kinds.values()):
        raise ValueError("canonical membership may contain real companions only")
    role_modes = dict(DEFAULT_ROLE_MODES)
    if trusted_profile_modes is not None:
        if not isinstance(trusted_profile_modes, dict) or set(trusted_profile_modes) - set(members):
            raise ValueError("trusted profile modes may name approved project members only")
        if any(mode not in LEGAL_PROFILE_MODES for mode in trusted_profile_modes.values()):
            raise ValueError("trusted profile modes contain an unsupported invocation mode")
        role_modes.update(trusted_profile_modes)
    profile_modes={profile:role_modes.get(profile,"actor") for profile in members}
    checkpoint={"goal":canonical["purpose"],"canonical_project_name":canonical["name"]}
    policy={"default_model":model,"default_reasoning_effort":reasoning_effort,
        "allowed_routes":[{"model":model,"reasoning_effort":reasoning_effort}],
        "profile_modes":profile_modes}
    with service.connect() as conn:
        existing=conn.execute("SELECT environment,objective,route_policy FROM autonomy_projects WHERE project_id=%s",(project_id,)).fetchone()
        version=conn.execute("SELECT objective,checkpoint FROM autonomy_project_versions WHERE project_id=%s AND version=1",(project_id,)).fetchone()
    if existing:
        stored_policy=existing["route_policy"] if isinstance(existing,dict) else existing[2]
        if isinstance(stored_policy,str): stored_policy=json.loads(stored_policy)
        stored_environment=existing["environment"] if isinstance(existing,dict) else existing[0]
        stored_objective=existing["objective"] if isinstance(existing,dict) else existing[1]
        stored_version=version if isinstance(version,dict) else (dict(zip(("objective","checkpoint"),version)) if version else None)
        stored_checkpoint=stored_version["checkpoint"] if stored_version and isinstance(stored_version["checkpoint"],dict) else (json.loads(stored_version["checkpoint"]) if stored_version else None)
        if ((stored_environment,stored_objective,stored_policy)!=(environment,canonical["purpose"],policy)
                or not stored_version or stored_version["objective"]!=canonical["purpose"] or stored_checkpoint!=checkpoint):
            raise RuntimeError("existing Autonomy project seed differs; refusing to overwrite it")
    else:
        service.seed_project(project_id,environment,canonical["purpose"],checkpoint,route_policy=policy)
    service.grant_project(admin_principal,project_id,
        ["submit","spawn","read","metrics","checkpoint","schedule","cancel"],
        members)
    service.grant_project(observer_principal,project_id,["read","metrics"],[])


def main(argv: list[str] | None = None) -> None:
    parser=argparse.ArgumentParser(description="Isolated Autonomy V1 gateway")
    parser.add_argument("command",choices=("bootstrap-schema","seed-project","serve","schedule-worker"))
    args=parser.parse_args(argv)
    if args.command=="bootstrap-schema":
        PostgresAutonomyService.bootstrap_from_owner_env()
        return
    if args.command=="seed-project":
        task_model,output_model=_canonical_models()
        service=PostgresAutonomyService.from_env(canonical_task_model=task_model,
            canonical_output_model=output_model)
        from .projects import Projects
        from .storage import Store
        registry_path=Path(os.environ.get("AUTONOMY_PILOT_PROFILE_REGISTRY_DIR","/var/lib/autonomy-v1/profile-os")).resolve()
        if not registry_path.is_relative_to(Path("/var/lib/autonomy-v1")):
            raise RuntimeError("canonical pilot project registry must remain inside the isolated pilot data root")
        profile_store=Store(registry_path)
        project_registry=Projects(profile_store)
        catalog_path=Path(os.environ.get("AUTONOMY_PILOT_PUBLIC_CATALOG",
            str(Path(__file__).resolve().parent.parent/"ops/autonomy-pilot/companions-public-catalog-20261202.json")))
        configured_project=os.environ.get("AUTONOMY_PILOT_PROJECT_ID","").strip()
        def _json_mapping(name: str) -> dict[str, str] | None:
            raw=os.environ.get(name, "").strip()
            if not raw:
                return None
            try:
                value=json.loads(raw)
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"{name} must contain a JSON object") from exc
            if not isinstance(value, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in value.items()):
                raise RuntimeError(f"{name} must contain a JSON object of strings")
            return value
        project_name=os.environ.get("AUTONOMY_PILOT_PROJECT_NAME", "").strip() or None
        project_purpose=os.environ.get("AUTONOMY_PILOT_PROJECT_PURPOSE", "").strip() or None
        project_creator=os.environ.get("AUTONOMY_PILOT_PROJECT_CREATOR", "").strip() or None
        profile_modes=_json_mapping("AUTONOMY_PILOT_PROFILE_MODES_JSON")
        if profile_modes is None:
            profile_modes=_json_mapping("AUTONOMY_PILOT_ROLE_MODES_JSON")
        canonical_project=bootstrap_canonical_project(project_registry,catalog_path,
            project_name=project_name,purpose=project_purpose,creator=project_creator,
            trusted_profile_modes=profile_modes)
        if configured_project and configured_project!=canonical_project["id"]:
            raise RuntimeError("configured project ID does not match the approved isolated canonical project")
        seed_disposable_project(service,
            project_id=canonical_project["id"],
            environment=os.environ.get("AUTONOMY_PILOT_ENVIRONMENT", ""),
            admin_principal=os.environ.get("AUTONOMY_PILOT_ADMIN_PRINCIPAL", ""),
            observer_principal=os.environ.get("AUTONOMY_PILOT_OBSERVER_PRINCIPAL", ""),
            model=os.environ.get("AUTONOMY_PILOT_MODEL", ""),
            reasoning_effort=os.environ.get("AUTONOMY_PILOT_REASONING_EFFORT", ""),
            project_registry=project_registry, trusted_profile_modes=profile_modes)
        print(json.dumps({"project_id":canonical_project["id"],"canonical_project_name":canonical_project["name"],
            "members":len(canonical_project["members"]),"environment":"pilot"},sort_keys=True))
        return
    if args.command=="schedule-worker":
        build_schedule_worker_from_env().start()
        return
    host=os.environ.get("AUTONOMY_PILOT_BIND", "127.0.0.1")
    port=int(os.environ.get("AUTONOMY_PILOT_PORT", str(PILOT_PORT)))
    cert=os.environ.get("AUTONOMY_PILOT_TLS_CERT", "")
    key=os.environ.get("AUTONOMY_PILOT_TLS_KEY", "")
    if host!="127.0.0.1" or port not in {PILOT_PORT, 30891} or not Path(cert).is_file() or not Path(key).is_file():
        raise RuntimeError("pilot must use private loopback port 30889 (prod) or 30891 (dev) with mounted TLS leaf files")
    app=build_from_env()
    import uvicorn
    uvicorn.run(app,host=host,port=port,ssl_certfile=cert,ssl_keyfile=key,
        access_log=False,proxy_headers=False,server_header=False)


if __name__=="__main__":
    main()
