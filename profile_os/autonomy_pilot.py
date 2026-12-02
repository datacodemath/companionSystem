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


COORDINATOR_WORKFLOW_NAME = "autonomy-coordinator-v1"
PILOT_PORT = 30889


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
    def __init__(self, token:str, ca_file:str, timeout:float=8.0):
        self.url="https://127.0.0.1:30990"
        self.token=token
        self.context=ssl.create_default_context(cafile=ca_file)
        self.timeout=timeout

    @classmethod
    def from_env(cls):
        token=os.environ.get("AUTONOMY_CLOSEOUT_SERVICE_TOKEN","").strip()
        ca_file=os.environ.get("AUTONOMY_CLOSEOUT_CA_FILE","").strip()
        if not token or not ca_file or not Path(ca_file).is_file():
            raise RuntimeError("private canonical closeout service credentials and CA are required")
        return cls(token,ca_file)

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
            sys.path.insert(0, str(path))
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


def build_isolated_pilot(*, service: PostgresAutonomyService, hatchet: Any,
        canonical_task_model: Any, canonical_output_model: Any, settings: Any,
        worker_grants: dict, start_outbox_dispatcher: bool = True):
    """Construct the isolated app using one service for all three HTTP surfaces."""
    coordinator=hatchet.workflow(name=COORDINATOR_WORKFLOW_NAME,input_validator=CoordinatorInput)
    native=PinnedHatchetAdapter(hatchet,coordinator,CoordinatorInput,
        schedule_entry_name=SCHEDULE_ENTRY_WORKFLOW)
    service.native_adapter=native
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
    return build_isolated_pilot(service=service,hatchet=hatchet,
        canonical_task_model=task_model,canonical_output_model=output_model,
        settings=settings,worker_grants=grants)


def build_schedule_worker_from_env():
    task_model,_=_canonical_models()
    from .autonomy_native_hatchet import build_schedule_entry_worker
    service=PostgresAutonomyService.from_env(canonical_task_model=task_model)
    hatchet=_hatchet_client()
    return build_schedule_entry_worker(hatchet,service)[1]


def seed_disposable_project(service: PostgresAutonomyService, *, project_id: str,
        environment: str, admin_principal: str, observer_principal: str,
        model: str, reasoning_effort: str, project_registry: Any) -> None:
    """Seed Autonomy only from an already approved canonical isolated project."""
    if environment != "pilot" or not all((project_id,admin_principal,observer_principal)) or admin_principal==observer_principal:
        raise ValueError("an approved isolated pilot project and distinct principals are required")
    canonical=project_registry.get(project_id)
    if (canonical.get("status")!="active" or not canonical.get("name","").startswith("autonomy_at_trace_")
            or "AT-TRACE" not in canonical.get("purpose","").upper()):
        raise ValueError("Autonomy seed requires the active exclusive canonical AT-TRACE project")
    members=[entry["profile_id"] for entry in canonical.get("members",[])]
    if not members or len(members)!=len(set(members)) or "trace" not in members:
        raise ValueError("the canonical project must have unique approved membership including Trace")
    placeholders=",".join("?" for _ in members)
    profile_rows=project_registry.db.execute(
        f"SELECT id,profile_kind FROM profiles WHERE id IN ({placeholders})",members).fetchall()
    kinds={row["id"]:row["profile_kind"] for row in profile_rows}
    if set(kinds)!=set(members) or {"system_notifier","tool_probe"}&set(members):
        raise ValueError("canonical membership includes a missing or non-companion profile")
    if any(kind!="companion" for kind in kinds.values()):
        raise ValueError("canonical membership may contain real companions only")
    role_modes={"trace":"conversation","rook":"conversation","noctambulo":"conversation",
        "cobre":"editor","rita":"editor","faro":"editor"}
    profile_modes={profile:role_modes.get(profile,"actor") for profile in members}
    service.seed_project(project_id,environment,canonical["purpose"],
        {"goal":canonical["purpose"],"canonical_project_name":canonical["name"]},route_policy={
            "default_model":model,"default_reasoning_effort":reasoning_effort,
            "allowed_routes":[{"model":model,"reasoning_effort":reasoning_effort}],
            "profile_modes":profile_modes})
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
        seed_disposable_project(service,
            project_id=os.environ.get("AUTONOMY_PILOT_PROJECT_ID", ""),
            environment=os.environ.get("AUTONOMY_PILOT_ENVIRONMENT", ""),
            admin_principal=os.environ.get("AUTONOMY_PILOT_ADMIN_PRINCIPAL", ""),
            observer_principal=os.environ.get("AUTONOMY_PILOT_OBSERVER_PRINCIPAL", ""),
            model=os.environ.get("AUTONOMY_PILOT_MODEL", ""),
            reasoning_effort=os.environ.get("AUTONOMY_PILOT_REASONING_EFFORT", ""),
            project_registry=project_registry)
        return
    if args.command=="schedule-worker":
        build_schedule_worker_from_env().start()
        return
    host=os.environ.get("AUTONOMY_PILOT_BIND", "127.0.0.1")
    port=int(os.environ.get("AUTONOMY_PILOT_PORT", str(PILOT_PORT)))
    cert=os.environ.get("AUTONOMY_PILOT_TLS_CERT", "")
    key=os.environ.get("AUTONOMY_PILOT_TLS_KEY", "")
    if host!="127.0.0.1" or port!=PILOT_PORT or not Path(cert).is_file() or not Path(key).is_file():
        raise RuntimeError("pilot must use private loopback port 30889 with mounted TLS leaf files")
    app=build_from_env()
    import uvicorn
    uvicorn.run(app,host=host,port=port,ssl_certfile=cert,ssl_keyfile=key,
        access_log=False,proxy_headers=False,server_header=False)


if __name__=="__main__":
    main()
