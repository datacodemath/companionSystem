"""Concrete SDK 1.46 bindings; no application timers or provider execution.

The schedule entry workflow must transactionally admit a fresh occurrence from
engine fire metadata. This adapter never expands a task template into engine
payloads. Ambiguous writes are reconciled by the domain outbox, never retried
here. Feature qualification is required before activating live admission.
"""
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path
from typing import Any, Callable
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from .autonomy_mcp import GatewayError


SCHEDULE_ENTRY_WORKFLOW = "autonomy-schedule-entry-v1"


class ScheduleEntryInput(BaseModel):
    """The only data accepted by the native schedule control-plane workflow."""
    model_config = ConfigDict(extra="forbid", strict=True)
    schedule_id: str = Field(pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$")


def _unwrap_native_input(value: Any) -> dict[str, Any]:
    """Extract SDK 1.46 workflow input from its exact engine wrapper or fixture payload."""
    if not isinstance(value,dict):
        raise GatewayError("invalid_input","native workflow input is not an object")
    if set(value)=={"input","parents","triggers"}:
        # SDK 1.46 RunDetails exposes parents as an object/map, not a list.
        # Keep this exact shape check aligned with the real REST readback.
        if (not isinstance(value["input"],dict) or not isinstance(value["parents"],dict)
                or not isinstance(value["triggers"],dict)):
            raise GatewayError("invalid_input","native workflow input wrapper is malformed")
        return value["input"]
    return value


def inspect_schedule_fire(value: ScheduleEntryInput, context: Any, runs: Any) -> datetime:
    """Extract an occurrence only from a matching SDK trigger and fetched run.

    Hatchet 1.46's actual scheduled-fire fields must be qualified on the pilot
    tenant. Until the SDK supplies this exact timestamp shape, this function
    fails closed; it never substitutes worker start or local wall-clock time.
    """
    try:
        run_id = context.workflow_run_id
        trigger_data = context.trigger_data
        additional = context.additional_metadata
    except Exception as exc:
        raise GatewayError("invalid_input", "native schedule context is incomplete") from exc
    if not isinstance(run_id, str) or not run_id:
        raise GatewayError("invalid_input", "native schedule run identity is missing")
    if not isinstance(trigger_data, dict) or set(trigger_data) != {"scheduled_at"}:
        raise GatewayError("invalid_input", "native scheduled fire timestamp is unavailable")
    if not isinstance(additional, dict) or additional.get("autonomy_schedule_id") != str(value.schedule_id):
        raise GatewayError("forbidden", "native schedule metadata does not match the typed input")
    scheduled_at = trigger_data["scheduled_at"]
    if not isinstance(scheduled_at, str):
        raise GatewayError("invalid_input", "native scheduled fire timestamp has an invalid type")
    try:
        occurrence = datetime.fromisoformat(scheduled_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise GatewayError("invalid_input", "native scheduled fire timestamp is invalid") from exc
    if occurrence.tzinfo is None or occurrence.utcoffset() != timezone.utc.utcoffset(occurrence):
        raise GatewayError("invalid_input", "native scheduled fire timestamp must be UTC")

    details = runs.get(run_id)
    run = getattr(details, "run", None)
    if run is None:
        raise GatewayError("invalid_input", "Hatchet did not return exact native fire history")
    run_meta = getattr(run, "metadata", None)
    fetched_id = getattr(run_meta, "id", None)
    if fetched_id != run_id or _unwrap_native_input(getattr(run,"input",None)) != {"schedule_id": str(value.schedule_id)}:
        raise GatewayError("forbidden", "native fire history does not match its scheduled input")
    if getattr(run, "additional_metadata", None) != additional:
        raise GatewayError("forbidden", "native fire history metadata differs from the active context")
    triggered_by = getattr(run, "triggered_by", None)
    if (triggered_by is None or getattr(triggered_by, "parent_workflow_run_id", None)
            or not (getattr(triggered_by, "cron_parent_id", None)
                    or getattr(triggered_by, "event_id", None))):
        raise GatewayError("forbidden", "Hatchet run was not triggered by a native schedule")
    return occurrence.astimezone(timezone.utc)


def build_schedule_entry_worker(hatchet: Any, service: Any, *,
        workflow_name: str = SCHEDULE_ENTRY_WORKFLOW) -> tuple[Any, Any]:
    """Register a one-slot, provider-free worker for native schedule admission."""
    workflow = hatchet.workflow(name=workflow_name, input_validator=ScheduleEntryInput)

    @workflow.task(name="admit-scheduled-occurrence", input_validator=ScheduleEntryInput, retries=0,
                   execution_timeout=timedelta(seconds=30))
    def admit_occurrence(value: ScheduleEntryInput, context: Any) -> dict[str, Any]:
        occurrence = inspect_schedule_fire(value, context, hatchet.runs)
        return service.admit_scheduled_occurrence(str(value.schedule_id), occurrence)

    worker = hatchet.worker(name="autonomy-schedule-control", slots=1, durable_slots=0,
                            workflows=[workflow])
    return workflow, worker


class PinnedHatchetAdapter:
    def __init__(self, hatchet: Any, coordinator: Any, coordinator_input_model: Any, *,
                 schedule_entry_name: str, cleanup_verifier: Callable[[str], bool] | None = None):
        if version("hatchet-sdk") != "1.46.0":
            raise RuntimeError("Autonomy requires qualified hatchet-sdk==1.46.0")
        if not schedule_entry_name:
            raise ValueError("registered native schedule entry workflow required")
        self.hatchet = hatchet
        self.coordinator = coordinator
        self.input_model = coordinator_input_model
        self.schedule_entry_name = schedule_entry_name
        self.cleanup_verifier = cleanup_verifier

    def start_root(self, *, logical_run_id: str, input_envelope: dict, idempotency_key: str) -> dict:
        from hatchet_sdk.types.trigger import TriggerWorkflowOptions
        UUID(logical_run_id)
        allowed = {"project_id", "task_id", "run_id", "root_run_id", "parent_run_id",
                   "depth", "turn", "result_refs", "deadline_at"}
        if set(input_envelope) - allowed:
            raise GatewayError("invalid_input", "engine envelope contains nonopaque fields")
        value = self.input_model.model_validate(input_envelope)
        if value.run_id != logical_run_id or value.root_run_id != logical_run_id or value.parent_run_id:
            raise GatewayError("invalid_input", "root ancestry mismatch")
        ref = self.coordinator.run(input=value, wait_for_result=False,
                                   options=TriggerWorkflowOptions(key=idempotency_key))
        native_id = getattr(ref, "workflow_run_id", None)
        if not native_id:
            raise GatewayError("indeterminate", "engine did not return native run identity")
        return {"native_run_id": str(native_id)}

    def inspect_prestart_failure(self, *, logical_run_id: str, native_run_id: str) -> dict[str, Any] | None:
        """Return sanitized terminal failure only for an exact, pre-attempt root binding."""
        UUID(logical_run_id)
        if not native_run_id:
            return None
        details=self.hatchet.runs.get(native_run_id)
        native=getattr(details,"run",None)
        meta=getattr(native,"metadata",None)
        try: payload=_unwrap_native_input(getattr(native,"input",None))
        except GatewayError as exc:
            raise GatewayError("conflict","native run does not match the stored logical root binding") from exc
        if (native is None or getattr(meta,"id",None)!=native_run_id
                or payload.get("run_id")!=logical_run_id
                or payload.get("root_run_id")!=logical_run_id):
            raise GatewayError("conflict","native run does not match the stored logical root binding")
        status=getattr(getattr(native,"status",None),"value",getattr(native,"status",None))
        if status!="FAILED":
            return None
        return {"state":"failed","started_at":getattr(native,"started_at",None),
            "finished_at":getattr(native,"finished_at",None),
            "failure":{"phase":"native_execution","code":"native_workflow_failed",
                "detail":"The native workflow failed before a verified logical result was stored."}}

    def create_schedule(self, *, schedule_id: str, payload: dict, idempotency_key: str) -> dict:
        UUID(schedule_id)
        when = payload.get("when")
        if not isinstance(when, dict):
            raise GatewayError("invalid_input", "schedule time is required")
        # Metadata and input contain opaque identifiers only, never task text.
        metadata = {"autonomy_schedule_id": schedule_id, "autonomy_command_id": idempotency_key}
        engine_input = {"schedule_id": schedule_id}
        if set(when) == {"at"}:
            raw = when["at"]
            if not isinstance(raw, str) or not raw.endswith("Z"):
                raise GatewayError("invalid_input", "schedule requires UTC Z time")
            at = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if at <= datetime.now(timezone.utc):
                raise GatewayError("invalid_input", "schedule must be in the future")
            ref = self.hatchet.scheduled.create(workflow_name=self.schedule_entry_name,
                trigger_at=at, input=engine_input, additional_metadata=metadata)
            return {"native_trigger_id": "once:" + str(ref.metadata.id), "next_fire_at": at.isoformat()}
        if set(when) == {"cron", "timezone"} and when["timezone"] == "UTC":
            cron = when["cron"]
            if not isinstance(cron, str) or len(cron.split()) != 5:
                raise GatewayError("invalid_input", "five-field UTC cron required")
            ref = self.hatchet.cron.create(workflow_name=self.schedule_entry_name,
                cron_name="autonomy-" + schedule_id, expression=cron,
                input=engine_input, additional_metadata=metadata)
            # SDK1.46 CronWorkflows has no next-fire field. Never calculate an
            # application-side substitute for engine scheduling metadata.
            return {"native_trigger_id": "cron:" + str(ref.metadata.id), "next_fire_at": None}
        raise GatewayError("invalid_input", "invalid schedule variant")

    def disable_schedule(self, *, schedule_id: str, native_trigger_id: str, idempotency_key: str) -> dict:
        UUID(schedule_id)
        kind, separator, identifier = native_trigger_id.partition(":")
        if not separator or kind not in {"once", "cron"}:
            raise GatewayError("invalid_input", "unknown native trigger binding")
        # Domain store supplies this scoped immutable binding, never callers.
        client = self.hatchet.cron if kind == "cron" else self.hatchet.scheduled
        ref = client.get(identifier)
        if (ref.additional_metadata or {}).get("autonomy_schedule_id") != schedule_id:
            raise GatewayError("forbidden", "native trigger scope mismatch")
        client.delete(identifier)
        return {"schedule_id": schedule_id, "enabled": False}

    def cancel_subtree(self, *, run_id: str, native_run_id: str, idempotency_key: str,
                       native_run_ids: list[str] | None = None,
                       activity_ids: list[str] | None = None) -> dict:
        UUID(run_id)
        if not native_run_id:
            return {"applied": False, "cleanup_proven": False}
        engine_ids=[]
        for value in [native_run_id,*(native_run_ids or []),*(activity_ids or [])]:
            if not isinstance(value,str) or not value or len(value)>128:
                raise GatewayError("invalid_input","native cancellation ID set is invalid")
            if value not in engine_ids:
                engine_ids.append(value)
        if len(engine_ids)>512:
            raise GatewayError("budget_exhausted","native cancellation set exceeds the bounded subtree limit")
        # Hatchet's REST proxy returned 500 for the authorized cancellation
        # operation on this tenant. Use the generated SDK admin RPC with the
        # same validated control token and CA settings already held by Hatchet.
        try:
            import grpc
            from hatchet_sdk.contracts.v1 import workflows_pb2, workflows_pb2_grpc
            config=self.hatchet._client.config
            tls=config.tls_config
            if (not config.token or config.host_port!="127.0.0.1:27077"
                    or tls.strategy!="tls" or not tls.root_ca_file
                    or tls.server_name!="127.0.0.1"):
                raise GatewayError("unavailable","private Hatchet gRPC control binding is incomplete")
            credentials=grpc.ssl_channel_credentials(root_certificates=Path(tls.root_ca_file).read_bytes())
            channel=grpc.secure_channel(config.host_port,credentials,
                options=(("grpc.ssl_target_name_override",tls.server_name),))
            try:
                stub=workflows_pb2_grpc.AdminServiceStub(channel)
                response=stub.CancelTasks(workflows_pb2.CancelTasksRequest(external_ids=engine_ids),
                    metadata=(("authorization","Bearer "+config.token),),timeout=12)
                cancelled=list(response.cancelled_tasks)
            finally:
                channel.close()
        except GatewayError:
            raise
        except Exception as exc:
            raise GatewayError("indeterminate","native cancellation acknowledgement is unavailable") from exc
        if set(cancelled)-set(engine_ids):
            raise GatewayError("conflict","native cancellation acknowledged an unrequested task ID")
        # The Admin RPC echoes nonexistent IDs too, so its response alone is
        # never proof. Read back only these exact database-bound identities.
        terminal={"CANCELLED","COMPLETED","FAILED"}
        try:
            statuses=[]
            for identity in engine_ids:
                value=self.hatchet.runs.get_status(identity)
                statuses.append(getattr(value,"value",value))
        except Exception:
            statuses=[]
        applied=len(statuses)==len(engine_ids) and all(value in terminal for value in statuses)
        # Cancellation ACK is not proof that descendants exited or lock freed.
        clean = bool(self.cleanup_verifier(run_id)) if applied and self.cleanup_verifier else False
        return {"applied": applied, "cleanup_proven": clean}
