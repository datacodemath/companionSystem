"""Concrete SDK 1.46 bindings; no application timers or provider execution.

The schedule entry workflow must transactionally admit a fresh occurrence from
engine fire metadata. This adapter never expands a task template into engine
payloads. Ambiguous writes are reconciled by the domain outbox, never retried
here. Feature qualification is required before activating live admission.
"""
import re

from datetime import datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path
from typing import Any, Callable
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from .autonomy_mcp import GatewayError


SCHEDULE_ENTRY_WORKFLOW = "autonomy-schedule-entry-v1"
COORDINATOR_WORKFLOW = "autonomy-coordinator-v1"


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


def _utc_timestamp(value: Any, message: str) -> datetime:
    if not isinstance(value, str):
        raise GatewayError("invalid_input", message)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise GatewayError("invalid_input", message) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise GatewayError("invalid_input", message)
    return parsed.astimezone(timezone.utc)


def inspect_schedule_fire(value: ScheduleEntryInput, context: Any, runs: Any,
                          service: Any = None) -> datetime:
    """Extract an occurrence only from an exact, engine-proven run readback.

    SDK 1.46 does not expose ``trigger_data`` or ``triggered_by`` on V1Run.
    Once schedules use the persisted engine ``trigger_at`` binding; cron uses
    Hatchet's reserved nominal timestamp in run metadata.
    """
    try:
        run_id = context.workflow_run_id
        additional = context.additional_metadata
    except Exception as exc:
        raise GatewayError("invalid_input", "native schedule context is incomplete") from exc
    if not isinstance(run_id, str) or not run_id:
        raise GatewayError("invalid_input", "native schedule run identity is missing")
    if (not isinstance(additional, dict)
            or additional.get("autonomy_schedule_id") != str(value.schedule_id)
            or not isinstance(additional.get("autonomy_command_id"), str)
            or not additional.get("autonomy_command_id")):
        raise GatewayError("forbidden", "native schedule metadata does not match the typed input")

    details = runs.get(run_id)
    run = getattr(details, "run", None)
    if run is None:
        raise GatewayError("invalid_input", "Hatchet did not return exact native fire history")
    run_meta = getattr(run, "metadata", None)
    fetched_id = getattr(run_meta, "id", None)
    if fetched_id != run_id or _unwrap_native_input(getattr(run,"input",None)) != {"schedule_id": str(value.schedule_id)}:
        raise GatewayError("forbidden", "native fire history does not match its scheduled input")
    run_additional = getattr(run, "additional_metadata", None)
    if not isinstance(run_additional, dict):
        raise GatewayError("forbidden", "native fire history metadata is missing")
    if any(run_additional.get(key) != val for key, val in additional.items()):
        raise GatewayError("forbidden", "native fire history metadata differs from the active context")

    # The service is the source of the immutable, engine-confirmed binding.
    service = service or getattr(context, "autonomy_service", None)
    if service is None:
        service = getattr(context, "service", None)
    if service is None or not hasattr(service, "schedule_fire_binding"):
        raise GatewayError("unavailable", "confirmed native schedule binding is unavailable")
    binding = service.schedule_fire_binding(str(value.schedule_id))
    if not isinstance(binding, dict) or not binding.get("enabled"):
        raise GatewayError("forbidden", "schedule is not enabled")
    native_trigger_id = binding.get("native_trigger_id")
    when_spec = binding.get("when_spec")
    if not isinstance(native_trigger_id, str) or not isinstance(when_spec, dict):
        raise GatewayError("indeterminate", "native schedule binding is incomplete")

    if native_trigger_id.startswith("once:") and set(when_spec) == {"at"}:
        occurrence = _utc_timestamp(binding.get("next_fire_at"), "confirmed native trigger time is invalid")
    elif native_trigger_id.startswith("cron:") and set(when_spec) == {"cron", "timezone"} and when_spec.get("timezone") == "UTC":
        cron = when_spec.get("cron")
        reserved = {"hatchet__cron_expression": cron,
                    "hatchet__cron_name": "autonomy-" + str(value.schedule_id)}
        if any(run_additional.get(key) != expected for key, expected in reserved.items()):
            raise GatewayError("forbidden", "native cron metadata does not match the confirmed schedule")
        occurrence = _utc_timestamp(run_additional.get("hatchet__cron_scheduled_at"),
                                    "native cron scheduled timestamp is invalid")
    else:
        raise GatewayError("forbidden", "native fire does not match the confirmed schedule binding")

    def _parse_created(candidate: Any) -> datetime | None:
        if candidate is None:
            return None
        if isinstance(candidate, datetime):
            parsed = candidate.astimezone(timezone.utc) if candidate.tzinfo else None
        else:
            parsed = _utc_timestamp(candidate, "native run creation timestamp is invalid")
        # Hatchet Lite's async OLAP projection can transiently emit Go's zero
        # time (0001-01-01T00:00:00Z) in the first milliseconds of a run.
        if parsed is not None and parsed.year <= 1:
            return None
        return parsed

    created = _parse_created(getattr(run, "created_at", None)) or _parse_created(getattr(run_meta, "created_at", None))
    if created is None:
        import time as _time
        for _ in range(5):
            _time.sleep(0.2)
            refreshed = runs.get(run_id)
            r_run = getattr(refreshed, "run", None)
            r_meta = getattr(r_run, "metadata", None) if r_run is not None else None
            if r_run is None or getattr(r_meta, "id", None) != run_id:
                continue
            created = _parse_created(getattr(r_run, "created_at", None)) or _parse_created(getattr(r_meta, "created_at", None))
            if created is not None:
                break
    if created is None:
        raise GatewayError("forbidden", "native run creation proof is missing")
    if created < occurrence:
        raise GatewayError("forbidden", "native run predates its confirmed engine fire")
    return occurrence


def build_schedule_entry_worker(hatchet: Any, service: Any, *,
        workflow_name: str = SCHEDULE_ENTRY_WORKFLOW) -> tuple[Any, Any]:
    """Register a one-slot, provider-free worker for native schedule admission."""
    workflow = hatchet.workflow(name=workflow_name, input_validator=ScheduleEntryInput)

    @workflow.task(name="admit-scheduled-occurrence", retries=0,
                   execution_timeout=timedelta(seconds=30))
    def admit_occurrence(value: ScheduleEntryInput, context: Any) -> dict[str, Any]:
        occurrence = inspect_schedule_fire(value, context, hatchet.runs, service)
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

    def _observe_native(self, native_run_id: str) -> Any:
        try:
            return self.hatchet.runs.get(native_run_id)
        except Exception as exc:
            raise GatewayError("unavailable", "native run observation unavailable") from exc

    def verify_root_native_identity(self, *, logical_run_id: str,
                                    native_run_id: str) -> dict[str, Any]:
        """Read and validate the native coordinator before accepting a callback.

        A worker callback is not evidence that a native run belongs to this
        logical root.  The gateway therefore performs its own exact Hatchet
        read, including the native metadata id and the unwrapped, strict
        coordinator input.  The workflow name check is conditional only for
        older SDK read models which do not expose it; the strict coordinator
        model still excludes ordinary activity inputs.
        """
        UUID(logical_run_id)
        if not isinstance(native_run_id, str) or not native_run_id.strip():
            raise GatewayError("invalid_input", "native run identity is required")
        details = self._observe_native(native_run_id)
        native = getattr(details, "run", None)
        metadata = getattr(native, "metadata", None)
        if native is None or getattr(metadata, "id", None) != native_run_id:
            raise GatewayError("conflict", "native run identity does not match its metadata")
        workflow_name = (getattr(metadata, "workflow_name", None)
                         or getattr(native, "workflow_name", None))
        if workflow_name is not None and workflow_name != COORDINATOR_WORKFLOW:
            raise GatewayError("conflict", "native run is not the registered coordinator workflow")
        try:
            payload = _unwrap_native_input(getattr(native, "input", None))
            # CoordinatorInput carries this field explicitly.  Requiring the
            # discriminator prevents a legacy/ordinary activity envelope with
            # the same run/root IDs from being accepted by a permissive model
            # whose default would otherwise fill it with None.
            if "parent_run_id" not in payload:
                raise GatewayError("conflict", "native run input is not a coordinator root envelope")
            value = self.input_model.model_validate(payload)
        except Exception as exc:
            raise GatewayError("conflict", "native run input is not a coordinator root envelope") from exc
        if (value.run_id != logical_run_id or value.root_run_id != logical_run_id
                or getattr(value, "parent_run_id", None) is not None
                or getattr(value, "depth", 0) != 0 or getattr(value, "turn", 0) != 0):
            raise GatewayError("conflict", "native run input is not bound to the logical root")
        return {"native_run_id": native_run_id, "run_id": value.run_id,
                "root_run_id": value.root_run_id, "project_id": value.project_id,
                "task_id": value.task_id}

    def _require_coordinator_identity(self, native: Any, role: str) -> None:
        name = (getattr(getattr(native, "metadata", None), "workflow_name", None)
                or getattr(native, "workflow_name", None))
        if name is None:
            workflow_id = getattr(native, "workflow_id", None)
            if not workflow_id:
                raise GatewayError("conflict", "native " + role + " workflow identity missing")
            try:
                name = self.hatchet.workflows.get(workflow_id).name
            except Exception as exc:
                raise GatewayError("unavailable", "native workflow identity observation unavailable") from exc
        if name != COORDINATOR_WORKFLOW:
            raise GatewayError("conflict", "native " + role + " is not the registered coordinator")

    def verify_child_native_identity(self, *, logical_run_id: str,
                                     native_run_id: str, native_parent_run_id: str) -> dict[str, Any]:
        """Prove the engine's exact coordinator envelope and parent task edge."""
        UUID(logical_run_id)
        details = self._observe_native(native_run_id)
        native = getattr(details, "run", None)
        if getattr(getattr(native, "metadata", None), "id", None) != native_run_id:
            raise GatewayError("conflict", "native child identity mismatch")
        self._require_coordinator_identity(native, "child")
        try:
            payload = _unwrap_native_input(getattr(native, "input", None))
            value = self.input_model.model_validate(payload)
        except GatewayError:
            raise
        except Exception as exc:
            raise GatewayError("conflict", "native child coordinator envelope is invalid") from exc
        if value.run_id != logical_run_id or not value.parent_run_id or value.root_run_id == logical_run_id:
            raise GatewayError("conflict", "native child coordinator ancestry mismatch")
        parent_details = self._observe_native(native_parent_run_id)
        parent = getattr(parent_details, "run", None)
        if getattr(getattr(parent, "metadata", None), "id", None) != native_parent_run_id:
            raise GatewayError("conflict", "native parent identity mismatch")
        self._require_coordinator_identity(parent, "parent")
        try:
            parent_input = self.input_model.model_validate(_unwrap_native_input(getattr(parent, "input", None)))
        except GatewayError:
            raise
        except Exception as exc:
            raise GatewayError("conflict", "native parent coordinator envelope is invalid") from exc
        tasks = getattr(parent_details, "tasks", None) or []
        parent_task = getattr(native, "parent_task_external_id", None) or None
        parent_tasks = {getattr(task, "task_external_id", None) for task in tasks}
        child_tasks = getattr(details, "tasks", None) or []
        additional = getattr(native, "additional_metadata", None) or {}
        # SDK1.46's V1 workflow read leaves run.parent_task_external_id null,
        # while the task summary retains the engine's actual parent task edge.
        edge_proven = (len(child_tasks) == 1 and
            getattr(child_tasks[0], "workflow_run_external_id", None) == native_run_id and
            getattr(child_tasks[0], "parent_task_external_id", None) in parent_tasks and
            getattr(child_tasks[0], "parent_task_external_id", None) is not None)
        if (parent_input.run_id != value.parent_run_id
                or parent_input.project_id != value.project_id
                or parent_input.root_run_id != value.root_run_id
                or len(tasks) != 1 or not edge_proven
                or getattr(tasks[0], "workflow_run_external_id", None) != native_parent_run_id
                or (parent_task is not None and parent_task != getattr(child_tasks[0], "parent_task_external_id", None))
                or additional.get("hatchet__parent_workflow_run_id") != native_parent_run_id):
            raise GatewayError("conflict", "native child lacks the exact parent coordinator task edge")
        return {key: getattr(value, key) for key in
                ("run_id", "root_run_id", "parent_run_id", "project_id", "task_id")}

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

    def inspect_prestart_failure(self, *, logical_run_id: str, native_run_id: str,
                                 native_parent_run_id: str | None = None) -> dict[str, Any] | None:
        """Return sanitized failure for an exact native binding."""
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
                or (native_parent_run_id is None and payload.get("root_run_id")!=logical_run_id)):
            raise GatewayError("conflict","native run does not match the stored logical root binding")
        status=getattr(getattr(native,"status",None),"value",getattr(native,"status",None))
        if status!="FAILED":
            return None
        binding = None
        if native_parent_run_id is not None:
            binding = self.verify_child_native_identity(logical_run_id=logical_run_id,
                native_run_id=native_run_id, native_parent_run_id=native_parent_run_id)
        return {"state":"failed","binding":binding,"started_at":getattr(native,"started_at",None),
            "finished_at":getattr(native,"finished_at",None),
            "failure":{"phase":"native_execution","code":"native_workflow_failed",
                "detail":"The native workflow failed before a verified logical result was stored."}}

    def inspect_prerequisite_failure(self, *, logical_run_id: str,
                                     native_run_id: str) -> dict[str, Any] | None:
        """Read a completed coordinator's control outcome, never engine error text."""
        UUID(logical_run_id)
        details = self._observe_native(native_run_id)
        native = getattr(details, "run", None)
        status = getattr(getattr(native, "status", None), "value", getattr(native, "status", None))
        if status not in {"COMPLETED", "FAILED"}:
            return None
        payload = _unwrap_native_input(getattr(native, "input", None))
        self._require_coordinator_identity(native, "prerequisite coordinator")
        if "parent_run_id" not in payload:
            raise GatewayError("conflict", "native prerequisite input is not a coordinator envelope")
        try:
            value = self.input_model.model_validate(payload)
        except Exception as exc:
            raise GatewayError("conflict", "native prerequisite coordinator envelope is invalid") from exc
        output = getattr(native, "output", None)
        if (getattr(getattr(native, "metadata", None), "id", None) != native_run_id
                or payload.get("run_id") != logical_run_id):
            raise GatewayError("conflict", "native coordinator binding mismatch")
        if status == "FAILED":
            # A native exception has no trusted child ID in its output. The
            # store must prove the exact committed join and failed child.
            if value.parent_run_id is None and value.root_run_id == logical_run_id:
                return {"binding": payload, "native_parent_run_id": None,
                        "native_join_failed": True, "finished_at": getattr(native, "finished_at", None)}
            return None
        if isinstance(output, dict) and isinstance(output.get("coordinate"), dict):
            output = output["coordinate"]
        if not isinstance(output, dict) or output.get("status") != "blocked":
            return None
        code = output.get("failure_code")
        if not isinstance(code, str) or not code.startswith("prerequisite_failed:"):
            return None
        try:
            child_id = str(UUID(code.removeprefix("prerequisite_failed:")))
        except ValueError as exc:
            raise GatewayError("conflict", "invalid native prerequisite identity") from exc
        if (output.get("native_run_id") != native_run_id
                or not re.fullmatch(r"[0-9a-f]{64}", str(output.get("receipt_ref", "")))):
            raise GatewayError("conflict", "native prerequisite outcome binding mismatch")
        # SDK 1.46.0 DurableContext reports an absent root parent as "".
        # Persisted root ancestry uses None; non-empty child IDs stay exact.
        native_parent = output.get("native_parent_run_id")
        if native_parent == "":
            native_parent = None
        if value.parent_run_id is None:
            if native_parent is not None:
                raise GatewayError("conflict", "native root has an unexpected parent")
        else:
            if not isinstance(native_parent, str) or not native_parent:
                raise GatewayError("conflict", "native prerequisite parent identity missing")
            self.verify_child_native_identity(logical_run_id=logical_run_id,
                native_run_id=native_run_id, native_parent_run_id=native_parent)
        return {"binding": payload, "native_parent_run_id": native_parent,
                "child_run_id": child_id, "receipt_ref": output["receipt_ref"],
                "finished_at": getattr(native, "finished_at", None)}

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
            confirmed = getattr(ref, "trigger_at", None)
            if confirmed is None:
                raise GatewayError("indeterminate", "engine did not return confirmed trigger time")
            if isinstance(confirmed, str):
                confirmed = _utc_timestamp(confirmed, "engine returned invalid trigger time")
            if not isinstance(confirmed, datetime) or confirmed.tzinfo is None:
                raise GatewayError("indeterminate", "engine returned invalid trigger time")
            return {"native_trigger_id": "once:" + str(ref.metadata.id),
                    "next_fire_at": confirmed.astimezone(timezone.utc).isoformat()}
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
        return self.inspect_subtree_cancellation(run_id=run_id, native_run_id=native_run_id,
            native_run_ids=native_run_ids, activity_ids=activity_ids)

    def inspect_subtree_cancellation(self, *, run_id: str, native_run_id: str,
                                      native_run_ids: list[str] | None = None,
                                      activity_ids: list[str] | None = None) -> dict:
        """Reconcile only by readback; never repeat a fenced cancellation RPC."""
        UUID(run_id)
        engine_ids=[]
        for value in [native_run_id,*(native_run_ids or []),*(activity_ids or [])]:
            if not isinstance(value,str) or not value or len(value)>128:
                raise GatewayError('invalid_input','native cancellation ID set is invalid')
            if value not in engine_ids:
                engine_ids.append(value)
        if len(engine_ids)>512:
            raise GatewayError('budget_exhausted','native cancellation set exceeds the bounded subtree limit')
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
