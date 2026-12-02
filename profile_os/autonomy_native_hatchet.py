"""Concrete SDK 1.46 bindings; no application timers or provider execution.

The schedule entry workflow must transactionally admit a fresh occurrence from
engine fire metadata. This adapter never expands a task template into engine
payloads. Ambiguous writes are reconciled by the domain outbox, never retried
here. Feature qualification is required before activating live admission.
"""
from datetime import datetime, timezone
from importlib.metadata import version
from typing import Any, Callable
from uuid import UUID

from .autonomy_mcp import GatewayError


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

    def cancel_subtree(self, *, run_id: str, native_run_id: str, idempotency_key: str) -> dict:
        UUID(run_id)
        if not native_run_id:
            return {"applied": False, "cleanup_proven": False}
        self.hatchet.runs.cancel(native_run_id)
        # Cancellation ACK is not proof that descendants exited or lock freed.
        clean = bool(self.cleanup_verifier(run_id)) if self.cleanup_verifier else False
        return {"applied": True, "cleanup_proven": clean}
