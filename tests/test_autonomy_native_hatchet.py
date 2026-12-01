from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import BaseModel

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_native_hatchet import PinnedHatchetAdapter


class Envelope(BaseModel):
    project_id: str
    task_id: str
    run_id: str
    root_run_id: str
    parent_run_id: str | None = None


def adapter():
    calls = []
    schedule = str(uuid4())
    class Triggers:
        def create(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(metadata=SimpleNamespace(id="engine-trigger"))
        def get(self, identifier):
            return SimpleNamespace(additional_metadata={"autonomy_schedule_id": schedule})
        def delete(self, identifier):
            calls.append(("delete", identifier))
    class Coordinator:
        def run(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(workflow_run_id="native-root")
    class Runs:
        def cancel(self, identifier):
            calls.append(("cancel", identifier))
    hatchet = SimpleNamespace(scheduled=Triggers(), cron=Triggers(), runs=Runs())
    return PinnedHatchetAdapter(hatchet, Coordinator(), Envelope,
        schedule_entry_name="entry"), calls, schedule


def test_root_is_async_admission_and_keeps_stable_native_key():
    api, calls, _ = adapter()
    root = str(uuid4())
    envelope = dict(project_id="project", task_id="task", run_id=root, root_run_id=root)
    assert api.start_root(logical_run_id=root, input_envelope=envelope,
                          idempotency_key="stable")["native_run_id"] == "native-root"
    assert calls[0]["wait_for_result"] is False
    assert calls[0]["options"].key == "stable"
    with pytest.raises(GatewayError):
        api.start_root(logical_run_id=root, input_envelope={**envelope, "objective": "private"},
                       idempotency_key="stable")


def test_schedule_filters_private_template_and_native_delete_checks_binding():
    api, calls, schedule = adapter()
    at = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    result = api.create_schedule(schedule_id=schedule, payload={"when": {"at": at},
        "task": {"objective": "private manuscript"}}, idempotency_key="stable")
    assert result["native_trigger_id"] == "once:engine-trigger"
    assert calls[0]["input"] == {"schedule_id": schedule}
    assert "private" not in repr(calls)
    api.disable_schedule(schedule_id=schedule, native_trigger_id=result["native_trigger_id"],
                         idempotency_key="disable")
    assert calls[-1] == ("delete", "engine-trigger")
    with pytest.raises(GatewayError):
        api.disable_schedule(schedule_id=str(uuid4()), native_trigger_id="once:engine-trigger",
                             idempotency_key="spoof")


def test_cancel_ack_cannot_assert_descendant_cleanup():
    api, calls, _ = adapter()
    result = api.cancel_subtree(run_id=str(uuid4()), native_run_id="native-root", idempotency_key="c")
    assert result == {"applied": True, "cleanup_proven": False}
    assert calls == [("cancel", "native-root")]
