from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
pytest.importorskip("hatchet_sdk")
from hatchet_sdk.clients.rest.models.v1_task_event_type import V1TaskEventType

from profile_os.autonomy_status import NativeStatusObserver, project_queue, selected_observed_worker


def _sdk(status="ACTIVE", heartbeat=None):
    event = SimpleNamespace(id=12, taskId="task", workerId="worker-1",
                            timestamp=datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc),
                            eventType=V1TaskEventType.STARTED, message="secret", errorMessage="secret")
    run = SimpleNamespace(status=SimpleNamespace(value="RUNNING"),
                          metadata=SimpleNamespace(id="native-1"),
                          input={"input": {"run_id": "logical-1", "payload": "private"}, "parents": []})
    details = SimpleNamespace(run=run, taskEvents=[event])
    worker = SimpleNamespace(status=SimpleNamespace(value=status), lastHeartbeatAt=heartbeat)
    return SimpleNamespace(runs=SimpleNamespace(get=lambda _: details),
                           workers=SimpleNamespace(get=lambda _: worker))


def test_native_observation_is_event_ordered_and_redacts_payload_text():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    observed = NativeStatusObserver(_sdk(heartbeat=now), clock=lambda: now).observe(
        "native-1", logical_run_id="logical-1")
    assert observed["native_run_id"] == "native-1"
    assert observed["dispatch_event_id"] == 12
    assert observed["workers"][0]["health"] == "healthy"
    assert "secret" not in repr(observed)
    assert "private" not in repr(observed)


def test_worker_health_stale_offline_and_unknown():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    assert NativeStatusObserver(_sdk(heartbeat=now - timedelta(seconds=31)), clock=lambda: now).observe("native-1")["workers"][0]["health"] == "stale"
    assert NativeStatusObserver(_sdk("INACTIVE", now), clock=lambda: now).observe("native-1")["workers"][0]["health"] == "offline"
    assert NativeStatusObserver(_sdk("ACTIVE", None), clock=lambda: now).observe("native-1")["workers"][0]["health"] == "unknown"


def test_latest_dispatched_worker_health_is_not_masked_by_healthy_history():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    sdk = _sdk()
    details = sdk.runs.get('native-1')
    current = SimpleNamespace(id=20, taskId='task', workerId='current', timestamp=now,
                              eventType=V1TaskEventType.STARTED)
    prior = SimpleNamespace(id=10, taskId='task', workerId='healthy-history',
                            timestamp=now-timedelta(seconds=60), eventType=V1TaskEventType.STARTED)
    details.taskEvents = [current, prior]  # Native endpoint's descending order.
    sdk.workers.get = lambda worker: SimpleNamespace(status='ACTIVE',
        lastHeartbeatAt=now-timedelta(seconds=45) if worker == 'current' else now)
    observed = NativeStatusObserver(sdk, clock=lambda: now).observe('native-1')
    assert observed['last_observed_worker_id'] == 'current'
    assert selected_observed_worker(observed)['health'] == 'stale'
    assert selected_observed_worker(observed)['heartbeat_age_seconds'] == 45
    assert selected_observed_worker({'workers': observed['workers']}) == {}
    assert selected_observed_worker({'workers': observed['workers'], 'last_observed_worker_id': 'missing'}) == {}


def test_unknown_status_and_corrupt_heartbeat_are_unknown():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    assert NativeStatusObserver(_sdk("PAUSED", now), clock=lambda: now).observe("native-1")["workers"][0]["health"] == "unknown"
    assert NativeStatusObserver(_sdk("ACTIVE", "not-a-timestamp"), clock=lambda: now).observe("native-1")["workers"][0]["health"] == "unknown"


def test_identity_mismatch_is_rejected():
    with pytest.raises(ValueError, match="identity mismatch"):
        NativeStatusObserver(_sdk()).observe("native-1", logical_run_id="other")
    broken = _sdk()
    broken.runs.get = lambda _: SimpleNamespace(run=SimpleNamespace(metadata=SimpleNamespace(id="native-1"), input={"input": {}}), taskEvents=[])
    with pytest.raises(ValueError, match="binding unknown"):
        NativeStatusObserver(broken).observe("native-1", logical_run_id="logical-1")


def test_queue_filters_waiting_reasons_fifo_and_counts_reconcile():
    result = project_queue([
        {"run_id": "late", "state": "accepted", "priority": 1, "accepted_at": "2026-01-02"},
        {"run_id": "early", "state": "accepted", "priority": 1, "accepted_at": "2026-01-01"},
        {"run_id": "blocked", "prereq_satisfied": False},
        {"run_id": "host", "host_slot_available": False},
        {"run_id": "worker", "worker_id": "w", "worker_health": "unknown"},
        {"run_id": "done", "state": "succeeded"},
    ])
    assert [r["run_id"] for r in result["eligible"]] == ["early", "late"]
    assert {r["waiting_reason"] for r in result["waiting"]} == {"failed_prereq", "hostslot", "nativeworkerunknown"}
    assert result["counts"] == {"total": 6, "eligible": 2, "waiting": 3,
                                 "running": 0, "cancelling": 0,
                                 "by_state": {"accepted": 2, "queued": 3, "succeeded": 1}}


def test_empty_workflow_events_use_exact_scoped_native_task_event_endpoint(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from profile_os.autonomy_status import read_scoped_task_events
    from hatchet_sdk.clients.rest.api import task_api
    observed=[]
    event=SimpleNamespace(event_type="DURABLE_EVICTED")
    class Api:
        def __init__(self, client): assert client == "scoped-client"
        def v1_task_event_list(self, task, **kwargs):
            observed.append((task, kwargs));return SimpleNamespace(rows=[event])
    monkeypatch.setattr(task_api, "TaskApi", Api)
    client=SimpleNamespace(runs=SimpleNamespace(client=lambda: nullcontext("scoped-client")))
    details=SimpleNamespace(task_events=[],tasks=[SimpleNamespace(task_external_id="exact-task-id")])
    assert read_scoped_task_events(client,details)==[event]
    assert observed==[("exact-task-id",{"offset":0,"limit":100,"_request_timeout":5.0})]
    details.tasks *= 9
    with pytest.raises(ValueError,match="bounded"):
        read_scoped_task_events(client,details)


def test_terminal_history_and_running_are_disjoint_from_waiting_queue():
    states = ['blocked', 'partial', 'uncertain', 'failed', 'succeeded', 'cancelled', 'running', 'cancelling', 'queued']
    result = project_queue([{'run_id': state, 'state': state} for state in states])
    assert result['waiting'] == []
    assert result['eligible'] == [{'run_id': 'queued', 'queue_rank': 1}]
    assert result['running'] == [{'run_id': 'running'}]
    assert result['cancelling'] == [{'run_id': 'cancelling'}]
    assert sum(result['counts'][key] for key in ['eligible', 'waiting', 'running', 'cancelling']) == 3
    assert result['counts']['total'] == len(states)


def test_observed_heartbeat_age_exposes_policy_and_retains_unknown():
    now = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    observed = NativeStatusObserver(_sdk(heartbeat=now - timedelta(seconds=31)), clock=lambda: now).observe('native-1')
    assert observed['workers'][0]['heartbeat_age_seconds'] == 31
    assert observed['workers'][0]['heartbeat_threshold_seconds'] == 30
    unknown = NativeStatusObserver(_sdk(heartbeat=None), clock=lambda: now).observe('native-1')
    assert unknown['workers'][0]['heartbeat_age_seconds'] is None
