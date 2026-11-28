from datetime import datetime, timezone

import pytest
from starlette.requests import Request
from jsonschema import Draft202012Validator

from profile_os.mcp_server import MCPSettings, QueueWorkerBinding, _authenticate_worker
from profile_os.queue_relay import Conflict, QueueRelayStore
from profile_os.tool_schemas import QUEUE_TASK_RECEIPT


OWNER = "telemetry-owner-token"
WORKER = "telemetry-worker-token"
OTHER_WORKER = "other-worker-token"


def _store(tmp_path, clock):
    return QueueRelayStore(tmp_path / "queue.sqlite3", clock=clock, stale_seconds=120)


def _bound_job(store):
    queued = store.principal("owner", "route-a", "queue_task", {
        "request_id": "telemetry-1", "task": "Blocked provider test",
    })
    claim = store.worker("route-a", "claim", {"version": 1, "limit": 1})["claims"][0]
    store.worker("route-a", "ack", {
        "version": 1, "bridge_id": claim["bridge_id"], "lease_id": claim["lease_id"], "job_id": 2**62 + 1,
    })
    return queued, claim["bridge_id"], 2**62 + 1


def _snapshot(now, instance="instance-a", **overrides):
    value = {
        "state": "running",
        "worker_instance_id": instance,
        "worker_pid": 1234,
        "worker_start_identity": "ticks-1",
        "heartbeat_at": datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="milliseconds"),
        "elapsed_seconds": 1.25,
        "provider_pid": 2345,
        "provider_start_identity": None,
        "provider_alive": True,
        "session_id": None,
        "receipt_status": None,
        "productive_progress": "unknown",
        "telemetry": {
            "quota": None,
            "freshness": "unavailable",
            "observed_at": None,
            "age_seconds": None,
            "missing_is_zero": False,
        },
    }
    value.update(overrides)
    return value


def _post_heartbeat(client, token, bridge, job, snapshot):
    route = "route-b" if token == OTHER_WORKER else "route-a"
    return client.worker(route, "heartbeat", {
        "version": 1, "bridge_id": bridge, "job_id": job, "snapshot": snapshot,
    }, worker_id="worker-b" if token == OTHER_WORKER else "worker-a")


def test_active_snapshot_visible_retry_monotonicity_staleness_and_restart(tmp_path):
    now = [1_800_000_000.0]
    client = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(client)
    first = _snapshot(now[0])
    assert _post_heartbeat(client, WORKER, bridge, job, first) == {"version": 1, "ok": True}
    # A retry after a dropped response is safe, and active state is visible before completion.
    assert _post_heartbeat(client, WORKER, bridge, job, first)["ok"] is True
    read = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_snapshot"] == first
    assert read["active_stale"] is False and read["disconnected"] is False
    assert read["delivery_state"] == "delivered"
    Draft202012Validator(QUEUE_TASK_RECEIPT).validate(read)

    older = _snapshot(now[0] - 1, elapsed_seconds=0.5)
    assert _post_heartbeat(client, WORKER, bridge, job, older)["ignored"] is True
    read = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_snapshot"] == first

    with pytest.raises(LookupError):
        _post_heartbeat(client, OTHER_WORKER, bridge, job, _snapshot(now[0], "replacement"))
    # Same credential/route cannot replace a fresh process, but can take over after expiry.
    with pytest.raises(Conflict):
        _post_heartbeat(client, WORKER, bridge, job, _snapshot(now[0], "replacement"))
    now[0] += 0.751
    stale_read = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert stale_read["active_stale"] is True and stale_read["disconnected"] is True
    replacement = _snapshot(now[0], "replacement")
    assert _post_heartbeat(client, WORKER, bridge, job, replacement)["ok"] is True
    with pytest.raises(Conflict):
        _post_heartbeat(client, WORKER, bridge, job, _snapshot(now[0], "instance-a"))
    result = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert result["active_snapshot"] == replacement and result["active_stale"] is False


def test_binding_auth_validation_terminal_protection_and_legacy_heartbeat(tmp_path):
    now = [1_800_000_000.0]
    client = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(client)
    active = _snapshot(now[0])
    with pytest.raises(LookupError):
        _post_heartbeat(client, OTHER_WORKER, bridge, job, active)
    with pytest.raises(Conflict):
        _post_heartbeat(client, WORKER, bridge, job + 1, active)
    with pytest.raises(ValueError):
        _post_heartbeat(client, WORKER, bridge, job, {**active, "worker_pid": True})

    assert _post_heartbeat(client, WORKER, bridge, job, active)["ok"] is True
    terminal = {"id": job, "priority": 0, "state": "done", "attempts": 1,
                "result": {"summary": "receipt survives"}, "finished": now[0]}
    client.worker("route-a", "status", {
        "version": 1, "bridge_id": bridge, "job_id": job, "snapshot": terminal,
    })
    assert client.worker("route-a", "status", {
        "version": 1, "bridge_id": bridge, "job_id": job, "snapshot": terminal,
    })["ok"] is True
    with pytest.raises(Conflict):
        _post_heartbeat(client, WORKER, bridge, job, active)
    receipt = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert receipt["state"] == "done"
    assert receipt["receipt"] == {"summary": "receipt survives"}
    assert receipt["active_snapshot"] == active
    assert receipt["active_stale"] is True and receipt["disconnected"] is True
    assert receipt["delivery_state"] == "delivered"

    # Existing worker-level heartbeat payload continues to update route liveness.
    old = client.worker("route-a", "heartbeat", {
        "version": 1, "worker_state": "running", "queued_local": 0, "running_local": 1,
    }, worker_id="worker-a")
    assert old["ok"] is True and old["observed_at"] == now[0]
    receipt = client.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert receipt["worker_heartbeat_at"] == now[0]


def test_replayed_equal_timestamp_never_refreshes_or_replaces_identity(tmp_path):
    now = [1_800_000_000.0]
    store = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(store)
    original = _snapshot(now[0])
    _post_heartbeat(store, WORKER, bridge, job, original)
    now[0] += 0.751
    assert _post_heartbeat(store, WORKER, bridge, job, original)["ignored"] is True
    read = store.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_stale"] is True
    # A stale process cannot be replaced with the same timestamp. A later
    # timestamp is required even though the previous process has expired.
    with pytest.raises(Conflict):
        _post_heartbeat(store, WORKER, bridge, job, _snapshot(
            now[0], "replacement", heartbeat_at=original["heartbeat_at"]
        ))


def test_started_callable_can_publish_without_invented_process_or_session(tmp_path):
    now = [1_800_000_000.0]
    store = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(store)
    started = _snapshot(now[0], provider_pid=None, provider_start_identity=None,
                        provider_alive=None, provider_started=True)
    _post_heartbeat(store, WORKER, bridge, job, started)
    read = store.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_snapshot"]["provider_started"] is True
    assert read["active_snapshot"]["provider_pid"] is None
    assert read["active_snapshot"]["session_id"] is None

    not_started = _snapshot(now[0] + 1, provider_pid=None, provider_start_identity=None,
                            provider_alive=None, provider_started=False)
    with pytest.raises(ValueError):
        _post_heartbeat(store, WORKER, bridge, job, not_started)


def test_quota_unknown_recursive_fields_are_discarded_before_persistence(tmp_path):
    now = [1_800_000_000.0]
    store = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(store)
    hostile = _snapshot(now[0], telemetry={
        "quota": {"status": "not_integrated", "credential": {"deep": "synthetic-secret"}},
        "freshness": "unavailable", "observed_at": None, "age_seconds": None,
        "missing_is_zero": False,
    })
    _post_heartbeat(store, WORKER, bridge, job, hostile)
    read = store.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_snapshot"]["telemetry"]["quota"]["status"] == "not_integrated"
    assert read["active_snapshot"]["telemetry"]["freshness"] == "unavailable"
    assert "synthetic-secret" not in str(read)

    malformed = _snapshot(now[0] + 1, telemetry={
        "quota": None, "freshness": "unavailable", "observed_at": "secret-value",
        "age_seconds": None, "missing_is_zero": False,
    })
    with pytest.raises(ValueError):
        _post_heartbeat(store, WORKER, bridge, job, malformed)


def test_clock_rollback_makes_active_receipt_stale(tmp_path):
    now = [1_800_000_000.0]
    store = _store(tmp_path, lambda: now[0])
    queued, bridge, job = _bound_job(store)
    _post_heartbeat(store, WORKER, bridge, job, _snapshot(now[0]))
    now[0] -= 100
    read = store.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["active_stale"] is True and read["disconnected"] is True


def test_existing_database_without_telemetry_tables_migrates_without_losing_jobs(tmp_path):
    now = [1_800_000_000.0]
    path = tmp_path / "legacy.sqlite3"
    store = QueueRelayStore(path, clock=lambda: now[0])
    queued = store.principal("owner", "route-a", "queue_task", {
        "request_id": "legacy-1", "task": "Already persisted before telemetry migration",
    })
    import sqlite3
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE relay_active_snapshots")
        db.execute("DROP TABLE relay_retired_worker_instances")

    migrated = QueueRelayStore(path, clock=lambda: now[0])
    read = migrated.principal("owner", "route-a", "get_task", {"job_id": queued["job_id"]})
    assert read["request_id"] == "legacy-1"
    assert read["delivery_state"] == "pending"
    assert read["active_snapshot"] is None


def test_worker_credential_authentication_and_route_binding():
    settings = MCPSettings(
        auth_required=True,
        connector_tokens=[],
        queue_workers=[
            QueueWorkerBinding(token=WORKER, route="route-a", worker_id="worker-a"),
            QueueWorkerBinding(token=OTHER_WORKER, route="route-b", worker_id="worker-b"),
        ],
    )

    def request(token=None):
        headers = [(b"origin", b"https://telemetry-test.invalid")]
        if token is not None:
            headers.append((b"authorization", f"Bearer {token}".encode()))
        return Request({
            "type": "http", "method": "POST", "scheme": "https", "path": "/queue/worker/heartbeat",
            "raw_path": b"/queue/worker/heartbeat", "query_string": b"", "headers": headers,
            "server": ("telemetry-test.invalid", 443), "client": ("127.0.0.1", 1234),
        })

    denied, worker = _authenticate_worker(settings, request())
    assert denied.status_code == 401 and worker is None
    denied, worker = _authenticate_worker(settings, request(OWNER))
    assert denied.status_code == 401 and worker is None
    denied, worker = _authenticate_worker(settings, request(WORKER))
    assert denied is None and worker.route == "route-a" and worker.worker_id == "worker-a"
    denied, worker = _authenticate_worker(settings, request(OTHER_WORKER))
    assert denied is None and worker.route == "route-b"


def test_real_heartbeat_route_endpoint_auth_and_dispatch_without_testclient(tmp_path, monkeypatch):
    """Exercise the registered endpoint when TestClient startup stalls."""
    import asyncio
    import httpx
    import profile_os.mcp_server as mcp_server
    from profile_os.mcp_server import create_mcp_app

    now = [1_800_000_000.0]
    store = _store(tmp_path, lambda: now[0])
    _, bridge, job = _bound_job(store)
    settings = MCPSettings(
        auth_required=True,
        queue_workers=[QueueWorkerBinding(token=WORKER, route="route-a", worker_id="worker-a")],
        closeout_code_state_file=str(tmp_path / "closeout.sqlite"),
    )
    app = create_mcp_app(settings=settings, queue_store=store)
    async def inline_threadpool(function):
        return function()
    monkeypatch.setattr(mcp_server, "run_in_threadpool", inline_threadpool)
    assert any(getattr(r, "path", None) == "/queue/worker/heartbeat" for r in app.routes)
    payload = {
        "version": 1, "bridge_id": bridge, "job_id": job,
        "snapshot": _snapshot(now[0]),
    }

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://fixture"
        ) as client:
            denied = await client.post("/queue/worker/heartbeat", json=payload)
            assert denied.status_code == 401
            accepted = await client.post(
                "/queue/worker/heartbeat", headers={"Authorization": f"Bearer {WORKER}"},
                json=payload,
            )
            assert accepted.status_code == 200
            assert accepted.json() == {"version": 1, "ok": True}
    asyncio.run(run())
