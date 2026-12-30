"""Unit tests for profile_os.autonomy_remote_pickup and gateway wiring (gemini, muse, claude)."""
import pytest

from profile_os.autonomy_mcp import AUTONOMY_TOOL_NAMES, BROKER_TOOL_NAMES, AutonomyMCPGateway
from profile_os.autonomy_remote_pickup import RemotePickupError, RemotePickupStore


def test_enqueue_pickup_heartbeat_deliver_roundtrip(tmp_path):
    store = RemotePickupStore(tmp_path / "pickup.sqlite3")
    enq = store.enqueue(
        project_id="jobops",
        target_worker="muse",
        persona="siro",
        payload={"objective": "Render Muse audio"},
    )
    assert enq["state"] == "queued"
    assert enq["target_worker"] == "muse(web)"

    # Another worker cannot steal a muse(web)-targeted task
    assert store.pickup(worker_id="claude") is None
    assert store.pickup(worker_id="gemini") is None

    claimed = store.pickup(worker_id="muse(web)", lease_seconds=120, now=1000.0)
    assert claimed is not None
    assert claimed["task_id"] == enq["task_id"]
    assert claimed["worker_id"] == "muse(web)"
    assert claimed["lease_expires_at"] == 1120.0

    # Heartbeat extends lease
    hb = store.heartbeat(
        task_id=claimed["task_id"],
        worker_id="muse",
        lease_token=claimed["lease_token"],
        lease_seconds=300,
        now=1050.0,
    )
    assert hb["lease_expires_at"] == 1350.0

    # Forged token or wrong worker fails closed
    with pytest.raises(RemotePickupError, match="lease is expired"):
        store.deliver(
            task_id=claimed["task_id"],
            worker_id="claude",
            lease_token=claimed["lease_token"],
            status="succeeded",
            output={"summary": "stolen"},
            now=1060.0,
        )

    delivered = store.deliver(
        task_id=claimed["task_id"],
        worker_id="muse",
        lease_token=claimed["lease_token"],
        status="succeeded",
        output={"summary": "done"},
        usage={"model": "muse-audio-web", "tokens_in": 1200, "tokens_out": 80},
        now=1060.0,
    )
    assert delivered["state"] == "succeeded"
    assert delivered["usage"]["provider"] == "muse(web)"
    assert delivered["usage"]["pool"] == "web: Muse"

    # Replaying delivery fails closed
    with pytest.raises(RemotePickupError):
        store.deliver(
            task_id=claimed["task_id"],
            worker_id="muse",
            lease_token=claimed["lease_token"],
            status="succeeded",
            output={"summary": "replay"},
            now=1065.0,
        )


def test_expired_lease_is_reclaimed_for_next_worker(tmp_path):
    store = RemotePickupStore(tmp_path / "pickup.sqlite3")
    enq = store.enqueue(project_id="inner-garden", target_worker="any", persona="faro", payload={"objective": "test"})
    first = store.pickup(worker_id="gemini", lease_seconds=60, now=1000.0)
    assert first is not None
    assert first["worker_id"] == "google(web)"

    # After expiry, claude(web) can claim it cleanly
    second = store.pickup(worker_id="claude", lease_seconds=60, now=1061.0)
    assert second is not None
    assert second["worker_id"] == "claude(web)"
    assert second["task_id"] == enq["task_id"]
    assert second["lease_token"] != first["lease_token"]


def test_unknown_worker_rejected(tmp_path):
    store = RemotePickupStore(tmp_path / "pickup.sqlite3")
    with pytest.raises(RemotePickupError, match="unsupported remote worker"):
        store.enqueue(project_id="inner-garden", target_worker="unknown-web", persona="siro", payload={})


def test_gateway_mcp_remote_pickup_wiring(tmp_path):
    class _DummyService:
        def authorize(self, _principal, _project, _op, _persona=None):
            return None

    assert {"enqueue_remote_task", "pickup_remote_task", "heartbeat_remote_task", "deliver_remote_task"} <= AUTONOMY_TOOL_NAMES
    assert "enqueue_remote_task" in BROKER_TOOL_NAMES
    assert "pickup_remote_task" not in BROKER_TOOL_NAMES

    store = RemotePickupStore(tmp_path / "gw.sqlite3")
    gw = AutonomyMCPGateway(service=_DummyService(), remote_pickup_store=store)

    enq = gw.call("owner", "enqueue_remote_task", {
        "project_id": "inner-garden-rook",
        "target_worker": "gemini",
        "persona": "trace",
        "payload": {"script": "Cuatro, seis, cuatro, cuatro"},
    })
    assert enq["target_worker"] == "google(web)"

    claimed = gw.call("owner", "pickup_remote_task", {"worker_id": "google(web)"})["task"]
    assert claimed is not None
    assert claimed["task_id"] == enq["task_id"]

    hb = gw.call("owner", "heartbeat_remote_task", {
        "task_id": claimed["task_id"],
        "worker_id": "gemini",
        "lease_token": claimed["lease_token"],
    })
    assert hb["worker_id"] == "google(web)"

    done = gw.call("owner", "deliver_remote_task", {
        "task_id": claimed["task_id"],
        "worker_id": "gemini",
        "lease_token": claimed["lease_token"],
        "status": "succeeded",
        "output": {"summary": "rendered"},
        "usage": {"model": "gemini-4-web"},
    })
    assert done["usage"]["provider"] == "google(web)"
    assert done["usage"]["pool"] == "web: Gemini"
