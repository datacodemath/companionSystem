"""Unit tests for profile_os.autonomy_remote_pickup (Muse & Claude Free pull workers)."""
import pytest

from profile_os.autonomy_remote_pickup import RemotePickupError, RemotePickupStore


def test_enqueue_pickup_heartbeat_deliver_roundtrip(tmp_path):
    store = RemotePickupStore(tmp_path / "pickup.sqlite3")
    enq = store.enqueue(
        project_id="jobops",
        target_worker="muse",
        persona="hilo",
        payload={"objective": "Research remote pickup"},
    )
    assert enq["state"] == "queued"

    # Another worker cannot steal a muse-targeted task
    assert store.pickup(worker_id="claude-free") is None

    claimed = store.pickup(worker_id="muse", lease_seconds=120, now=1000.0)
    assert claimed is not None
    assert claimed["task_id"] == enq["task_id"]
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
            worker_id="claude-free",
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
        usage={"model": "claude-sonnet-5-5-low", "tokens_in": 1200, "tokens_out": 80},
        now=1060.0,
    )
    assert delivered["state"] == "succeeded"
    assert delivered["usage"]["pool"] == "agy: Claude"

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
    first = store.pickup(worker_id="muse", lease_seconds=60, now=1000.0)
    assert first is not None

    # After expiry, claude-free can claim it cleanly
    second = store.pickup(worker_id="claude-free", lease_seconds=60, now=1061.0)
    assert second is not None
    assert second["task_id"] == enq["task_id"]
    assert second["lease_token"] != first["lease_token"]
