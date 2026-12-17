"""Offline maintenance contract using the real ledger and broker storage."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import importlib.util
import json
import os
import sqlite3
import sys
from pathlib import Path
from threading import Event
from types import SimpleNamespace
import uuid

import pytest
from psycopg.errors import ObjectNotInPrerequisiteState

from profile_os.autonomy_maintenance import MaintenanceController, canonical_ledger_identity, read_fence
from profile_os.autonomy_mcp import GatewayError
from test_autonomy_store import CanonicalTaskInput, admit, service, task


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def lease_control(tmp_path):
    executor = Path(os.environ["C3_TRUSTED_EXECUTOR_REPO"])
    broker_module = load_module("c5_maintenance_hlb", executor / "host_lease_broker.py")
    path = Path(__file__).parents[1] / "ops/autonomy-source/cutover/lease-maintenance.py"
    control = load_module("maintenance_lease_control", path)
    broker = broker_module.Broker(tmp_path / "hlb")
    identity = control.ledger_identity(broker.path)

    def lease(operation, generation):
        return control.transition(
            broker.path, operation, generation, expected_identity=canonical_ledger_identity(identity),
        )

    return broker, lease, identity


def test_close_serializes_against_inflight_admission_and_preserves_replay(
    service, lease_control, monkeypatch
):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    entering, unblock, closing = Event(), Event(), Event()
    original_project = gateway._active_project

    def pause_after_admission_lock(*args):
        entering.set()
        assert unblock.wait(10)
        return original_project(*args)

    def close():
        closing.set()
        return controller.close()

    monkeypatch.setattr(gateway, "_active_project", pause_after_admission_lock)
    with ThreadPoolExecutor(max_workers=2) as pool:
        submission = pool.submit(admit, gateway)
        assert entering.wait(10)
        closure = pool.submit(close)
        try:
            assert closing.wait(10)
            assert not closure.done()
        finally:
            unblock.set()
        root = submission.result(timeout=15)
        assert closure.result(timeout=15)["admission_open"] is False

    assert admit(gateway) == root
    with pytest.raises(GatewayError, match="closed for maintenance"):
        admit(gateway, key="new", task_id="new")
    assert controller.drain()["blockers"]["outbox"] == 1
    # The preceding gateway binary does not call read_fence. DB triggers
    # still reject its direct provider preparation writes.
    with pytest.raises(ObjectNotInPrerequisiteState, match="admission is closed for maintenance"), connect() as conn:
        conn.execute("""INSERT INTO autonomy_attempts
            (attempt_id,run_id,turn,attempt_no,cleanup_state)
            VALUES(%s,%s,0,1,'prepared')""", (uuid.uuid4(), root["run_id"]))


def test_outbox_claim_before_close_remains_nonidle_after_lost_ack(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    dispatching, finish = Event(), Event()
    calls = []

    class Native:
        def start_root(self, **binding):
            calls.append(binding["logical_run_id"])
            dispatching.set()
            assert finish.wait(15)
            raise TimeoutError("synthetic ACK loss")

    gateway.native_adapter = Native()
    root = admit(gateway)
    with ThreadPoolExecutor(max_workers=1) as pool:
        dispatched = pool.submit(gateway.dispatch_outbox_once)
        try:
            assert dispatching.wait(10)
            assert controller.close()["admission_open"] is False
            assert controller.drain()["blockers"]["outbox"] == 1
        finally:
            finish.set()
        dispatched.result(timeout=15)
    assert gateway.dispatch_outbox_once() is False
    assert calls == [root["run_id"]]
    with connect() as conn:
        row = conn.execute("SELECT state,attempts FROM autonomy_outbox").fetchone()
        assert row == {"state": "uncertain", "attempts": 1}
    assert controller.drain()["idle"] is False


def test_closed_gateway_allows_cleanup_but_rejects_new_provider_and_child_work(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    run = admit(gateway)
    run_id = run["run_id"]
    attempt_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running',native_run_id='coordinator' WHERE run_id=%s", (run_id,))
    gateway.start_attempt({
        "attempt_id": attempt_id, "run_id": run_id, "turn": 0, "attempt_no": 1,
        "started_at": datetime.now(timezone.utc), "cleanup_state": "prepared",
    })
    gateway.admit_provider_turn(run_id, 0, attempt_id)
    gateway.verify_turn_capability = lambda *_: {"capability_id": "test", "turn_id": 0}
    controller.close()
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.authorize_provider_launch(attempt_id)
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.admit_provider_turn(run_id, 0, attempt_id)
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.register_native_attempt(run_id, 1, str(uuid.uuid4()), "activity", "coordinator")
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.spawn_subtask("owner", run_id, "trace", CanonicalTaskInput.model_validate(
            task("child", run["task_id"])), [], "child-key", "fixture-capability")
    gateway.cancel_run("owner", run_id, "cancel-during-fence")
    assert gateway.check_attempt_stop(attempt_id)["reason"] == "cancellation"
    state = controller.drain()
    assert state["blockers"]["turns"] == 1 and state["blockers"]["attempts"] == 1
    assert not state["idle"]


def test_lease_fence_survives_restart_and_unknown_native_state_blocks_reopen(service, lease_control):
    _, connect, _ = service
    broker, lease, identity = lease_control
    existing = broker.acquire("before-close", {"provider_stream": 1})
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    epoch = controller.close()["generation"]
    assert not controller.drain()["idle"]
    with pytest.raises(sqlite3.IntegrityError, match="closed for maintenance"):
        type(broker)(broker.state).acquire("after-close", {"build_test": 1})
    broker.mutate("quarantine", existing["id"], existing["token"])
    assert not controller.drain()["idle"]
    broker.reconcile(existing["id"], lambda _: "synthetic cleanup verified")
    assert controller.drain()["idle"]

    def unreachable():
        raise TimeoutError("synthetic native read failure")

    restarted = MaintenanceController(connect, unreachable, lease, expected_ledger_identity=identity)
    assert not restarted.drain()["idle"]
    assert not restarted.observe()["drained"]
    with pytest.raises(GatewayError, match="current verified drain"):
        restarted.open(epoch)
    assert controller.drain()["idle"]
    with pytest.raises(GatewayError, match="current verified drain"):
        controller.open(epoch - 1)
    assert controller.open(epoch)["admission_open"]
    assert broker.acquire("after-reopen", {"build_test": 1})["state"] == "active"


def test_failed_hlb_close_keeps_database_closed_and_missing_row_does_not_reseed(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control

    def unavailable(*_):
        raise OSError("synthetic HLB outage")

    incomplete = MaintenanceController(connect, lambda: True, unavailable, expected_ledger_identity=identity)
    with pytest.raises(OSError):
        incomplete.close()
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    assert controller.observe()["admission_open"] is False
    assert not controller.drain()["idle"]
    epoch = controller.close()["generation"]
    assert controller.drain()["idle"]
    with connect() as conn:
        conn.execute("DELETE FROM autonomy_maintenance")
    gateway.bootstrap()
    with pytest.raises(GatewayError, match="state is missing"), connect() as conn:
        read_fence(conn)
    assert epoch == 1


def test_legacy_closed_generation_requires_identity_and_fresh_drain(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    with connect() as conn:
        conn.execute("ALTER TABLE autonomy_maintenance DROP COLUMN hlb_ledger_identity")
        conn.execute("UPDATE autonomy_maintenance SET admission_open=false, generation=4, drained=true")
    lease("close", 4)
    gateway.bootstrap()
    with pytest.raises(GatewayError, match="identity is unbound"):
        controller.assert_sealed()
    with pytest.raises(GatewayError, match="identity is unbound"):
        controller.open(4)
    assert controller.close() == {"admission_open": False, "generation": 4, "drained": False}
    assert controller.drain()["idle"]
    assert controller.open(4)["admission_open"]


def test_wrong_ledger_readback_cannot_authorize_drain_or_reopen(service, lease_control):
    _, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    generation = controller.close()["generation"]

    def wrong_readback(operation, generation):
        assert operation == "observe"
        return {**lease(operation, generation), "ledger_identity": {**identity, "inode": identity["inode"] + 1}}

    wrong = MaintenanceController(connect, lambda: True, wrong_readback, expected_ledger_identity=identity)
    assert wrong.drain()["blockers"] == {"external_evidence": 1}
    assert controller.drain()["idle"]
    with pytest.raises(GatewayError, match="readback identity mismatch"):
        wrong.assert_sealed()
    with pytest.raises(GatewayError, match="readback identity mismatch"):
        wrong.open(generation)
    assert controller.observe()["admission_open"] is False
    assert controller.open(generation)["admission_open"]


def test_hlb_rejects_replacement_at_pinned_path_before_mutating_ledger(lease_control):
    broker, control, _ = lease_control
    control("close", 1)
    replaced = broker.path.with_name("original.sqlite3")
    broker.path.rename(replaced)
    with sqlite3.connect(replaced) as source, sqlite3.connect(broker.path) as replacement:
        source.backup(replacement)
    broker.path.chmod(0o600)
    with pytest.raises(ValueError, match="ledger identity mismatch"):
        control("open", 1)
    with sqlite3.connect(broker.path) as replacement:
        assert replacement.execute("SELECT generation, closed FROM autonomy_lease_maintenance").fetchone() == (1, 1)


def test_scheduled_occurrences_are_denied_and_native_disable_can_drain(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    deletions = []

    class Native:
        def create_schedule(self, **_):
            return {"native_trigger_id": "trigger"}

        def disable_schedule(self, **request):
            deletions.append(request["native_trigger_id"])
            return {"applied": True}

    gateway.native_adapter = Native()
    scheduled = gateway.schedule_task(
        "owner", "garden", "trace", CanonicalTaskInput.model_validate(task("scheduled")),
        {"cron": "0 0 * * *", "timezone": "UTC"}, "schedule-key",
    )
    controller.close()
    assert controller.drain()["blockers"]["schedules"] == 1
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.admit_scheduled_occurrence(scheduled["schedule_id"], datetime.now(timezone.utc))
    with pytest.raises(GatewayError, match="closed for maintenance"):
        gateway.schedule_task(
            "owner", "garden", "trace", CanonicalTaskInput.model_validate(task("new-schedule")),
            {"cron": "0 0 * * *", "timezone": "UTC"}, "new-key",
        )
    gateway.disable_schedule("owner", scheduled["schedule_id"], "disable-key")
    gateway.dispatch_outbox_once()
    assert deletions == ["trigger"]
    assert controller.drain()["idle"]


def test_cutover_adapter_uses_private_runtime_readback_and_refuses_unsealed_mutation(
    service, lease_control, tmp_path, monkeypatch
):
    _, _, schema = service
    broker, control, identity = lease_control
    adapter_root = Path(os.environ["AUTONOMY_MAINTENANCE_CONTROLLER_REPO"])
    adapter = load_module("maintenance_cutover_adapter", adapter_root / "ops/autonomy-source/cutover/controller.py")
    cli = tmp_path / "synthetic_hatchet.py"
    cli.write_text(
        "from pathlib import Path\n"
        "from profile_os import autonomy_maintenance_cli as cli\n"
        "cli.native_idle = lambda: Path(__file__).with_name('native-idle').exists()\n"
        "raise SystemExit(cli.main())\n"
    )
    lease_cli = Path(__file__).parents[1] / "ops/autonomy-source/cutover/lease-maintenance.py"
    monkeypatch.setenv("AUTONOMY_MAINTENANCE_HLB_COMMAND", json.dumps(
        [sys.executable, str(lease_cli), "--db", str(broker.path)]
    ))
    monkeypatch.setenv("AUTONOMY_MAINTENANCE_HLB_IDENTITY", json.dumps(identity))
    monkeypatch.setenv("AUTONOMY_MAINTENANCE_DB_URL", os.environ["AUTONOMY_TEST_DATABASE_URL"])
    monkeypatch.setenv("PGOPTIONS", f"-c search_path={schema}")
    effects = []

    class Transport:
        def verify_identity(self):
            pass

        def set_unit_active(self, unit, value):
            effects.append((unit, value))

    controller = object.__new__(adapter.RealCutoverController)
    controller.maintenance_command = (sys.executable, str(cli))
    controller.transports = {"vps": Transport(), "yoga": Transport()}
    controller.unit_map = {"gateway": ("vps", "fixture.service")}
    controller._load_verified_manifest = lambda: None
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "installed"
    link.symlink_to(target)
    paths = {role: {"path": str(target)} for role in adapter.ROLES}
    controller.manifest = {"gateway_link": str(link), "candidate": paths, "previous": paths}
    controller.probe = lambda paths: effects.append(("probe", paths["gateway"]))

    assert controller._read_admission_open()
    assert controller.admission(False)
    assert not controller.drain()
    with pytest.raises(adapter.TransportError, match="without verified drain"):
        controller.set_active({"unit": "gateway", "value": False})
    (tmp_path / "native-idle").touch()
    assert controller.drain()
    controller.set_active({"unit": "gateway", "value": False})
    epoch = controller._maintenance("observe")["generation"]
    # Model interruption after HLB reopen and before PostgreSQL commit.
    control("open", epoch)
    with pytest.raises(adapter.ControllerError, match="evidence unavailable"):
        controller.set_active({"unit": "gateway", "value": True})
    assert not controller._read_admission_open()
    assert controller.admission(False)
    assert controller.drain()
    assert controller.admission(True)
    assert effects == [("fixture.service", False), ("probe", str(target))]


def test_turn_completion_keeps_receipt_and_does_not_dispatch_staged_children(service, lease_control):
    gateway, connect, _ = service
    _, lease, identity = lease_control
    controller = MaintenanceController(connect, lambda: True, lease, expected_ledger_identity=identity)
    root = admit(gateway)
    run_id = root["run_id"]
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (run_id,))
    gateway.verify_turn_capability = lambda *_: {"capability_id": "test", "turn_id": 0}
    child = gateway.spawn_subtask(
        "owner", run_id, "trace", CanonicalTaskInput.model_validate(task("staged", root["task_id"])),
        [], "stage-before-close", "fixture-capability",
    )

    controller.close()
    value = SimpleNamespace(
        run_id=run_id, root_run_id=run_id, project_id="garden",
        task_id=root["task_id"], depth=0, turn=0,
    )
    output = {"task_id": root["task_id"], "status": "done", "summary": "Completed before maintenance.",
              "evidence": [{"description": "Fixture", "reference": "fixture://turn", "verified": True}]}
    receipt = "a" * 64
    canonical = CanonicalTaskInput.model_validate(task(root["task_id"]))
    assert gateway.commit_turn(value, canonical, output, receipt) == []
    assert gateway.commit_turn(value, canonical, output, receipt) == []
    assert gateway.get_result("owner", run_id, receipt)["receipt_hash"] == receipt
    with connect() as conn:
        assert conn.execute("SELECT intent_state FROM autonomy_runs WHERE run_id=%s",
                            (child["run_id"],)).fetchone()["intent_state"] == "accepted"
        assert conn.execute("SELECT count(*) FROM autonomy_turn_children").fetchone()["count"] == 0


def test_hlb_acquisition_serializes_before_durable_close(lease_control, monkeypatch):
    broker, control, identity = lease_control
    locked, release, closing = Event(), Event(), Event()
    used = broker.used

    def pause_in_transaction(db):
        locked.set()
        assert release.wait(5)
        return used(db)

    def close():
        closing.set()
        return control("close", 1)

    monkeypatch.setattr(broker, "used", pause_in_transaction)
    with ThreadPoolExecutor(max_workers=2) as pool:
        acquired = pool.submit(broker.acquire, "contender", {"provider_stream": 1})
        assert locked.wait(5)
        closed = pool.submit(close)
        try:
            assert closing.wait(5)
            assert not closed.done()
        finally:
            release.set()
        assert acquired.result(timeout=5)["state"] == "active"
        assert closed.result(timeout=5) == {
            "generation": 1, "closed": True, "idle": False, "ledger_identity": identity,
        }
    with pytest.raises(sqlite3.IntegrityError, match="closed for maintenance"):
        broker.acquire("later", {"build_test": 1})


def test_stale_snapshot_isolation_cannot_bypass_fence(service):
    _, connect, _ = service
    with connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        with pytest.raises(GatewayError, match="transaction isolation is unsupported"):
            read_fence(conn, lock="shared")
        with pytest.raises(ObjectNotInPrerequisiteState, match="admission is closed"), conn.transaction():
            conn.execute("INSERT INTO autonomy_runs (run_id) VALUES (%s)", (uuid.uuid4(),))
