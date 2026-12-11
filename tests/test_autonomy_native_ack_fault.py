from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
import os
import stat
from types import SimpleNamespace
from uuid import uuid4

import pytest

from profile_os import autonomy_native_ack_fault as fault, autonomy_pilot as pilot
from profile_os.autonomy_pilot import CoordinatorInput
from profile_os.autonomy_store import PostgresAutonomyService


class Adapter:
    def __init__(self):
        self.calls = []
        self.response = {"native_run_id": "opaque/native-run-1"}
        self.failure = None

    def start_root(self, **kwargs):
        self.calls.append(kwargs)
        if self.failure is not None:
            raise self.failure
        return self.response


@pytest.fixture
def scenario(tmp_path):
    namespace = tmp_path / "private"
    namespace.mkdir(mode=0o700)
    config = namespace / "ack.json"
    proof = namespace / "ack.used.json"
    now = datetime.now(timezone.utc)
    run_id = str(uuid4())
    envelope = CoordinatorInput(
        project_id=str(uuid4()), task_id=str(uuid4()), run_id=run_id,
        root_run_id=run_id, deadline_at=now.isoformat(),
    ).model_dump(mode="json")
    args = {"logical_run_id": run_id, "input_envelope": envelope,
            "idempotency_key": f"autonomy-root:{run_id}"}

    def write_config(expires_at=now + timedelta(minutes=5)):
        _private_json(config, {"schema_version": 1, "project_id": envelope["project_id"],
                               "task_id": envelope["task_id"],
                               "expires_at": expires_at.isoformat().replace("+00:00", "Z")})

    def install(adapter, *, scope_check=lambda project_id, task_id: True, clock=lambda: now):
        fault.install_native_ack_fault(adapter, fault_file=config, namespace=namespace,
                                      scope_check=scope_check, now=clock)

    write_config()
    return config, proof, now, args, write_config, install


def _private_json(path, value):
    path.touch(mode=0o600, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


@pytest.mark.parametrize("field", ["project_id", "task_id"])
def test_unmatched_root_is_delegated_unchanged(scenario, field):
    _, proof, _, args, _, install = scenario
    adapter = Adapter()

    def unexpected_scope(project_id, task_id):
        pytest.fail("unmatched requests must not consult fixture scope")

    install(adapter, scope_check=unexpected_scope)
    args["input_envelope"][field] = str(uuid4())
    assert adapter.start_root(**args) is adapter.response
    assert adapter.calls == [args]
    assert adapter.calls[0]["input_envelope"] is args["input_envelope"]
    assert not proof.exists()


def test_valid_root_starts_once_writes_private_proof_then_discards_ack(scenario):
    _, proof, now, args, _, install = scenario
    adapter = Adapter()
    observed_scope = []

    def scope_check(project_id, task_id):
        observed_scope.append((project_id, task_id))
        return True

    install(adapter, scope_check=scope_check)
    with pytest.raises(fault.NativeAckDiscarded, match="after proof persisted"):
        adapter.start_root(**args)
    envelope = args["input_envelope"]
    assert observed_scope == [(envelope["project_id"], envelope["task_id"])]
    assert stat.S_IMODE(proof.stat().st_mode) == 0o600
    assert json.loads(proof.read_text()) == {
        "schema_version": 1, "project_id": envelope["project_id"], "task_id": envelope["task_id"],
        "logical_run_id": args["logical_run_id"], "idempotency_key": args["idempotency_key"],
        "native_run_id": "opaque/native-run-1", "fault": "native_trigger_ack_discarded",
    }
    with pytest.raises(fault.NativeAckDiscarded, match="already discarded"):
        adapter.start_root(**args)
    assert adapter.calls == [args]

    restarted = Adapter()
    install(restarted, clock=lambda: now + timedelta(hours=1))
    with pytest.raises(fault.NativeAckDiscarded, match="already discarded"):
        restarted.start_root(**args)
    assert restarted.calls == []


def test_concurrent_matching_calls_share_one_native_start(scenario):
    _, _, _, args, _, install = scenario
    adapter = Adapter()
    install(adapter)
    with ThreadPoolExecutor(max_workers=4) as pool:
        attempts = [pool.submit(adapter.start_root, **args) for _ in range(4)]
        for attempt in attempts:
            with pytest.raises(fault.NativeAckDiscarded):
                attempt.result(timeout=3)
    assert adapter.calls == [args]


def test_expired_unused_config_delegates(scenario):
    _, proof, now, args, write_config, install = scenario
    adapter = Adapter()
    write_config(now)
    install(adapter)
    assert adapter.start_root(**args) is adapter.response
    assert adapter.calls == [args]
    assert not proof.exists()


def test_rejects_excessive_ttl(scenario):
    _, proof, now, args, write_config, install = scenario
    adapter = Adapter()
    write_config(now + timedelta(minutes=16))
    install(adapter)
    with pytest.raises(RuntimeError, match="15 minutes"):
        adapter.start_root(**args)
    assert adapter.calls == []
    assert not proof.exists()


@pytest.mark.parametrize("malformation", ["no_parent_key", "non_root", "scope_denied"])
def test_invalid_matching_root_is_rejected_before_start(scenario, malformation):
    _, proof, _, args, _, install = scenario
    adapter = Adapter()
    install(adapter, scope_check=lambda project_id, task_id: malformation != "scope_denied")
    if malformation == "no_parent_key":
        del args["input_envelope"]["parent_run_id"]
    if malformation == "non_root":
        args["input_envelope"]["depth"] = 1
    with pytest.raises(RuntimeError, match="scope or root envelope"):
        adapter.start_root(**args)
    assert adapter.calls == []
    assert not proof.exists()


@pytest.mark.parametrize("change, message", [
    ("config_mode", "regular 0600"),
    ("namespace_mode", "mode 0700"),
    ("config_symlink", "unsafe or inaccessible fault config"),
    ("namespace_symlink", "unsafe or inaccessible fault namespace"),
    ("config_hardlink", "with one link"),
    ("config_fifo", "regular 0600"),
    ("config_duplicate_key", "invalid fault JSON"),
    ("config_oversize", "exceeds the size limit"),
])
def test_unsafe_configs_fail_closed(scenario, change, message):
    config, proof, _, args, _, install = scenario
    adapter = Adapter()
    install(adapter)
    if change == "config_mode":
        config.chmod(0o644)
    elif change == "namespace_mode":
        config.parent.chmod(0o755)
    elif change == "config_symlink":
        target = config.with_name("other.json")
        config.rename(target)
        config.symlink_to(target)
    elif change == "namespace_symlink":
        target = config.parent.with_name("other")
        config.parent.rename(target)
        config.parent.symlink_to(target, target_is_directory=True)
    elif change == "config_hardlink":
        config.with_name("other.json").hardlink_to(config)
    elif change == "config_fifo":
        config.unlink()
        os.mkfifo(config, 0o600)
    elif change == "config_duplicate_key":
        config.write_text('{"schema_version":2,' + config.read_text()[1:])
    else:
        config.write_bytes(b" " * 4097)
    with pytest.raises(RuntimeError, match=message):
        adapter.start_root(**args)
    assert adapter.calls == []
    assert not proof.exists()


@pytest.mark.parametrize("change, message", [
    ("invalid_json", "corrupt or unsafe"), ("wrong_fields", "corrupt used fault proof schema"),
    ("unsafe_mode", "corrupt or unsafe"), ("symlink", "corrupt or unsafe"),
    ("different_run", "conflicts with this root binding"),
    ("different_key", "conflicts with this root binding"),
])
def test_proof_conflicts_and_corruption_never_retrigger(scenario, change, message):
    _, proof, _, args, _, install = scenario
    adapter = Adapter()
    install(adapter)
    with pytest.raises(fault.NativeAckDiscarded):
        adapter.start_root(**args)
    if change == "invalid_json":
        proof.write_bytes(b"{")
    elif change == "wrong_fields":
        _private_json(proof, {"schema_version": 1})
    elif change == "unsafe_mode":
        proof.chmod(0o644)
    elif change == "symlink":
        target = proof.with_name("elsewhere.json")
        proof.rename(target)
        proof.symlink_to(target)
    elif change == "different_run":
        run_id = str(uuid4())
        args = {**args, "logical_run_id": run_id,
                "input_envelope": {**args["input_envelope"], "run_id": run_id, "root_run_id": run_id}}
    else:
        args = {**args, "idempotency_key": "changed"}
    restarted = Adapter()
    install(restarted)
    with pytest.raises(RuntimeError, match=message):
        restarted.start_root(**args)
    assert restarted.calls == []


def test_native_failure_propagates_without_success_proof(scenario):
    _, proof, _, args, _, install = scenario
    adapter = Adapter()
    adapter.failure = TimeoutError("engine call timed out")
    install(adapter)
    with pytest.raises(TimeoutError) as error:
        adapter.start_root(**args)
    assert error.value is adapter.failure
    assert adapter.calls == [args]
    assert not proof.exists()


def test_failed_proof_write_does_not_repeat_an_acknowledged_start(scenario, monkeypatch):
    _, proof, _, args, _, install = scenario
    adapter = Adapter()
    install(adapter)

    def write_failed(*args):
        raise OSError("fault namespace storage unavailable")

    monkeypatch.setattr(fault, "_write_proof", write_failed)
    with pytest.raises(OSError, match="storage unavailable"):
        adapter.start_root(**args)
    with pytest.raises(RuntimeError, match="already returned"):
        adapter.start_root(**args)
    assert adapter.calls == [args]
    assert not proof.exists()


@pytest.mark.parametrize("enabled, authorized", [(False, False), (True, True), (True, False)])
def test_pilot_adapter_requires_private_opt_in_and_canonical_scope(scenario, monkeypatch, enabled, authorized):
    config, proof, _, args, _, _ = scenario
    native_calls = []
    scope_reads = []

    class FixtureConnection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, query, params):
            scope_reads.append((query, params))
            return SimpleNamespace(fetchone=lambda: {"found": 1} if authorized else None)

    def native_start(**kwargs):
        native_calls.append(kwargs)
        return SimpleNamespace(workflow_run_id="opaque/id")

    hatchet = SimpleNamespace(workflow=lambda **kwargs: SimpleNamespace(run=native_start))
    service = PostgresAutonomyService(FixtureConnection)
    pytest.importorskip("hatchet_sdk")
    monkeypatch.setattr(pilot, "create_isolated_gateway_app", lambda **kwargs: SimpleNamespace(state=SimpleNamespace()))
    pilot.build_isolated_pilot(service=service, hatchet=hatchet, canonical_task_model=None,
        canonical_output_model=None, settings=None, worker_grants={}, start_outbox_dispatcher=False,
        native_ack_fault_file=config if enabled else None)

    if not enabled:
        assert service.native_adapter.start_root(**args) == {"native_run_id": "opaque/id"}
        assert scope_reads == []
        assert len(native_calls) == 1
        assert not proof.exists()
        return
    if not authorized:
        with pytest.raises(RuntimeError, match="scope or root envelope"):
            service.native_adapter.start_root(**args)
        assert native_calls == []
        assert not proof.exists()
    else:
        with pytest.raises(fault.NativeAckDiscarded):
            service.native_adapter.start_root(**args)
        assert len(native_calls) == 1
        assert json.loads(proof.read_text())["native_run_id"] == "opaque/id"
    assert len(scope_reads) == 1
    _, params = scope_reads[0]
    assert params == (args["input_envelope"]["project_id"], args["input_envelope"]["task_id"],
                      "autonomy_orchestration_fixture_v1", "Q1 fixture node A",
                      '["Fixed deterministic provider-free Q1 qualification fixture."]')


def test_native_ack_scope_against_postgresql():
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    import psycopg
    from psycopg.types.json import Jsonb

    with psycopg.connect(dsn) as conn:
        conn.execute("CREATE TEMP TABLE autonomy_projects (project_id text, environment text, active boolean)")
        conn.execute("""CREATE TEMP TABLE autonomy_project_versions
            (project_id text, version bigint, authored_by_run text, checkpoint jsonb)""")
        conn.execute("""CREATE TEMP TABLE autonomy_tasks
            (task_id text, project_id text, parent_task_id text, canonical_input jsonb)""")
        conn.execute("INSERT INTO autonomy_projects VALUES ('project', 'pilot', true)")
        conn.execute("INSERT INTO autonomy_project_versions VALUES ('project', 1, NULL, %s)", (Jsonb({
            "canonical_project_name": "autonomy_orchestration_fixture_v1",
        }),))
        conn.execute("INSERT INTO autonomy_tasks VALUES ('task', 'project', NULL, %s)", (Jsonb({
            "task_id": "task", "objective": "Q1 fixture node A", "allowed_actions": [],
            "context": ["Fixed deterministic provider-free Q1 qualification fixture."],
        }),))
        service = PostgresAutonomyService(lambda: nullcontext(conn))
        assert pilot._native_ack_fault_scope(service, "project", "task")
        assert not pilot._native_ack_fault_scope(service, "other-project", "task")
        assert not pilot._native_ack_fault_scope(service, "project", "other-task")
        for update in (
            "UPDATE autonomy_projects SET active = false",
            "UPDATE autonomy_projects SET environment = 'production'",
            "UPDATE autonomy_project_versions SET version=2",
            "UPDATE autonomy_project_versions SET authored_by_run='later'",
            "UPDATE autonomy_project_versions SET checkpoint='{}'",
            "UPDATE autonomy_tasks SET parent_task_id='another-task'",
            "UPDATE autonomy_tasks SET canonical_input=canonical_input - 'allowed_actions'",
            "UPDATE autonomy_tasks SET canonical_input=canonical_input - 'context'",
            "UPDATE autonomy_tasks SET canonical_input=canonical_input - 'objective'",
        ):
            conn.execute("SAVEPOINT scope_case")
            conn.execute(update)
            assert not pilot._native_ack_fault_scope(service, "project", "task"), update
            conn.execute("ROLLBACK TO scope_case")
            conn.execute("RELEASE scope_case")
