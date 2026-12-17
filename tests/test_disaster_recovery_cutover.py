"""Synthetic host cutover with real PostgreSQL and HLB maintenance commands."""

import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys

import psycopg
import pytest

from profile_os.autonomy_store import PostgresAutonomyService
from test_disaster_recovery_restore import _load_backup_restore, _run_backup_restore
from test_disaster_recovery_transitions import GATEWAY_ENTRY, isolated_pg_cluster, recovery_runtime, seal_alternate_ledger


@pytest.fixture(scope="module")
def host_fixture():
    source = Path(os.environ["DR_CONTROLLER_REPO"]) / "tests/test_cutover_controller_qualification.py"
    spec = importlib.util.spec_from_file_location("dr_cutover_host_fixture", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    cls = module.TestRealCutoverControllerQualification
    try:
        cls.setUpClass()
        yield cls()
    finally:
        cls.doClassCleanups()


def wire_runtime(ctx, env):
    config = json.loads(ctx["config_path"].read_text())
    config["maintenance_command"] = [sys.executable, "-c", GATEWAY_ENTRY]
    ctx["config_path"].write_text(json.dumps(config))
    ctx["env"].update(env)


def test_coordinated_cutover(host_fixture, recovery_runtime):
    _, broker, _, env, _, cli = recovery_runtime
    ctx = host_fixture._build_env()
    wire_runtime(ctx, env)
    result = host_fixture._run_cutover(ctx)
    assert result.returncode == 0, result.stderr
    assert "Candidate release and admission state verified" in result.stdout
    assert ctx["gateway_link"].resolve() == Path(host_fixture.releases["candidate"]["gateway"]["path"])
    assert cli("observe") == {"admission_open": True, "generation": 1, "drained": False}
    assert broker.acquire("after-cutover", {"build_test": 1})["state"] == "active"


def test_uncertain_rollback_restore_then_operator_reconcile(host_fixture, recovery_runtime, tmp_path, monkeypatch):
    from coordinated import Cutover, Controller, File, FILES, verify_roles

    cluster, broker, wrong_broker, env, with_ledger, cli = recovery_runtime
    ctx = host_fixture._build_env(faults=[
        ["start autonomy-v1-executor.service", "before"],
        ["daemon-reload", "before"],
    ])
    wire_runtime(ctx, env)
    result = host_fixture._run_cutover(ctx)
    assert result.returncode != 0
    assert "Rollback uncertain. Admission fenced." in result.stderr
    journal = ctx["state_dir"] / "unresolved"
    snapshot_path = journal / "snapshot.json"
    snapshot_bytes = snapshot_path.read_bytes()
    snapshot = json.loads(snapshot_bytes)
    assert host_fixture._run_cutover(ctx).returncode != 0
    assert snapshot_path.read_bytes() == snapshot_bytes

    sealed = cli("observe")
    assert not sealed["admission_open"] and sealed["generation"] == 1
    with sqlite3.connect(broker.path) as conn:
        assert conn.execute("SELECT generation, closed FROM autonomy_lease_maintenance").fetchone() == (1, 1)
    backup_restore = _load_backup_restore(cluster["pg_env"], cluster["pg_bin"])
    key = tmp_path / "synthetic-cutover.key"
    key.touch(mode=0o600)
    key.write_text("synthetic cutover restore fixture key\n")
    archive = tmp_path / "cutover.enc"
    _run_backup_restore(backup_restore, "backup", "autonomy", archive, key)
    restored = "autonomy_restore_cutover01"
    assert _run_backup_restore(
        backup_restore, "restore", "autonomy", archive, key, "--restore-name", restored,
    )["restored"]
    app_dsn = cluster["restore_app_dsn"](restored)
    with psycopg.connect(app_dsn) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT generation FROM autonomy_maintenance")
    owner_dsn = cluster["restore_owner_dsn"](restored)
    monkeypatch.setenv("AUTONOMY_DB_OWNER_URL", owner_dsn)
    monkeypatch.setenv("AUTONOMY_DB_APP_URL", app_dsn)
    PostgresAutonomyService.bootstrap_from_owner_env()
    env["AUTONOMY_MAINTENANCE_DB_URL"] = owner_dsn
    with psycopg.connect(app_dsn) as conn:
        assert conn.execute("SELECT admission_open,generation FROM autonomy_maintenance").fetchone() == (False, 1)
    assert cli("observe") == sealed
    wrong_pin = seal_alternate_ledger(wrong_broker, sealed["generation"])
    wrong = {
        "AUTONOMY_MAINTENANCE_HLB_COMMAND": with_ledger(wrong_broker.path),
        "AUTONOMY_MAINTENANCE_HLB_IDENTITY": wrong_pin,
    }
    cli("close", expected=1, **wrong)
    assert cli("drain", **wrong)["blockers"] == {"external_evidence": 1}

    # Reconstruct only the owner-approved rollback inputs from the preserved
    # fixture journal. The implementation has no resume entrypoint.
    config = Path(ctx["config_path"])
    for name, value in ctx["env"].items():
        if name.startswith("STUB_"):
            monkeypatch.setenv(name, value)
    for name, value in env.items():
        if name.startswith("AUTONOMY_MAINTENANCE_"):
            monkeypatch.setenv(name, value)
    monkeypatch.setenv("AUTONOMY_CUTOVER_CONTROLLER_CONFIG", str(config))
    controller_path = Path(os.environ["DR_CONTROLLER_REPO"]) / "ops/autonomy-source/cutover/controller.py"
    transaction = object.__new__(Cutover)
    transaction.controller = Controller(controller_path)
    transaction.manifest = snapshot["manifest"]
    transaction.link = Path(transaction.manifest["gateway_link"])
    transaction.journal = journal
    transaction.original = snapshot["state"]
    transaction.original_link = snapshot["link"]
    transaction.previous = verify_roles(transaction.manifest["previous"])
    transaction.paths = {name: Path(transaction.manifest["files"][name]["path"]) for name in FILES}
    transaction.before = {
        name: File((journal / name).read_bytes(), *snapshot["metadata"][name])
        if snapshot["metadata"][name] else None
        for name in FILES
    }
    transaction.fence()
    transaction.controller.confirm("drain")
    transaction.apply(transaction.original, transaction.before, transaction.original_link)
    transaction.verify(transaction.original, transaction.before, transaction.original_link, transaction.previous)
    assert cli("assert_sealed")["generation"] == 1
    transaction.release()
    assert cli("observe") == {"admission_open": True, "generation": 1, "drained": False}
    assert ctx["gateway_link"].resolve() == Path(transaction.previous["gateway"])
    assert snapshot_path.read_bytes() == snapshot_bytes
    assert broker.acquire("after-verified-rollback", {"build_test": 1})["state"] == "active"
