"""Cross-store recovery over the real gateway and lease owner CLIs."""

import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import psycopg
import pytest

from profile_os.autonomy_store import PostgresAutonomyService
from test_disaster_recovery_restore import isolated_pg_cluster


GATEWAY = Path(__file__).resolve().parents[1]
LEASE_MAINTENANCE = GATEWAY / "ops/autonomy-source/cutover/lease-maintenance.py"
# This harness replaces only the native observation and, when requested,
# withholds a response after the real HLB subprocess has committed.
GATEWAY_ENTRY = """\
import os
from profile_os import autonomy_maintenance_cli as cli

def native_idle():
    if os.environ.get("DR_NATIVE_UNAVAILABLE"):
        raise TimeoutError("fixture native observation unavailable")
    return True

cli.native_idle = native_idle
raise SystemExit(cli.main())
"""

HLB_ENTRY = """\
import os
import subprocess
import sys

result = subprocess.run([sys.executable, *sys.argv[1:]], check=False)
if os.environ.get("DR_LOST_ACK") == sys.argv[-2]:
    raise SystemExit(73)
raise SystemExit(result.returncode)
"""


def ledger_pin(path):
    spec = importlib.util.spec_from_file_location("dr_lease_maintenance", LEASE_MAINTENANCE)
    owner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(owner)
    return owner.ledger_identity(path)


def seal_alternate_ledger(broker, generation):
    pin = ledger_pin(broker.path)
    expected_identity = json.dumps(pin, sort_keys=True, separators=(",", ":"))
    result = subprocess.run(
        [sys.executable, str(LEASE_MAINTENANCE), "--db", str(broker.path),
         "--expected-identity", expected_identity, "close", str(generation)],
        check=True, capture_output=True, text=True, timeout=30,
    )
    assert json.loads(result.stdout) == {
        "generation": generation, "closed": True, "idle": True, "ledger_identity": pin,
    }
    return expected_identity


@pytest.fixture
def recovery_runtime(isolated_pg_cluster, tmp_path, monkeypatch):
    cluster = isolated_pg_cluster
    monkeypatch.setenv("AUTONOMY_DB_OWNER_URL", cluster["owner_dsn"])
    monkeypatch.setenv("AUTONOMY_DB_APP_URL", cluster["app_dsn"])
    PostgresAutonomyService.bootstrap_from_owner_env()
    executor = Path(os.environ["C3_TRUSTED_EXECUTOR_REPO"])
    spec = importlib.util.spec_from_file_location("dr_hlb", executor / "host_lease_broker.py")
    hlb = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = hlb
    spec.loader.exec_module(hlb)
    broker = hlb.Broker(tmp_path / "hlb")
    wrong_broker = hlb.Broker(tmp_path / "other-hlb")
    env = {
        **os.environ,
        "AUTONOMY_MAINTENANCE_DB_URL": cluster["owner_dsn"],
        "AUTONOMY_MAINTENANCE_HLB_IDENTITY": json.dumps(ledger_pin(broker.path)),
    }

    def with_ledger(ledger):
        return json.dumps([
            sys.executable, "-c", HLB_ENTRY,
            str(LEASE_MAINTENANCE),
            "--db", str(ledger),
        ])

    env["AUTONOMY_MAINTENANCE_HLB_COMMAND"] = with_ledger(broker.path)

    def cli(*args, expected=0, **fault):
        result = subprocess.run(
            [sys.executable, "-c", GATEWAY_ENTRY, *map(str, args)],
            env={**env, **fault}, capture_output=True, text=True, timeout=30,
        )
        assert result.returncode == expected, result
        if expected == 0:
            return json.loads(result.stdout)
        assert "failed closed" in result.stderr

    return cluster, broker, wrong_broker, env, with_ledger, cli


def test_close_and_reopen_interruption(recovery_runtime, tmp_path):
    cluster, broker, _, _, with_ledger, cli = recovery_runtime

    cli("close", expected=1, AUTONOMY_MAINTENANCE_HLB_COMMAND=with_ledger(tmp_path / "missing"))
    assert cli("observe") == {"admission_open": False, "generation": 1, "drained": False}
    assert cli("drain")["blockers"] == {"external_evidence": 1}
    with psycopg.connect(cluster["app_dsn"]) as conn:
        with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="closed for maintenance"):
            conn.execute("INSERT INTO autonomy_runs (run_id) VALUES (gen_random_uuid())")

    cli("close", expected=1, DR_LOST_ACK="close")
    with pytest.raises(sqlite3.IntegrityError, match="closed for maintenance"):
        type(broker)(broker.state).acquire("closed", {"build_test": 1})
    generation = cli("close")["generation"]
    assert generation == 1
    assert cli("drain", DR_NATIVE_UNAVAILABLE="1")["blockers"] == {"external_evidence": 1}
    assert cli("drain")["idle"]
    assert cli("assert_sealed")["idle"]
    cli("open", generation - 1, expected=1)
    cli("open", generation, expected=1, DR_NATIVE_UNAVAILABLE="1")

    cli("open", generation, expected=1, DR_LOST_ACK="open")
    assert cli("observe") == {"admission_open": False, "generation": generation, "drained": True}
    with sqlite3.connect(broker.path) as conn:
        assert conn.execute("SELECT generation, closed FROM autonomy_lease_maintenance").fetchone() == (generation, 0)
    cli("assert_sealed", expected=1)
    assert cli("close")["generation"] == generation
    assert cli("drain")["idle"]
    assert cli("open", generation)["admission_open"]
    assert type(broker)(broker.state).acquire("after-recovery", {"build_test": 1})["state"] == "active"


def test_wrong_ledger_readback_requires_independent_identity(recovery_runtime):
    _, broker, wrong_broker, _, with_ledger, cli = recovery_runtime
    generation = cli("close")["generation"]
    wrong = {"AUTONOMY_MAINTENANCE_HLB_COMMAND": with_ledger(wrong_broker.path)}
    wrong_pin = seal_alternate_ledger(wrong_broker, generation)
    wrong_pair = {**wrong, "AUTONOMY_MAINTENANCE_HLB_IDENTITY": wrong_pin}

    for substituted in (wrong, wrong_pair):
        sealed = cli("drain")
        assert sealed["idle"] and sealed["generation"] == generation
        cli("close", expected=1, **substituted)
        cli("assert_sealed", expected=1, **substituted)
        cli("open", generation, expected=1, **substituted)
        denied = cli("drain", **substituted)
        assert denied == {
            "admission_open": False, "generation": generation, "drained": False,
            "idle": False, "blockers": {"external_evidence": 1},
        }
        for ledger in (broker.path, wrong_broker.path):
            with sqlite3.connect(ledger) as conn:
                assert conn.execute("SELECT generation, closed FROM autonomy_lease_maintenance").fetchone() == (generation, 1)

    assert cli("drain")["idle"]
    assert cli("assert_sealed")["idle"]
    assert cli("open", generation)["admission_open"]
    assert broker.acquire("after-identity-denial", {"build_test": 1})["state"] == "active"
    with sqlite3.connect(wrong_broker.path) as conn:
        assert conn.execute("SELECT generation, closed FROM autonomy_lease_maintenance").fetchone() == (generation, 1)
