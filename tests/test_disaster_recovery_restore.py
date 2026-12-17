"""Encrypted restoration of a closed maintenance generation, adapted from the candidate migration rehearsal."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import types
from typing import Any
import uuid

import psycopg
import pytest


REPO_ROOT = Path(__file__).resolve().parent.parent
BASELINE_COMMIT = "172ce2015b1967a27d6ce17dca28a8063ae9cba2"
PRECEDING_COMMIT = "723be68e4a9ab51b977380569f2307eab65f7731"


def _find_pg_bin() -> Path:
    for candidate in (
        os.environ.get("PG_BIN_DIR"),
        "/home/agent/work/c3-pg-test/package/pgserver/pginstall/bin",
        "/usr/lib/postgresql/16/bin",
    ):
        if candidate and (Path(candidate) / "initdb").is_file():
            return Path(candidate)
    initdb = shutil.which("initdb")
    if initdb:
        return Path(initdb).parent
    pytest.skip("PostgreSQL binaries (initdb/pg_ctl/psql/pg_dump) not available")


def _load_baseline_package(tmp_path: Path, commit=BASELINE_COMMIT, package="baseline_profile_os") -> types.ModuleType:
    """Load real baseline profile_os modules from git commit BASELINE_COMMIT."""
    pkg_root = tmp_path / "baseline_pkg"
    pkg_dir = pkg_root / package
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")

    files = subprocess.check_output(
        ["git", "-C", str(REPO_ROOT), "ls-tree", "--name-only", f"{commit}:profile_os"],
        text=True,
    ).splitlines()
    for filename in files:
        if filename.startswith("autonomy_") and filename.endswith(".py"):
            src = subprocess.check_output(
                ["git", "-C", str(REPO_ROOT), "show", f"{commit}:profile_os/{filename}"],
                text=True,
            )
            (pkg_dir / filename).write_text(src, encoding="utf-8")

    if str(pkg_root) not in sys.path:
        sys.path.insert(0, str(pkg_root))

    import importlib
    return importlib.import_module(f"{package}.autonomy_store")


def _load_backup_restore(pg_env: dict[str, str], pg_bin: Path):
    spec = importlib.util.spec_from_file_location(
        "autonomy_backup_restore_rehearsal",
        REPO_ROOT / "ops/autonomy-source/vps/backup_restore.py",
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def _local_pg(program: str, *args: str, **kwargs: Any):
        env = {**os.environ, **pg_env}
        return subprocess.run([str(pg_bin / program), *args], check=True, env=env, **kwargs)

    module.pg = _local_pg
    return module


def _run_backup_restore(module: Any, operation: str, database: str, archive: Path, key_file: Path, *extra: str) -> dict[str, Any]:
    old_argv = sys.argv
    try:
        sys.argv = [
            "backup_restore.py",
            operation,
            database,
            str(archive),
            "--key-file",
            str(key_file),
            *extra,
        ]
        # Capture stdout from module.main()
        import io
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with redirect_stdout(buf):
            module.main()
        return json.loads(buf.getvalue().strip())
    finally:
        sys.argv = old_argv


class _DummyTask:
    def __init__(self, task_id: str, objective: str) -> None:
        self.task_id = task_id
        self.parent_id = None
        self.hydration_mode = "workbench"
        self.objective = objective
        self.context = ["synthetic rehearsal context"]
        self.repository = "datacodemath/companions-platform-private"
        self.branch = "work/autonomy-candidate-db-migration-rehearsal"
        self.base_commit = PRECEDING_COMMIT
        self.allowed_actions = ["read", "test"]
        self.constraints = ["offline synthetic only"]
        self.time_limit_minutes = 15
        self.deliverable = "synthetic deliverable"
        self.acceptance_criteria = ["exact continuity"]
        self.model = "synthetic-model"
        self.reasoning_effort = "low"

    def model_copy(self, *, update: dict[str, Any] | None = None) -> "_DummyTask":
        copy = _DummyTask(self.task_id, self.objective)
        if update:
            for k, v in update.items():
                setattr(copy, k, v)
        return copy

    @classmethod
    def model_validate(cls, data: dict[str, Any]) -> "_DummyTask":
        return cls(data["task_id"], data["objective"])

    def model_dump(self, mode: str = "json") -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "parent_id": self.parent_id,
            "hydration_mode": self.hydration_mode,
            "objective": self.objective,
            "context": self.context,
            "repository": self.repository,
            "branch": self.branch,
            "base_commit": self.base_commit,
            "allowed_actions": self.allowed_actions,
            "constraints": self.constraints,
            "time_limit_minutes": self.time_limit_minutes,
            "deliverable": self.deliverable,
            "acceptance_criteria": self.acceptance_criteria,
            "model": self.model,
            "reasoning_effort": self.reasoning_effort,
        }


@pytest.fixture()
def isolated_pg_cluster(tmp_path: Path):
    pg_bin = _find_pg_bin()
    pg_data = tmp_path / "pg-data"
    pg_sock = tmp_path / "pg-sock"
    pg_tmp = tmp_path / "tmp"
    pg_sock.mkdir(mode=0o700)
    pg_tmp.mkdir(mode=0o700)
    pg_port = 55497

    env = {
        **os.environ,
        "TMPDIR": str(pg_tmp),
        "PGHOST": str(pg_sock),
        "PGPORT": str(pg_port),
        "PGUSER": "autonomy_owner",
        "PGDATABASE": "autonomy",
    }

    subprocess.run(
        [str(pg_bin / "initdb"), "-D", str(pg_data), "-U", "autonomy_owner", "-A", "trust", "--encoding=UTF8", "--no-locale"],
        check=True,
        env=env,
        stdout=subprocess.DEVNULL,
    )
    subprocess.run(
        [
            str(pg_bin / "pg_ctl"),
            "-D",
            str(pg_data),
            "-l",
            str(tmp_path / "pg.log"),
            "-o",
            f"-k {pg_sock} -p {pg_port} -c listen_addresses=''",
            "start",
        ],
        check=True,
        env=env,
        stdout=subprocess.DEVNULL,
    )
    try:
        subprocess.run([str(pg_bin / "createdb"), "autonomy"], check=True, env=env)
        subprocess.run(
            [
                str(pg_bin / "psql"),
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "CREATE ROLE autonomy_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;",
            ],
            check=True,
            env=env,
            stdout=subprocess.DEVNULL,
        )
        yield {
            "pg_bin": pg_bin,
            "pg_sock": pg_sock,
            "pg_port": pg_port,
            "pg_env": {
                "PGHOST": str(pg_sock),
                "PGPORT": str(pg_port),
                "PGUSER": "autonomy_owner",
                "PGDATABASE": "autonomy",
            },
            "owner_dsn": f"postgresql://autonomy_owner@/autonomy?host={pg_sock}&port={pg_port}",
            "app_dsn": f"postgresql://autonomy_app@/autonomy?host={pg_sock}&port={pg_port}",
            "restore_owner_dsn": lambda db: f"postgresql://autonomy_owner@/{db}?host={pg_sock}&port={pg_port}",
            "restore_app_dsn": lambda db: f"postgresql://autonomy_app@/{db}?host={pg_sock}&port={pg_port}",
        }
    finally:
        subprocess.run(
            [str(pg_bin / "pg_ctl"), "-D", str(pg_data), "-m", "fast", "stop"],
            check=False,
            env=env,
            stdout=subprocess.DEVNULL,
        )


def test_closed_restore(
    isolated_pg_cluster: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pg_bin = isolated_pg_cluster["pg_bin"]
    owner_dsn = isolated_pg_cluster["owner_dsn"]
    app_dsn = isolated_pg_cluster["app_dsn"]

    # 1. Load historical baseline and the checked-out maintenance gateway.
    baseline_store = _load_baseline_package(tmp_path)
    from profile_os.autonomy_store import PostgresAutonomyService as CandidateService, canonical_hash

    # 2. Bootstrap baseline schema via owner URL
    monkeypatch.setenv("AUTONOMY_DB_OWNER_URL", owner_dsn)
    monkeypatch.setenv("AUTONOMY_DB_APP_URL", app_dsn)
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "synthetic-rehearsal-capability-key-01")
    baseline_store.PostgresAutonomyService.bootstrap_from_owner_env()

    # Verify least-privilege: autonomy_app cannot run DDL in public schema
    with psycopg.connect(app_dsn) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("CREATE TABLE forbidden_app_ddl (id integer)")

    # 3. Seed synthetic project, checkpoint, run, artifact, and receipt via real baseline service (autonomy_app)
    baseline_svc = baseline_store.PostgresAutonomyService.from_env()
    project_id = "autonomy_rehearsal_v1"
    principal_id = "principal:rehearsal-operator"
    baseline_svc.seed_project(
        project_id=project_id,
        environment="offline-rehearsal",
        objective="Synthetic pre-migration objective",
        initial_checkpoint={"phase": "baseline", "marker": "pre-migration-v1"},
        route_policy={
            "default_model": "synthetic-model",
            "default_reasoning_effort": "low",
            "allowed_routes": [{"model": "synthetic-model", "reasoning_effort": "low"}],
        },
    )
    baseline_svc.grant_project(
        principal_id=principal_id,
        project_id=project_id,
        operations=["read", "submit", "spawn", "checkpoint", "cancel", "schedule", "metrics"],
        personas=["limo", "trace"],
    )
    cp = baseline_svc.checkpoint_project(
        principal_id=principal_id,
        project_id=project_id,
        expected_version=1,
        checkpoint={"phase": "baseline", "marker": "pre-migration-v2"},
        open_questions=["verify-receipt-continuity"],
        next_action="run-migration-rehearsal",
        state="active",
        artifact_refs=[],
        request_key="rehearsal-cp-01",
    )
    assert cp["version"] == 2

    task_obj = _DummyTask("rehearsal-task-01", "Verify pre-migration task continuity")
    submitted = baseline_svc.submit_task(
        principal_id=principal_id,
        project_id=project_id,
        persona="trace",
        task=task_obj,
        request_key="rehearsal-submit-01",
        expected_version=2,
    )
    run_id = submitted["run_id"]

    # Prepare an active turn attempt so we can exercise real publish_artifact, read_reference, and closeout
    attempt_id = str(uuid.uuid4())
    session_id = "session-rehearsal-01"
    with psycopg.connect(app_dsn) as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (run_id,))
        conn.execute(
            "INSERT INTO autonomy_attempts(attempt_id, run_id, turn, attempt_no, cleanup_state, "
            "provider_started, provider_session_id, effective_route_verified, observed_profile, profile_mode, hydration_mode) "
            "VALUES (%s, %s, 0, 1, 'active', true, 'synth-prov-01', true, 'trace', 'workbench', 'workbench')",
            (attempt_id, run_id),
        )
        guide_digests = [
            "4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2",
            "618c8cc84d62855558fe943f868c63aae41f82a7277677cdf8414a9a88ac7fa1",
        ]
        for gd in guide_digests:
            conn.execute(
                "INSERT INTO autonomy_references(project_id, run_id, digest, media_type, body, reference_kind) "
                "VALUES (%s, %s, %s, 'text/markdown', 'synthetic guide snapshot', 'authorized_input')",
                (project_id, run_id, gd),
            )
            conn.execute(
                "INSERT INTO autonomy_artifact_reads(run_id, turn, attempt_id, digest, source_run_id) "
                "VALUES (%s, 0, %s, %s, %s)",
                (run_id, attempt_id, gd, run_id),
            )
    cap_token = baseline_svc.open_turn_capability(
        principal_id=principal_id,
        run_id=run_id,
        turn=0,
        session_id=session_id,
        attempt_id=attempt_id,
    )
    cap_id = hashlib.sha256(cap_token.encode()).hexdigest()

    artifact_body = "synthetic-artifact-payload-v1\nline2: exact-continuity-check\n"
    expected_artifact_sha256 = hashlib.sha256(artifact_body.encode("utf-8")).hexdigest()
    published = baseline_svc.publish_artifact(
        principal_id=principal_id,
        run_id=run_id,
        stage="direction",
        body=artifact_body,
        media_type="text/plain",
        inputs=[
            "4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2",
            "618c8cc84d62855558fe943f868c63aae41f82a7277677cdf8414a9a88ac7fa1",
        ],
        detail={
            "guides": {
                "proceso_direccion.md": "4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2",
                "aprendizajes_direccion.md": "618c8cc84d62855558fe943f868c63aae41f82a7277677cdf8414a9a88ac7fa1",
            },
            "calibration_source_ref": "4411150eb223a20c3d5b284d19101a1b7e6f8c7d822c9aca07bf8977e34686b2",
            "tension_check": "synthetic-tension-check",
        },
        session_id=session_id,
        broker_run_id=run_id,
        broker_turn_id=0,
        capability_id=cap_id,
    )
    artifact_digest = published["digest"]
    assert artifact_digest == expected_artifact_sha256

    # Record a synthetic turn receipt hash on the attempt (simulating committed turn receipt)
    expected_receipt_hash = hashlib.sha256(b"synthetic-turn-receipt-v1").hexdigest()
    with psycopg.connect(app_dsn) as conn:
        conn.execute(
            "UPDATE autonomy_attempts SET receipt_hash=%s WHERE attempt_id=%s",
            (expected_receipt_hash, attempt_id),
        )

    # Snapshot pre-migration readback through autonomy_app
    pre_project = baseline_svc.get_project(principal_id, project_id)
    pre_run = baseline_svc.get_run_status(principal_id, run_id)
    pre_ref = baseline_svc.read_reference(
        principal_id,
        run_id,
        guide_digests[0],
        session_id=session_id,
        broker_run_id=run_id,
        broker_turn_id=0,
        capability_id=cap_id,
    )
    assert pre_ref["body"] == "synthetic guide snapshot"
    with psycopg.connect(app_dsn) as conn:
        pre_art = conn.execute(
            "SELECT body, media_type FROM autonomy_artifacts WHERE project_id=%s AND run_id=%s AND digest=%s",
            (project_id, run_id, artifact_digest),
        ).fetchone()
        assert pre_art is not None
        assert bytes(pre_art[0]).decode("utf-8") == artifact_body

    # 4. Take encrypted pre-migration backup using real backup_restore.py
    br_module = _load_backup_restore(isolated_pg_cluster["pg_env"], pg_bin)
    key_file = tmp_path / "synthetic-backup.key"
    key_file.touch(mode=0o600, exist_ok=False)
    key_file.write_text("synthetic-offline-rehearsal-key-material-only\n", encoding="utf-8")
    archive_file = tmp_path / "baseline.enc"
    backup_evidence = _run_backup_restore(br_module, "backup", "autonomy", archive_file, key_file)
    assert backup_evidence["cipher"] == "aes-256-cbc/pbkdf2/600000"
    assert backup_evidence["restored"] is False
    assert (tmp_path / "baseline.enc.json").is_file()

    # 5. Apply candidate owner migration TWICE (idempotency check)
    CandidateService.bootstrap_from_owner_env()
    CandidateService.bootstrap_from_owner_env()

    # Verify candidate schema additions and autonomy_app grants
    with psycopg.connect(app_dsn) as conn:
        pub_table = conn.execute(
            "SELECT to_regclass('autonomy_engineering_publication_admissions') IS NOT NULL"
        ).fetchone()[0]
        assert pub_table is True

        cols = {
            row[0]
            for row in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='public' AND table_name='autonomy_root_budgets'"
            ).fetchall()
        }
        assert {"commission", "max_tasks", "max_provider_turns"}.issubset(cols)

        # Verify autonomy_app can SELECT/INSERT/DELETE on new candidate table
        has_privs = conn.execute(
            "SELECT has_table_privilege('autonomy_app', 'autonomy_engineering_publication_admissions', 'SELECT, INSERT, UPDATE, DELETE')"
        ).fetchone()[0]
        assert has_privs is True

        # Verify autonomy_app still cannot run DDL
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("CREATE TABLE forbidden_post_migration_ddl (id integer)")

    # 6. Verify exact project, run, artifact, and receipt continuity via candidate service (autonomy_app)
    candidate_svc = CandidateService.from_env()
    post_project = candidate_svc.get_project(principal_id, project_id)
    post_run = candidate_svc.get_run_status(principal_id, run_id)
    post_ref = candidate_svc.read_reference(
        principal_id,
        run_id,
        guide_digests[0],
        session_id=session_id,
        broker_run_id=run_id,
        broker_turn_id=0,
        capability_id=cap_id,
    )

    assert post_project["version"] == pre_project["version"] == 2
    assert post_project["checkpoint"] == pre_project["checkpoint"]
    assert post_run["run_id"] == pre_run["run_id"] == run_id
    assert post_run["state"] == pre_run["state"]
    assert post_ref["body"] == "synthetic guide snapshot"
    with psycopg.connect(app_dsn) as conn:
        post_art = conn.execute(
            "SELECT body FROM autonomy_artifacts WHERE project_id=%s AND run_id=%s AND digest=%s",
            (project_id, run_id, artifact_digest),
        ).fetchone()
        assert post_art is not None
        post_art_body = bytes(post_art[0]).decode("utf-8")
        assert post_art_body == artifact_body
        assert hashlib.sha256(post_art_body.encode("utf-8")).hexdigest() == expected_artifact_sha256

    # Verify pre-migration turn receipt hash and stage evidence survived intact
    with psycopg.connect(app_dsn) as conn:
        receipt_row = conn.execute(
            "SELECT receipt_hash, observed_profile, hydration_mode FROM autonomy_attempts WHERE attempt_id=%s",
            (attempt_id,),
        ).fetchone()
        assert receipt_row == (expected_receipt_hash, "trace", "workbench")

        # Verify pre-migration root budget row got safe defaults for new columns
        budget_row = conn.execute(
            "SELECT commission, max_tasks, max_provider_turns FROM autonomy_root_budgets WHERE root_run_id=%s",
            (run_id,),
        ).fetchone()
        assert budget_row is not None
        assert budget_row[0] is None
        assert budget_row[1] == 32
        assert budget_row[2] == 64

    # Fence the migrated database with the real maintenance transaction.
    from psycopg.rows import dict_row
    from profile_os.autonomy_maintenance import MaintenanceController

    # This migration fixture substitutes the native and HLB observations.
    pin = {"host": "0" * 64, "path": str(tmp_path / "leases.sqlite3"), "device": 1, "inode": 1}
    ctl = MaintenanceController(
        lambda: psycopg.connect(owner_dsn, row_factory=dict_row), lambda: False,
        lambda operation, generation: {
            "generation": generation, "closed": True, "idle": False, "ledger_identity": pin,
        },
        expected_ledger_identity=pin,
    )
    closed = ctl.close()
    assert closed["admission_open"] is False
    generation = closed["generation"]
    prior = _load_baseline_package(tmp_path, PRECEDING_COMMIT, "preceding_profile_os")

    def verify_closed(dsn):
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                "SELECT admission_open, generation FROM autonomy_maintenance"
            ).fetchone() == (False, generation)
            for sql in (
                "UPDATE autonomy_maintenance SET admission_open=true",
                "DELETE FROM autonomy_maintenance",
                "TRUNCATE autonomy_maintenance",
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege), conn.transaction():
                    conn.execute(sql)
        preceding = prior.PostgresAutonomyService.from_env()
        assert preceding.get_project(principal_id, project_id)["checkpoint"] == pre_project["checkpoint"]
        with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="closed for maintenance"):
            preceding.submit_task(
                principal_id=principal_id, project_id=project_id, persona="limo",
                task=_DummyTask("fenced-old-submit", "Check admission with preceding binary"),
                request_key="fenced-old-submit", expected_version=2,
            )
        with psycopg.connect(dsn) as conn:
            assert conn.execute(
                "SELECT count(*) FROM autonomy_runs WHERE task_id='fenced-old-submit'"
            ).fetchone() == (0,)

    CandidateService.bootstrap_from_owner_env()
    verify_closed(app_dsn)
    archive_file = tmp_path / "closed.enc"
    backup = _run_backup_restore(br_module, "backup", "autonomy", archive_file, key_file)
    assert backup["cipher"] == "aes-256-cbc/pbkdf2/600000"

    restore_db = "autonomy_restore_rehearsal01"
    restore = _run_backup_restore(
        br_module, "restore", "autonomy", archive_file, key_file, "--restore-name", restore_db
    )
    assert restore["restored"] and restore["restore_database"] == restore_db
    with pytest.raises(subprocess.CalledProcessError):
        _run_backup_restore(
            br_module, "restore", "autonomy", archive_file, key_file, "--restore-name", restore_db
        )

    restore_owner_dsn = isolated_pg_cluster["restore_owner_dsn"](restore_db)
    restore_app_dsn = isolated_pg_cluster["restore_app_dsn"](restore_db)
    with psycopg.connect(restore_app_dsn) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT generation FROM autonomy_maintenance")

    monkeypatch.setenv("AUTONOMY_DB_OWNER_URL", restore_owner_dsn)
    monkeypatch.setenv("AUTONOMY_DB_APP_URL", restore_app_dsn)
    CandidateService.bootstrap_from_owner_env()
    CandidateService.bootstrap_from_owner_env()
    verify_closed(restore_app_dsn)
    restored = CandidateService.from_env()
    restored_project = restored.get_project(principal_id, project_id)
    assert restored_project == post_project
    project_digest = canonical_hash(post_project)
    assert canonical_hash(restored_project) == project_digest
    assert restored.get_run_status(principal_id, run_id) == post_run
    with psycopg.connect(restore_app_dsn) as conn:
        digest, raw = conn.execute(
            "SELECT digest, body FROM autonomy_artifacts WHERE project_id=%s AND run_id=%s AND digest=%s",
            (project_id, run_id, artifact_digest),
        ).fetchone()
        assert digest == artifact_digest
        assert hashlib.sha256(bytes(raw)).hexdigest() == expected_artifact_sha256
        receipt = conn.execute(
            "SELECT receipt_hash, observed_profile, hydration_mode FROM autonomy_attempts WHERE attempt_id=%s",
            (attempt_id,),
        ).fetchone()
        assert receipt == (expected_receipt_hash, "trace", "workbench")
    print(json.dumps({"generation": generation, "project_sha256": project_digest,
                      "artifact_sha256": expected_artifact_sha256,
                      "receipt_hash": expected_receipt_hash, "restore_evidence": restore}, sort_keys=True))
