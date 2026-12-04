from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import importlib.util
import os
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import pytest

DRIVER_PATH = Path(__file__).parents[1] / "ops/autonomy-pilot/q5_continuity_fixture.py"
DRIVER_SPEC = importlib.util.spec_from_file_location("q5_continuity_fixture", DRIVER_PATH)
assert DRIVER_SPEC and DRIVER_SPEC.loader
q5_driver = importlib.util.module_from_spec(DRIVER_SPEC)
DRIVER_SPEC.loader.exec_module(q5_driver)


def test_q5_driver_journal_detects_tampering_and_builds_fixed_scope(tmp_path):
    import json
    path = tmp_path / "q5-journal.json"
    scope = {"project_id": "p", "requested_route": {"model": "m", "reasoning_effort": "medium"}}
    journal = q5_driver.Journal(path, scope)
    journal.append("admission_intent", {"request_key": "fixed-key", "provider_kind": "fixture"})
    with pytest.raises(RuntimeError, match="active writer"):
        q5_driver.Journal(path, scope)
    journal.close()
    loaded = q5_driver.Journal(path, scope)
    assert loaded.rows[1]["data"]["provider_kind"] == "fixture"
    loaded.close()
    with pytest.raises(RuntimeError, match="scope differs"):
        q5_driver.Journal(path, {**scope, "project_id": "foreign"})
    packet = json.loads(path.read_text())
    packet["events"][0]["data"]["request_key"] = "tampered"
    path.write_text(json.dumps(packet))
    with pytest.raises(RuntimeError, match="hash chain is invalid"):
        q5_driver.Journal(path)
    built = q5_driver.task({"model": "gpt-5.6-luna", "reasoning_effort": "medium"})
    assert built["repository"] == "fixture/q5-continuity"
    assert built["branch"] == "q5-fixture"
    assert built["parent_id"] is None


def test_q5_driver_fences_duplicate_unknown_and_missing_restart_restore_evidence(tmp_path):
    import json
    journal = q5_driver.Journal(tmp_path / "journal.json")
    with pytest.raises(RuntimeError, match="requires recorded gateway and worker restart evidence"):
        q5_driver.read_restart_evidence(tmp_path / "missing.json")
    with pytest.raises(RuntimeError, match="requires isolated backup restore evidence"):
        q5_driver.read_restore_evidence(tmp_path / "missing.json")
    journal.append("root1_submit_intent", {"request_key": "persisted-before-send"})
    with pytest.raises(RuntimeError, match="uncertain disposition"):
        q5_driver.require_fresh(journal, "root1")
    restart = tmp_path / "restart.json"
    observation = "a" * 64
    restart.write_text(json.dumps({key: {"unit": key + ".service", "before_pid": 10,
        "after_pid": 11, "stopped_at": "2026-12-04T10:00:00Z", "started_at": "2026-12-04T10:01:00Z",
        "manager_observation_sha256": observation, "health_probe_sha256": observation}
        for key in ("gateway", "worker")}))
    assert q5_driver.read_restart_evidence(restart)
    restore = tmp_path / "restore.json"
    restore.write_text(json.dumps({"database": "autonomy", "restore_database": "autonomy_restore_abcdefgh",
        "archive_sha256": "a" * 64, "backup_manifest_sha256": "b" * 64,
        "restore_readback_sha256": "c" * 64, "live_final_digest": "d" * 64,
        "restored_final_digest": "e" * 64}))
    with pytest.raises(RuntimeError, match="matching final digests"):
        q5_driver.read_restore_evidence(restore)


def test_q5_final_digest_is_canonical_and_binds_project_and_receipt_artifacts():
    project = {"project_id": "p", "version": 3, "objective": "o", "checkpoint": {"receipt": "a"},
        "open_questions": [], "next_action": "done", "state": "active", "artifact_refs": ["a" * 64, "b" * 64]}
    artifacts = [{"run_id": "r2", "digest": "b" * 64, "body_sha256": "b" * 64},
                 {"run_id": "r1", "digest": "a" * 64, "body_sha256": "a" * 64}]
    digest = q5_driver.final_state_digest(project, artifacts)
    assert digest == q5_driver.final_state_digest(project, list(reversed(artifacts)))
    project["version"] = 4
    assert digest != q5_driver.final_state_digest(project, artifacts)


def _task(TaskInput, objective="Q5 continuity seed; no provider or creative work"):
    return TaskInput(task_id=str(uuid4()), parent_id=None, objective=objective,
        repository="fixture/q5-continuity", branch="q5-fixture", base_commit="0" * 40,
        hydration_mode="workbench", model="gpt-5.6-luna", reasoning_effort="medium",
        deliverable="synthetic bounded receipt", acceptance_criteria=["exercise Q5 continuity"])


def test_q5_real_postgres_checkpoint_cas_restart_readback_scope_and_replay(monkeypatch):
    """Real PostgreSQL acceptance substrate; wrapper supplies an isolated schema DSN."""
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "synthetic-q5-test-key-never-a-deployment-credential")
    task_root = Path(os.environ["AUTONOMY_TASK_MODELS"]).parent
    import sys
    if str(task_root) not in sys.path:
        sys.path.insert(0, str(task_root))
    from io_models import TaskInput, TaskOutput
    import psycopg
    from psycopg.rows import dict_row
    from profile_os.autonomy_mcp import AutonomyMCPGateway, GatewayError
    from profile_os.autonomy_store import PostgresAutonomyService

    schema = "autonomy_q5_test_" + uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        conn = psycopg.connect(dsn, row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn

    try:
        class StubNativeAdapter:
            def verify_root_native_identity(self, *, logical_run_id, native_run_id):
                with connect() as conn:
                    row = conn.execute("SELECT project_id,task_id FROM autonomy_runs WHERE run_id=%s", (logical_run_id,)).fetchone()
                return {"run_id": logical_run_id, "root_run_id": logical_run_id,
                        "project_id": row["project_id"], "task_id": row["task_id"]}
            def verify_child_native_identity(self, *, logical_run_id, native_run_id, native_parent_run_id):
                with connect() as conn:
                    row = conn.execute("SELECT project_id,task_id,root_run_id,parent_run_id FROM autonomy_runs WHERE run_id=%s", (logical_run_id,)).fetchone()
                return {"run_id": logical_run_id, "root_run_id": str(row["root_run_id"]),
                        "parent_run_id": str(row["parent_run_id"]), "project_id": row["project_id"],
                        "task_id": row["task_id"]}

        service = PostgresAutonomyService(connect, canonical_task_model=TaskInput,
            canonical_output_model=TaskOutput, fixture_receipts_allowed=False,
            native_adapter=StubNativeAdapter())
        service.bootstrap()
        project = "q5-" + uuid4().hex
        service.seed_project(project, "isolated", "Q5 continuity fixture", {"checkpoint": "initial"}, route_policy={
            "default_model": "gpt-5.6-luna", "default_reasoning_effort": "medium",
            "allowed_routes": [{"model": "gpt-5.6-luna", "reasoning_effort": "medium"}],
            "profile_modes": {"limo": "workbench"}})
        service.grant_project("operator", project, ["submit", "read", "checkpoint"], ["limo"])
        service.grant_project("observer", project, ["read"], ["limo"])
        service.grant_project("architect", project, ["submit", "read", "checkpoint"], ["limo"])
        service.grant_project("fixture-worker", project, ["spawn", "read", "checkpoint"], ["limo"])
        gateway = AutonomyMCPGateway(service=service, task_input_model=TaskInput,
            turn_capability=lambda *_: None)

        with pytest.raises(GatewayError):
            gateway.call("outsider", "get_project", {"project_id": project})

        seed = _task(TaskInput)
        seed.context = ["q5_seed_expected_version:1"]
        admission_args = {"project_id": project, "persona": "limo", "task": seed.model_dump(mode="json"),
            "request_key": "q5-root1-replay", "expected_version": 1}
        root1 = gateway.call("operator", "submit_task", admission_args)
        assert gateway.call("operator", "submit_task", admission_args)["run_id"] == root1["run_id"]
        with pytest.raises(GatewayError):
            gateway.call("outsider", "get_result", {"run_id": root1["run_id"]})
        status1 = gateway.call("observer", "get_run_status", {"run_id": root1["run_id"]})
        assert status1["project_version_read"] == 1

        service.bind_root_native(root1["run_id"], "q5-native-" + root1["run_id"])
        from autonomy_hatchet import TurnInput
        from autonomy_worker_runtime import BoundRunner, TrustedTurnContext, WorkerTurnContext
        from tests.fixtures.runtime import q5_fixture_factory
        from types import SimpleNamespace
        from datetime import datetime, timedelta, timezone
        import base64
        import hashlib
        import json
        import subprocess
        broker_gateway = AutonomyMCPGateway(service=service, task_input_model=TaskInput,
            turn_capability=service.active_turn_capability, broker_only=True)

        def in_process_broker(context, name, arguments):
            capability = service.authenticate_turn_token(context.prepared.broker_token)
            assert capability and capability["run_id"]
            return broker_gateway.call("fixture-worker", name, arguments,
                caller_session_id=capability["session_id"], caller_run_id=capability["run_id"],
                caller_turn_id=capability["turn"], caller_capability_id=capability["capability_id"])

        monkeypatch.setattr(q5_fixture_factory, "_broker_call", in_process_broker)
        task_admitted = seed
        deadline = (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()
        value = TurnInput(project_id=project, task_id=task_admitted.task_id, run_id=root1["run_id"],
            root_run_id=root1["run_id"], deadline_at=deadline, depth=0, turn=0, result_refs=[])
        attempt_id = str(uuid4())
        trusted = TrustedTurnContext(task=task_admitted, profile_id="limo", profile_mode="workbench",
            hydration_mode="workbench", canonical_task_hydration_mode="workbench",
            authorized_packet={"scope": "q5_fixture"}, attempt_id=attempt_id, attempt_no=1,
            native_activity_id="act-" + attempt_id, native_coordinator_run_id="q5-native-" + root1["run_id"],
            sandbox_id="sandbox-" + attempt_id, broker_url="https://127.0.0.1:30889/broker/mcp",
            broker_token=None, broker_session_nonce="nonce-" + attempt_id,
            root_deadline_at=deadline, requested_route={"model": "gpt-5.6-luna", "reasoning_effort": "medium"},
            remaining_root_seconds=600)

        class WorkerAdapter:
            def open_turn_capability(self, run_id, turn, nonce, *, attempt_id):
                return service.open_turn_capability("fixture-worker", run_id, turn, nonce, attempt_id=attempt_id)
            def __getattr__(self, name):
                return getattr(service, name)

        read_fd, write_fd = os.pipe()
        os.set_inheritable(read_fd, True)
        monkeypatch.setenv("AUTONOMY_Q5_FIXTURE_ONLY", "1")
        monkeypatch.setattr(q5_fixture_factory.stop_control, "execution_lock_fds", lambda: (read_fd,))
        runner = BoundRunner(WorkerAdapter(), q5_fixture_factory.build_q5_fixture_turn, provider_kind="fixture")
        worker_context = WorkerTurnContext(trusted=trusted, sdk_context=SimpleNamespace(is_cancelled=False))
        try:
            local = runner(value, task_admitted, "limo", worker_context)
            assert local.output.status.value == "done"
            assert service.get_project("observer", project)["version"] == 1
            with connect() as conn:
                candidate = conn.execute("SELECT status,receipt_ref,expected_version,checkpoint FROM autonomy_checkpoint_candidates WHERE run_id=%s AND turn=0 AND attempt_id=%s", (root1["run_id"], attempt_id)).fetchone()
            assert candidate["status"] == "staged" and candidate["receipt_ref"] is None
            assert candidate["expected_version"] == 1
            assert candidate["checkpoint"]["receipt_hash"] == local.receipt_ref
            with pytest.raises(GatewayError, match="verified terminal receipt"):
                service.commit_turn(value, task_admitted, local.output, "f" * 64)
            assert service.get_project("observer", project)["version"] == 1
            with connect() as conn:
                still_staged = conn.execute("SELECT status,receipt_ref FROM autonomy_checkpoint_candidates WHERE run_id=%s AND turn=0 AND attempt_id=%s", (root1["run_id"], attempt_id)).fetchone()
            assert still_staged["status"] == "staged" and still_staged["receipt_ref"] is None
            service.commit_turn(value, task_admitted, local.output, local.receipt_ref)
            published = service.get_project("observer", project)
            assert published["version"] == 2
            assert published["checkpoint"]["seed_run_id"] == root1["run_id"]
            assert published["checkpoint"]["receipt_hash"] == local.receipt_ref
            with connect() as conn:
                candidate = conn.execute("SELECT status,receipt_ref,published_version FROM autonomy_checkpoint_candidates WHERE run_id=%s AND turn=0 AND attempt_id=%s", (root1["run_id"], attempt_id)).fetchone()
            assert candidate["status"] == "published"
            assert candidate["receipt_ref"] == local.receipt_ref and candidate["published_version"] == 2
            runner.publish_terminal(value, local, worker_context)
        finally:
            os.close(read_fd)
            os.close(write_fd)
        assert local.receipt_ref == hashlib.sha256(worker_context.lifecycle.receipt_body).hexdigest()
        receipt_hash = local.receipt_ref
        result1 = gateway.call("observer", "get_result", {"run_id": root1["run_id"]})
        assert result1["receipt_hash"] == receipt_hash
        receipt_artifact = gateway.call("observer", "get_result", {"run_id": root1["run_id"], "digest": receipt_hash})
        assert hashlib.sha256(base64.b64decode(receipt_artifact["body_b64"], validate=True)).hexdigest() == receipt_hash

        persisted = gateway.call("observer", "get_project", {"project_id": project, "version": 2})
        assert persisted["checkpoint"]["seed_run_id"] == root1["run_id"]
        assert persisted["checkpoint"]["receipt_hash"] == receipt_hash

        architect = _task(TaskInput, "Q5 architect continuation; assess checkpoint and delegate one bounded child")
        architect.context = [
            f"q5_prior_run:{root1['run_id']}",
            f"q5_prior_receipt:{receipt_hash}",
            "q5_prior_version:2",
        ]
        root2 = gateway.call("architect", "submit_task", {"project_id": project, "persona": "limo",
            "task": architect.model_dump(mode="json"), "request_key": "q5-root2-independent",
            "expected_version": 2})
        assert root2["run_id"] != root1["run_id"]
        status2 = gateway.call("observer", "get_run_status", {"run_id": root2["run_id"]})
        assert status2["parent_run_id"] is None and status2["project_id"] == project
        assert status2["project_version_read"] == 2

        # Exercise the REAL architect broker/service path (Limo/workbench):
        # 1. Verify Trace-only revision stage remains forbidden for Limo/workbench.
        # 2. Execute root2 turn 0 -> spawn_subtask(depends_on=[root1]) -> commit_turn delivers result_refs.
        # 3. Execute delegated child -> load_turn_context -> real broker get_result(root1, receipt_hash).
        # 4. Verify undeclared root3 without depends_on=[root1] is forbidden from reading root1.
        service.bind_root_native(root2["run_id"], "q5-native-" + root2["run_id"])
        from autonomy_hatchet import ResultRef
        read_fd2, write_fd2 = os.pipe()
        os.set_inheritable(read_fd2, True)
        monkeypatch.setattr(q5_fixture_factory.stop_control, "execution_lock_fds", lambda: (read_fd2,))
        try:
            r2_val = TurnInput(project_id=project, task_id=architect.task_id, run_id=root2["run_id"],
                root_run_id=root2["run_id"], deadline_at=deadline, depth=0, turn=0, result_refs=[])
            r2_att = str(uuid4())
            r2_trusted = TrustedTurnContext(task=architect, profile_id="limo", profile_mode="workbench",
                hydration_mode="workbench", canonical_task_hydration_mode="workbench",
                authorized_packet={"scope": "q5_fixture"}, attempt_id=r2_att, attempt_no=1,
                native_activity_id="act-" + r2_att, native_coordinator_run_id="q5-native-" + root2["run_id"],
                sandbox_id="sandbox-" + r2_att, broker_url="https://127.0.0.1:30889/broker/mcp",
                broker_token=None, broker_session_nonce="nonce-" + r2_att,
                root_deadline_at=deadline, requested_route={"model": "gpt-5.6-luna", "reasoning_effort": "medium"},
                remaining_root_seconds=600)
            r2_ctx = WorkerTurnContext(trusted=r2_trusted, sdk_context=SimpleNamespace(is_cancelled=False))
            r2_local = runner(r2_val, architect, "limo", r2_ctx)
            assert r2_local.output.status.value == "partial"
            # Verify Trace-only creative revision stage is STILL forbidden for Limo/workbench
            with pytest.raises(GatewayError) as rev_err:
                in_process_broker(SimpleNamespace(prepared=r2_ctx.prepared), "publish_artifact", {
                    "run_id": root2["run_id"], "stage": "revision", "body": "{}", "media_type": "application/json",
                    "inputs": [], "detail": {"change_log": [{"decision": "adapted", "note": "n", "change": "c"}]}})
            assert rev_err.value.code == "forbidden"
            r2_commit = service.commit_turn(r2_val, architect, r2_local.output, r2_local.receipt_ref)
            assert len(r2_commit) == 1
            child_intent = r2_commit[0]
            assert child_intent["result_refs"] == [{"run_id": root1["run_id"], "digest": receipt_hash}]

            # Load and execute the delegated child through the REAL turn context + broker
            child_run_id = child_intent["run_id"]
            child_task_id = child_intent["task_id"]
            service.bind_child_native(child_run_id, "q5-native-" + child_run_id, "q5-native-" + root2["run_id"])
            with connect() as conn:
                r2_deadline = conn.execute("SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (root2["run_id"],)).fetchone()["deadline_at"].isoformat()
            child_val = TurnInput(project_id=project, task_id=child_task_id, run_id=child_run_id,
                root_run_id=root2["run_id"], deadline_at=r2_deadline,
                depth=1, turn=0, result_refs=[ResultRef(run_id=root1["run_id"], digest=receipt_hash)])
            child_task, _child_persona = service.load_turn_task(child_val)
            turn_ctx = service.load_turn_context(child_val)
            assert any(ref["run_id"] == root1["run_id"] and ref["digest"] == receipt_hash
                for ref in turn_ctx["authorized_packet"]["joined_results"])
            c_att = str(uuid4())
            c_trusted = TrustedTurnContext(task=child_task, profile_id="limo", profile_mode="workbench",
                hydration_mode="workbench", canonical_task_hydration_mode="workbench",
                authorized_packet={"scope": "q5_fixture"}, attempt_id=c_att, attempt_no=1,
                native_activity_id="act-" + c_att, native_coordinator_run_id="q5-native-" + child_run_id,
                sandbox_id="sandbox-" + c_att, broker_url="https://127.0.0.1:30889/broker/mcp",
                broker_token=None, broker_session_nonce="nonce-" + c_att,
                root_deadline_at=deadline, requested_route={"model": "gpt-5.6-luna", "reasoning_effort": "medium"},
                remaining_root_seconds=600)
            c_ctx = WorkerTurnContext(trusted=c_trusted, sdk_context=SimpleNamespace(is_cancelled=False))
            c_local = runner(child_val, child_task, "limo", c_ctx)
            assert c_local.output.status.value == "done"
            service.commit_turn(child_val, child_task, c_local.output, c_local.receipt_ref)
            runner.publish_terminal(child_val, c_local, c_ctx)

            # Negative check: undeclared root3 cannot read root1's receipt via broker
            root3_task = _task(TaskInput, "Q5 continuity seed; no provider or creative work")
            root3 = gateway.call("architect", "submit_task", {"project_id": project, "persona": "limo",
                "task": root3_task.model_dump(mode="json"), "request_key": "q5-root3-undeclared",
                "expected_version": 2})
            service.bind_root_native(root3["run_id"], "q5-native-" + root3["run_id"])
            service.record_native_status(root3["run_id"], "q5-native-" + root3["run_id"], "running")
            r3_att = str(uuid4())
            service.start_attempt({"attempt_id": r3_att, "run_id": root3["run_id"], "turn": 0, "attempt_no": 1,
                "native_activity_id": "act-" + r3_att, "observed_profile": "limo", "hydration_mode": "workbench",
                "sandbox_id": "sandbox-" + r3_att, "requested_route": {"model": "gpt-5.6-luna", "reasoning_effort": "medium"}})
            service.admit_provider_turn(root3["run_id"], 0, r3_att)
            service.record_hydration(r3_att, profile_mode="workbench", profile_id="limo",
                hydration_mode="workbench", sandbox_id="sandbox-" + r3_att,
                hydration_proof={"source": "q5_fixture", "hydration_mode": "workbench", "verified": True})
            service.authorize_provider_launch(r3_att)
            service.record_effective_route(r3_att, session_id="sess-" + r3_att, model="gpt-5.6-luna",
                reasoning_effort="medium", proof={"source": "q5_fixture",
                    "runtime_routes": [{"model": "gpt-5.6-luna", "reasoning_effort": "medium"}]})
            r3_tok = service.open_turn_capability("fixture-worker", root3["run_id"], 0, "nonce-" + r3_att, attempt_id=r3_att)
            with pytest.raises(GatewayError) as unauth_dep:
                in_process_broker(SimpleNamespace(prepared=SimpleNamespace(broker_token=r3_tok)),
                    "get_result", {"run_id": root1["run_id"], "digest": receipt_hash})
            assert unauth_dep.value.code == "forbidden"
        finally:
            os.close(read_fd2)
            os.close(write_fd2)

        with pytest.raises(GatewayError, match="expected project version 1"):
            gateway.call("architect", "submit_task", {"project_id": project, "persona": "limo",
                "task": _task(TaskInput).model_dump(mode="json"), "request_key": "q5-stale-version",
                "expected_version": 1})

        gate = Barrier(2)
        def writer(label):
            gate.wait(timeout=5)
            return service.checkpoint_project("operator", project, 2,
                {"candidate": label, "artifact_digest": ("a" if label == "left" else "b") * 64},
                [], "re-evaluate after CAS", "active", [("a" if label == "left" else "b") * 64],
                "q5-race-" + label)
        def attempt(label):
            try:
                return ("saved", writer(label))
            except GatewayError as exc:
                return (exc.code, exc.detail)
        with ThreadPoolExecutor(max_workers=2) as pool:
            races = list(pool.map(attempt, ("left", "right")))
        assert sorted(state for state, _ in races) == ["conflict", "saved"]
        winning = gateway.call("observer", "get_project", {"project_id": project})
        assert winning["version"] == 3
        assert len(winning["artifact_refs"]) == 1
        # A foreign principal is hidden at the project state boundary after all writes too.
        with pytest.raises(GatewayError):
            gateway.call("outsider", "get_project", {"project_id": project, "version": 3})
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')
