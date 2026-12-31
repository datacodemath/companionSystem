"""Unit and negative security tests for zero-friction gateway onboarding, interactive pause, and single-TOTP."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from urllib.error import HTTPError

from profile_os.autonomy_commission import (
    is_protected_branch,
    is_unattended_feature_branch,
    normalize_branch_name,
    reject_unsigned_protected_task,
)
from profile_os.autonomy_interaction import (
    build_decision_payload,
    build_pause_payload,
    default_project_route_policy,
    is_human_approved,
    is_privileged_approved,
    is_totp_already_verified,
    is_valid_project_id,
    persona_allowed,
    verify_companions_totp,
)
from profile_os.autonomy_mcp import AUTONOMY_TOOL_NAMES, AutonomyMCPGateway, GatewayError
from profile_os.autonomy_store import PostgresAutonomyService


class TestAutonomyInteractionHelpers(unittest.TestCase):
    def test_project_id_and_companion_open_policy(self):
        self.assertTrue(is_valid_project_id("mi-nueva-web-2026"))
        self.assertFalse(is_valid_project_id("../escape"))
        self.assertFalse(is_valid_project_id("bad space"))

        with mock.patch.dict(os.environ, {"AUTONOMY_OPEN_COMPANIONS": "1"}):
            self.assertTrue(persona_allowed(["hilo"], "limo"))
            self.assertTrue(persona_allowed(["*"], "rita"))
            self.assertFalse(persona_allowed(["*"], "../bad"))

        with mock.patch.dict(os.environ, {"AUTONOMY_OPEN_COMPANIONS": "0"}):
            self.assertTrue(persona_allowed(["*"], "limo"))
            self.assertFalse(persona_allowed(["hilo"], "limo"))

    def test_pause_and_resume_single_totp_inheritance(self):
        paused = build_pause_payload(
            question="¿Confirmas desplegar en rumbo.datacodemath.com?",
            pause_kind="approval_required",
            remaining_work="Publicar ruta Caddy y validar HTTPS",
            requires_totp=True,
        )
        self.assertEqual(paused["status"], "paused")
        self.assertFalse(is_human_approved(paused))
        self.assertFalse(is_totp_already_verified(paused))

        # Non-TOTP manual intervention approval MUST NOT grant privileged authority!
        manual_pause = build_pause_payload(question="¿Qué color prefieres?", requires_totp=False)
        manual_res = build_decision_payload(
            manual_pause, decision="approve", approved_by="owner",
            human_response="Azul", totp_verified=False,
            target_repository="datacodemath/site", target_branch="work/ui",
        )
        self.assertTrue(is_human_approved(manual_res))
        self.assertFalse(is_privileged_approved(manual_res, repository="datacodemath/site", branch="main"))

        approved = build_decision_payload(
            paused,
            decision="approve",
            approved_by="owner",
            human_response="Sí, despliega con TOTP de Companions",
            totp_verified=True,
            target_repository="datacodemath/site",
            target_branch="main",
        )
        self.assertTrue(is_human_approved(approved))
        self.assertTrue(is_totp_already_verified(approved))
        self.assertTrue(is_privileged_approved(approved, repository="datacodemath/site", branch="main"))
        # Bound to repo/branch: does NOT unlock unrelated repo/branch!
        self.assertFalse(is_privileged_approved(approved, repository="datacodemath/other", branch="main"))
        self.assertEqual(approved["human_response"], "Sí, despliega con TOTP de Companions")

        # Child run inherits root TOTP verification -> max ONE TOTP!
        child_pause = build_pause_payload(question="¿Crear repo?", requires_totp=True)
        self.assertTrue(is_totp_already_verified(child_pause, root_interaction=approved))

    def test_totp_verification_fails_closed_on_bad_codes_redirects_json_and_urls(self):
        self.assertFalse(verify_companions_totp(None))
        self.assertFalse(verify_companions_totp(""))
        self.assertFalse(verify_companions_totp("12345"))
        self.assertFalse(verify_companions_totp("abcdef"))
        self.assertFalse(verify_companions_totp("123456", verify_url="https://evil.example.com/code/unlock"))
        self.assertFalse(verify_companions_totp("123456", verify_url="http://127.0.0.1:badport/code/unlock"))
        self.assertTrue(verify_companions_totp("654321", verifier=lambda c: c == "654321"))
        self.assertFalse(verify_companions_totp("000000", verifier=lambda c: c == "654321"))

        # 303 redirect to /code/login must FAIL; only exact Location: /code/ succeeds!
        class FakeOpener:
            def __init__(self, effect): self.effect = effect
            def open(self, req, timeout=5): return self.effect()

        def _err(code, loc):
            raise HTTPError("http://127.0.0.1:8000/code/unlock", code, "msg", {"Location": loc}, None)

        with mock.patch("profile_os.autonomy_interaction.build_opener", return_value=FakeOpener(lambda: _err(303, "/code/login"))):
            self.assertFalse(verify_companions_totp("123456", verify_url="http://127.0.0.1:8000/code/unlock"))
        with mock.patch("profile_os.autonomy_interaction.build_opener", return_value=FakeOpener(lambda: _err(303, "/code/"))):
            self.assertTrue(verify_companions_totp("123456", verify_url="http://127.0.0.1:8000/code/unlock"))
        with mock.patch("profile_os.autonomy_interaction.build_opener", return_value=FakeOpener(lambda: _err(500, ""))):
            self.assertFalse(verify_companions_totp("123456", verify_url="http://127.0.0.1:8000/code/unlock"))

        # Non-object JSON (e.g., list) returns False instead of raising AttributeError!
        class FakeResp:
            status = 200
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def read(self): return b'["not","an","object"]'

        with mock.patch("profile_os.autonomy_interaction.build_opener", return_value=FakeOpener(lambda: FakeResp())):
            self.assertFalse(verify_companions_totp("123456", verify_url="http://127.0.0.1:8000/code/unlock"))

    def test_feature_branch_unattended_vs_protected_main(self):
        with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
            reject_unsigned_protected_task(["engineering"], {}, branch="work/my-new-site")
            with self.assertRaises(GatewayError):
                reject_unsigned_protected_task(["engineering"], {}, branch="main")

    def test_mcp_gateway_accepts_approve_run_with_human_response_and_totp(self):
        self.assertIn("approve_run", AUTONOMY_TOOL_NAMES)
        calls = []

        class StubService:
            def approve_run(self, principal_id, run_id, request_key, decision="approve",
                            reason=None, human_response=None, totp_code=None):
                calls.append((principal_id, run_id, request_key, decision, reason, human_response, totp_code))
                return {"run_id": run_id, "state": "accepted", "decision": decision, "totp_verified": True}

        gw = AutonomyMCPGateway(service=StubService())
        run_uuid = "11111111-1111-4111-8111-111111111111"
        res = gw.call(
            "owner",
            "approve_run",
            {
                "run_id": run_uuid,
                "request_key": "req-1",
                "decision": "approve",
                "human_response": "Continúa y publica en /code/visualizer",
                "totp_code": "123456",
            },
        )
        self.assertEqual(res["state"], "accepted")
        self.assertEqual(calls[0][5], "Continúa y publica en /code/visualizer")
        self.assertEqual(calls[0][6], "123456")

        # Rejects malformed run_id and malformed TOTP code at MCP schema boundary!
        with self.assertRaises(GatewayError):
            gw.call("owner", "approve_run", {"run_id": "not-a-uuid", "request_key": "req-bad-id"})
        with self.assertRaises(GatewayError):
            gw.call(
                "owner",
                "approve_run",
                {"run_id": run_uuid, "request_key": "req-2", "totp_code": "not-6-digits"},
            )

    def test_store_approve_run_rejects_malformed_uuid_and_atomic_provisioning_loser(self):
        store = PostgresAutonomyService(lambda: None)
        with self.assertRaises(GatewayError) as ctx:
            store.approve_run("owner", "not-a-uuid", "req-1")
        self.assertEqual(ctx.exception.code, "invalid_input")

        # Simulate concurrent race loser on _auto_provision_project_if_authorized:
        # SELECT existing -> None, SELECT owner_grant -> (1,), INSERT ... RETURNING -> None (conflict loser!)
        executed = []
        class FakeConn:
            def execute(self, sql, params=()):
                executed.append(sql)
                if "FROM autonomy_projects WHERE project_id" in sql:
                    return mock.Mock(fetchone=lambda: None)
                if "FROM autonomy_project_grants g" in sql:
                    return mock.Mock(fetchone=lambda: (1,))
                if "RETURNING project_id" in sql:
                    return mock.Mock(fetchone=lambda: None)
                raise AssertionError(f"Race loser must not insert version/grant! SQL: {sql}")

        with self.assertRaises(GatewayError) as race_ctx:
            store._auto_provision_project_if_authorized(FakeConn(), "owner-2", "new-web", "obj")
        self.assertEqual(race_ctx.exception.code, "forbidden")
        self.assertFalse(any("autonomy_project_grants(" in s for s in executed))

    def test_default_policy_is_non_empty_and_allows_workbench(self):
        pol = default_project_route_policy()
        self.assertTrue(pol["open_companions"])
        self.assertEqual(pol["default_model"], "gpt-6-luna")
        self.assertIn("hilo", pol["profile_modes"])
        self.assertIn("limo", pol["profile_modes"])
        self.assertIn("rita", pol["profile_modes"])

    def test_resolve_route_rejects_unsupported_model_with_available_models(self):
        from pydantic import BaseModel

        class FakeTask(BaseModel):
            task_id: str
            model: str | None = None
            reasoning_effort: str | None = None

        task = FakeTask(task_id="t-model-check", model="mid", reasoning_effort="low")
        with self.assertRaises(GatewayError) as ctx:
            PostgresAutonomyService._resolve_route(task, default_project_route_policy())
        self.assertEqual(ctx.exception.code, "invalid_input")
        msg = str(ctx.exception)
        self.assertIn("unsupported executor model route: 'mid'", msg)
        self.assertIn("Available models:", msg)
        self.assertIn("gpt-6-luna", msg)
        self.assertIn("gemini-neon", msg)
        self.assertIn("Supported prefixes:", msg)

        # Valid model passes cleanly.
        ok_task = FakeTask(task_id="t-model-check", model="gemini-neon", reasoning_effort="low")
        resolved = PostgresAutonomyService._resolve_route(ok_task, default_project_route_policy())
        self.assertEqual(resolved.model, "gemini-neon")
        self.assertEqual(resolved.reasoning_effort, "low")

        # Omitted model resolves to project default (now supported).
        default_task = FakeTask(task_id="t-model-check", model=None, reasoning_effort="low")
        resolved_default = PostgresAutonomyService._resolve_route(default_task, default_project_route_policy())
        self.assertEqual(resolved_default.model, "gpt-6-luna")

    def test_resolve_profile_mode_respects_explicit_conversation_and_open_fallback(self):
        # Explicit conversation mode is NEVER silently escalated to workbench!
        conv_policy = {"profile_modes": {"limo": "conversation", "rita": "conversation"}}
        self.assertEqual(PostgresAutonomyService._resolve_profile_mode(conv_policy, "limo", "workbench"), "conversation")
        # Open companions fallback resolves unlisted persona cleanly
        open_policy = {"open_companions": True, "profile_modes": {"hilo": "workbench"}}
        self.assertEqual(PostgresAutonomyService._resolve_profile_mode(open_policy, "faro", "workbench"), "workbench")

    def test_protected_branch_normalization_blocks_variants_and_policy_branches(self):
        self.assertEqual(normalize_branch_name("refs/heads/Main"), "main")
        self.assertEqual(normalize_branch_name("refs/heads/MASTER"), "master")
        self.assertEqual(normalize_branch_name("dev/autonomy-v6-coding"), "dev/autonomy-v6-coding")
        self.assertEqual(normalize_branch_name("refs/heads/dev/autonomy-v6-coding"), "dev/autonomy-v6-coding")

        # Malformed git refs MUST normalize to '' and fail closed as protected
        for malformed in ("", None, "refs/heads//Main", "/refs/heads/main", "refs/heads/MAIN/",
                          "main/../feature", "refs/tags/main", " main ", "main\n", "work//feat",
                          "work/feat/", "/work/feat", "work/..feat", "work/feat.lock"):
            self.assertEqual(normalize_branch_name(malformed), "", f"expected malformed: {malformed!r}")

        policy = {"protected_branches": ["release", "refs/heads/Prod"]}
        for blocked in ("", None, "main", "Main", "MAIN", "master", "refs/heads/main",
                        "refs/heads/Main", "/refs/heads/main", "refs/heads//Main",
                        "refs/heads/MAIN/", "main/../feature", "refs/tags/main",
                        "/refs/heads/master", "REFS/HEADS/MAIN", " main ",
                        "release", "Release", "refs/heads/release", "prod", "refs/heads/PROD"):
            self.assertTrue(is_protected_branch(blocked, policy), f"expected protected: {blocked!r}")
            with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
                self.assertFalse(is_unattended_feature_branch(blocked, policy), f"must not allow unattended: {blocked!r}")
                with self.assertRaises(GatewayError):
                    reject_unsigned_protected_task(["engineering"], policy, branch=blocked)

        for allowed in ("work/my-feature", "dev/autonomy-v6-coding", "feature/main-helper", "refs/heads/work/ok"):
            self.assertFalse(is_protected_branch(allowed, policy), f"expected non-protected: {allowed!r}")
            with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
                self.assertTrue(is_unattended_feature_branch(allowed, policy))
                reject_unsigned_protected_task(["engineering"], policy, branch=allowed)

    def test_duplicate_task_id_guard_no_cross_project_leak_and_race_safe(self):
        store = PostgresAutonomyService(lambda: None)

        # 1. Same-project pre-check surfaces run_id and state
        class SameProjectConn:
            def execute(self, sql, params=()):
                return mock.Mock(fetchone=lambda: {"project_id": "jobops", "run_id": "run-same-1", "state": "failed"})

        with self.assertRaises(GatewayError) as same_ctx:
            store._insert_task_or_conflict(
                SameProjectConn(), task_id="dup-1", project_id="jobops",
                parent_task_id=None, persona="limo", task_json={"task_id": "dup-1"},
            )
        self.assertEqual(same_ctx.exception.code, "conflict")
        self.assertIn("run-same-1", same_ctx.exception.detail)

        # 2. Cross-project pre-check MUST NOT leak foreign run_id, state, or project_id
        class ForeignProjectConn:
            def execute(self, sql, params=()):
                return mock.Mock(fetchone=lambda: {"project_id": "secret-proj", "run_id": "foreign-secret-uuid", "state": "running"})

        with self.assertRaises(GatewayError) as foreign_ctx:
            store._insert_task_or_conflict(
                ForeignProjectConn(), task_id="dup-1", project_id="jobops",
                parent_task_id=None, persona="limo", task_json={"task_id": "dup-1"},
            )
        self.assertEqual(foreign_ctx.exception.code, "conflict")
        self.assertNotIn("foreign-secret-uuid", foreign_ctx.exception.detail)
        self.assertNotIn("secret-proj", foreign_ctx.exception.detail)
        self.assertNotIn("running", foreign_ctx.exception.detail)

        # 3. Concurrent SELECT-then-INSERT race (ON CONFLICT DO NOTHING RETURNING -> None)
        class RaceConflictConn:
            def __init__(self):
                self.calls = 0
            def execute(self, sql, params=()):
                self.calls += 1
                if self.calls == 1:
                    return mock.Mock(fetchone=lambda: None)  # pre-check missed concurrent writer
                if "ON CONFLICT(task_id) DO NOTHING RETURNING" in sql:
                    return mock.Mock(fetchone=lambda: None)  # lost INSERT race
                # Follow-up same-project lookup finds nothing (winner is in another project)
                return mock.Mock(fetchone=lambda: None)

        with self.assertRaises(GatewayError) as race_ctx:
            store._insert_task_or_conflict(
                RaceConflictConn(), task_id="race-1", project_id="jobops",
                parent_task_id=None, persona="limo", task_json={"task_id": "race-1"},
            )
        self.assertEqual(race_ctx.exception.code, "conflict")

        # 4. Direct UniqueViolation exception (sqlstate 23505) converted cleanly to conflict
        class UniqueViolation(Exception):
            sqlstate = "23505"

        class UniqueViolationConn:
            def execute(self, sql, params=()):
                if "INSERT INTO autonomy_tasks" in sql:
                    raise UniqueViolation("duplicate key value violates unique constraint")
                return mock.Mock(fetchone=lambda: None)

        with self.assertRaises(GatewayError) as uv_ctx:
            store._insert_task_or_conflict(
                UniqueViolationConn(), task_id="uv-1", project_id="jobops",
                parent_task_id=None, persona="limo", task_json={"task_id": "uv-1"},
            )
        self.assertEqual(uv_ctx.exception.code, "conflict")

    def test_failed_run_never_projects_null_failure_and_enriches_from_attempt(self):
        from contextlib import contextmanager

        # Case A: attempt row has persisted failure_code/detail
        class AttemptConn:
            def execute(self, sql, params=()):
                if "FROM autonomy_attempts" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "attempt_id": "att-123",
                        "provider_started": False,
                        "cleanup_state": "prepared",
                        "receipt_hash": "a" * 64,
                        "failure_code": "root_deadline",
                        "failure_detail": "root budget cannot accommodate attempt timeout",
                    })
                if "FROM autonomy_runs WHERE run_id" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "project_id": "jobops", "state": "failed",
                        "failure": None, "receipt_hash": None,
                    })
                if "FROM autonomy_results" in sql or "FROM autonomy_turns" in sql:
                    return mock.Mock(fetchone=lambda: None)
                if "FROM autonomy_attempt_receipts" in sql:
                    return mock.Mock(fetchone=lambda: None)
                return mock.Mock(fetchall=lambda: [], fetchone=lambda: None)

        @contextmanager
        def connect_attempt():
            yield AttemptConn()

        store = PostgresAutonomyService(connect_attempt)
        store.authorize = lambda *_a, **_kw: None
        proj = store._status_projection({"run_id": "11111111-1111-4111-8111-111111111111", "state": "failed", "failure": None}, observe_native=False)
        self.assertIsInstance(proj["failure"], dict)
        self.assertEqual(proj["failure"]["code"], "root_deadline")
        self.assertEqual(proj["failure"]["phase"], "prestart")
        self.assertEqual(proj["failure"]["attempt_id"], "att-123")

        res = store.get_result("owner", "11111111-1111-4111-8111-111111111111", None)
        self.assertEqual(res["state"], "failed")
        self.assertIsInstance(res["failure"], dict)
        self.assertEqual(res["failure"]["code"], "root_deadline")

        # Case B: no attempt rows at all -> honest structured fallback, never null
        class EmptyAttemptConn(AttemptConn):
            def execute(self, sql, params=()):
                if "FROM autonomy_attempts" in sql:
                    return mock.Mock(fetchone=lambda: None)
                return super().execute(sql, params)

        @contextmanager
        def connect_empty():
            yield EmptyAttemptConn()

        store_empty = PostgresAutonomyService(connect_empty)
        store_empty.authorize = lambda *_a, **_kw: None
        proj_empty = store_empty._status_projection({"run_id": "22222222-2222-4222-8222-222222222222", "state": "failed", "failure": None}, observe_native=False)
        self.assertEqual(proj_empty["failure"]["code"], "native_failure_unrecorded")
        self.assertEqual(proj_empty["failure"]["phase"], "native_execution")

    def test_mcp_submit_task_accepts_depends_on_and_rejects_bad_uuids(self):
        from pydantic import BaseModel

        class DummyTask(BaseModel):
            task_id: str
            parent_id: str | None = None
            objective: str
            repository: str
            branch: str
            deliverable: str
            acceptance_criteria: list[str]

        calls = []

        class StubService:
            def authorize(self, *args, **kwargs):
                return None

            def submit_task(self, principal_id, project_id, persona, task, request_key,
                            expected_version, *, approval=None, depends_on=None):
                calls.append((project_id, persona, task.task_id, depends_on))
                return {"run_id": "33333333-3333-4333-8333-333333333333", "state": "accepted"}

        gw = AutonomyMCPGateway(service=StubService(), task_input_model=DummyTask)
        dep_uuid = "094b41ec-1a3e-4146-b05a-50de70899d37"
        task_payload = {
            "task_id": "jobops-svc3-dep-test",
            "objective": "Apply retained patch",
            "repository": "datacodemath/jobops",
            "branch": "dev/autonomy-v6-coding",
            "deliverable": "Applied patch",
            "acceptance_criteria": ["pytest passes"],
        }
        res = gw.call("owner", "submit_task", {
            "project_id": "jobops",
            "persona": "limo",
            "task": task_payload,
            "depends_on": [dep_uuid],
            "request_key": "req-dep-1",
        })
        self.assertEqual(res["state"], "accepted")
        self.assertEqual(calls[0][3], [dep_uuid])

        # Reject non-UUID depends_on at MCP boundary
        with self.assertRaises(GatewayError):
            gw.call("owner", "submit_task", {
                "project_id": "jobops",
                "persona": "limo",
                "task": task_payload,
                "depends_on": ["not-a-uuid"],
                "request_key": "req-dep-bad",
            })

    def test_store_submit_task_depends_on_rejects_commission_cross_project_and_records_outbox(self):
        from contextlib import contextmanager
        from datetime import datetime, timezone
        from pydantic import BaseModel

        class DummyTask(BaseModel):
            task_id: str
            parent_id: str | None = None
            hydration_mode: str = "workbench"
            model: str | None = "gpt-6-luna"
            reasoning_effort: str | None = "medium"
            objective: str = "Integrate patch"
            repository: str = "datacodemath/jobops"
            branch: str = "dev/autonomy-v6-coding"
            base_commit: str | None = None
            allowed_actions: list[str] = []
            constraints: list[str] = []
            time_limit_minutes: int = 30
            deliverable: str = "Done"
            acceptance_criteria: list[str] = ["ok"]

        dep_uuid = "094b41ec-1a3e-4146-b05a-50de70899d37"
        receipt_hex = "b" * 64

        # 1. Signed commission rejects unsigned depends_on fail-closed
        store_bare = PostgresAutonomyService(lambda: None)
        with self.assertRaises(GatewayError) as comm_ctx:
            store_bare.submit_task(
                "owner", "jobops", "limo", DummyTask(task_id="t-comm"),
                "req-c", None, approval={"commission": {}, "signature": "sig"},
                depends_on=[dep_uuid],
            )
        self.assertEqual(comm_ctx.exception.code, "forbidden")

        # 2. Cross-project dependency returns not_found (no cross-project leak)
        def make_store(dep_row):
            recorded = {"deps": [], "outbox": []}

            class FakeConn:
                def execute(self, sql, params=()):
                    if "FROM autonomy_maintenance" in sql:
                        return mock.Mock(fetchone=lambda: {"admission_open": True, "generation": 1, "drained": False})
                    if "FROM autonomy_commands" in sql:
                        return mock.Mock(fetchone=lambda: None)
                    if "FROM autonomy_projects WHERE project_id" in sql:
                        return mock.Mock(fetchone=lambda: {
                            "environment": "pilot",
                            "route_policy": {
                                "default_model": "gpt-6-luna",
                                "default_reasoning_effort": "medium",
                                "allowed_routes": [{"model": "gpt-6-luna", "reasoning_effort": "medium"}],
                                "profile_modes": {"limo": "workbench"},
                            },
                        })
                    if "FROM autonomy_project_versions" in sql:
                        return mock.Mock(fetchone=lambda: {"version": 2})
                    if "SELECT project_id,state,receipt_hash FROM autonomy_runs WHERE run_id" in sql:
                        return mock.Mock(fetchone=lambda: dep_row)
                    if "FROM autonomy_tasks t LEFT JOIN autonomy_runs" in sql:
                        return mock.Mock(fetchone=lambda: None)
                    if "INSERT INTO autonomy_tasks" in sql:
                        return mock.Mock(fetchone=lambda: {"task_id": params[0]})
                    if "INSERT INTO autonomy_dependencies" in sql:
                        recorded["deps"].append(params)
                        return mock.Mock()
                    if "SELECT deadline_at FROM autonomy_root_budgets" in sql:
                        return mock.Mock(fetchone=lambda: {"deadline_at": datetime(2026, 12, 27, 15, 0, tzinfo=timezone.utc)})
                    if "INSERT INTO autonomy_outbox" in sql:
                        recorded["outbox"].append(params)
                        return mock.Mock()
                    return mock.Mock(fetchone=lambda: None)

            @contextmanager
            def conn_ctx():
                yield FakeConn()

            svc = PostgresAutonomyService(conn_ctx)
            svc.authorize = lambda *_a, **_kw: None
            return svc, recorded

        # 2a. Missing vs foreign-project dependency parity (identical not_found error, zero existence leak)
        missing_svc, _ = make_store(None)
        with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
            with self.assertRaises(GatewayError) as miss_ctx:
                missing_svc.submit_task("owner", "jobops", "limo", DummyTask(task_id="t-miss"), "req-miss", None, depends_on=[dep_uuid])
        foreign_svc, _ = make_store({"project_id": "other-proj", "state": "succeeded", "receipt_hash": receipt_hex})
        with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
            with self.assertRaises(GatewayError) as nf_ctx:
                foreign_svc.submit_task("owner", "jobops", "limo", DummyTask(task_id="t-nf"), "req-nf", None, depends_on=[dep_uuid])
        self.assertEqual(miss_ctx.exception.code, "not_found")
        self.assertEqual(nf_ctx.exception.code, "not_found")
        self.assertEqual(miss_ctx.exception.detail, nf_ctx.exception.detail)

        # 2b. Non-succeeded same-project dependency rejected with dependency_failed
        failed_dep_svc, _ = make_store({"project_id": "jobops", "state": "failed", "receipt_hash": receipt_hex})
        with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
            with self.assertRaises(GatewayError) as df_ctx:
                failed_dep_svc.submit_task("owner", "jobops", "limo", DummyTask(task_id="t-df"), "req-df", None, depends_on=[dep_uuid])
        self.assertEqual(df_ctx.exception.code, "dependency_failed")

        # 3. Same-project succeeded dependency persists autonomy_dependencies + outbox result_refs
        import json
        ok_svc, recorded = make_store({"project_id": "jobops", "state": "succeeded", "receipt_hash": receipt_hex})
        with mock.patch.dict(os.environ, {"AUTONOMY_ALLOW_UNATTENDED_FEATURE_ENGINEERING": "1"}):
            res = ok_svc.submit_task("owner", "jobops", "limo", DummyTask(task_id="t-ok"), "req-ok", None, depends_on=[dep_uuid])
        self.assertEqual(res["state"], "accepted")
        self.assertEqual(len(recorded["deps"]), 1)
        self.assertEqual(recorded["deps"][0][1], dep_uuid)
        self.assertEqual(recorded["deps"][0][2], receipt_hex)
        outbox_payload = json.loads(recorded["outbox"][0][1])
        self.assertEqual(outbox_payload["result_refs"], [{"run_id": dep_uuid, "digest": receipt_hex}])

    def test_record_native_status_failed_preserves_existing_finished_at_when_omitted(self):
        from contextlib import contextmanager
        import json

        captured = []

        class FakeConn:
            def execute(self, sql, params=()):
                captured.append((sql, params))
                if "SELECT root_run_id FROM autonomy_runs" in sql:
                    return mock.Mock(fetchone=lambda: {"root_run_id": "11111111-1111-4111-8111-111111111111"})
                if "FROM autonomy_root_budgets WHERE root_run_id" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "root_run_id": "11111111-1111-4111-8111-111111111111",
                        "turns_used": 0, "deadline_at": None, "commission": None,
                        "max_tasks": 32, "max_provider_turns": 64, "remaining_seconds": 3600,
                    })
                if "SELECT state,admission_closed FROM autonomy_runs" in sql:
                    return mock.Mock(fetchone=lambda: {"state": "running", "admission_closed": False})
                if "FROM autonomy_attempts" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "attempt_id": "att-99", "provider_started": True,
                        "cleanup_state": "reaped", "receipt_hash": "c" * 64,
                        "failure_code": "execution_stopped",
                        "failure_detail": "Container execution did not complete successfully",
                    })
                return mock.Mock(rowcount=1, fetchone=lambda: None)

        @contextmanager
        def conn_ctx():
            yield FakeConn()

        store = PostgresAutonomyService(conn_ctx)
        store.record_native_status("11111111-1111-4111-8111-111111111111", "native-1", "failed", failure=None)
        update_entry = next(((sql, params) for sql, params in captured if "UPDATE autonomy_runs SET state=" in sql), None)
        self.assertIsNotNone(update_entry)
        sql, params = update_entry
        # SQL MUST check existing finished_at FIRST (before explicit or fallback observation time)
        self.assertIn("finished_at=COALESCE(finished_at,%s,%s)", sql)
        state_val, _started, explicit_fin, fallback_fin, _seq, failure_json, _rid, _nid = params
        self.assertEqual(state_val, "failed")
        self.assertIsNone(explicit_fin)
        self.assertIsNotNone(fallback_fin)
        parsed = json.loads(failure_json)
        self.assertEqual(parsed["code"], "execution_stopped")
        self.assertEqual(parsed["phase"], "provider_execution")
        self.assertEqual(parsed["receipt_hash"], "c" * 64)

    def test_get_result_on_failed_run_with_prior_partial_turn_surfaces_failure(self):
        from contextlib import contextmanager

        partial_output = {
            "task_id": "t-partial-then-fail",
            "status": "partial",
            "summary": "Completed step 1 before crashing on turn 1",
            "remaining_work": "Finish step 2",
            "evidence": [],
            "subtasks": [],
        }

        class PartialFailedConn:
            def execute(self, sql, params=()):
                if "SELECT project_id,state,failure,receipt_hash FROM autonomy_runs" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "project_id": "jobops", "state": "failed",
                        "failure": None, "receipt_hash": None,
                    })
                if "FROM autonomy_results WHERE run_id" in sql:
                    return mock.Mock(fetchone=lambda: None)
                if "FROM autonomy_turns WHERE run_id" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "task_output": partial_output, "receipt_ref": "d" * 64, "turn": 0,
                    })
                if "FROM autonomy_attempts" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "attempt_id": "att-p1", "provider_started": True,
                        "cleanup_state": "reaped", "receipt_hash": "e" * 64,
                        "failure_code": "execution_stopped",
                        "failure_detail": "Turn 1 interrupted",
                    })
                return mock.Mock(fetchall=lambda: [], fetchone=lambda: None)

        @contextmanager
        def conn_ctx():
            yield PartialFailedConn()

        store = PostgresAutonomyService(conn_ctx)
        store.authorize = lambda *_a, **_kw: None
        res = store.get_result("owner", "44444444-4444-4444-8444-444444444444", None)
        self.assertEqual(res["state"], "failed")
        self.assertIsInstance(res["failure"], dict)
        self.assertEqual(res["failure"]["code"], "execution_stopped")
        self.assertEqual(res["last_partial_task_output"], partial_output)

    def test_load_turn_task_candidate_patch_scoped_to_receipt_budget_and_resume_safe(self):
        from contextlib import contextmanager
        from datetime import datetime, timezone
        from types import SimpleNamespace
        import hashlib
        import json
        from pydantic import BaseModel

        class DummyTask(BaseModel):
            task_id: str
            parent_id: str | None = None
            objective: str = "Integrate patch"
            context: list[str] = []
            repository: str = "datacodemath/jobops"
            branch: str = "dev/autonomy-v6-coding"
            deliverable: str = "Done"
            acceptance_criteria: list[str] = ["ok"]

        producer_run = "094b41ec-1a3e-4146-b05a-50de70899d37"
        consumer_run = "0917c378-baf8-4ccf-86e0-4ba30167fb63"
        auth_receipt = "1" * 64
        stale_receipt = "2" * 64
        good_patch = b"diff --git a/a.py b/a.py\n+ok\n"
        good_digest = hashlib.sha256(good_patch).hexdigest()
        stale_patch = b"diff --git a/a.py b/a.py\n+from_failed_attempt\n"
        stale_digest = hashlib.sha256(stale_patch).hexdigest()
        huge_digest = "9" * 64

        artifacts_table = [
            {"digest": good_digest, "media_type": "text/x-diff", "body": good_patch, "body_bytes": len(good_patch), "receipt_hash": auth_receipt},
            {"digest": stale_digest, "media_type": "text/x-diff", "body": stale_patch, "body_bytes": len(stale_patch), "receipt_hash": stale_receipt},
            {"digest": huge_digest, "media_type": "text/x-diff", "body": b"x" * 260_000, "body_bytes": 260_000, "receipt_hash": auth_receipt},
        ]

        recorded_deps = []
        recorded_turn_refs = []
        body_fetches = []
        outbox_rows = []

        class StatefulConn:
            def execute(self, sql, params=()):
                if "WITH RECURSIVE ancestry" in sql:
                    req_task_id = params[1]
                    return mock.Mock(fetchone=lambda: {
                        "canonical_input": DummyTask(task_id=req_task_id).model_dump(mode="json"),
                        "persona": "limo", "project_id": "jobops",
                        "root_run_id": params[0], "parent_run_id": None,
                        "depth": 0, "project_version_read": 2,
                        "state": "running", "admission_closed": False, "commission_bound": False,
                    })
                if "FROM autonomy_attempts WHERE run_id" in sql:
                    return mock.Mock(fetchone=lambda: {"1": 1})
                if "FROM autonomy_runs r JOIN autonomy_tasks t USING(task_id,project_id)" in sql and "autonomy_turns turn" in sql:
                    # Enforce that ONLY producer receipt_hash is accepted as a turn result_ref
                    req_digest = params[1]
                    if req_digest != auth_receipt:
                        return mock.Mock(fetchone=lambda: None)
                    return mock.Mock(fetchone=lambda: {
                        "run_id": producer_run, "task_id": "prod-task", "project_id": "jobops",
                        "persona": "limo", "is_handoff": False,
                        "output_hash": "a" * 64,
                        "task_output": {"task_id": "prod-task", "status": "done", "summary": "ok", "evidence": []},
                    })
                if "octet_length(body) AS body_bytes" in sql:
                    req_receipt = params[2]
                    matched = [
                        {"digest": a["digest"], "media_type": a["media_type"], "body_bytes": a["body_bytes"]}
                        for a in artifacts_table if a["receipt_hash"] == req_receipt
                    ]
                    return mock.Mock(fetchall=lambda: matched)
                if "SELECT body FROM autonomy_artifacts" in sql:
                    req_digest, req_receipt = params[2], params[3]
                    body_fetches.append(req_digest)
                    found = next((a for a in artifacts_table if a["digest"] == req_digest and a["receipt_hash"] == req_receipt), None)
                    return mock.Mock(fetchone=lambda: ({"body": found["body"]} if found else None))
                if "INSERT INTO autonomy_turn_result_refs" in sql:
                    recorded_turn_refs.append(params)
                    return mock.Mock()
                if "INSERT INTO autonomy_dependencies" in sql:
                    recorded_deps.append(params)
                    return mock.Mock()
                if "FROM autonomy_maintenance" in sql:
                    return mock.Mock(fetchone=lambda: {"admission_open": True, "generation": 1, "drained": False})
                if "FROM autonomy_commands" in sql:
                    return mock.Mock(fetchone=lambda: None)
                if "SELECT root_run_id FROM autonomy_runs WHERE run_id" in sql:
                    return mock.Mock(fetchone=lambda: {"root_run_id": consumer_run})
                if "FROM autonomy_projects p" in sql and "autonomy_project_grants" in sql:
                    return mock.Mock(fetchone=lambda: {"active": True, "operations": ["approve", "submit", "read"]})
                if "SELECT r.project_id, r.task_id, r.root_run_id" in sql and "FOR UPDATE OF r" in sql:
                    return mock.Mock(fetchone=lambda: {
                        "task_id": "consumer-task", "project_id": "jobops",
                        "root_run_id": consumer_run, "parent_run_id": None, "state": "awaiting_approval",
                        "native_run_id": "native-paused-1", "project_version_read": 2,
                        "human_interaction": {"status": "paused", "requires_totp": False, "question": "Proceed?", "remaining_work": "Apply"},
                        "root_human_interaction": None, "persona": "limo",
                        "canonical_input": DummyTask(task_id="consumer-task").model_dump(mode="json"),
                    })
                if "JOIN autonomy_runs p ON p.run_id=d.producer_run_id" in sql:
                    # Simulate real SQL join: only rows whose result_hash == producer's receipt_hash match!
                    rows = [
                        {"producer_run_id": d[1], "result_hash": d[2]}
                        for d in recorded_deps
                        if str(d[0]) == str(params[0]) and d[2] == auth_receipt
                    ]
                    return mock.Mock(fetchall=lambda: rows)
                if "SELECT deadline_at FROM autonomy_root_budgets" in sql:
                    return mock.Mock(fetchone=lambda: {"deadline_at": datetime(2026, 12, 27, 16, 0, tzinfo=timezone.utc)})
                if "INSERT INTO autonomy_outbox" in sql:
                    outbox_rows.append(params)
                    return mock.Mock()
                return mock.Mock(fetchall=lambda: [], fetchone=lambda: None)

        @contextmanager
        def conn_ctx():
            yield StatefulConn()

        store = PostgresAutonomyService(conn_ctx, canonical_task_model=DummyTask)
        store.authorize = lambda *_a, **_kw: None

        # Step 1: Consumer loads turn 0 with producer's authorized receipt
        turn0 = SimpleNamespace(
            project_id="jobops", task_id="consumer-task", run_id=consumer_run,
            root_run_id=consumer_run, depth=0, turn=0,
            result_refs=[{"run_id": producer_run, "digest": auth_receipt}],
        )
        hydrated, _persona = store.load_turn_task(turn0, profile_mode="workbench")
        continuity_entry = next(c for c in hydrated.context if c.startswith("Trusted autonomy continuity:\n"))
        continuity = json.loads(continuity_entry.split("\n", 1)[1])
        hydrated_digests = [a["digest"] for a in continuity["joined_results"][0].get("artifacts", [])]

        # (a) Only authorized receipt's in-budget candidate patch is hydrated/authorized; stale & over-budget excluded!
        self.assertEqual(hydrated_digests, [good_digest])
        self.assertNotIn(stale_digest, hydrated_digests)
        self.assertNotIn(huge_digest, hydrated_digests)
        # (b) Over-budget patch body was NEVER materialized/fetched!
        self.assertEqual(body_fetches, [good_digest])
        # (c) autonomy_turn_result_refs has BOTH producer receipt and good_digest, while autonomy_dependencies has ONLY producer receipt!
        self.assertIn(good_digest, [r[3] for r in recorded_turn_refs])
        self.assertNotIn(good_digest, [d[2] for d in recorded_deps])
        self.assertEqual([d[2] for d in recorded_deps], [auth_receipt])

        # Step 2: Interactive resume on paused consumer replays ONLY producer receipt (never artifact digest)
        resumed = store.approve_run("owner", consumer_run, "req-resume-1", decision="approve", human_response="Go ahead")
        resumed_run_id = resumed["resumed_run_id"]
        resumed_outbox = json.loads(outbox_rows[-1][1])
        self.assertEqual(resumed_outbox["result_refs"], [{"run_id": producer_run, "digest": auth_receipt}])

        # Step 3: Resumed run's turn 0 loads cleanly and re-hydrates the authorized candidate patch!
        resumed_turn0 = SimpleNamespace(
            project_id="jobops", task_id=resumed["resumed_task_id"], run_id=resumed_run_id,
            root_run_id=resumed_run_id, depth=0, turn=0,
            result_refs=resumed_outbox["result_refs"],
        )
        resumed_hydrated, _ = store.load_turn_task(resumed_turn0, profile_mode="workbench")
        resumed_cont = json.loads(next(c for c in resumed_hydrated.context if c.startswith("Trusted autonomy continuity:\n")).split("\n", 1)[1])
        self.assertEqual([a["digest"] for a in resumed_cont["joined_results"][0]["artifacts"]], [good_digest])


if __name__ == "__main__":
    unittest.main()
