"""Unit and negative security tests for zero-friction gateway onboarding, interactive pause, and single-TOTP."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from urllib.error import HTTPError

from profile_os.autonomy_commission import reject_unsigned_protected_task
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
        self.assertIn("hilo", pol["profile_modes"])
        self.assertIn("limo", pol["profile_modes"])
        self.assertIn("rita", pol["profile_modes"])

    def test_resolve_profile_mode_respects_explicit_conversation_and_open_fallback(self):
        # Explicit conversation mode is NEVER silently escalated to workbench!
        conv_policy = {"profile_modes": {"limo": "conversation", "rita": "conversation"}}
        self.assertEqual(PostgresAutonomyService._resolve_profile_mode(conv_policy, "limo", "workbench"), "conversation")
        # Open companions fallback resolves unlisted persona cleanly
        open_policy = {"open_companions": True, "profile_modes": {"hilo": "workbench"}}
        self.assertEqual(PostgresAutonomyService._resolve_profile_mode(open_policy, "faro", "workbench"), "workbench")


if __name__ == "__main__":
    unittest.main()
