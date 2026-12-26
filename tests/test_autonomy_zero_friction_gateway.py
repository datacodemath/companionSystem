"""Unit and negative security tests for zero-friction gateway onboarding, interactive pause, and single-TOTP."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from profile_os.autonomy_commission import reject_unsigned_protected_task
from profile_os.autonomy_interaction import (
    build_decision_payload,
    build_pause_payload,
    default_project_route_policy,
    is_human_approved,
    is_totp_already_verified,
    is_valid_project_id,
    persona_allowed,
    verify_companions_totp,
)
from profile_os.autonomy_mcp import AUTONOMY_TOOL_NAMES, AutonomyMCPGateway, GatewayError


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

        approved = build_decision_payload(
            paused,
            decision="approve",
            approved_by="owner",
            human_response="Sí, despliega con TOTP de Companions",
            totp_verified=True,
        )
        self.assertTrue(is_human_approved(approved))
        self.assertTrue(is_totp_already_verified(approved))
        self.assertEqual(approved["human_response"], "Sí, despliega con TOTP de Companions")

        # Child run inherits root TOTP verification -> max ONE TOTP!
        child_pause = build_pause_payload(question="¿Crear repo?", requires_totp=True)
        self.assertTrue(is_totp_already_verified(child_pause, root_interaction=approved))

    def test_totp_verification_fails_closed_on_bad_codes_and_non_loopback(self):
        self.assertFalse(verify_companions_totp(None))
        self.assertFalse(verify_companions_totp(""))
        self.assertFalse(verify_companions_totp("12345"))
        self.assertFalse(verify_companions_totp("abcdef"))
        self.assertFalse(verify_companions_totp("123456", verify_url="https://evil.example.com/code/unlock"))
        self.assertTrue(verify_companions_totp("654321", verifier=lambda c: c == "654321"))
        self.assertFalse(verify_companions_totp("000000", verifier=lambda c: c == "654321"))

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
        res = gw.call(
            "owner",
            "approve_run",
            {
                "run_id": "run-123",
                "request_key": "req-1",
                "decision": "approve",
                "human_response": "Continúa y publica en /code/visualizer",
                "totp_code": "123456",
            },
        )
        self.assertEqual(res["state"], "accepted")
        self.assertEqual(calls[0][5], "Continúa y publica en /code/visualizer")
        self.assertEqual(calls[0][6], "123456")

        # Rejects malformed TOTP code at MCP schema boundary!
        with self.assertRaises(GatewayError):
            gw.call(
                "owner",
                "approve_run",
                {"run_id": "run-123", "request_key": "req-2", "totp_code": "not-6-digits"},
            )

    def test_default_policy_is_non_empty_and_allows_workbench(self):
        pol = default_project_route_policy()
        self.assertTrue(pol["open_companions"])
        self.assertIn("hilo", pol["profile_modes"])
        self.assertIn("limo", pol["profile_modes"])
        self.assertIn("rita", pol["profile_modes"])


if __name__ == "__main__":
    unittest.main()
