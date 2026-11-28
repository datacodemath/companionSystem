#!/usr/bin/env python3
"""Offline unit tests for platform_api.py and service_deployer.py."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from platform_api import ApiPolicy, ReceiptStore, ReleaseController, ServicePolicy
from service_deployer import ServiceDeployer, ServiceDeployPolicy

GOOD_REPO = "ghcr.io/andresmejiaro/companions-platform"
DIGEST_1 = f"{GOOD_REPO}@sha256:" + "a" * 64
DIGEST_2 = f"{GOOD_REPO}@sha256:" + "b" * 64
DIGEST_BAD = f"{GOOD_REPO}@sha256:" + "f" * 64


class FakeRuntimeOps:
    def __init__(
        self,
        *,
        pull_fail: bool = False,
        canary_ok: bool = True,
        live_results: list[bool] | None = None,
    ) -> None:
        self.pull_fail = pull_fail
        self.canary_ok = canary_ok
        self.live_results = list(live_results if live_results is not None else [True])
        self.promoted_ids: list[str] = []
        self.canary_calls: list[tuple[str, str]] = []

    def pull_and_verify_digest(self, image_ref: str) -> str:
        if self.pull_fail:
            raise RuntimeError("digest mismatch")
        return "img-" + image_ref.split(":", 1)[1][:12]

    def run_synthetic_canary(self, release_id: str, image_id: str) -> tuple[bool, dict[str, Any]]:
        self.canary_calls.append((release_id, image_id))
        if not self.canary_ok:
            return False, {"failed_check": "mcp_health"}
        return True, {"health_status": 200, "tool_count": 25}

    def promote_image(self, image_id: str) -> None:
        self.promoted_ids.append(image_id)

    def verify_live(self) -> tuple[bool, dict[str, Any]]:
        ok = self.live_results.pop(0) if self.live_results else True
        return ok, {"health_status": 200 if ok else 502}


class PlatformApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.policy = ApiPolicy(
            services={
                "companions-canary": ServicePolicy(
                    service="companions-canary",
                    allowed_repo=GOOD_REPO,
                    socket_path="/nonexistent.sock",
                )
            }
        )
        self.receipts = ReceiptStore(self.root / "receipts")
        self.dispatched: list[dict[str, Any]] = []

        def fake_dispatch(_sock: str, req: dict[str, Any]) -> dict[str, Any]:
            self.dispatched.append(req)
            return {
                "release_id": req["release_id"],
                "service": req["service"],
                "requested_image": req["image"],
                "status": "promoted",
                "active_image": req["image"],
                "steps": [{"step": "mock", "ok": True}],
            }

        self.controller = ReleaseController(
            policy=self.policy,
            auth_token="t" * 32,
            receipts=self.receipts,
            dispatcher=fake_dispatch,
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_auth_check(self) -> None:
        self.assertTrue(self.controller.check_auth("Bearer " + "t" * 32))
        self.assertFalse(self.controller.check_auth("Bearer wrong"))
        self.assertFalse(self.controller.check_auth(None))

    def test_valid_release_promoted_and_receipt_stored(self) -> None:
        code, rec = self.controller.handle_release(
            {"service": "companions-canary", "image": DIGEST_1}
        )
        self.assertEqual(code, 200)
        self.assertEqual(rec["status"], "promoted")
        self.assertEqual(len(self.dispatched), 1)
        stored = self.receipts.read(rec["release_id"])
        self.assertIsNotNone(stored)
        assert stored is not None
        self.assertEqual(stored["active_image"], DIGEST_1)

    def test_denies_cross_service_attempt(self) -> None:
        code, rec = self.controller.handle_release(
            {"service": "vesper-mcp", "image": DIGEST_1}
        )
        self.assertEqual(code, 403)
        self.assertEqual(rec["status"], "denied")
        self.assertEqual(rec["error_code"], "service_not_allowlisted")
        self.assertEqual(self.dispatched, [])
        self.assertIsNotNone(self.receipts.read(rec["release_id"]))

    def test_denies_runtime_config_override_fields(self) -> None:
        for bad_field in (
            {"env": {"MCP_AUTH_REQUIRED": "0"}},
            {"volumes": ["/etc:/host:rw"]},
            {"ports": ["0.0.0.0:8000:8000"]},
            {"command": ["/bin/sh"]},
            {"privileged": True},
        ):
            payload = {"service": "companions-canary", "image": DIGEST_1, **bad_field}
            code, rec = self.controller.handle_release(payload)
            self.assertEqual(code, 403)
            self.assertEqual(rec["error_code"], "forbidden_fields")
        self.assertEqual(self.dispatched, [])

    def test_denies_mutable_tag_and_foreign_repo(self) -> None:
        for bad_img in (
            f"{GOOD_REPO}:latest",
            f"{GOOD_REPO}:v1.2.3",
            f"{GOOD_REPO}@sha256:1234",
            f"ghcr.io/evil/companions-platform@sha256:{'a' * 64}",
            f"docker.io/library/alpine@sha256:{'a' * 64}",
        ):
            code, rec = self.controller.handle_release(
                {"service": "companions-canary", "image": bad_img}
            )
            self.assertIn(code, (400, 403))
            self.assertEqual(rec["status"], "denied")
        self.assertEqual(self.dispatched, [])


class ServiceDeployerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.policy = ServiceDeployPolicy(
            service="companions-canary",
            allowed_repo=GOOD_REPO,
            socket_path=self.root / "deploy.sock",
            state_file=self.root / "state" / "current.json",
            authfile=self.root / "auth.json",
            secrets_env_file=self.root / "secrets.env",
            identity_file=self.root / "identity.md",
            active_tag="localhost/platform-companions-canary:active",
            backend_unit="companions-canary-backend.service",
            mcp_unit="companions-canary-mcp.service",
            canary_backend_port=18100,
            canary_mcp_port=18180,
            live_health_url="https://example.invalid/_canary/companions/health",
            live_mcp_url="https://example.invalid/_canary/companions/mcp",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_promote_then_canary_fail_leaves_live_untouched(self) -> None:
        ops1 = FakeRuntimeOps(canary_ok=True, live_results=[True])
        dep1 = ServiceDeployer(self.policy, ops=ops1)
        rec1 = dep1.execute_release(
            {"release_id": "rel-10000001", "service": "companions-canary", "image": DIGEST_1}
        )
        self.assertEqual(rec1["status"], "promoted")
        self.assertEqual(rec1["active_image"], DIGEST_1)

        ops2 = FakeRuntimeOps(canary_ok=False)
        dep2 = ServiceDeployer(self.policy, ops=ops2)
        rec2 = dep2.execute_release(
            {"release_id": "rel-10000002", "service": "companions-canary", "image": DIGEST_BAD}
        )
        self.assertEqual(rec2["status"], "failed_canary")
        self.assertEqual(ops2.promoted_ids, [])
        self.assertEqual(rec2["active_image"], DIGEST_1)

    def test_live_verify_fail_triggers_automatic_rollback(self) -> None:
        ops1 = FakeRuntimeOps(canary_ok=True, live_results=[True])
        dep1 = ServiceDeployer(self.policy, ops=ops1)
        rec1 = dep1.execute_release(
            {"release_id": "rel-20000001", "service": "companions-canary", "image": DIGEST_1}
        )
        self.assertEqual(rec1["status"], "promoted")
        known_good_id = rec1["active_image_id"]

        # Second deploy passes synthetic canary, fails live verify, then rollback live verify succeeds
        ops2 = FakeRuntimeOps(canary_ok=True, live_results=[False, True])
        dep2 = ServiceDeployer(self.policy, ops=ops2)
        rec2 = dep2.execute_release(
            {"release_id": "rel-20000002", "service": "companions-canary", "image": DIGEST_2}
        )
        self.assertEqual(rec2["status"], "rolled_back")
        self.assertEqual(rec2["active_image"], DIGEST_1)
        self.assertEqual(rec2["active_image_id"], known_good_id)
        self.assertEqual(len(ops2.promoted_ids), 2)
        self.assertEqual(ops2.promoted_ids[-1], known_good_id)

    def test_deployer_boundary_rejects_wrong_service_and_extra_fields(self) -> None:
        dep = ServiceDeployer(self.policy, ops=FakeRuntimeOps())
        rec = dep.execute_release(
            {
                "release_id": "rel-30000001",
                "service": "other-service",
                "image": DIGEST_1,
            }
        )
        self.assertEqual(rec["status"], "denied")

        rec2 = dep.execute_release(
            {
                "release_id": "rel-30000002",
                "service": "companions-canary",
                "image": DIGEST_1,
                "env": {"HACK": "1"},
            }
        )
        self.assertEqual(rec2["status"], "denied")


if __name__ == "__main__":
    unittest.main()
