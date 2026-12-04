"""Prevent incomplete native fixture configuration from admitting stray work."""
import copy
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import unittest

RUNNER = Path(__file__).resolve().parents[2] / "ops/autonomy-pilot/q2_acceptance/run_q2_live.py"


class NativePreflight(unittest.TestCase):
    def invoke(self, **values):
        # No credentials or endpoint: preflight must reject before needing them.
        env = {"PATH": os.defpath, "AUTONOMY_Q2_FIXTURE_ONLY": "1", **values}
        return subprocess.run([sys.executable, str(RUNNER)], env=env,
                              capture_output=True, text=True, timeout=5)

    def test_full_native_gate_requires_controller_before_credentials_or_network(self):
        result = self.invoke()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires AUTONOMY_Q2_CONTROLLER before any mutation", result.stderr)

    def test_each_mutating_scenario_requires_controller(self):
        for scenario in ("queue", "health", "dependency", "auth", "cancel"):
            with self.subTest(scenario=scenario):
                result = self.invoke(AUTONOMY_Q2_ONLY=scenario)
                self.assertIn("requires AUTONOMY_Q2_CONTROLLER", result.stderr)

    def test_counts_only_does_not_require_mutation_controller(self):
        result = self.invoke(AUTONOMY_Q2_ONLY="counts")
        self.assertIn("missing required environment variable AUTONOMY_MCP_URL", result.stderr)

    def test_invalid_selection_rejected_before_credentials(self):
        result = self.invoke(AUTONOMY_Q2_ONLY="typo")
        self.assertIn("unknown scenarios", result.stderr)

    def test_missing_executable_rejected_before_credentials(self):
        result = self.invoke(AUTONOMY_Q2_CONTROLLER="/does-not-exist/q2-controller")
        self.assertIn("must be an absolute executable path", result.stderr)


class NativeCountSnapshots(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location("q2_count_snapshots", RUNNER.with_name("q2_driver.py"))
        self.q2 = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = self.q2
        spec.loader.exec_module(self.q2)
        self.counts = {"total": 2, "by_state": {"succeeded": 2},
                       "eligible": 0, "waiting": 0, "running": 0, "cancelling": 0}
        self.pages = [{"items": [{"run_id": rid, "state": "succeeded"}],
                       "next_cursor": "next" if i == 0 else None,
                       "as_of": f"2026-12-04T19:00:0{i+1}+00:00",
                       "admission_snapshot_at": "2026-12-04T19:00:00+00:00",
                       "queue": {"eligible": [], "waiting": [], "counts": self.counts}}
                      for i, rid in enumerate(("a", "b"))]
        self.filters = {s: ["a", "b"] if s == "succeeded" else [] for s in (
            "accepted", "queued", "running", "waiting", "succeeded", "partial",
            "blocked", "failed", "cancelling", "cancelled", "uncertain")}

    def result(self, pages):
        return self.q2.check_count_reconciliation(pages, self.filters, self.counts)

    def test_native_observation_clock_can_advance_with_stable_admission_snapshot(self):
        self.assertEqual(self.result(self.pages).status, "pass")

    def test_changed_admission_snapshot_fails_even_with_identical_observation_clock(self):
        pages = copy.deepcopy(self.pages)
        pages[1]["as_of"] = pages[0]["as_of"]
        pages[1]["admission_snapshot_at"] = "2026-12-04T18:59:59+00:00"
        self.assertEqual(self.result(pages).status, "fail")

    def test_missing_native_snapshot_never_falls_back_to_observation_clock(self):
        pages = copy.deepcopy(self.pages)
        del pages[1]["admission_snapshot_at"]
        self.assertEqual(self.result(pages).status, "fail")

    def test_observation_before_snapshot_fails(self):
        pages = copy.deepcopy(self.pages)
        pages[0]["as_of"] = "2026-12-04T18:59:59+00:00"
        self.assertEqual(self.result(pages).status, "fail")


if __name__ == "__main__":
    unittest.main()
