"""Prevent incomplete native fixture configuration from admitting stray work."""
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


if __name__ == "__main__":
    unittest.main()
