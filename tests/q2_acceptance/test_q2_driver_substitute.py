"""Q2 driver self-qualification against the SUBSTITUTE reference server.

Run: python3 -m unittest discover -s tests/q2_acceptance -v   (from gateway root)
"""
import importlib.util
import os
import sys
import unittest
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
spec = importlib.util.spec_from_file_location(
    "q2_driver", HERE.parents[1] / "ops" / "autonomy-pilot" / "q2_acceptance" / "q2_driver.py")
q2 = importlib.util.module_from_spec(spec)
sys.modules["q2_driver"] = q2
spec.loader.exec_module(q2)
from reference_server import ReferenceServer  # noqa: E402

TASK = lambda task_id: {"task_id": task_id, "objective": "q2 fixture", "repository": "fixture/repo",
                        "branch": "main", "deliverable": "none", "acceptance_criteria": ["none"]}


def run(faults=(), only=None, controller=True):
    with ReferenceServer(faults) as srv:
        foreign = srv.model.control("hold_slot") or None
        fr = srv.model._new("B")["run_id"]       # existing run in a different project
        srv.model.control("release_slot")
        ctx = q2.Context(operator=q2.Mcp(srv.url, "op-A"), observer=q2.Mcp(srv.url, "obs-A"),
                         foreign=q2.Mcp(srv.url, "op-B"), anonymous=q2.Mcp(srv.url, None),
                         project_id="A", foreign_project_id="B", foreign_run_id=fr, task=TASK,
                         persona="trace", controller=srv.controller() if controller else None)
        records = q2.run_scenarios(ctx, only)
    return {r.id: r for r in records}


ALL_IDS = {"Q2.queue_order.snapshot", "Q2.queue_order.dispatch", "Q2.blocking_reason.visible",
           "Q2.worker_health.stale", "Q2.worker_health.age_and_threshold", "Q2.dependency.cause_visible",
           "Q2.dependency.zero_provider_starts", "Q2.auth.anonymous_denied", "Q2.auth.spoofed_parent_denied",
           "Q2.auth.cross_project_denied", "Q2.auth.no_existence_disclosure", "Q2.auth.no_side_effects", "Q2.cancel.after_cleanup_only",
           "Q2.cancel.descendant_cleanup", "Q2.counts.reconcile"}

# fault -> the exact assertion ids that must flip to fail
MUTATIONS = {
    "listing_reversed": {"Q2.queue_order.snapshot", "Q2.queue_order.dispatch"},  # dispatch no longer follows the snapshot
    "dispatch_reversed": {"Q2.queue_order.dispatch"},
    "unknown_reason": {"Q2.blocking_reason.visible"},
    "stale_reports_healthy": {"Q2.worker_health.stale"},
    "no_age": {"Q2.worker_health.age_and_threshold"},
    "no_cause": {"Q2.dependency.cause_visible"},
    "dependent_runs": {"Q2.dependency.cause_visible", "Q2.dependency.zero_provider_starts"},
    "anon_allowed": {"Q2.auth.anonymous_denied", "Q2.auth.no_side_effects"},
    "spoof_allowed": {"Q2.auth.spoofed_parent_denied", "Q2.auth.no_side_effects"},
    "cross_read_allowed": {"Q2.auth.cross_project_denied"},
    "leak_existence": {"Q2.auth.no_existence_disclosure"},
    "cancel_early": {"Q2.cancel.after_cleanup_only"},
    "cleanup_leak": {"Q2.cancel.after_cleanup_only", "Q2.cancel.descendant_cleanup"},
    "applied_at_stuck": {"Q2.cancel.after_cleanup_only"},
    "counts_drift": {"Q2.counts.reconcile"},
}


class ContractBehaviourPasses(unittest.TestCase):
    def test_every_assertion_passes_against_contract_model(self):
        records = run()
        self.assertEqual(set(records), ALL_IDS)
        bad = {k: (r.status, r.detail) for k, r in records.items() if r.status != "pass"}
        self.assertEqual(bad, {})

    def test_without_controller_infrastructure_assertions_are_not_exercised_never_pass(self):
        records = run(controller=False)
        for rid in ("Q2.queue_order.snapshot", "Q2.worker_health.stale", "Q2.dependency.cause_visible",
                    "Q2.cancel.after_cleanup_only"):
            self.assertEqual(records[rid].status, "not_exercised", rid)
        self.assertEqual(records["Q2.auth.anonymous_denied"].status, "pass")


class Mutations(unittest.TestCase):
    def test_each_injected_fault_fails_exactly_its_assertions(self):
        for fault, expected in MUTATIONS.items():
            with self.subTest(fault=fault):
                records = run(faults=(fault,))
                failed = {k for k, r in records.items() if r.status == "fail"}
                self.assertEqual(failed, expected, {k: records[k].detail for k in failed})


class PureCheckers(unittest.TestCase):
    def test_tie_policy_uses_priority_then_time_then_id(self):
        items = [{"run_id": "b", "priority": 0, "accepted_at": "2026-01-01T00:00:00+00:00"},
                 {"run_id": "a", "priority": 0, "accepted_at": "2026-01-01T00:00:00+00:00"},
                 {"run_id": "z", "priority": 5, "accepted_at": "2026-01-02T00:00:00+00:00"}]
        self.assertEqual(q2.expected_order(items), ["z", "a", "b"])

    def test_unequal_priority_fixture_is_rejected(self):
        snap = {"items": [{"run_id": "a", "priority": 0, "accepted_at": "1", "queue_rank": 1, "waiting_reason": None},
                          {"run_id": "b", "priority": 1, "accepted_at": "2", "queue_rank": 2, "waiting_reason": None}],
                "queue": {"eligible": [{"run_id": "a", "queue_rank": 1}, {"run_id": "b", "queue_rank": 2}]}}
        self.assertEqual(q2.check_queue_order(snap, ["a", "b"]).status, "fail")

    def test_transport_reports_http_denial_without_raising(self):
        with ReferenceServer() as srv:
            reply = q2.Mcp(srv.url, None).call("list_runs", {"project_id": "A"})
        self.assertEqual((reply.http_status, reply.is_error), (401, True))


if __name__ == "__main__":
    unittest.main()
