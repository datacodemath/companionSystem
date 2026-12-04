"""Q2 driver self-qualification against the SUBSTITUTE reference server.

Run: python3 -m unittest discover -s tests/q2_acceptance -v   (from gateway root)
"""
import importlib.util
import json
import os
import sys
import tempfile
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

live_spec = importlib.util.spec_from_file_location(
    "q2_live", HERE.parents[1] / "ops" / "autonomy-pilot" / "q2_acceptance" / "run_q2_live.py")
q2_live = importlib.util.module_from_spec(live_spec)
live_spec.loader.exec_module(q2_live)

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
                         persona="trace", controller=srv.controller() if controller else None,
                         mode="substitute")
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
        self.assertEqual(records["Q2.auth.spoofed_parent_denied"].status, "not_exercised")
        self.assertEqual(records["Q2.auth.no_side_effects"].status, "fail")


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

    def test_missing_metrics_are_unknown_not_zero(self):
        class Client:
            def ok(self, *_a, **_kw): return {}
        ctx = q2.Context(operator=None, observer=Client(), foreign=None, anonymous=None,
                         project_id="A", foreign_project_id="B", foreign_run_id="x", task=TASK,
                         persona="trace", mode="substitute")
        with self.assertRaises(q2.DriverError):
            q2._starts(ctx, "run-1")

    def test_queue_rejects_duplicate_ranks_and_overlap(self):
        snap = {"as_of": "now", "items": [
            {"run_id": "a", "priority": 0, "accepted_at": "1", "queue_rank": 1},
            {"run_id": "b", "priority": 0, "accepted_at": "2", "queue_rank": 1}],
            "queue": {"eligible": [{"run_id": "a", "queue_rank": 1}, {"run_id": "b", "queue_rank": 1}],
                      "waiting": [{"run_id": "a", "waiting_reason": "children"}]}}
        evidence = {"source": "substitute_fixture", "held": True,
            "native_task_id": "slot", "event_id": "event", "observed_at": "2026-01-01T00:00:00+00:00"}
        overlap = q2.check_queue_order(snap, ["a", "b"], evidence)
        self.assertIn("both eligible and waiting", overlap.detail)
        snap["queue"]["waiting"] = []
        record = q2.check_queue_order(snap, ["a", "b"], evidence)
        self.assertEqual(record.status, "fail")
        self.assertIn("not unique", record.detail)

    def test_auth_transport_error_does_not_count_as_denial(self):
        ok = q2.Reply(200, True, {"error": {"code": "not_found"}})
        bad = q2.Reply(502, True, {})
        results = {"anon:submit_task": bad, "anon:list_runs": ok, "anon:get_run_status": ok,
                   "spoof:spawn_subtask": ok}
        for key in ("cross:get_run_status", "cross:list_runs", "cross:get_result", "cross:get_metrics",
                    "cross:get_project", "cross:cancel_run", "cross:cancel_unknown", "cross:submit_task"):
            results[key] = ok
        records = {r.id: r for r in q2.check_unauthorized(results, 0, 0, (ok, ok),
                    state_before={}, state_after={})}
        self.assertEqual(records["Q2.auth.anonymous_denied"].status, "fail")

    def test_terminal_flags_without_raw_process_receipts_do_not_prove_cleanup(self):
        statuses = [{"run_id": "c", "state": "cancelled"}]
        final = {"root": {"run_id": "r", "state": "cancelled"}, "descendants": {"c": statuses[0]}}
        ack = {"requested_at": "r", "applied_at": None}
        retry = {"requested_at": "r", "applied_at": "a"}
        sample = {"root": {"state": "cancelling"}, "descendants": statuses,
                  "cleanup_evidence": {"source": "substitute_fixture", "processes": [{
                      "run_id": "c", "process_id": "p", "native_run_id": "n",
                      "event_id": "e", "observed_at": "t", "reaped": False}]}}
        recs = q2.check_cancellation([sample], ack, retry, final, 0, 0,
                    cleanup_evidence={}, require_native=True)
        self.assertEqual(recs[1].status, "fail")
        self.assertIn("reaped process receipts", recs[1].detail)

    def test_count_filter_requires_exact_identity_set(self):
        pages = [{"items": [{"run_id": "a", "state": "succeeded"}], "next_cursor": None,
                  "queue": {"eligible": [], "waiting": [], "counts": {"total": 1,
                    "by_state": {"succeeded": 1}, "eligible": 0, "waiting": 0,
                    "running": 0, "cancelling": 0}}}]
        filters = {state: [] for state in ("accepted", "queued", "running", "waiting", "succeeded",
                  "partial", "blocked", "failed", "cancelling", "cancelled", "uncertain")}
        filters["succeeded"] = ["different-run"]
        rec = q2.check_count_reconciliation(pages, filters, pages[0]["queue"]["counts"])
        self.assertEqual(rec.status, "fail")
        self.assertIn("IDs", rec.detail)

    def test_controller_action_journal_is_append_only_and_redacts_capability(self):
        class Controller:
            def do(self, verb, **args):
                return {"active_parent_run_id": "parent", "source": "fixture"}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "actions.jsonl"
            journal = q2_live.JournaledController(Controller(), path)
            journal.do("live_turn_parent", turn_capability="do-not-write", parent="p")
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            contents = path.read_text()
        self.assertEqual([row["phase"] for row in rows], ["started", "completed"])
        self.assertNotIn("do-not-write", contents)
        self.assertNotIn("turn_capability", rows[0]["args"])

    def test_mcp_mutation_journal_records_root_id_and_unknown_outcome_without_retry(self):
        class Client:
            def __init__(self, fail=False): self.calls, self.fail = 0, fail
            def call(self, _name, _arguments):
                self.calls += 1
                if self.fail: raise TimeoutError("reply unavailable")
                return q2.Reply(200, False, {"run_id": "run-1", "state": "accepted"})
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "actions.jsonl"
            client = Client()
            logged = q2_live.JournaledMcp(client, path)
            logged.call("submit_task", {"project_id": "A", "request_key": "key-1",
                "task": {"task_id": "task-1", "objective": "never journal"}})
            failed_client = Client(fail=True)
            with self.assertRaises(TimeoutError):
                q2_live.JournaledMcp(failed_client, path).call("cancel_run", {
                    "run_id": "run-1", "request_key": "key-2"})
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            contents = path.read_text()
        self.assertEqual(client.calls, 1)
        self.assertEqual(failed_client.calls, 1)
        accepted = next(row for row in rows if row.get("result_summary", {}).get("run_id") == "run-1")
        unknown = next(row for row in rows if row.get("phase") == "unknown")
        self.assertEqual(accepted["disposition"], "accepted")
        self.assertEqual(unknown["verb"], "cancel_run")
        self.assertNotIn("never journal", contents)


if __name__ == "__main__":
    unittest.main()
