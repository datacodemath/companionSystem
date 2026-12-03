"""Q2 assertions exercised against REAL gateway modules that import without PostgreSQL/Hatchet.

Label: real-component (pure code paths of profile_os.autonomy_status and
profile_os.autonomy_mcp).  The PostgreSQL service (autonomy_store) and Hatchet are NOT
exercised here; that needs the live mode.  Tests prefixed ``test_GAP_`` assert the
spec-correct behaviour and are marked ``expectedFailure`` because the pinned core does not
yet satisfy it.  If Codex fixes a gap the test becomes an *unexpected success*: remove the marker.
"""
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

try:  # autonomy_mcp imports pydantic only for ValidationError; stub it when absent
    import pydantic  # noqa: F401
except ImportError:
    stub = types.ModuleType("pydantic")
    stub.ValidationError = type("ValidationError", (Exception,), {})
    sys.modules["pydantic"] = stub

from profile_os.autonomy_mcp import AutonomyMCPGateway, GatewayError  # noqa: E402
from profile_os.autonomy_status import NativeStatusObserver, project_queue  # noqa: E402

NOW = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)


def row(rid, state="queued", t=0, **kw):
    # Exactly the columns autonomy_store._queue_snapshot SELECTs.
    base = {"run_id": rid, "state": state, "priority": 0, "accepted_at": (NOW + timedelta(seconds=t)).isoformat(),
            "admission_closed": False, "native_run_id": None, "children_pending": False}
    base.update(kw)
    return base


class FakeHatchet:
    def __init__(self, status, heartbeat):
        self.runs = SimpleNamespace(get=lambda nid: {
            "run": {"metadata": {"id": nid}, "status": "RUNNING", "input": {"input": {"run_id": "L"}}},
            "task_events": [{"id": 1, "worker_id": "w1", "timestamp": NOW.isoformat(), "event_type": "STARTED"}]})
        self.workers = SimpleNamespace(get=lambda wid: {"status": status, "last_heartbeat_at": heartbeat})


def observe(status, age_seconds, threshold=30.0):
    hb = None if age_seconds is None else (NOW - timedelta(seconds=age_seconds)).isoformat()
    return NativeStatusObserver(FakeHatchet(status, hb), heartbeat_threshold_seconds=threshold,
                                clock=lambda: NOW).observe("n1", logical_run_id="L")


class RealQueueProjection(unittest.TestCase):
    def test_equal_priority_tie_policy_is_enqueue_time_then_run_id(self):
        q = project_queue([row("b", t=1), row("a", t=1), row("early", t=0), row("z", priority=3, t=9)])
        self.assertEqual([e["run_id"] for e in q["eligible"]], ["z", "early", "a", "b"])
        self.assertEqual([e["queue_rank"] for e in q["eligible"]], [1, 2, 3, 4])

    def test_counts_total_and_by_state_match_input_rows(self):
        rows = [row("a"), row("b", "succeeded"), row("c", "failed"), row("d", "waiting", children_pending=True)]
        q = project_queue(rows)
        self.assertEqual(q["counts"]["total"], 4)
        self.assertEqual(q["counts"]["by_state"], {"queued": 1, "succeeded": 1, "failed": 1, "waiting": 1})
        self.assertEqual([w for w in q["waiting"]], [{"run_id": "d", "waiting_reason": "children"}])

    def test_typed_reasons_when_the_projection_is_given_the_inputs(self):
        q = project_queue([row("p", prereq_state="pending"), row("f", prereq_state="failed"),
                           row("h", host_slot_available=False), row("c", admission_closed=True)])
        self.assertEqual({w["run_id"]: w["waiting_reason"] for w in q["waiting"]},
                         {"p": "pending_prereq", "f": "failed_prereq", "h": "hostslot", "c": "admission_closed"})

    @unittest.expectedFailure
    def test_GAP_blocked_partial_uncertain_are_terminal_not_waiting(self):
        # store terminal set = succeeded/partial/blocked/failed/cancelled/uncertain
        q = project_queue([row("b", "blocked"), row("p", "partial"), row("u", "uncertain")])
        self.assertEqual(q["waiting"], [], "terminal runs must not appear as waiting with reason 'unknown'")

    @unittest.expectedFailure
    def test_GAP_running_run_is_not_reported_as_waiting_unknown(self):
        q = project_queue([row("r", "running")])
        self.assertTrue(all(w["waiting_reason"] != "unknown" for w in q["waiting"]))

    @unittest.expectedFailure
    def test_GAP_store_snapshot_supplies_prerequisite_and_hostslot_inputs(self):
        # Static: project_queue can only emit failed_prereq/pending_prereq/hostslot when rows carry
        # prereq_state/prereq_satisfied/host_slot_available; the service SQL must select them.
        source = (ROOT / "profile_os" / "autonomy_store.py").read_text()
        snapshot = source[source.index("def _queue_snapshot"):source.index("def get_result")]
        for field in ("prereq", "host_slot"):
            self.assertIn(field, snapshot, f"_queue_snapshot never supplies {field}* to project_queue")

    @unittest.expectedFailure
    def test_GAP_status_projection_reports_dependencies(self):
        source = (ROOT / "profile_os" / "autonomy_store.py").read_text()
        self.assertNotIn('"dependencies": []', source, "status.dependencies is hard-coded empty")


class RealWorkerHealth(unittest.TestCase):
    def test_fresh_heartbeat_healthy(self):
        self.assertEqual(observe("ACTIVE", 5)["workers"][0]["health"], "healthy")

    def test_heartbeat_older_than_threshold_is_stale_with_timestamp_visible(self):
        w = observe("ACTIVE", 120)["workers"][0]
        self.assertEqual(w["health"], "stale")
        self.assertIsNotNone(w["last_heartbeat_at"])

    def test_inactive_worker_offline_and_missing_heartbeat_unknown(self):
        self.assertEqual(observe("INACTIVE", 500)["workers"][0]["health"], "offline")
        self.assertEqual(observe("ACTIVE", None)["workers"][0]["health"], "unknown")

    def test_threshold_boundary_is_not_stale(self):
        self.assertEqual(observe("ACTIVE", 30)["workers"][0]["health"], "healthy")
        self.assertEqual(observe("ACTIVE", 30.5)["workers"][0]["health"], "stale")

    @unittest.expectedFailure
    def test_GAP_observation_exposes_heartbeat_age_and_threshold(self):
        w = observe("ACTIVE", 120)["workers"][0]
        self.assertIn("heartbeat_age_seconds", w)
        self.assertIn("heartbeat_threshold_seconds", w)


class RealGatewayAuthorization(unittest.TestCase):
    class Service:
        def __init__(self):
            self.calls = []

        def authorize(self, principal, project, op, persona=None):
            self.calls.append(("authorize", op))
            if project != "mine":
                raise GatewayError("forbidden", "project access denied")

        def broker_context(self, principal, session, run, turn, capability):
            return {"run_id": "run-self", "project_id": "mine", "profile_mode": "workbench"}

        def __getattr__(self, name):
            def spy(*a, **k):
                self.calls.append((name,))
                return {}
            return spy

    @staticmethod
    def model(parent=None):
        return SimpleNamespace(model_validate=lambda value: SimpleNamespace(parent_id=value.get("parent_id")))

    TASK = {"task_id": "t", "objective": "o", "repository": "r", "branch": "b", "deliverable": "d",
            "acceptance_criteria": ["a"]}

    def gateway(self, **kw):
        service = self.Service()
        return service, AutonomyMCPGateway(service=service, task_input_model=self.model(), **kw)

    def test_cross_project_list_and_submit_are_forbidden_before_service_mutation(self):
        service, gw = self.gateway()
        with self.assertRaises(GatewayError) as e:
            gw.call("p", "list_runs", {"project_id": "other"})
        self.assertEqual(e.exception.code, "forbidden")
        with self.assertRaises(GatewayError) as e:
            gw.call("p", "submit_task", {"project_id": "other", "persona": "x", "task": self.TASK, "request_key": "k"})
        self.assertEqual(e.exception.code, "forbidden")
        self.assertNotIn(("submit_task",), service.calls)

    def test_spoofed_parent_outside_turn_capability_is_forbidden(self):
        service, gw = self.gateway(broker_only=True)
        args = {"parent_run_id": "run-victim", "persona": "x", "depends_on": [], "request_key": "k",
                "task": dict(self.TASK, parent_id="run-victim")}
        with self.assertRaises(GatewayError) as e:
            gw.call("p", "spawn_subtask", args, caller_session_id="s", caller_run_id="run-self",
                    caller_turn_id=1, caller_capability_id="cap")
        self.assertEqual(e.exception.code, "forbidden")
        self.assertNotIn(("spawn_subtask",), service.calls)

    def test_broker_surface_requires_turn_capability(self):
        _service, gw = self.gateway(broker_only=True)
        with self.assertRaises(GatewayError) as e:
            gw.call("p", "get_run_status", {"run_id": "x"})
        self.assertEqual(e.exception.code, "expired_capability")

    def test_spawn_without_active_turn_capability_is_rejected(self):
        _service, gw = self.gateway()
        args = {"parent_run_id": "run-x", "persona": "x", "depends_on": [], "request_key": "k",
                "task": dict(self.TASK, parent_id="run-x")}
        with self.assertRaises(GatewayError) as e:
            gw.call("p", "spawn_subtask", args)
        self.assertEqual(e.exception.code, "expired_capability")

    def test_unknown_fields_and_tools_are_rejected(self):
        _service, gw = self.gateway()
        for name, args in (("get_run_status", {"run_id": "x", "extra": 1}), ("nope", {})):
            with self.assertRaises(GatewayError) as e:
                gw.call("p", name, args)
            self.assertEqual(e.exception.code, "invalid_input")


if __name__ == "__main__":
    unittest.main()
