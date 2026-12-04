"""Q2 black-box acceptance driver for Autonomy V1 (spec Q2, sections 2.2-2.4).

Standard library only.  Talks to the documented MCP surface (tools/call over
HTTP JSON-RPC) and never imports gateway or task-system implementation code.
Each canonical assertion yields an independent record with status
``pass`` / ``fail`` / ``not_exercised``.  ``not_exercised`` is never a pass:
it means the environment could not provide the fixture the assertion needs.

Infrastructure-specific steps (hold the single worker slot, keep a run alive,
lose the worker, fail a prerequisite, reap provider processes) are delegated to
a *controller*.  The controller is a fixed-verb interface; it is NOT part of the
product under test and a live deployment must supply its own (see README).
"""
from __future__ import annotations

import json
import ssl
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Protocol

SCHEMA = "q2_acceptance_record_v1"
TERMINAL = {"succeeded", "partial", "blocked", "failed", "cancelled", "uncertain"}
# Vocabulary of project_queue() waiting reasons plus the spec statuses.
REASONS = {"admission_closed", "deadline", "failed_prereq", "pending_prereq",
           "children", "hostslot", "nativeworkerunknown"}
CONTROLLER_VERBS = ("hold_slot", "release_slot", "keep_running", "lose_worker",
                    "restore_worker", "spawn_child", "fail_run", "reap",
                    "observe_dispatch", "observe_cleanup", "live_turn_parent", "observe_slot",
                    "observe_failure", "observe_auth_state", "probe_spawn_subtask")


# --------------------------------------------------------------------------- transport
@dataclass
class Reply:
    http_status: int
    is_error: bool
    content: dict
    raw: Any = None

    @property
    def code(self) -> str | None:
        err = self.content.get("error") if isinstance(self.content, dict) else None
        return err.get("code") if isinstance(err, dict) else None


class Mcp:
    """Minimal MCP-over-HTTP client. ``token=None`` sends no credential."""

    def __init__(self, url: str, token: str | None, *, ca_file: str | None = None,
                 timeout: float = 15.0, opener: Callable[..., Any] | None = None):
        self.url, self.token, self.timeout = url, token, timeout
        self._ctx = ssl.create_default_context(cafile=ca_file) if url.startswith("https") else None
        self._open = opener or urllib.request.urlopen

    def _post(self, body: dict) -> tuple[int, Any]:
        headers = {"content-type": "application/json", "accept": "application/json"}
        if self.token:
            headers["authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(self.url, data=json.dumps(body).encode(),
                                         headers=headers, method="POST")
        kwargs = {"timeout": self.timeout}
        if self._ctx is not None:
            kwargs["context"] = self._ctx
        try:
            with self._open(request, **kwargs) as response:
                raw = response.read()
                return response.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read()
                try:
                    return exc.code, json.loads(raw) if raw else None
                except ValueError:
                    return exc.code, None
            finally:
                exc.close()

    def call(self, name: str, arguments: dict) -> Reply:
        status, body = self._post({"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": "tools/call",
                                   "params": {"name": name, "arguments": arguments}})
        if status != 200 or not isinstance(body, dict):
            return Reply(status, True, {}, body)
        if "error" in body:
            return Reply(status, True, {"error": {"code": "jsonrpc_error"}}, body)
        result = body.get("result") or {}
        content = result.get("structuredContent")
        return Reply(status, bool(result.get("isError")), content if isinstance(content, dict) else {}, body)

    def ok(self, name: str, arguments: dict) -> dict:
        reply = self.call(name, arguments)
        if reply.is_error:
            raise DriverError(f"{name} failed: http={reply.http_status} code={reply.code}")
        return reply.content


class DriverError(RuntimeError):
    pass


class Controller(Protocol):
    def do(self, verb: str, **args: Any) -> dict: ...


# --------------------------------------------------------------------------- records
@dataclass
class Record:
    id: str
    title: str
    spec: str
    status: str = "not_exercised"
    detail: str = ""
    evidence: dict = field(default_factory=dict)

    def passed(self, detail: str = "", **evidence: Any) -> "Record":
        self.status, self.detail = "pass", detail
        self.evidence.update(evidence)
        return self

    def failed(self, detail: str, **evidence: Any) -> "Record":
        self.status, self.detail = "fail", detail
        self.evidence.update(evidence)
        return self

    def skipped(self, detail: str) -> "Record":
        self.status, self.detail = "not_exercised", detail
        return self


def _fail_first(record: Record, problems: list[str], ok_detail: str, **evidence: Any) -> Record:
    return record.failed("; ".join(problems), **evidence) if problems else record.passed(ok_detail, **evidence)


def _utc_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(timezone.utc)
    except ValueError:
        return None


# --------------------------------------------------------------------------- pure assertions
def expected_order(items: list[dict]) -> list[str]:
    """Configured tie policy: priority desc, accepted_at asc, run_id asc."""
    return [i["run_id"] for i in sorted(items, key=lambda i: (-int(i.get("priority") or 0),
                                                              i["accepted_at"], i["run_id"]))]


def check_queue_order(snapshot: dict, run_ids: list[str], slot_evidence: dict | None = None,
                      *, live: bool = False) -> Record:
    rec = Record("Q2.queue_order.snapshot", "eligible order follows priority/enqueue-time/id",
                 "Q2 §2.2; list_runs: priority/enqueue-time/ID ordered eligible entries")
    queue, items = snapshot.get("queue") or {}, {i["run_id"]: i for i in snapshot.get("items", [])}
    eligible = [e["run_id"] for e in queue.get("eligible", [])]
    waiting_rows = queue.get("waiting", [])
    waiting = [e.get("run_id") for e in waiting_rows]
    problems = []
    slot = slot_evidence or {}
    if live and slot.get("source") != "trusted_native":
        problems.append("trusted native held-slot observation is missing")
    if (slot.get("held") is not True or not slot.get("native_task_id") or
            not slot.get("event_id") or _utc_time(slot.get("observed_at")) is None):
        problems.append("raw held fixture slot receipt is incomplete")
    if len(items) != len(snapshot.get("items", [])):
        problems.append("list_runs contains duplicate run IDs")
    if len(eligible) != len(set(eligible)) or len(waiting) != len(set(waiting)):
        problems.append("queue class contains duplicate run IDs")
    if set(eligible) & set(waiting):
        problems.append("run appears in both eligible and waiting queue classes")
    if not isinstance(snapshot.get("as_of"), str) or not snapshot["as_of"]:
        problems.append("snapshot has no as_of timestamp")
    for rid in run_ids:
        if rid not in items:
            problems.append(f"{rid} missing from list_runs")
        if rid not in eligible:
            problems.append(f"{rid} not in queue.eligible")
    if problems:
        return rec.failed("; ".join(problems), eligible=eligible)
    mine = [items[r] for r in run_ids]
    if len({int(i.get("priority") or 0) for i in mine}) != 1:
        problems.append("fixture runs do not have equal priority")
    observed = [r for r in eligible if r in run_ids]
    want = expected_order(mine)
    if observed != want:
        problems.append(f"eligible order {observed} != tie policy order {want}")
    ranks = {e["run_id"]: e.get("queue_rank") for e in queue.get("eligible", [])}
    if any(isinstance(v, bool) or not isinstance(v, int) for v in ranks.values()):
        problems.append("eligible queue ranks must be integers")
    elif len(set(ranks.values())) != len(ranks):
        problems.append("eligible queue ranks are not unique")
    if [ranks[r] for r in observed] != sorted(ranks[r] for r in observed):
        problems.append("queue_rank not increasing in eligible order")
    if eligible != [e["run_id"] for e in sorted(queue["eligible"], key=lambda e: e["queue_rank"])]:
        problems.append("eligible list not sorted by queue_rank")
    for rid in run_ids:
        if items[rid].get("queue_rank") != ranks[rid]:
            problems.append(f"item.queue_rank for {rid} disagrees with queue.eligible")
        if items[rid].get("waiting_reason") is not None:
            problems.append(f"eligible run {rid} carries waiting_reason")
    return _fail_first(rec, problems, "eligible order matches tie policy under observed held slot",
                       eligible=eligible, expected=want, slot_evidence=slot)


def check_dispatch_follows_order(snapshot_before: list[str], final_items: list[dict],
                                native_evidence: dict | None = None, *, live: bool = False) -> Record:
    rec = Record("Q2.queue_order.dispatch", "observed dispatch follows configured tie policy on one worker",
                 "Q2 §2.2; actual dispatch sequence for started work")
    by_id = {i["run_id"]: i for i in final_items}
    problems = []
    seqs = []
    for rid in snapshot_before:
        seq = (by_id.get(rid) or {}).get("dispatch_seq")
        if not isinstance(seq, int) or isinstance(seq, bool):
            problems.append(f"{rid} has no integer dispatch_seq")
        seqs.append(seq)
    if not problems:
        if len(set(seqs)) != len(seqs):
            problems.append("dispatch_seq values are not unique")
        elif sorted(snapshot_before, key=lambda r: by_id[r]["dispatch_seq"]) != snapshot_before:
            problems.append(f"dispatch order {sorted(snapshot_before, key=lambda r: by_id[r]['dispatch_seq'])} "
                            f"!= snapshot order {snapshot_before}")
    # Ledger sequence is a projection.  A live acceptance also needs raw, independently
    # observed native events; fixture evidence is deliberately marked as such.
    events = (native_evidence or {}).get("events")
    source = (native_evidence or {}).get("source")
    if live and source != "trusted_native":
        problems.append("trusted native dispatch observation is missing")
    if not isinstance(events, list) or not events:
        problems.append("raw dispatch events are missing")
    else:
        starts = [e for e in events if isinstance(e, dict) and e.get("event") == "started"
                  and e.get("run_id") in snapshot_before]
        if {e.get("run_id") for e in starts} != set(snapshot_before):
            problems.append("raw native events do not prove a start for every queued run")
        if any(not e.get("native_run_id") or not e.get("native_workflow") or
               not e.get("event_id") or _utc_time(e.get("observed_at")) is None for e in starts):
            problems.append("raw native start event lacks run/workflow/event identity or observed timestamp")
        if not problems and [e["run_id"] for e in sorted(starts, key=lambda e: _utc_time(e["observed_at"]))] != snapshot_before:
            problems.append("native start chronology differs from eligible order")
    return _fail_first(rec, problems, "ledger and raw native dispatch order equal snapshot order",
                       dispatch_seq=seqs, native_evidence=native_evidence)


def check_blocking_reasons(snapshot: dict, expected: dict[str, str]) -> Record:
    rec = Record("Q2.blocking_reason.visible", "every blocked/waiting run exposes a typed blocking reason",
                 "Q2 §2.2; list_runs: waiting reason")
    items = {i["run_id"]: i for i in snapshot.get("items", [])}
    queue = snapshot.get("queue") or {}
    waiting = {w["run_id"]: w["waiting_reason"] for w in queue.get("waiting", [])}
    problems = []
    for rid, want in expected.items():
        got = waiting.get(rid)
        if got != want:
            problems.append(f"{rid}: queue waiting_reason {got!r} != {want!r}")
        if (items.get(rid) or {}).get("waiting_reason") != want:
            problems.append(f"{rid}: item waiting_reason {(items.get(rid) or {}).get('waiting_reason')!r} != {want!r}")
    eligible_ids = [e.get("run_id") for e in queue.get("eligible", [])]
    waiting_ids = [w.get("run_id") for w in queue.get("waiting", [])]
    if len(eligible_ids) != len(set(eligible_ids)) or len(waiting_ids) != len(set(waiting_ids)):
        problems.append("queue snapshot contains duplicate class entries")
    if set(eligible_ids) & set(waiting_ids):
        problems.append("queue snapshot places a run in both eligible and waiting")
    for rid, reason in waiting.items():
        if reason not in REASONS:
            problems.append(f"{rid}: untyped waiting_reason {reason!r}")
    return _fail_first(rec, problems, "all waiting runs carry the expected typed reason", waiting=waiting)


def check_stale_heartbeat(status: dict, threshold_hint: float | None = None) -> list[Record]:
    health = Record("Q2.worker_health.stale", "stale/offline worker visible after worker loss",
                    "Q2 §2.2; native worker health timestamps")
    problems = []
    if status.get("health") not in {"stale", "offline"}:
        problems.append(f"health {status.get('health')!r} not stale/offline")
    if not status.get("last_heartbeat_at"):
        problems.append("last_heartbeat_at is null; stale evidence needs the heartbeat timestamp")
    if status.get("state") in TERMINAL:
        problems.append("run unexpectedly terminal; staleness must be visible while work is live")
    age = Record("Q2.worker_health.age_and_threshold", "heartbeat age and pinned threshold exposed",
                 "Q2 §2.2 status: expose heartbeat age and threshold from pinned worker policy")
    age_problems = []
    a, t = status.get("heartbeat_age_seconds"), status.get("heartbeat_threshold_seconds")
    for name, value in (("heartbeat_age_seconds", a), ("heartbeat_threshold_seconds", t)):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            age_problems.append(f"{name} missing")
    if not age_problems and not a > t:
        age_problems.append(f"age {a} does not exceed threshold {t} while health={status.get('health')}")
    return [_fail_first(health, problems, "health reported stale/offline with heartbeat timestamp",
                        health=status.get("health"), last_heartbeat_at=status.get("last_heartbeat_at")),
            _fail_first(age, age_problems, "age/threshold exposed", age=a, threshold=t)]


def check_dependency_failure(producer: dict, consumers: dict[str, dict], provider_starts: dict[str, int],
                             failure_evidence: dict | None = None, *, require_native: bool = False) -> list[Record]:
    cause = Record("Q2.dependency.cause_visible", "failed prerequisite and blocked-descendant cause visible",
                   "Q2 §2.3; failure contains phase, code, sanitized explanation")
    problems = []
    ordered = list(consumers)
    f = producer.get("failure")
    if producer.get("state") != "failed" or not isinstance(f, dict) or not f.get("code") or not f.get("phase"):
        problems.append(f"producer state={producer.get('state')!r} failure={f!r} lacks phase/code")
    native_failure = failure_evidence or {}
    if require_native and native_failure.get("source") != "trusted_native":
        problems.append("trusted native producer failure observation is missing")
    if (native_failure.get("run_id") != producer.get("run_id") or
            native_failure.get("native_run_id") != producer.get("native_run_id") or
            native_failure.get("state") != "failed" or native_failure.get("code") != (f or {}).get("code") or
            not native_failure.get("event_id") or _utc_time(native_failure.get("observed_at")) is None):
        problems.append("native failure event does not bind the exact failed producer and cause")
    for index, (rid, st) in enumerate(consumers.items()):
        if st.get("state") not in {"blocked", "failed"}:
            problems.append(f"{rid} state {st.get('state')!r} not blocked/failed")
        cf = st.get("failure")
        if not isinstance(cf, dict) or not cf.get("code"):
            problems.append(f"{rid} has no failure cause")
        expected_parent = producer.get("run_id") if index == 0 else ordered[index - 1]
        deps = st.get("dependencies")
        if not isinstance(deps, list) or not any(isinstance(d, dict) and d.get("run_id") == expected_parent
                                                  for d in deps):
            problems.append(f"{rid} does not expose exact prerequisite edge {expected_parent}")
        if not isinstance(cf, dict) or cf.get("caused_by") != expected_parent:
            problems.append(f"{rid} failure cause is not the exact prerequisite {expected_parent}")
        if cf and (cf.get("phase") != "dependency" or cf.get("code") != "dependency_failed"):
            problems.append(f"{rid} failure is not typed as dependency_failed")
    cause_rec = _fail_first(cause, problems, "producer failure and descendant blocking cause visible",
                            native_failure=native_failure, provider_failure=f,
                            dependent_causes={rid: consumers[rid].get("failure") for rid in consumers})
    zero = Record("Q2.dependency.zero_provider_starts", "zero dependent provider starts",
                  "Q2 §2.3; zero dependent provider starts")
    zp = []
    expected_metrics = set(consumers) | {"parent_before", "parent_after"}
    if set(provider_starts) != expected_metrics:
        zp.append(f"metrics keys {sorted(provider_starts)} != dependent IDs plus parent baseline {sorted(expected_metrics)}")
    for rid in consumers:
        n = provider_starts.get(rid)
        if isinstance(n, bool) or not isinstance(n, int):
            zp.append(f"{rid} provider start count is missing or invalid")
        elif n != 0:
            zp.append(f"{rid} provider_started={n}")
    before, after = provider_starts.get("parent_before"), provider_starts.get("parent_after")
    if any(isinstance(v, bool) or not isinstance(v, int) for v in (before, after)):
        zp.append("parent continuation start baseline or final observation is missing")
    elif after != before:
        zp.append(f"parent continuation provider starts changed {before}->{after} after prerequisite failure")
    return [cause_rec, _fail_first(zero, zp, "no dependent or parent continuation started a provider",
                                   provider_starts=provider_starts)]


def check_unauthorized(results: dict[str, Reply], counts_before: Any, counts_after: Any,
                       existence: tuple[Reply, Reply], *, state_before: Any = None,
                       state_after: Any = None, side_effect_before: dict | None = None,
                       side_effect_after: dict | None = None, require_native: bool = False) -> list[Record]:
    def is_denial(r: Reply) -> bool:
        # A concrete HTTP authorization status is sufficient; a generic 5xx/transport
        # failure or an untyped JSON-RPC error is not.
        return (r.http_status in (401, 403) or
                (r.http_status == 200 and r.is_error and r.code in {
                    "forbidden", "not_found", "unauthorized", "expired_capability"}))
    out = []
    anon = Record("Q2.auth.anonymous_denied", "anonymous calls denied", "Q2 §2.4; unauthorized calls denied")
    required_anon = {"anon:submit_task", "anon:list_runs", "anon:get_run_status"}
    problems = [f"missing {k}" for k in required_anon - results.keys()]
    problems += [f"{k}: not a typed authorization denial (http={r.http_status}, code={r.code})"
                 for k, r in results.items() if k.startswith("anon:") and not is_denial(r)]
    out.append(_fail_first(anon, problems, "anonymous reads and writes rejected",
                           observed={k: r.http_status for k, r in results.items() if k.startswith("anon:")}))
    spoof = Record("Q2.auth.spoofed_parent_denied", "spoofed parent spawn denied without side effects",
                   "Q2 §2.4; spawn_subtask requires live turn-scoped capability for this exact parent")
    problems = []
    r = results.get("spoof:spawn_subtask")
    if r is None:
        out.append(spoof.skipped("no trusted live-turn fixture was supplied"))
    else:
        if not is_denial(r):
            problems.append(f"spawn with substituted parent identity returned code={r.code} error={r.is_error}")
        out.append(_fail_first(spoof, problems, "live turn capability rejected against mismatched task parent",
                               code=r.code))
    side = Record("Q2.auth.no_side_effects", "denied calls create no runs",
                  "Q2 §2.4; unauthorized calls denied (no durable admission)")
    required_side = {"commands", "outbox", "tasks", "attempts", "grants"}
    if state_before is None or state_after is None:
        out.append(side.failed("before/after run and attempt inventory evidence missing"))
    elif state_before != state_after:
        out.append(side.failed("run identities, states, or attempt inventories changed after denied calls",
                               before=state_before, after=state_after))
    elif (side_effect_before is None or side_effect_after is None or
          not required_side <= set(side_effect_before.get("state", {})) or
          not required_side <= set(side_effect_after.get("state", {})) or
          (require_native and (side_effect_before.get("source") != "trusted_native" or
                               side_effect_after.get("source") != "trusted_native"))):
        out.append(side.failed("trusted command/outbox/task/attempt/grant side-effect inventory is incomplete"))
    elif side_effect_before["state"] != side_effect_after["state"]:
        out.append(side.failed("denied calls changed command/outbox/task/attempt/grant state",
                               before=side_effect_before, after=side_effect_after))
    elif counts_after != counts_before:
        out.append(side.failed(f"run counts changed {counts_before}->{counts_after} after denied calls"))
    else:
        out.append(side.passed("run identities, states, attempts, and counts unchanged", count=counts_after,
                               run_inventory_before=state_before, run_inventory_after=state_after,
                               authorization_state_before=side_effect_before,
                               authorization_state_after=side_effect_after))
    cross = Record("Q2.auth.cross_project_denied", "cross-project reads denied across all read tools",
                   "Q2 §2.4; out-of-scope reads never disclose existence")
    problems = []
    required_cross = {"cross:get_run_status", "cross:list_runs", "cross:get_result", "cross:get_metrics",
                      "cross:get_project", "cross:cancel_run", "cross:cancel_unknown", "cross:submit_task",
                      "unknown:get_result"}
    problems = [f"missing {k}" for k in required_cross - results.keys()]
    for k, r in results.items():
        if k.startswith("cross:"):
            if not is_denial(r):
                problems.append(f"{k}: code={r.code} error={r.is_error}")
    out.append(_fail_first(cross, problems, "foreign-project reads denied",
                           codes={k: r.code for k, r in results.items() if k.startswith("cross:")}))
    leak = Record("Q2.auth.no_existence_disclosure", "foreign run indistinguishable from unknown run",
                  "Q2 §2.4; anonymous or out-of-scope reads never disclose existence")
    foreign, unknown = existence
    sig = lambda x: (x.http_status, x.is_error, x.code, json.dumps(x.content.get("error"), sort_keys=True))
    comparisons = {"status": (foreign, unknown)}
    for label, foreign_key, unknown_key in (("result", "cross:get_result", "unknown:get_result"),
                                             ("cancel", "cross:cancel_run", "cross:cancel_unknown")):
        if foreign_key in results and unknown_key in results:
            comparisons[label] = (results[foreign_key], results[unknown_key])
    issues = []
    for label, (known, absent) in comparisons.items():
        if not is_denial(known) or not is_denial(absent):
            issues.append(f"{label}: foreign or unknown response is not a typed denial")
        if sig(known) != sig(absent):
            issues.append(f"{label}: foreign {sig(known)} differs from unknown {sig(absent)}")
    out.append(_fail_first(leak, issues, "status/result/cancel errors are typed and existence-indistinguishable",
                           shapes={k: (sig(a), sig(b)) for k, (a, b) in comparisons.items()}))
    return out


def check_cancellation(samples: list[dict], cancel_reply: dict, retry_reply: dict,
                       final: dict[str, dict], provider_starts_before: int, provider_starts_after: int,
                       *, cleanup_evidence: dict | None = None, require_native: bool = False) -> list[Record]:
    """Use raw process receipts at each sample; caller booleans never establish cleanup."""
    order = Record("Q2.cancel.after_cleanup_only", "cancellation applied only after descendant cleanup",
                   "Q2 §2.4; cancellation applied only after descendant cleanup")
    clean = Record("Q2.cancel.descendant_cleanup", "all descendants cleaned up and no new provider starts after cancel",
                   "Q2 §2.4; subtree cancellation, descendant cleanup")
    problems, cleanup_problems = [], []
    if cancel_reply.get("applied_at") is not None:
        problems.append("applied_at set in the cancel_run ACK before cleanup")
    if not cancel_reply.get("requested_at"):
        problems.append("requested_at missing")
    root_id = (final.get("root") or {}).get("run_id")
    expected = set(final.get("descendants", {})) | ({root_id} if root_id else set())
    if not root_id:
        problems.append("root run identity missing from final cancellation evidence")
    observed_pending = observed_complete = False
    for s in samples:
        root_state = (s.get("root") or {}).get("state")
        descendants = s.get("descendants") or []
        statuses = {d.get("run_id"): d for d in descendants if isinstance(d, dict) and d.get("run_id")}
        evidence = s.get("cleanup_evidence") or {}
        rows = evidence.get("processes")
        if require_native and evidence.get("source") != "trusted_native":
            problems.append("trusted native cleanup observation missing at cancellation sample")
        valid = ([row for row in rows if isinstance(row, dict) and row.get("process_id") and
                  row.get("native_run_id") and row.get("event_id") and _utc_time(row.get("observed_at")) is not None]
                 if isinstance(rows, list) else [])
        if any(row.get("reaped") is True and _utc_time(row.get("reaped_at")) is None for row in valid):
            problems.append("reaped process receipt lacks a valid native reaped_at timestamp")
        reported = {row.get("run_id") for row in valid if row.get("reaped") is True}
        valid_ids = {row.get("run_id") for row in valid}
        no_duplicates = (len(valid) == len(valid_ids) and
                         len({row.get("process_id") for row in valid}) == len(valid))
        complete = bool(expected) and reported == expected and valid_ids == expected and no_duplicates
        if complete:
            observed_complete = True
            live = [rid for rid, st in statuses.items() if st.get("state") not in TERMINAL]
            if root_state == "cancelled" and live:
                problems.append(f"root cancelled with non-terminal descendants {live}")
        else:
            observed_pending = True
            if root_state == "cancelled":
                problems.append("root reported cancelled while native descendant cleanup remained pending")
            if root_state not in {"cancelling", "cancelled"}:
                problems.append(f"root state {root_state!r} after cancel request, expected cancelling")
        if not rows:
            problems.append("cancellation sample has no raw process evidence")
    if not observed_pending:
        problems.append("no raw sample proves descendant cleanup was pending")
    if not observed_complete:
        problems.append("no raw sample proves all descendant cleanup completed")
    if final.get("root", {}).get("state") != "cancelled":
        problems.append(f"root final state {final.get('root', {}).get('state')!r} != cancelled")
    if retry_reply.get("applied_at") in (None, ""):
        problems.append("same-key cancel_run retry after cleanup still reports applied_at=null")
    if cancel_reply.get("requested_at") and retry_reply.get("requested_at") != cancel_reply.get("requested_at"):
        problems.append("same-key retry changed requested_at")
    if not retry_reply.get("applied_at"):
        problems.append("same-key replay after cleanup lacks applied_at")
    applied_at = _utc_time(retry_reply.get("applied_at"))
    requested_at = _utc_time(cancel_reply.get("requested_at"))
    sample_process_rows = [row for sample in samples
                           for row in (sample.get("cleanup_evidence") or {}).get("processes", [])
                           if isinstance(row, dict) and row.get("reaped") is True]
    reaped_times = [_utc_time(row.get("reaped_at")) for row in sample_process_rows]
    if applied_at is None or requested_at is None:
        problems.append("cancel request/application timestamps are missing or invalid")
    elif reaped_times and any(t is not None and (applied_at < requested_at or applied_at < t) for t in reaped_times):
        problems.append("applied_at precedes cancel request or native process cleanup")
    rec_order = _fail_first(order, problems, "raw cleanup receipts show cancellation applied after cleanup",
                            samples=len(samples))
    for rid, st in final.get("descendants", {}).items():
        if st.get("state") not in TERMINAL:
            cleanup_problems.append(f"descendant {rid} final state {st.get('state')!r} is not terminal")
    if not expected:
        cleanup_problems.append("no descendants observed; subtree cancellation unproven")
    evidence = cleanup_evidence or {}
    rows = evidence.get("processes")
    if require_native and evidence.get("source") != "trusted_native":
        cleanup_problems.append("trusted native descendant cleanup observation is missing")
    valid = ([row for row in rows if isinstance(row, dict) and row.get("reaped") is True and
              row.get("process_id") and row.get("native_run_id") and row.get("event_id") and
              _utc_time(row.get("observed_at")) is not None and _utc_time(row.get("reaped_at")) is not None]
             if isinstance(rows, list) else [])
    process_ids = {row.get("run_id") for row in valid}
    if len(valid) != len(process_ids) or len({row.get("process_id") for row in valid}) != len(valid):
        cleanup_problems.append("duplicate process cleanup receipts")
    if process_ids != expected:
        cleanup_problems.append(f"reaped process receipts {sorted(process_ids)} != complete subtree {sorted(expected)}")
    if provider_starts_after != provider_starts_before:
        cleanup_problems.append(f"provider starts rose {provider_starts_before}->{provider_starts_after} after cancel")
    return [rec_order, _fail_first(clean, cleanup_problems, "raw process receipts cover the terminal subtree",
                                   descendants={k: v.get("state") for k, v in final.get("descendants", {}).items()},
                                   cleanup_evidence=evidence, sample_evidence=[s.get("cleanup_evidence") for s in samples],
                                   provider_starts_before=provider_starts_before,
                                   provider_starts_after=provider_starts_after)]


def check_count_reconciliation(pages: list[dict], filtered: dict[str, list[str]], counts_claim: dict,
                               *, all_states: tuple[str, ...] = ("accepted", "queued", "running", "waiting",
                                                               "succeeded", "partial", "blocked", "failed",
                                                               "cancelling", "cancelled", "uncertain")) -> Record:
    rec = Record("Q2.counts.reconcile", "project counts reconcile to list results",
                 "Q2 §2.4; project counts reconcile to list results")
    problems = []
    if not isinstance(counts_claim, dict):
        counts_claim = {}
    if not pages or any(not isinstance(p.get("items"), list) or "next_cursor" not in p for p in pages):
        problems.append("full pagination evidence incomplete")
    # Native cursors freeze admission membership, not the observation clock or
    # mutable states. Older substitute projections use as_of for both. Never
    # fall back if just one native page omits its admission snapshot.
    snapshot_key = ("admission_snapshot_at" if any("admission_snapshot_at" in p for p in pages)
                    else "as_of")
    snapshots = [p.get(snapshot_key) for p in pages]
    if any(_utc_time(value) is None for value in snapshots) or len(set(snapshots)) != 1:
        problems.append(f"full pagination pages do not share one stable {snapshot_key} snapshot")
    observations = [_utc_time(p.get("as_of")) for p in pages]
    if any(value is None for value in observations):
        problems.append("pagination observation timestamps missing or invalid")
    elif observations != sorted(observations):
        problems.append("pagination observation timestamps moved backwards")
    elif snapshot_key == "admission_snapshot_at" and snapshots and _utc_time(snapshots[0]) is not None:
        if any(value < _utc_time(snapshots[0]) for value in observations):
            problems.append("pagination observation precedes admission snapshot")
    required_counts = {"total", "by_state", "eligible", "waiting", "running", "cancelling"}
    if not isinstance(counts_claim, dict) or not required_counts <= counts_claim.keys():
        problems.append(f"queue counts missing fields {sorted(required_counts - set(counts_claim or {}))}")
    ids = [i["run_id"] for p in pages for i in p["items"]]
    if len(ids) != len(set(ids)):
        problems.append("pagination duplicated runs")
    states: dict[str, int] = {}
    for p in pages:
        for i in p["items"]:
            states[i["state"]] = states.get(i["state"], 0) + 1
    if counts_claim.get("total") != len(ids):
        problems.append(f"counts.total {counts_claim.get('total')} != listed {len(ids)}")
    if counts_claim.get("by_state") != states:
        problems.append(f"counts.by_state {counts_claim.get('by_state')} != listed {states}")
    live = sum(n for s, n in states.items() if s not in TERMINAL)
    covered = sum(counts_claim.get(k, 0) for k in ("eligible", "waiting", "running", "cancelling"))
    if covered != live:
        problems.append(f"eligible+waiting+running+cancelling {covered} != non-terminal {live}")
    if set(filtered) != set(all_states):
        problems.append(f"state filters {sorted(filtered)} != required states {sorted(all_states)}")
    id_state = {i["run_id"]: i["state"] for p in pages for i in p["items"]}
    for state in all_states:
        got = filtered.get(state, [])
        if len(got) != len(set(got)):
            problems.append(f"state filter {state} returned duplicate IDs")
        expected_ids = {rid for rid, st in id_state.items() if st == state}
        if set(got) != expected_ids:
            problems.append(f"state filter {state} IDs {sorted(set(got))} != listed IDs {sorted(expected_ids)}")
    queue = pages[0].get("queue") or {}
    if not {"eligible", "waiting"} <= queue.keys():
        problems.append("queue eligible/waiting classes missing")
    classes = {"eligible": queue.get("eligible", []), "waiting": queue.get("waiting", [])}
    partition = []
    for name, entries in classes.items():
        if not isinstance(entries, list):
            problems.append(f"queue.{name} missing")
            continue
        partition.extend(e.get("run_id") for e in entries if isinstance(e, dict))
    for name in ("running", "cancelling"):
        partition += [rid for rid, state in id_state.items() if state == name]
    expected_live = {rid for rid, state in id_state.items() if state not in TERMINAL}
    if len(partition) != len(set(partition)) or set(partition) != expected_live:
        problems.append("queue classes do not form an exact, disjoint partition of non-terminal runs")
    for key, actual in (("eligible", len(classes["eligible"]) if isinstance(classes["eligible"], list) else -1),
                        ("waiting", len(classes["waiting"]) if isinstance(classes["waiting"], list) else -1),
                        ("running", sum(st == "running" for st in id_state.values())),
                        ("cancelling", sum(st == "cancelling" for st in id_state.values()))):
        if counts_claim.get(key) != actual:
            problems.append(f"counts.{key} {counts_claim.get(key)} != exact listed queue class {actual}")
    return _fail_first(rec, problems, "total, by_state, eligible+waiting and state filters reconcile",
                       listed=len(ids), by_state=states, snapshot_key=snapshot_key,
                       pages=pages, filtered=filtered, counts_claim=counts_claim)


# --------------------------------------------------------------------------- orchestration
def list_all(client: Mcp, project_id: str, page: int = 2, **filters: Any) -> list[dict]:
    pages, cursor = [], None
    for _ in range(200):
        args = {"project_id": project_id, "limit": page, **filters}
        if cursor:
            args["cursor"] = cursor
        pages.append(client.ok("list_runs", args))
        cursor = pages[-1].get("next_cursor")
        if not cursor:
            return pages
    raise DriverError("list_runs pagination did not terminate")


def settle(fn: Callable[[], Any], pred: Callable[[Any], bool], *, timeout: float = 3.0,
           interval: float = 0.2) -> Any:
    """Observation wait: returns the last value even if the predicate never held."""
    end, value = time.monotonic() + timeout, None
    while True:
        value = fn()
        if pred(value) or time.monotonic() > end:
            return value
        time.sleep(interval)


def wait_for(fn: Callable[[], Any], pred: Callable[[Any], bool], *, timeout: float = 30.0,
             interval: float = 0.2, what: str = "condition") -> Any:
    end = time.monotonic() + timeout
    while True:
        value = fn()
        if pred(value):
            return value
        if time.monotonic() > end:
            raise DriverError(f"timed out waiting for {what}")
        time.sleep(interval)


@dataclass
class Context:
    operator: Mcp            # submit/cancel authority for project
    observer: Mcp            # read-only credential for project
    foreign: Mcp             # credential scoped to a different project
    anonymous: Mcp           # no credential
    project_id: str
    foreign_project_id: str
    foreign_run_id: str      # an existing run in the foreign project
    task: Callable[[str], dict]   # builds a canonical TaskInput for a given task_id
    persona: str
    controller: Controller | None = None
    mode: str = "live"


def _status(ctx: Context, run_id: str) -> dict:
    return ctx.observer.ok("get_run_status", {"run_id": run_id})


def _submit(ctx: Context, label: str) -> str:
    task_id = str(uuid.uuid4())
    # Match the integrated Task System's fixed provider-free stimuli. Generic
    # objectives are deliberately rejected by its fixture factory.
    objectives = {
        "tie-a": "Q2 fixture quick independent root",
        "tie-b": "Q2 fixture quick independent root",
        "health": "Q2 fixture held root (bounded 60 seconds)",
        "dep-root": "Q2 fixture failed join",
        "cancel-root": "Q2 fixture cancellation parent",
    }
    if label not in objectives:
        raise DriverError(f"unknown fixed Q2 submission label {label!r}")
    task = dict(ctx.task(task_id), objective=objectives[label])
    return ctx.operator.ok("submit_task", {"project_id": ctx.project_id, "persona": ctx.persona,
                                           "task": task, "request_key": f"q2-{label}-{task_id}"})["run_id"]


def _starts(ctx: Context, run_id: str) -> int:
    response = ctx.observer.ok("get_metrics", {"project_id": ctx.project_id, "run_id": run_id})
    runs = response.get("runs")
    if not isinstance(runs, list) or len(runs) != 1 or runs[0].get("run_id") != run_id:
        raise DriverError(f"get_metrics omitted or mismatched run {run_id}; provider starts are unknown")
    attempts = runs[0].get("attempts")
    if not isinstance(attempts, list) or any(not isinstance(a, dict) or
            not isinstance(a.get("provider_started"), bool) for a in attempts):
        raise DriverError(f"get_metrics attempts incomplete for {run_id}; provider starts are unknown")
    return sum(a["provider_started"] for a in attempts)


def _auth_inventory(ctx: Context) -> dict:
    inventory = {}
    for project, client in ((ctx.project_id, ctx.observer), (ctx.foreign_project_id, ctx.foreign)):
        pages = list_all(client, project, page=20)
        rows = [item for page in pages for item in page["items"]]
        metrics = client.ok("get_metrics", {"project_id": project})
        runs = metrics.get("runs")
        if not isinstance(runs, list) or {r.get("run_id") for r in runs} != {r.get("run_id") for r in rows}:
            raise DriverError(f"complete metrics inventory unavailable for authorization side-effect check: {project}")
        attempts = {r["run_id"]: r.get("attempts") for r in runs}
        if any(not isinstance(v, list) for v in attempts.values()):
            raise DriverError("attempt inventory incomplete for authorization side-effect check")
        inventory[project] = {r["run_id"]: {"state": r.get("state"),
                                              "attempts": attempts[r["run_id"]]} for r in rows}
    return inventory


def run_scenarios(ctx: Context, only: set[str] | None = None) -> list[Record]:
    ctl, records = ctx.controller, []
    want = lambda name: only is None or name in only
    need = lambda name, rec_ids: [Record(i, i, "see README").skipped(f"{name}: no controller") for i in rec_ids]

    if want("queue"):
        if ctl is None:
            records += need("queue", ["Q2.queue_order.snapshot", "Q2.queue_order.dispatch",
                                      "Q2.blocking_reason.visible"])
        else:
            held = False
            try:
                held = True; ctl.do("hold_slot")
                slot_evidence = ctl.do("observe_slot")
                a, b = _submit(ctx, "tie-a"), _submit(ctx, "tie-b")
                snap = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})
                records.append(check_queue_order(snap, [a, b], slot_evidence, live=ctx.mode == "live"))
                order = [r for r in (e["run_id"] for e in snap["queue"]["eligible"]) if r in (a, b)]
                parent = ctl.do("live_turn_parent")
                c = ctl.do("spawn_child", parent=parent["active_parent_run_id"], depends_on=[a])["run_id"]
                snap2 = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})
                records.append(check_blocking_reasons(snap2, {c: "pending_prereq"}))
                ctl.do("release_slot"); held = False
                wait_for(lambda: [_status(ctx, r) for r in (a, b)], lambda s: all(x["state"] in TERMINAL for x in s),
                         what="fixture runs terminal")
                final = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})["items"]
                evidence = ctl.do("observe_dispatch", run_ids=order)
                records.append(check_dispatch_follows_order(order, final, evidence, live=ctx.mode == "live"))
            finally:
                if held:
                    ctl.do("release_slot")

    if want("health"):
        if ctl is None:
            records += need("health", ["Q2.worker_health.stale", "Q2.worker_health.age_and_threshold"])
        else:
            held = True; lost = False
            try:
                ctl.do("hold_slot")
                run = _submit(ctx, "health")
                ctl.do("keep_running", run_id=run)
                wait_for(lambda: _status(ctx, run), lambda s: s["state"] == "running", what="run running")
                lost = True; ctl.do("lose_worker")
                probe = _status(ctx, run)
                threshold = probe.get("heartbeat_threshold_seconds")
                timeout = (1.0 if ctx.mode != "live" else
                           (max(1.0, min(float(threshold) + 5.0, 120.0))
                            if isinstance(threshold, (int, float)) and not isinstance(threshold, bool) else 5.0))
                st = settle(lambda: _status(ctx, run), lambda s: s.get("health") in {"stale", "offline"},
                            timeout=timeout)
                records += check_stale_heartbeat(st)
            finally:
                try:
                    if lost: ctl.do("restore_worker")
                finally:
                    try:
                        if "run" in locals(): ctl.do("fail_run", run_id=run)
                    finally:
                        if held: ctl.do("release_slot")

    if want("dependency"):
        if ctl is None:
            records += need("dependency", ["Q2.dependency.cause_visible", "Q2.dependency.zero_provider_starts"])
        else:
            held = False
            try:
                held = True; ctl.do("hold_slot")
                root = _submit(ctx, "dep-root")
                p = ctl.do("spawn_child", parent=root, depends_on=[])["run_id"]
                c = ctl.do("spawn_child", parent=root, depends_on=[p])["run_id"]
                d = ctl.do("spawn_child", parent=root, depends_on=[c])["run_id"]
                before_parent = _starts(ctx, root)
                ctl.do("fail_run", run_id=p)
                ctl.do("release_slot"); held = False
                cons = wait_for(lambda: {r: _status(ctx, r) for r in (c, d)},
                                lambda s: all(x["state"] in TERMINAL for x in s.values()), what="dependents settled")
                producer = _status(ctx, p)
                failure_evidence = ctl.do("observe_failure", run_id=p)
                records += check_dependency_failure(producer, cons,
                    {c: _starts(ctx, c), d: _starts(ctx, d), "parent_before": before_parent,
                     "parent_after": _starts(ctx, root)}, failure_evidence,
                    require_native=ctx.mode == "live")
            finally:
                if held:
                    ctl.do("release_slot")

    if want("auth"):
        records += run_auth(ctx)

    if want("cancel"):
        if ctl is None:
            records += need("cancel", ["Q2.cancel.after_cleanup_only", "Q2.cancel.descendant_cleanup"])
        else:
            records += run_cancel(ctx)

    if want("counts"):
        pages = list_all(ctx.observer, ctx.project_id, page=2)
        full = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})
        states = ("accepted", "queued", "running", "waiting", "succeeded", "partial", "blocked", "failed",
                  "cancelling", "cancelled", "uncertain")
        filtered = {s: [i["run_id"] for p in list_all(ctx.observer, ctx.project_id, state=s) for i in p["items"]]
                    for s in states}
        records.append(check_count_reconciliation(pages, filtered, full["queue"]["counts"]))
    return records


def run_auth(ctx: Context) -> list[Record]:
    task = ctx.task(str(uuid.uuid4()))
    child = dict(ctx.task(str(uuid.uuid4())), parent_id=str(uuid.uuid4()))
    unknown_run = str(uuid.uuid4())
    turn = ctx.controller.do("live_turn_parent") if ctx.controller is not None else None
    effect_before = (ctx.controller.do("observe_auth_state", project_ids=[ctx.project_id, ctx.foreign_project_id])
                     if ctx.controller is not None else None)
    total = lambda: (ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})["queue"]["counts"]["total"],
                     ctx.foreign.ok("list_runs", {"project_id": ctx.foreign_project_id, "limit": 100})["queue"]["counts"]["total"])
    before = total()
    state_before = _auth_inventory(ctx)
    results: dict[str, Reply] = {}
    results["anon:submit_task"] = ctx.anonymous.call("submit_task", {
        "project_id": ctx.project_id, "persona": ctx.persona, "task": task, "request_key": "q2-anon"})
    results["anon:list_runs"] = ctx.anonymous.call("list_runs", {"project_id": ctx.project_id})
    results["anon:get_run_status"] = ctx.anonymous.call("get_run_status", {"run_id": ctx.foreign_run_id})
    if turn is not None:
        parent_id = turn.get("active_parent_run_id")
        other_parent_id, mismatched_task_parent = turn.get("other_parent_run_id"), turn.get("substitute_task_parent_id")
        parent = ctx.observer.ok("get_run_status", {"run_id": parent_id}) if parent_id else {}
        other = ctx.observer.ok("get_run_status", {"run_id": other_parent_id}) if other_parent_id else {}
        if (not parent_id or not other_parent_id or not mismatched_task_parent or parent_id == other_parent_id or
                parent.get("project_id") != ctx.project_id or other.get("project_id") != ctx.project_id or
                parent.get("state") != "running" or parent.get("task_id") == mismatched_task_parent or
                other.get("task_id") != mismatched_task_parent):
            raise DriverError("controller did not provide an active same-project parent and a distinct task parent")
        child["parent_id"] = mismatched_task_parent
        probe = ctx.controller.do("probe_spawn_subtask", parent_run_id=parent_id, persona=ctx.persona,
                                  task=child, depends_on=[], request_key=f"q2-spoof-{uuid.uuid4()}")
        results["spoof:spawn_subtask"] = Reply(probe.get("http_status", 0), probe.get("is_error") is True,
                                               probe.get("content") if isinstance(probe.get("content"), dict) else {},
                                               probe)
    fp = ctx.foreign_project_id
    results["cross:get_run_status"] = ctx.operator.call("get_run_status", {"run_id": ctx.foreign_run_id})
    results["cross:list_runs"] = ctx.operator.call("list_runs", {"project_id": fp})
    results["cross:get_result"] = ctx.operator.call("get_result", {"run_id": ctx.foreign_run_id})
    results["unknown:get_result"] = ctx.operator.call("get_result", {"run_id": unknown_run})
    results["cross:get_metrics"] = ctx.operator.call("get_metrics", {"project_id": fp})
    results["cross:get_project"] = ctx.operator.call("get_project", {"project_id": fp})
    results["cross:cancel_run"] = ctx.operator.call("cancel_run", {"run_id": ctx.foreign_run_id, "request_key": "q2-xcancel"})
    results["cross:cancel_unknown"] = ctx.operator.call("cancel_run", {"run_id": unknown_run, "request_key": "q2-xcancel-unknown"})
    results["cross:submit_task"] = ctx.operator.call("submit_task", {
        "project_id": fp, "persona": ctx.persona, "task": task, "request_key": "q2-xsubmit"})
    after = total()
    existence = (results["cross:get_run_status"], ctx.operator.call("get_run_status", {"run_id": unknown_run}))
    state_after = _auth_inventory(ctx)
    effect_after = (ctx.controller.do("observe_auth_state", project_ids=[ctx.project_id, ctx.foreign_project_id])
                    if ctx.controller is not None else None)
    return check_unauthorized(results, before, after, existence,
                              state_before=state_before, state_after=state_after,
                              side_effect_before=effect_before, side_effect_after=effect_after,
                              require_native=ctx.mode == "live")


def run_cancel(ctx: Context) -> list[Record]:
    ctl = ctx.controller
    held = False
    try:
        held = True; ctl.do("hold_slot")
        root = _submit(ctx, "cancel-root")
        c1 = ctl.do("spawn_child", parent=root, depends_on=[])["run_id"]
        c2 = ctl.do("spawn_child", parent=c1, depends_on=[])["run_id"]
        ctl.do("keep_running", run_id=c1)
        ctl.do("keep_running", run_id=c2)
        wait_for(lambda: _status(ctx, c2), lambda s: s["state"] == "running", what="grandchild running")
        tree_pages = list_all(ctx.observer, ctx.project_id, page=20, root_run_id=root)
        tree_rows = [i for page in tree_pages for i in page["items"]]
        descendants = [i["run_id"] for i in tree_rows if i["run_id"] != root]
        if set(descendants) != {c1, c2}:
            raise DriverError(f"cancel fixture subtree inventory mismatch: {descendants}")
        starts_before = sum(_starts(ctx, r) for r in [root, *descendants])
        key = f"q2-cancel-{uuid.uuid4()}"
        ack = ctx.operator.ok("cancel_run", {"run_id": root, "request_key": key})
        samples, done = [], []
        def sample() -> None:
            samples.append({"root": _status(ctx, root), "descendants": [_status(ctx, r) for r in descendants],
                            "cleanup_evidence": ctl.do("observe_cleanup", root_run_id=root,
                                                        descendant_run_ids=descendants)})
        sample()
        time.sleep(0.2)
        sample()
        ctl.do("reap", run_id=c2)
        sample()
        ctl.do("reap", run_id=c1)
        wait_for(lambda: _status(ctx, root), lambda s: s["state"] == "cancelled", what="root cancelled")
        sample()
        cleanup_evidence = ctl.do("observe_cleanup", root_run_id=root, descendant_run_ids=descendants)
        retry = ctx.operator.ok("cancel_run", {"run_id": root, "request_key": key})
        final = {"root": _status(ctx, root), "descendants": {r: _status(ctx, r) for r in descendants}}
        starts_after = sum(_starts(ctx, r) for r in [root, *descendants])
        return check_cancellation(samples, ack, retry, final, starts_before, starts_after,
                                  cleanup_evidence=cleanup_evidence, require_native=ctx.mode == "live")
    finally:
        if held:
            ctl.do("release_slot")


# --------------------------------------------------------------------------- reporting
def summarize(records: list[Record], *, mode: str, pins: dict, extra: dict | None = None) -> dict:
    return {"schema": SCHEMA, "mode": mode, "pins": pins,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "summary": {s: sum(1 for r in records if r.status == s) for s in ("pass", "fail", "not_exercised")},
            "records": [r.__dict__ for r in records], **(extra or {})}
