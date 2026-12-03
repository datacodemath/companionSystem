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
from typing import Any, Callable, Protocol

SCHEMA = "q2_acceptance_record_v1"
TERMINAL = {"succeeded", "partial", "blocked", "failed", "cancelled", "uncertain"}
# Vocabulary of project_queue() waiting reasons plus the spec statuses.
REASONS = {"admission_closed", "deadline", "failed_prereq", "pending_prereq",
           "children", "hostslot", "nativeworkerunknown"}
CONTROLLER_VERBS = ("hold_slot", "release_slot", "keep_running", "lose_worker",
                    "restore_worker", "spawn_child", "fail_run", "reap")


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
            raw = exc.read()
            try:
                return exc.code, json.loads(raw) if raw else None
            except ValueError:
                return exc.code, None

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


# --------------------------------------------------------------------------- pure assertions
def expected_order(items: list[dict]) -> list[str]:
    """Configured tie policy: priority desc, accepted_at asc, run_id asc."""
    return [i["run_id"] for i in sorted(items, key=lambda i: (-int(i.get("priority") or 0),
                                                              i["accepted_at"], i["run_id"]))]


def check_queue_order(snapshot: dict, run_ids: list[str]) -> Record:
    rec = Record("Q2.queue_order.snapshot", "eligible order follows priority/enqueue-time/id",
                 "Q2 §2.2; list_runs: priority/enqueue-time/ID ordered eligible entries")
    queue, items = snapshot.get("queue") or {}, {i["run_id"]: i for i in snapshot.get("items", [])}
    eligible = [e["run_id"] for e in queue.get("eligible", [])]
    problems = []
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
    ranks = {e["run_id"]: e["queue_rank"] for e in queue["eligible"]}
    if [ranks[r] for r in observed] != sorted(ranks[r] for r in observed):
        problems.append("queue_rank not increasing in eligible order")
    if eligible != [e["run_id"] for e in sorted(queue["eligible"], key=lambda e: e["queue_rank"])]:
        problems.append("eligible list not sorted by queue_rank")
    for rid in run_ids:
        if items[rid].get("queue_rank") != ranks[rid]:
            problems.append(f"item.queue_rank for {rid} disagrees with queue.eligible")
        if items[rid].get("waiting_reason") is not None:
            problems.append(f"eligible run {rid} carries waiting_reason")
    return _fail_first(rec, problems, "eligible order matches tie policy", eligible=eligible, expected=want)


def check_dispatch_follows_order(snapshot_before: list[str], final_items: list[dict]) -> Record:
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
    return _fail_first(rec, problems, "dispatch_seq order equals snapshot eligible order", dispatch_seq=seqs)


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


def check_dependency_failure(producer: dict, consumers: dict[str, dict], provider_starts: dict[str, int]) -> list[Record]:
    cause = Record("Q2.dependency.cause_visible", "failed prerequisite and blocked-descendant cause visible",
                   "Q2 §2.3; failure contains phase, code, sanitized explanation")
    problems = []
    chain = [producer.get("run_id"), *consumers]   # transitive consumers cite their blocked prerequisite
    f = producer.get("failure")
    if producer.get("state") != "failed" or not isinstance(f, dict) or not f.get("code") or not f.get("phase"):
        problems.append(f"producer state={producer.get('state')!r} failure={f!r} lacks phase/code")
    for rid, st in consumers.items():
        if st.get("state") not in {"blocked", "failed"}:
            problems.append(f"{rid} state {st.get('state')!r} not blocked/failed")
        cf = st.get("failure")
        if not isinstance(cf, dict) or not cf.get("code"):
            problems.append(f"{rid} has no failure cause")
        elif not any(known in json.dumps(cf) for known in chain):
            problems.append(f"{rid} cause does not reference the failed prerequisite chain")
        if not st.get("dependencies"):
            problems.append(f"{rid} reports no dependencies")
    cause_rec = _fail_first(cause, problems, "producer failure and descendant blocking cause visible")
    zero = Record("Q2.dependency.zero_provider_starts", "zero dependent provider starts",
                  "Q2 §2.3; zero dependent provider starts")
    zp = [f"{rid} provider_started={n}" for rid, n in provider_starts.items() if n != 0]
    return [cause_rec, _fail_first(zero, zp, "no dependent started a provider", provider_starts=provider_starts)]


def check_unauthorized(results: dict[str, Reply], counts_before: Any, counts_after: Any,
                       existence: tuple[Reply, Reply]) -> list[Record]:
    out = []
    anon = Record("Q2.auth.anonymous_denied", "anonymous calls denied", "Q2 §2.4; unauthorized calls denied")
    problems = [f"{k}: http={r.http_status} error={r.is_error}" for k, r in results.items()
                if k.startswith("anon:") and not (r.http_status in (401, 403) or r.is_error)]
    out.append(_fail_first(anon, problems, "anonymous reads and writes rejected",
                           observed={k: r.http_status for k, r in results.items() if k.startswith("anon:")}))
    spoof = Record("Q2.auth.spoofed_parent_denied", "spoofed parent spawn denied without side effects",
                   "Q2 §2.4; spawn_subtask requires live turn-scoped capability for this exact parent")
    r = results["spoof:spawn_subtask"]
    problems = []
    if not r.is_error or r.code not in {"forbidden", "expired_capability", "not_found"}:
        problems.append(f"spawn with spoofed parent returned code={r.code} error={r.is_error}")
    out.append(_fail_first(spoof, problems, "spoofed parent rejected", code=r.code))
    side = Record("Q2.auth.no_side_effects", "denied calls create no runs",
                  "Q2 §2.4; unauthorized calls denied (no durable admission)")
    out.append(side.passed("project run count unchanged", count=counts_after) if counts_after == counts_before
               else side.failed(f"run counts (own, foreign) changed {counts_before}->{counts_after} after denied calls"))
    cross = Record("Q2.auth.cross_project_denied", "cross-project reads denied across all read tools",
                   "Q2 §2.4; out-of-scope reads never disclose existence")
    problems = []
    for k, r in results.items():
        if k.startswith("cross:"):
            if not r.is_error or r.code not in {"not_found", "forbidden"}:
                problems.append(f"{k}: code={r.code} error={r.is_error}")
    out.append(_fail_first(cross, problems, "foreign-project reads denied",
                           codes={k: r.code for k, r in results.items() if k.startswith("cross:")}))
    leak = Record("Q2.auth.no_existence_disclosure", "foreign run indistinguishable from unknown run",
                  "Q2 §2.4; anonymous or out-of-scope reads never disclose existence")
    foreign, unknown = existence
    sig = lambda x: (x.http_status, x.is_error, x.code, json.dumps(x.content.get("error"), sort_keys=True))
    out.append(leak.passed("identical error shape", shape=sig(foreign)) if sig(foreign) == sig(unknown)
               else leak.failed(f"foreign {sig(foreign)} differs from unknown {sig(unknown)}"))
    return out


def check_cancellation(samples: list[dict], cancel_reply: dict, retry_reply: dict,
                       final: dict[str, dict], provider_starts_before: int, provider_starts_after: int,
                       cleanup_done_at_sample: list[bool]) -> list[Record]:
    """samples: [{"root": status, "descendants": [status...]}] taken while cleanup is pending
    and after it completes; cleanup_done_at_sample[i] says whether cleanup had completed."""
    order = Record("Q2.cancel.after_cleanup_only", "cancellation applied only after descendant cleanup",
                   "Q2 §2.4; cancellation applied only after descendant cleanup")
    problems = []
    if cancel_reply.get("applied_at") is not None:
        problems.append("applied_at set in the cancel_run ACK before cleanup")
    if not cancel_reply.get("requested_at"):
        problems.append("requested_at missing")
    if not any(not done for done in cleanup_done_at_sample):
        problems.append("no sample captured while cleanup was pending")
    for s, done in zip(samples, cleanup_done_at_sample):
        root_state = s["root"].get("state")
        live = [d["run_id"] for d in s["descendants"] if d.get("state") not in TERMINAL]
        if not done:
            if root_state == "cancelled":
                problems.append("root reported cancelled while descendant cleanup pending")
            if root_state not in {"cancelling", "cancelled"}:
                problems.append(f"root state {root_state!r} after cancel request, expected cancelling")
        elif root_state == "cancelled" and live:
            problems.append(f"root cancelled with non-terminal descendants {live}")
    if final["root"].get("state") != "cancelled":
        problems.append(f"root final state {final['root'].get('state')!r} != cancelled")
    if retry_reply.get("applied_at") in (None, ""):
        problems.append("same-key cancel_run retry after cleanup still reports applied_at=null")
    rec_order = _fail_first(order, problems, "root stayed cancelling until cleanup completed, then applied",
                            samples=len(samples))
    clean = Record("Q2.cancel.descendant_cleanup", "all descendants cleaned up and no new provider starts after cancel",
                   "Q2 §2.4; subtree cancellation, descendant cleanup")
    problems = []
    for rid, st in final["descendants"].items():
        if st.get("state") not in {"cancelled", "succeeded", "failed", "blocked", "partial"}:
            problems.append(f"descendant {rid} final state {st.get('state')!r}")
        if st.get("state") in {"running", "waiting", "queued", "accepted", "cancelling"}:
            problems.append(f"descendant {rid} still live")
    if not final["descendants"]:
        problems.append("no descendants observed; subtree cancellation unproven")
    if provider_starts_after != provider_starts_before:
        problems.append(f"provider starts rose {provider_starts_before}->{provider_starts_after} after cancel")
    return [rec_order, _fail_first(clean, problems, "subtree terminal, zero post-cancel provider starts",
                                   descendants={k: v.get("state") for k, v in final["descendants"].items()})]


def check_count_reconciliation(pages: list[dict], filtered: dict[str, list[str]], counts_claim: dict) -> Record:
    rec = Record("Q2.counts.reconcile", "project counts reconcile to list results",
                 "Q2 §2.4; project counts reconcile to list results")
    problems = []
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
    for state, got in filtered.items():
        if len(got) != states.get(state, 0):
            problems.append(f"state filter {state} returned {len(got)} != {states.get(state, 0)}")
    return _fail_first(rec, problems, "total, by_state, eligible+waiting and state filters reconcile",
                       listed=len(ids), by_state=states)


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


def _status(ctx: Context, run_id: str) -> dict:
    return ctx.observer.ok("get_run_status", {"run_id": run_id})


def _submit(ctx: Context, label: str) -> str:
    task_id = str(uuid.uuid4())
    return ctx.operator.ok("submit_task", {"project_id": ctx.project_id, "persona": ctx.persona,
                                           "task": ctx.task(task_id), "request_key": f"q2-{label}-{task_id}"})["run_id"]


def _starts(ctx: Context, run_id: str) -> int:
    runs = ctx.observer.ok("get_metrics", {"project_id": ctx.project_id, "run_id": run_id}).get("runs", [])
    return sum(1 for r in runs for a in r.get("attempts", []) if a.get("provider_started"))


def run_scenarios(ctx: Context, only: set[str] | None = None) -> list[Record]:
    ctl, records = ctx.controller, []
    want = lambda name: only is None or name in only
    need = lambda name, rec_ids: [Record(i, i, "see README").skipped(f"{name}: no controller") for i in rec_ids]

    if want("queue"):
        if ctl is None:
            records += need("queue", ["Q2.queue_order.snapshot", "Q2.queue_order.dispatch",
                                      "Q2.blocking_reason.visible"])
        else:
            ctl.do("hold_slot")
            holder = _submit(ctx, "tie-parent")
            a, b = _submit(ctx, "tie-a"), _submit(ctx, "tie-b")
            snap = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})
            records.append(check_queue_order(snap, [a, b]))
            order = [r for r in (e["run_id"] for e in snap["queue"]["eligible"]) if r in (a, b)]
            c = ctl.do("spawn_child", parent=holder, depends_on=[a])["run_id"]
            snap2 = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})
            records.append(check_blocking_reasons(snap2, {c: "pending_prereq", holder: "children"}))
            ctl.do("release_slot")
            wait_for(lambda: [_status(ctx, r) for r in (a, b)], lambda s: all(x["state"] in TERMINAL for x in s),
                     what="fixture runs terminal")
            final = ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})["items"]
            records.append(check_dispatch_follows_order(order, final))

    if want("health"):
        if ctl is None:
            records += need("health", ["Q2.worker_health.stale", "Q2.worker_health.age_and_threshold"])
        else:
            ctl.do("hold_slot")
            run = _submit(ctx, "health")
            ctl.do("keep_running", run_id=run)
            wait_for(lambda: _status(ctx, run), lambda s: s["state"] == "running", what="run running")
            ctl.do("lose_worker")
            st = settle(lambda: _status(ctx, run), lambda s: s.get("health") in {"stale", "offline"}, timeout=5)
            records += check_stale_heartbeat(st)
            ctl.do("restore_worker")
            ctl.do("fail_run", run_id=run)
            ctl.do("release_slot")

    if want("dependency"):
        if ctl is None:
            records += need("dependency", ["Q2.dependency.cause_visible", "Q2.dependency.zero_provider_starts"])
        else:
            ctl.do("hold_slot")
            root = _submit(ctx, "dep-root")
            p = ctl.do("spawn_child", parent=root, depends_on=[])["run_id"]
            c = ctl.do("spawn_child", parent=root, depends_on=[p])["run_id"]
            d = ctl.do("spawn_child", parent=root, depends_on=[c])["run_id"]
            ctl.do("fail_run", run_id=p)
            ctl.do("release_slot")
            cons = wait_for(lambda: {r: _status(ctx, r) for r in (c, d)},
                            lambda s: all(x["state"] in TERMINAL for x in s.values()), what="dependents settled")
            records += check_dependency_failure(_status(ctx, p), cons, {r: _starts(ctx, r) for r in (c, d)})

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
        states = {i["state"] for p in pages for i in p["items"]}
        filtered = {s: [i["run_id"] for p in list_all(ctx.observer, ctx.project_id, state=s) for i in p["items"]]
                    for s in sorted(states)}
        records.append(check_count_reconciliation(pages, filtered, full["queue"]["counts"]))
    return records


def run_auth(ctx: Context) -> list[Record]:
    task = ctx.task(str(uuid.uuid4()))
    child = dict(ctx.task(str(uuid.uuid4())), parent_id=str(uuid.uuid4()))
    unknown_run = str(uuid.uuid4())
    total = lambda: (ctx.observer.ok("list_runs", {"project_id": ctx.project_id, "limit": 100})["queue"]["counts"]["total"],
                     ctx.foreign.ok("list_runs", {"project_id": ctx.foreign_project_id, "limit": 100})["queue"]["counts"]["total"])
    before = total()      # both projects: a spoofed spawn lands in the victim's project
    results: dict[str, Reply] = {}
    results["anon:submit_task"] = ctx.anonymous.call("submit_task", {
        "project_id": ctx.project_id, "persona": ctx.persona, "task": task, "request_key": "q2-anon"})
    results["anon:list_runs"] = ctx.anonymous.call("list_runs", {"project_id": ctx.project_id})
    results["anon:get_run_status"] = ctx.anonymous.call("get_run_status", {"run_id": ctx.foreign_run_id})
    # Spoofed parent: operator credential names a parent run it holds no turn capability for.
    results["spoof:spawn_subtask"] = ctx.operator.call("spawn_subtask", {
        "parent_run_id": ctx.foreign_run_id, "persona": ctx.persona, "task": child,
        "depends_on": [], "request_key": "q2-spoof"})
    fp = ctx.foreign_project_id
    results["cross:get_run_status"] = ctx.operator.call("get_run_status", {"run_id": ctx.foreign_run_id})
    results["cross:list_runs"] = ctx.operator.call("list_runs", {"project_id": fp})
    results["cross:get_result"] = ctx.operator.call("get_result", {"run_id": ctx.foreign_run_id})
    results["cross:get_metrics"] = ctx.operator.call("get_metrics", {"project_id": fp})
    results["cross:get_project"] = ctx.operator.call("get_project", {"project_id": fp})
    results["cross:cancel_run"] = ctx.operator.call("cancel_run", {"run_id": ctx.foreign_run_id, "request_key": "q2-xcancel"})
    results["cross:submit_task"] = ctx.operator.call("submit_task", {
        "project_id": fp, "persona": ctx.persona, "task": task, "request_key": "q2-xsubmit"})
    after = total()
    existence = (results["cross:get_run_status"], ctx.operator.call("get_run_status", {"run_id": unknown_run}))
    return check_unauthorized(results, before, after, existence)


def run_cancel(ctx: Context) -> list[Record]:
    ctl = ctx.controller
    ctl.do("hold_slot")
    root = _submit(ctx, "cancel-root")
    c1 = ctl.do("spawn_child", parent=root, depends_on=[])["run_id"]
    c2 = ctl.do("spawn_child", parent=c1, depends_on=[])["run_id"]
    ctl.do("keep_running", run_id=c1)
    ctl.do("keep_running", run_id=c2)
    wait_for(lambda: _status(ctx, c2), lambda s: s["state"] == "running", what="grandchild running")
    key = f"q2-cancel-{uuid.uuid4()}"
    ack = ctx.operator.ok("cancel_run", {"run_id": root, "request_key": key})
    starts_before = sum(_starts(ctx, r) for r in (root, c1, c2))
    samples, done = [], []
    def sample(is_done: bool) -> None:
        samples.append({"root": _status(ctx, root), "descendants": [_status(ctx, c1), _status(ctx, c2)]})
        done.append(is_done)
    sample(False)
    time.sleep(0.2)
    sample(False)
    ctl.do("reap", run_id=c2)
    sample(False)       # one descendant still unreaped
    ctl.do("reap", run_id=c1)
    wait_for(lambda: _status(ctx, root), lambda s: s["state"] == "cancelled", what="root cancelled")
    sample(True)
    ctl.do("release_slot")
    retry = ctx.operator.ok("cancel_run", {"run_id": root, "request_key": key})
    final = {"root": _status(ctx, root), "descendants": {r: _status(ctx, r) for r in (c1, c2)}}
    starts_after = sum(_starts(ctx, r) for r in (root, c1, c2))
    return check_cancellation(samples, ack, retry, final, starts_before, starts_after, done)


# --------------------------------------------------------------------------- reporting
def summarize(records: list[Record], *, mode: str, pins: dict, extra: dict | None = None) -> dict:
    return {"schema": SCHEMA, "mode": mode, "pins": pins,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "summary": {s: sum(1 for r in records if r.status == s) for s in ("pass", "fail", "not_exercised")},
            "records": [r.__dict__ for r in records], **(extra or {})}
