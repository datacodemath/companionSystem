"""SUBSTITUTE reference MCP server for Q2 driver self-qualification.

This is NOT the Autonomy V1 gateway.  It is an isolated, stdlib-only model of
the documented contract (spec "MCP interface, version 1" plus the status and
list_runs projections of the pinned gateway) served over real HTTP on loopback.
Its only purpose is to prove that the Q2 driver (a) passes against contract
behaviour and (b) fails, for the right assertion, under each injected fault.
It must never be used as evidence that the product passes Q2.
"""
from __future__ import annotations

import base64
import json
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TERMINAL = {"succeeded", "partial", "blocked", "failed", "cancelled", "uncertain"}
TOKENS = {"op-A": ("A", True), "obs-A": ("A", False), "op-B": ("B", True)}
EPOCH = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)


class Model:
    def __init__(self, faults=()):
        self.faults, self.lock = set(faults), threading.RLock()
        self.runs, self.order, self.held, self.worker_lost = {}, 0, False, False
        self.dispatch_counter, self.commands, self.pids = 0, {}, {}

    # ---- helpers
    def _new(self, project, parent=None, deps=(), root=None):
        rid = str(uuid.uuid4())
        self.order += 1
        run = {"run_id": rid, "task_id": str(uuid.uuid4()), "native_run_id": f"fixture-native-{rid}",
               "project_id": project, "parent_run_id": parent,
               "root_run_id": root or rid, "state": "queued", "priority": 0, "dispatch_seq": None,
               "accepted_at": (EPOCH + timedelta(milliseconds=self.order)).isoformat(), "failure": None,
               "deps": list(deps), "attempts": [], "pinned": False, "admission_closed": False,
               "cancel_ack": None}
        self.runs[rid] = run
        return run

    def _children(self, rid):
        return [r for r in self.runs.values() if r["parent_run_id"] == rid]

    def _tree(self, rid):
        out = [self.runs[rid]]
        for c in self._children(rid):
            out += self._tree(c["run_id"])
        return out

    def runs_index(self, r):
        return list(self.runs).index(r["run_id"])

    def _dep_state(self, r):
        states = [self.runs[d]["state"] for d in r["deps"]]
        if any(s in {"failed", "blocked", "cancelled"} for s in states):
            return "failed"
        return "pending" if any(s != "succeeded" for s in states) else "ok"

    def _reason(self, r):
        if r["state"] not in {"accepted", "queued", "waiting"}:
            return None
        if r["admission_closed"]:
            return "admission_closed"
        dep = self._dep_state(r)
        if dep == "failed":
            return "failed_prereq"
        if dep == "pending":
            return "pending_prereq"
        if any(c["state"] not in TERMINAL for c in self._children(r["run_id"])):
            return "children"
        return None

    def _start(self, r, pin=False):
        self.dispatch_counter += 1
        r["state"], r["dispatch_seq"], r["pinned"] = "running", self.dispatch_counter, pin
        r["attempts"].append({"attempt_id": str(uuid.uuid4()), "provider_started": True})

    def _pump(self):
        while not self.held:
            cand = [r for r in self.runs.values() if r["state"] == "queued" and self._reason(r) is None]
            if not cand:
                return
            cand.sort(key=lambda r: (-r["priority"], self.runs_index(r) * (-1 if "dispatch_reversed" in self.faults else 1)))
            r = cand[0]
            self._start(r)
            r["state"] = "succeeded"
        return

    def _propagate(self):
        changed = True
        while changed:
            changed = False
            for r in self.runs.values():
                if r["state"] in {"queued", "waiting", "accepted"} and self._dep_state(r) == "failed":
                    producer = next(d for d in r["deps"] if self.runs[d]["state"] in {"failed", "blocked", "cancelled"})
                    r["state"] = "blocked"
                    if "no_cause" not in self.faults:
                        r["failure"] = {"phase": "dependency", "code": "dependency_failed",
                                        "detail": f"prerequisite {producer} did not succeed", "caused_by": producer}
                    if "dependent_runs" in self.faults:
                        r["state"] = "succeeded"; r["failure"] = None
                        r["attempts"].append({"attempt_id": str(uuid.uuid4()), "provider_started": True})
                    changed = True
            for r in self.runs.values():
                children = self._children(r["run_id"])
                if (r["state"] in {"queued", "waiting", "accepted"} and children and
                        all(c["state"] in TERMINAL for c in children) and
                        any(c["state"] in {"blocked", "failed", "cancelled"} for c in children)):
                    r["state"] = "blocked"
                    r["failure"] = {"phase": "dependency", "code": "child_dependency_failed",
                                    "caused_by": next(c["run_id"] for c in children
                                                      if c["state"] in {"blocked", "failed", "cancelled"})}
                    changed = True

    # ---- controller verbs (stand in for fixture infrastructure)
    def control(self, verb, **a):
        with self.lock:
            if verb == "observe_slot":
                return {"source": "substitute_fixture", "held": self.held,
                        "native_task_id": "fixture-slot-task", "event_id": "fixture-slot-event",
                        "observed_at": EPOCH.isoformat()}
            if verb == "observe_auth_state":
                project_ids = set(a["project_ids"])
                return {"source": "substitute_fixture", "state": {
                    "commands": sorted((str(key), value["live"].get("requested_at"),
                                         value["live"].get("applied_at")) for key, value in self.commands.items()),
                    "outbox": [],
                    "tasks": sorted((r["run_id"], r["task_id"]) for r in self.runs.values()
                                    if r["project_id"] in project_ids),
                    "attempts": sorted((r["run_id"], tuple((at.get("attempt_id"), at.get("provider_started"))
                                     for at in r["attempts"])) for r in self.runs.values()
                                       if r["project_id"] in project_ids),
                    "grants": sorted((project, can_write) for project, can_write in TOKENS.values()
                                     if project in project_ids)}}
            if verb == "live_turn_parent":
                active = self._new("A")
                other = self._new("A")
                active["state"] = "running"
                active["pinned"] = True
                active["attempts"].append({"attempt_id": f"fixture-{active['run_id']}",
                                            "provider_started": True})
                return {"active_parent_run_id": active["run_id"],
                        "other_parent_run_id": other["run_id"],
                        "substitute_task_parent_id": other["task_id"]}
            if verb == "probe_spawn_subtask":
                parent = self.runs[a["parent_run_id"]]
                if "spoof_allowed" in self.faults:
                    child = self._new(parent["project_id"], parent["run_id"], a["depends_on"], parent["root_run_id"])
                    return {"http_status": 200, "is_error": False, "content": {"run_id": child["run_id"]}}
                return {"http_status": 200, "is_error": True,
                        "content": {"error": {"code": "forbidden", "detail": "parent identity mismatch"}}}
            if verb == "observe_dispatch":
                events = []
                for rid in a["run_ids"]:
                    run = self.runs[rid]
                    events.append({"event": "started", "run_id": rid,
                                   "native_run_id": f"fixture-native-{rid}",
                                   "native_workflow": "substitute-fixture-workflow",
                                   "event_id": f"fixture-event-{rid}",
                                   "observed_at": (EPOCH + timedelta(milliseconds=run["dispatch_seq"])).isoformat()})
                return {"source": "substitute_fixture", "events": events}
            if verb == "observe_failure":
                run = self.runs[a["run_id"]]
                return {"source": "substitute_fixture", "run_id": run["run_id"],
                        "native_run_id": run["native_run_id"], "state": run["state"],
                        "code": (run.get("failure") or {}).get("code"),
                        "event_id": f"fixture-failure-{run['run_id']}", "observed_at": EPOCH.isoformat()}
            if verb == "observe_cleanup":
                rows = []
                for rid in [a["root_run_id"], *a["descendant_run_ids"]]:
                    run = self.runs[rid]
                    rows.append({"run_id": rid, "process_id": f"fixture-pid-{rid}",
                                 "native_run_id": f"fixture-native-{rid}",
                                 "event_id": f"fixture-reaped-{rid}",
                                 "reaped": not run["pinned"],
                                 "reaped_at": EPOCH.isoformat() if not run["pinned"] else None,
                                 "observed_at": EPOCH.isoformat()})
                return {"source": "substitute_fixture", "processes": rows}
            if verb == "hold_slot": self.held = True
            elif verb == "release_slot": self.held = False; self._pump(); self._propagate(); self._pump()
            elif verb == "lose_worker": self.worker_lost = True
            elif verb == "restore_worker": self.worker_lost = False
            elif verb == "keep_running":
                r = self.runs[a["run_id"]]; self._start(r, pin=True)
            elif verb == "spawn_child":
                parent = self.runs[a["parent"]]
                run = self._new(parent["project_id"], parent["run_id"], a.get("depends_on", []), parent["root_run_id"])
                self._pump()
                return {"run_id": run["run_id"]}
            elif verb == "fail_run":
                r = self.runs[a["run_id"]]
                r["state"], r["pinned"] = "failed", False
                r["failure"] = {"phase": "execution", "code": "provider_failed", "detail": "fixture-induced failure"}
                self._propagate(); self._pump()
            elif verb == "reap":
                r = self.runs[a["run_id"]]
                if "cleanup_leak" in self.faults and r["parent_run_id"] and self.runs[r["parent_run_id"]]["parent_run_id"]:
                    return {}                        # grandchild provider process never reaped
                r["pinned"] = False
                if r["admission_closed"] and r["state"] not in TERMINAL:
                    r["state"] = "cancelled"
                self._finish_cancel()
            else:
                raise KeyError(verb)
            return {}

    def _finish_cancel(self):
        for root in [r for r in self.runs.values() if r["cancel_ack"] and r["state"] == "cancelling"]:
            tree = self._tree(root["run_id"])
            if "cleanup_leak" in self.faults:
                root["state"] = "cancelled"          # applied without waiting for descendants
                root["cancel_ack"]["applied_at"] = "2026-12-03T12:00:00+00:00"
                continue
            if any(t["pinned"] for t in tree if t["run_id"] != root["run_id"]):
                continue
            for t in tree:
                if t["state"] not in TERMINAL:
                    t["state"] = "cancelled"
            root["cancel_ack"]["applied_at"] = "2026-12-03T12:00:00+00:00"

    # ---- projections
    def status(self, r):
        hb_age = 120.0 if self.worker_lost else 2.0
        running = r["state"] == "running"
        health = "unknown"
        if running or r["state"] == "cancelling":
            health = "stale" if self.worker_lost and "stale_reports_healthy" not in self.faults else "healthy"
        out = {k: r[k] for k in ("run_id", "task_id", "native_run_id", "project_id", "root_run_id", "parent_run_id", "state",
                                 "accepted_at", "priority", "dispatch_seq", "failure")}
        out["dependencies"] = [{"run_id": d, "state": self.runs[d]["state"]} for d in r["deps"]]
        out.update(health=health, worker_id="worker-1" if running else None,
                   last_heartbeat_at=(EPOCH - timedelta(seconds=hb_age)).isoformat() if running else None)
        if "no_age" not in self.faults:
            out.update(heartbeat_age_seconds=hb_age if running else None, heartbeat_threshold_seconds=30.0)
        return out

    def queue(self, project):
        runs = [r for r in self.runs.values() if r["project_id"] == project]
        eligible, waiting = [], []
        for r in runs:
            if r["state"] in {"queued", "accepted", "waiting"}:
                reason = self._reason(r)
                if reason is None: eligible.append(r)
                else:
                    if "unknown_reason" in self.faults: reason = "unknown"
                    waiting.append({"run_id": r["run_id"], "waiting_reason": reason})
        eligible.sort(key=lambda r: (-r["priority"], self.runs_index(r) * (-1 if "listing_reversed" in self.faults else 1)))
        by_state = {}
        for r in runs: by_state[r["state"]] = by_state.get(r["state"], 0) + 1
        total = len(runs) + (1 if "counts_drift" in self.faults else 0)
        return {"eligible": [{"run_id": r["run_id"], "queue_rank": i + 1} for i, r in enumerate(eligible)],
                "waiting": waiting,
                "counts": {"total": total, "eligible": len(eligible), "waiting": len(waiting),
                           "running": sum(1 for r in runs if r["state"] == "running"),
                           "cancelling": sum(1 for r in runs if r["state"] == "cancelling"), "by_state": by_state}}

    # ---- MCP tools
    def tool(self, principal, name, a):
        with self.lock:
            return self._tool(principal, name, a)

    def _err(self, code, detail):
        return {"isError": True, "structuredContent": {"error": {"code": code, "detail": detail}}}

    def _ok(self, value):
        return {"isError": False, "structuredContent": value}

    def _scope(self, principal, project, write=False):
        grant, can_write = principal or (None, False)
        if grant != project: return False
        return can_write or not write

    def _run_for(self, principal, rid, write=False):
        r = self.runs.get(rid)
        if r is None or not self._scope(principal, r["project_id"], write):
            if r is not None and "leak_existence" in self.faults:
                return None, self._err("forbidden", "run is outside your project")
            return None, self._err("not_found", "run not found")
        return r, None

    def _tool(self, principal, name, a):
        if principal is None and "anon_allowed" in self.faults:
            principal = ("A", True)
        if name == "submit_task":
            if not self._scope(principal, a["project_id"], True): return self._err("forbidden", "project access denied")
            r = self._new(a["project_id"]); self._pump()
            return self._ok({"run_id": r["run_id"], "task_id": r["task_id"], "project_id": r["project_id"], "state": r["state"]})
        if name == "spawn_subtask":
            if "spoof_allowed" in self.faults and principal:
                parent = self.runs.get(a["parent_run_id"])
                if parent:
                    c = self._new(parent["project_id"], parent["run_id"], a["depends_on"], parent["root_run_id"])
                    return self._ok({"run_id": c["run_id"], "state": "queued"})
            return self._err("forbidden", "no active turn capability for this parent")
        if name == "get_run_status":
            r, e = self._run_for(principal, a["run_id"])
            if e: return e
            s = self.status(r); q = self.queue(r["project_id"])
            s["queue"] = q
            s["queue_rank"] = next((x["queue_rank"] for x in q["eligible"] if x["run_id"] == r["run_id"]), None)
            s["waiting_reason"] = next((x["waiting_reason"] for x in q["waiting"] if x["run_id"] == r["run_id"]), None)
            return self._ok(s)
        if name == "list_runs":
            if not self._scope(principal, a["project_id"]): return self._err("forbidden", "project access denied")
            rows = sorted((r for r in self.runs.values() if r["project_id"] == a["project_id"]
                           and all(a.get(k) is None or r[c] == a[k] for k, c in (("root_run_id", "root_run_id"), ("parent_run_id", "parent_run_id"), ("state", "state")))),
                          key=lambda r: (r["accepted_at"], r["run_id"]))
            start = int(base64.b64decode(a["cursor"]).decode()) if a.get("cursor") else 0
            limit = a.get("limit", 50); page = rows[start:start + limit]
            q = self.queue(a["project_id"]); items = []
            for r in page:
                s = self.status(r)
                s["queue_rank"] = next((x["queue_rank"] for x in q["eligible"] if x["run_id"] == r["run_id"]), None)
                s["waiting_reason"] = next((x["waiting_reason"] for x in q["waiting"] if x["run_id"] == r["run_id"]), None)
                items.append(s)
            nxt = base64.b64encode(str(start + limit).encode()).decode() if start + limit < len(rows) else None
            return self._ok({"items": items, "next_cursor": nxt, "as_of": EPOCH.isoformat(), "queue": q})
        if name == "get_result":
            r, e = self._run_for(principal, a["run_id"])
            if e: return e
            return self._ok({"state": r["state"], "retry_after_ms": 500} if r["state"] not in TERMINAL else {"receipt_hash": "0" * 64})
        if name == "get_metrics":
            if not self._scope(principal, a["project_id"]) and "cross_read_allowed" not in self.faults:
                return self._err("forbidden", "project access denied")
            rs = [r for r in self.runs.values() if r["project_id"] == a["project_id"] and a.get("run_id") in (None, r["run_id"])]
            return self._ok({"runs": [{"run_id": r["run_id"], "attempts": r["attempts"]} for r in rs]})
        if name == "get_project":
            if not self._scope(principal, a["project_id"]): return self._err("forbidden", "project access denied")
            return self._ok({"project_id": a["project_id"], "version": 1})
        if name == "cancel_run":
            r, e = self._run_for(principal, a["run_id"], write=True)
            if e: return e
            prior = self.commands.get((id(principal), a["request_key"]))
            if prior:
                if "applied_at_stuck" in self.faults: return self._ok(dict(prior["snap"]))
                return self._ok(prior["live"])
            ack = {"run_id": r["run_id"], "requested_at": EPOCH.isoformat(), "applied_at": None}
            for t in self._tree(r["run_id"]):
                t["admission_closed"] = True
                if t["state"] not in TERMINAL: t["state"] = "cancelling"
            r["cancel_ack"] = ack
            self.commands[(id(principal), a["request_key"])] = {"snap": dict(ack), "live": ack}
            if "cancel_early" in self.faults:
                for t in self._tree(r["run_id"]):
                    if t["run_id"] == r["run_id"]: t["state"] = "cancelled"
                ack["applied_at"] = EPOCH.isoformat()
            self._finish_cancel()
            return self._ok(dict(ack) if ack["applied_at"] is None else dict(ack))
        return self._err("invalid_input", "unknown tool")


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_POST(self):
        model = self.server.model
        token = (self.headers.get("authorization") or "").removeprefix("Bearer ").strip()
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        principal = TOKENS.get(token)
        if principal is None and "anon_allowed" not in model.faults:
            self.send_response(401); self.end_headers(); return
        result = model.tool(principal, body["params"]["name"], body["params"]["arguments"])
        data = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()
        self.send_response(200); self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data))); self.end_headers(); self.wfile.write(data)


class _Server(ThreadingHTTPServer):
    def server_bind(self):          # skip HTTPServer's getfqdn() (blocks without DNS)
        import socketserver
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = "127.0.0.1", self.server_address[1]


class ReferenceServer:
    def __init__(self, faults=()):
        self.model = Model(faults)
        self.httpd = _Server(("127.0.0.1", 0), _Handler)
        self.httpd.model = self.model
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/mcp"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start(); return self

    def __exit__(self, *exc):
        self.httpd.shutdown(); self.httpd.server_close()

    def controller(self):
        model = self.model
        class _C:
            def do(self, verb, **args): return model.control(verb, **args)
        return _C()
