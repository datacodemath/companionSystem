#!/usr/bin/env python3
"""Run the Q2 acceptance driver against an isolated acceptance endpoint.

Required env: AUTONOMY_Q2_FIXTURE_ONLY=1, AUTONOMY_MCP_URL, AUTONOMY_Q2_PROJECT_ID,
AUTONOMY_Q2_FOREIGN_PROJECT_ID, AUTONOMY_Q2_FOREIGN_RUN_ID (an existing run in the foreign
project), AUTONOMY_OPERATOR_TOKEN (submit/cancel on the project), AUTONOMY_OBSERVER_TOKEN
(read-only), AUTONOMY_Q2_FOREIGN_TOKEN (scoped to the foreign project),
AUTONOMY_FIXTURE_REPOSITORY / _BRANCH / _SHA, AUTONOMY_Q2_EVIDENCE_FILE.
Optional: AUTONOMY_PILOT_TLS_CA_FILE, AUTONOMY_Q2_PERSONA (default trace),
AUTONOMY_Q2_ONLY (comma list of queue,health,dependency,auth,cancel,counts),
AUTONOMY_Q2_CONTROLLER (absolute path of an executable; see README). Without a controller the
infrastructure-dependent assertions are recorded ``not_exercised``.  Exit 0 only if every
selected assertion passed and no assertion is ``not_exercised``.
Tokens are never written to the evidence file.
"""
import json
import hashlib
import os
import re
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import q2_driver as q2  # noqa: E402


def env(name, default=None):
    value = os.environ.get(name, default)
    if value in (None, ""):
        raise SystemExit(f"missing required environment variable {name}")
    return value


class ExecutableController:
    """Fixed-verb subprocess controller: `<exe> <verb>` with JSON args on stdin, JSON on stdout."""

    def __init__(self, path):
        if not os.path.isabs(path) or not os.access(path, os.X_OK):
            raise SystemExit("AUTONOMY_Q2_CONTROLLER must be an absolute executable path")
        self.path = path

    def do(self, verb, **args):
        if verb not in q2.CONTROLLER_VERBS:
            raise q2.DriverError(f"controller verb {verb!r} is not allowlisted")
        done = subprocess.run([self.path, verb], input=json.dumps(args), capture_output=True, text=True, timeout=90)
        if done.returncode != 0:
            raise q2.DriverError(f"controller {verb} exited {done.returncode}")
        return json.loads(done.stdout or "{}")


def append_journal(path, row):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, sort_keys=True) + "\n")
        f.flush(); os.fsync(f.fileno())


class JournaledController:
    """Append-only action journal, fsynced before and after each fixture operation."""

    def __init__(self, delegate, path):
        self.delegate, self.path = delegate, Path(path)

    def do(self, verb, **args):
        safe_args = {k: v for k, v in args.items() if not any(x in k.lower() for x in ("token", "secret", "capability"))}
        op = f"q2-{time.time_ns()}"
        append_journal(self.path, {"operation_id": op, "phase": "started", "kind": "controller",
                                   "verb": verb, "args": safe_args})
        try:
            result = self.delegate.do(verb, **args)
        except Exception as exc:
            append_journal(self.path, {"operation_id": op, "phase": "unknown", "kind": "controller",
                                       "verb": verb, "error_type": type(exc).__name__})
            raise
        summary = {k: result[k] for k in ("run_id", "source") if isinstance(result, dict) and k in result}
        if isinstance(result, dict) and isinstance(result.get("events"), list):
            summary["event_count"] = len(result["events"])
        if isinstance(result, dict) and isinstance(result.get("processes"), list):
            summary["process_receipt_count"] = len(result["processes"])
        append_journal(self.path, {"operation_id": op, "phase": "completed", "kind": "controller",
                                   "verb": verb, "result_summary": summary})
        return result


class JournaledMcp:
    """Record each mutation request before its single call and preserve unknown outcomes."""

    MUTATIONS = {"submit_task", "spawn_subtask", "cancel_run"}
    DEFINITIVE_ERRORS = {"forbidden", "not_found", "unauthorized", "expired_capability", "invalid_input",
                         "conflict", "request_key_conflict"}

    def __init__(self, delegate, path):
        self.delegate, self.path = delegate, Path(path)

    def call(self, name, arguments):
        if name not in self.MUTATIONS:
            return self.delegate.call(name, arguments)
        op = f"mcp-{time.time_ns()}"
        safe = {k: arguments.get(k) for k in ("project_id", "run_id", "parent_run_id", "request_key")
                if k in arguments}
        task = arguments.get("task")
        if isinstance(task, dict) and task.get("task_id"):
            safe["task_id"] = task["task_id"]
        append_journal(self.path, {"operation_id": op, "phase": "started", "kind": "mcp",
                                   "verb": name, "request": safe})
        try:
            reply = self.delegate.call(name, arguments)
        except Exception as exc:
            append_journal(self.path, {"operation_id": op, "phase": "unknown", "kind": "mcp",
                                       "verb": name, "error_type": type(exc).__name__})
            raise
        if not reply.is_error:
            disposition = "accepted"
        elif reply.http_status in (401, 403) or reply.code in self.DEFINITIVE_ERRORS:
            disposition = "rejected"
        else:
            disposition = "unknown"
        content = reply.content if isinstance(reply.content, dict) else {}
        result = {k: content[k] for k in ("run_id", "state", "requested_at", "applied_at") if k in content}
        append_journal(self.path, {"operation_id": op,
                                   "phase": "completed" if disposition != "unknown" else "unknown",
                                   "kind": "mcp", "verb": name, "disposition": disposition,
                                   "http_status": reply.http_status, "error_code": reply.code,
                                   "result_summary": result})
        return reply

    def ok(self, name, arguments):
        reply = self.call(name, arguments)
        if reply.is_error:
            raise q2.DriverError(f"{name} failed: http={reply.http_status} code={reply.code}")
        return reply.content


def git_pin():
    here = Path(__file__).resolve().parent
    try:
        return subprocess.run(["git", "-C", str(here), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return None


def main():
    if os.environ.get("AUTONOMY_Q2_FIXTURE_ONLY") != "1":
        raise SystemExit("set AUTONOMY_Q2_FIXTURE_ONLY=1: Q2 mutates state and must target an isolated acceptance project")
    allowed = {"queue", "health", "dependency", "auth", "cancel", "counts"}
    only = set(filter(None, os.environ.get("AUTONOMY_Q2_ONLY", "").split(","))) or None
    if only and not only <= allowed:
        raise SystemExit(f"AUTONOMY_Q2_ONLY contains unknown scenarios: {sorted(only - allowed)}")
    controller_path = os.environ.get("AUTONOMY_Q2_CONTROLLER")
    # Every mutating native scenario needs trusted controller observations.
    # Refuse before opening a journal or making even authorization-probe writes:
    # a misconfigured foreign-project grant could admit that probe as real work.
    if (only or allowed) - {"counts"} and not controller_path:
        raise SystemExit("native Q2 requires AUTONOMY_Q2_CONTROLLER before any mutation; counts-only is read-only")
    base_controller = ExecutableController(controller_path) if controller_path else None
    url, ca = env("AUTONOMY_MCP_URL"), os.environ.get("AUTONOMY_PILOT_TLS_CA_FILE")
    repo, branch, sha = env("AUTONOMY_FIXTURE_REPOSITORY"), env("AUTONOMY_FIXTURE_BRANCH"), env("AUTONOMY_FIXTURE_SHA")
    deployed_pins = {name: env(env_name) for name, env_name in (
        ("deployed_gateway_commit", "AUTONOMY_Q2_DEPLOYED_GATEWAY_PIN"),
        ("task_system_commit", "AUTONOMY_Q2_TASK_SYSTEM_PIN"),
        ("engine_version", "AUTONOMY_Q2_ENGINE_PIN"))}
    for name in ("deployed_gateway_commit", "task_system_commit"):
        if not re.fullmatch(r"[0-9a-f]{40}", deployed_pins[name]):
            raise SystemExit(f"{name} must be a full 40-character commit pin")
    task = lambda task_id: {"task_id": task_id, "objective": "Q2 qualification fixture task; no repository change.",
                            "repository": repo, "branch": branch, "base_commit": sha, "time_limit_minutes": 5,
                            "deliverable": "No deliverable; qualification fixture.", "acceptance_criteria": ["fixture"]}
    mk = lambda token: q2.Mcp(url, token, ca_file=ca)
    operator_token, observer_token, foreign_token = (env("AUTONOMY_OPERATOR_TOKEN"),
        env("AUTONOMY_OBSERVER_TOKEN"), env("AUTONOMY_Q2_FOREIGN_TOKEN"))
    project_id, foreign_project_id = env("AUTONOMY_Q2_PROJECT_ID"), env("AUTONOMY_Q2_FOREIGN_PROJECT_ID")
    foreign_run_id = env("AUTONOMY_Q2_FOREIGN_RUN_ID")
    evidence_path = Path(env("AUTONOMY_Q2_EVIDENCE_FILE"))
    action_journal = evidence_path.with_suffix(evidence_path.suffix + ".actions.jsonl")
    if evidence_path.exists() or action_journal.exists():
        raise SystemExit("Q2 output or action journal already exists; reconcile the prior run and choose fresh paths")
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    action_journal.touch(exist_ok=False)
    controller = JournaledController(base_controller, action_journal) if base_controller else None
    ctx = q2.Context(operator=JournaledMcp(mk(operator_token), action_journal),
                     observer=mk(observer_token),
                     foreign=mk(foreign_token),
                     anonymous=JournaledMcp(mk(None), action_journal),
                     project_id=project_id, foreign_project_id=foreign_project_id,
                     foreign_run_id=foreign_run_id, task=task,
                     persona=os.environ.get("AUTONOMY_Q2_PERSONA", "trace"),
                     controller=controller)
    try:
        records = q2.run_scenarios(ctx, only)
    except Exception as exc:
        records = [q2.Record("Q2.driver.execution", "scenario completed with evidence",
                             "Q2 §2.2-2.4", "fail", f"{type(exc).__name__}: {exc}")]
    driver_source = Path(__file__).with_name("q2_driver.py").read_bytes()
    pins = {"q2_driver_commit": git_pin(),
            "q2_driver_source_sha256": hashlib.sha256(driver_source).hexdigest(),
            "project_id": ctx.project_id, "endpoint_host": url.split("/")[2],
            "action_journal": str(action_journal), **deployed_pins}
    report = q2.summarize(records, mode="live", pins=pins)
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report["summary"]))
    for r in records:
        print(f"{r.status:14} {r.id}  {r.detail}")
    s = report["summary"]
    return 0 if records and s["fail"] == 0 and s["not_exercised"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
