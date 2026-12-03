#!/usr/bin/env python3
"""Run the Q2 acceptance driver against an isolated acceptance endpoint.

Required env: AUTONOMY_Q2_FIXTURE_ONLY=1, AUTONOMY_MCP_URL, AUTONOMY_Q2_PROJECT_ID,
AUTONOMY_Q2_FOREIGN_PROJECT_ID, AUTONOMY_Q2_FOREIGN_RUN_ID (an existing run in the foreign
project), AUTONOMY_OPERATOR_TOKEN (submit/cancel on the project), AUTONOMY_OBSERVER_TOKEN
(read-only), AUTONOMY_Q2_FOREIGN_TOKEN (scoped to the foreign project),
AUTONOMY_FIXTURE_REPOSITORY / _BRANCH / _SHA, AUTONOMY_Q2_EVIDENCE_FILE.
Optional: AUTONOMY_PILOT_TLS_CA_FILE, AUTONOMY_Q2_PERSONA (default trace),
AUTONOMY_Q2_ONLY (comma list of queue,health,dependency,auth,cancel,counts),
AUTONOMY_Q2_CONTROLLER (absolute path of an executable; see README).  Without a controller the
infrastructure-dependent assertions are recorded ``not_exercised``.  Exit 0 only if every
selected assertion passed (not_exercised is a failure unless AUTONOMY_Q2_ALLOW_PARTIAL=1).
Tokens are never written to the evidence file.
"""
import json
import os
import subprocess
import sys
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


def git_pin():
    here = Path(__file__).resolve().parent
    try:
        return subprocess.run(["git", "-C", str(here), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return None


def main():
    if os.environ.get("AUTONOMY_Q2_FIXTURE_ONLY") != "1":
        raise SystemExit("set AUTONOMY_Q2_FIXTURE_ONLY=1: Q2 mutates state and must target an isolated acceptance project")
    url, ca = env("AUTONOMY_MCP_URL"), os.environ.get("AUTONOMY_PILOT_TLS_CA_FILE")
    repo, branch, sha = env("AUTONOMY_FIXTURE_REPOSITORY"), env("AUTONOMY_FIXTURE_BRANCH"), env("AUTONOMY_FIXTURE_SHA")
    task = lambda task_id: {"task_id": task_id, "objective": "Q2 qualification fixture task; no repository change.",
                            "repository": repo, "branch": branch, "base_commit": sha, "time_limit_minutes": 5,
                            "deliverable": "No deliverable; qualification fixture.", "acceptance_criteria": ["fixture"]}
    mk = lambda token: q2.Mcp(url, token, ca_file=ca)
    controller = os.environ.get("AUTONOMY_Q2_CONTROLLER")
    ctx = q2.Context(operator=mk(env("AUTONOMY_OPERATOR_TOKEN")), observer=mk(env("AUTONOMY_OBSERVER_TOKEN")),
                     foreign=mk(env("AUTONOMY_Q2_FOREIGN_TOKEN")), anonymous=mk(None),
                     project_id=env("AUTONOMY_Q2_PROJECT_ID"), foreign_project_id=env("AUTONOMY_Q2_FOREIGN_PROJECT_ID"),
                     foreign_run_id=env("AUTONOMY_Q2_FOREIGN_RUN_ID"), task=task,
                     persona=os.environ.get("AUTONOMY_Q2_PERSONA", "trace"),
                     controller=ExecutableController(controller) if controller else None)
    only = set(filter(None, os.environ.get("AUTONOMY_Q2_ONLY", "").split(","))) or None
    records = q2.run_scenarios(ctx, only)
    pins = {"q2_driver_commit": git_pin(), "project_id": ctx.project_id, "endpoint_host": url.split("/")[2]}
    report = q2.summarize(records, mode="live", pins=pins)
    Path(env("AUTONOMY_Q2_EVIDENCE_FILE")).write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report["summary"]))
    for r in records:
        print(f"{r.status:14} {r.id}  {r.detail}")
    s = report["summary"]
    return 0 if s["fail"] == 0 and (s["not_exercised"] == 0 or os.environ.get("AUTONOMY_Q2_ALLOW_PARTIAL") == "1") else 1


if __name__ == "__main__":
    raise SystemExit(main())
