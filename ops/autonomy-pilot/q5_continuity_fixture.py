"""MCP-side Q5 continuity verifier for an explicitly scoped synthetic project.

This program records intentions and acknowledgements durably. It cannot stop or
restart gateway/worker processes, restore a backup, or prove native execution.
Those observations are supplied and checked by the operator at the final audit.
"""
from __future__ import annotations

import argparse
import hashlib
import httpx
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
import fcntl
import stat
import uuid

FIXTURE_REPOSITORY = "fixture/q5-continuity"
FIXTURE_BRANCH = "q5-fixture"
FIXTURE_BASE_COMMIT = "0" * 40
FIXTURE_OBJECTIVE = "Q5 synthetic continuity fixture; no provider or creative work"


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


class Journal:
    def __init__(self, path: Path, expected_scope: dict | None = None):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = Path(str(path) + ".lock")
        self._lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        lock_stat = os.fstat(self._lock_fd)
        if not stat.S_ISREG(lock_stat.st_mode) or lock_stat.st_mode & 0o077:
            os.close(self._lock_fd)
            raise RuntimeError("Q5 command journal lock must be a private regular file")
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(self._lock_fd)
            raise RuntimeError("Q5 command journal already has an active writer") from exc
        self.rows = []
        try:
            if path.exists():
                data = json.loads(path.read_text())
                self.rows = data.get("events", [])
                self._verify()
            if expected_scope is not None:
                scope_rows = [row for row in self.rows if row.get("kind") == "run_scope"]
                stored_scope = scope_rows[0].get("data") if len(scope_rows) == 1 else None
                if self.rows and (not scope_rows or self.rows[0].get("kind") != "run_scope" or len(scope_rows) != 1):
                    raise RuntimeError("existing Q5 journal has no immutable run scope")
                if stored_scope is not None and stored_scope != expected_scope:
                    raise RuntimeError("Q5 journal project/profile/route scope differs from this invocation")
                if stored_scope is None:
                    self.append("run_scope", expected_scope)
        except BaseException:
            self.close()
            raise

    def close(self):
        if getattr(self, "_lock_fd", None) is not None:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            os.close(self._lock_fd)
            self._lock_fd = None

    def _verify(self):
        prior = "0" * 64
        for row in self.rows:
            body = {k: v for k, v in row.items() if k != "hash"}
            if row.get("previous_hash") != prior or hashlib.sha256(bytes.fromhex(prior) + canonical(body)).hexdigest() != row.get("hash"):
                raise RuntimeError("Q5 command journal hash chain is invalid")
            prior = row["hash"]

    def append(self, kind: str, data: dict):
        previous = self.rows[-1]["hash"] if self.rows else "0" * 64
        row = {"kind": kind, "data": data, "previous_hash": previous}
        row["hash"] = hashlib.sha256(bytes.fromhex(previous) + canonical(row)).hexdigest()
        self.rows.append(row)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write((json.dumps({"events": self.rows}, sort_keys=True, indent=2) + "\n").encode())
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self.path)
            dir_fd = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except BaseException:
            Path(tmp_name).unlink(missing_ok=True)
            raise


def require_fresh(journal: Journal, stage: str):
    if any(row["kind"] in {f"{stage}_submit_intent", f"{stage}_admitted"} for row in journal.rows):
        raise RuntimeError(f"{stage} has an existing or uncertain disposition; reconcile without resubmission")


def read_restart_evidence(path: Path) -> str:
    if not path or not path.is_file():
        raise RuntimeError("root2 requires recorded gateway and worker restart evidence")
    evidence = json.loads(path.read_text())
    for service in ("gateway", "worker"):
        row = evidence.get(service)
        if (not isinstance(row, dict) or not row.get("unit")
                or type(row.get("before_pid")) is not int or type(row.get("after_pid")) is not int
                or row["before_pid"] == row["after_pid"]
                or not row.get("stopped_at") or not row.get("started_at")
                or not re.fullmatch(r"[0-9a-f]{64}", row.get("manager_observation_sha256", ""))
                or not re.fullmatch(r"[0-9a-f]{64}", row.get("health_probe_sha256", ""))):
            raise RuntimeError("restart evidence needs distinct before/after process IDs and hashed manager/health observations")
        from datetime import datetime
        try:
            stopped = datetime.fromisoformat(row["stopped_at"].replace("Z", "+00:00"))
            started = datetime.fromisoformat(row["started_at"].replace("Z", "+00:00"))
        except ValueError as exc:
            raise RuntimeError("restart evidence timestamps must be ISO-8601 observations") from exc
        if stopped.tzinfo is None or started.tzinfo is None or started <= stopped:
            raise RuntimeError("restart evidence must order an observed stop before start")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_restore_evidence(path: Path) -> tuple[dict, str]:
    if not path or not path.is_file():
        raise RuntimeError("audit requires isolated backup restore evidence")
    evidence = json.loads(path.read_text())
    expected, restored = evidence.get("live_final_digest"), evidence.get("restored_final_digest")
    if (not expected or expected != restored
            or evidence.get("database") != "autonomy"
            or not re.fullmatch(r"autonomy_restore_[a-z0-9]{8,32}", evidence.get("restore_database", ""))
            or any(not re.fullmatch(r"[0-9a-f]{64}", evidence.get(key, "")) for key in
                ("archive_sha256", "backup_manifest_sha256", "restore_readback_sha256"))):
        raise RuntimeError("restore evidence needs matching final digests, isolated DB identity, archive/manifest/readback hashes")
    return evidence, hashlib.sha256(path.read_bytes()).hexdigest()


def final_state_digest(project: dict, receipts: list[dict]) -> str:
    state = {key: project.get(key) for key in (
        "project_id", "version", "objective", "checkpoint", "open_questions",
        "next_action", "state", "artifact_refs")}
    artifact_rows = sorted(receipts, key=lambda row: (row["run_id"], row["digest"]))
    return hashlib.sha256(canonical({"project": state, "receipt_artifacts": artifact_rows})).hexdigest()

def rpc(client, method, params=None):
    packet = {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method}
    if params is not None:
        packet["params"] = params
    response = client.post(str(client.base_url).rstrip("/"), json=packet)
    response.raise_for_status()
    body = response.json()
    if "error" in body:
        raise RuntimeError(f"MCP {method} returned JSON-RPC error")
    return body["result"]


def call(client, name, args):
    result = rpc(client, "tools/call", {"name": name, "arguments": args})
    if result.get("isError"):
        raise RuntimeError(f"MCP {name} failed")
    return result.get("structuredContent") or {}


def call_allow_error(client, name, args):
    result = rpc(client, "tools/call", {"name": name, "arguments": args})
    return result.get("structuredContent") or {}, bool(result.get("isError"))


def task(route, *, objective="Q5 continuity seed; no provider or creative work", context=None, parent_id=None):
    return {"task_id": str(uuid.uuid4()), "parent_id": parent_id,
            "objective": objective, "context": context or [], "repository": FIXTURE_REPOSITORY,
            "branch": FIXTURE_BRANCH, "base_commit": FIXTURE_BASE_COMMIT,
            "hydration_mode": "workbench", "model": route["model"],
            "reasoning_effort": route["reasoning_effort"],
            "deliverable": "synthetic bounded receipt",
            "acceptance_criteria": ["exercise Q5 continuity seam only"]}


def config():
    required = ("AUTONOMY_MCP_URL", "AUTONOMY_Q5_CA_FILE", "AUTONOMY_Q5_PROJECT_ID",
                "AUTONOMY_Q5_PERSONA", "AUTONOMY_Q5_PROFILE_MODE", "AUTONOMY_Q5_MODEL", "AUTONOMY_Q5_REASONING_EFFORT",
                "AUTONOMY_Q5_OPERATOR_TOKEN", "AUTONOMY_Q5_OBSERVER_TOKEN", "AUTONOMY_Q5_JOURNAL")
    missing = [key for key in required if not os.environ.get(key, "").strip()]
    if missing:
        raise RuntimeError("missing Q5 explicit configuration: " + ", ".join(missing))
    if os.environ["AUTONOMY_Q5_OPERATOR_TOKEN"] == os.environ["AUTONOMY_Q5_OBSERVER_TOKEN"]:
        raise RuntimeError("Q5 operator and observer tokens must be distinct")
    ca = Path(os.environ["AUTONOMY_Q5_CA_FILE"])
    if not ca.is_file() or ca.stat().st_size == 0:
        raise RuntimeError("Q5 private CA file is missing or empty")
    url = os.environ["AUTONOMY_MCP_URL"]
    if not url.startswith("https://"):
        raise RuntimeError("Q5 MCP endpoint must use HTTPS")
    route = {"model": os.environ["AUTONOMY_Q5_MODEL"], "reasoning_effort": os.environ["AUTONOMY_Q5_REASONING_EFFORT"]}
    policy = json.loads(os.environ.get("AUTONOMY_Q5_ALLOWED_ROUTES", "[]"))
    if route not in policy:
        raise RuntimeError("explicit requested route is not listed in AUTONOMY_Q5_ALLOWED_ROUTES")
    if os.environ["AUTONOMY_Q5_PROFILE_MODE"].lower() != "workbench":
        raise RuntimeError("Q5 fixture requires an explicitly approved workbench profile policy")
    return url, ca, os.environ["AUTONOMY_Q5_PROJECT_ID"], os.environ["AUTONOMY_Q5_PERSONA"], route, Path(os.environ["AUTONOMY_Q5_JOURNAL"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("root1", "root2", "audit"))
    parser.add_argument("--restart-evidence", type=Path, help="operator-saved gateway/worker restart evidence JSON")
    parser.add_argument("--restore-evidence", type=Path, help="operator-saved isolated backup restore digest JSON")
    parser.add_argument("--live-digest-output", type=Path, help="write the current scoped live-state digest when restore evidence is not yet available")
    args = parser.parse_args(argv)
    url, ca, project, persona, route, journal_path = config()
    scope = {"mcp_url": url, "project_id": project, "persona": persona,
        "profile_mode": "workbench", "hydration_mode": "workbench", "requested_route": route,
        "repository": FIXTURE_REPOSITORY, "branch": FIXTURE_BRANCH,
        "base_commit": FIXTURE_BASE_COMMIT}
    journal = Journal(journal_path, expected_scope=scope)
    headers = {"Authorization": "Bearer " + os.environ["AUTONOMY_Q5_OPERATOR_TOKEN"]}
    observer_headers = {"Authorization": "Bearer " + os.environ["AUTONOMY_Q5_OBSERVER_TOKEN"]}
    with httpx.Client(base_url=url, headers=headers, verify=str(ca), timeout=20, trust_env=False) as op, \
         httpx.Client(base_url=url, headers=observer_headers, verify=str(ca), timeout=20, trust_env=False) as observer:
        tools = {r.get("name") for r in rpc(op, "tools/list").get("tools", [])}
        needed = {"submit_task", "checkpoint_project"}
        if not needed <= tools:
            raise RuntimeError("Q5 operator MCP lacks required tools")
        observer_tools = {r.get("name") for r in rpc(observer, "tools/list").get("tools", [])}
        if not {"get_project", "get_run_status", "get_result", "list_runs"} <= observer_tools:
            raise RuntimeError("Q5 observer MCP lacks read-only continuity operations")
        project_info = call(observer, "get_project", {"project_id": project})
        if project_info.get("project_id") != project:
            raise RuntimeError("Q5 project scope readback mismatch")
        if args.phase == "root1":
            require_fresh(journal, "root1")
            body = {"project_id": project, "persona": persona,
                "task": task(route, context=[f"q5_seed_expected_version:{project_info['version']}"]),
                "request_key": "q5-root1-" + str(uuid.uuid4()), "expected_version": project_info["version"]}
            journal.append("root1_submit_intent", body)
            result = call(op, "submit_task", body)
            journal.append("root1_admitted", result)
            deadline = __import__("time").monotonic() + int(os.environ.get("AUTONOMY_Q5_WAIT_SECONDS", "900"))
            while __import__("time").monotonic() < deadline:
                status = call(observer, "get_run_status", {"run_id": result["run_id"]})
                if status.get("state") in {"succeeded", "partial", "failed", "blocked", "cancelled", "uncertain"}:
                    break
                __import__("time").sleep(2)
            else:
                raise RuntimeError("root1 did not reach a terminal state before the configured bound")
            if status.get("state") != "succeeded":
                raise RuntimeError("root1 did not succeed; preserve its terminal evidence and stop")
            prior_result = call(observer, "get_result", {"run_id": result["run_id"]})
            if not prior_result.get("receipt_hash") or not prior_result.get("task_output"):
                raise RuntimeError("root1 terminal receipt is missing")
            project_after = call(observer, "get_project", {"project_id": project})
            checkpoint_data = project_after.get("checkpoint") or {}
            if (project_after.get("version", 0) <= project_info["version"]
                    or checkpoint_data.get("seed_run_id") != result["run_id"]
                    or checkpoint_data.get("receipt_hash") != prior_result["receipt_hash"]
                    or checkpoint_data.get("source_version") != project_info["version"]):
                raise RuntimeError("root1 did not publish its receipt-bound staged checkpoint through turn commit")
            saved = {"run_id": result["run_id"], "receipt_hash": prior_result["receipt_hash"],
                "checkpoint_version": project_after["version"], "source_version": project_info["version"]}
            journal.append("root1_checkpoint_saved", saved)
            print(json.dumps({"phase": "root1", "run_id": result["run_id"], "receipt_hash": prior_result["receipt_hash"], "checkpoint_version": project_after["version"], "status": "seed turn published checkpoint; stop gateway and worker before root2"}))
            return 0
        root1 = next((e["data"] for e in journal.rows if e["kind"] == "root1_admitted"), None)
        if not root1:
            raise RuntimeError("Q5 journal has no root1 admission")
        if args.phase == "root2":
            require_fresh(journal, "root2")
            restart_hash = read_restart_evidence(args.restart_evidence)
            result = call(observer, "get_result", {"run_id": root1["run_id"]})
            if not result.get("receipt_hash") or result.get("task_output") is None:
                raise RuntimeError("root1 terminal result/receipt is absent")
            saved = next((e["data"] for e in journal.rows if e["kind"] == "root1_checkpoint_saved"), None)
            if not saved or saved.get("receipt_hash") != result["receipt_hash"]:
                raise RuntimeError("root1 receipt differs from the pre-restart saved checkpoint")
            version = saved["checkpoint_version"]
            journal.append("root1_verified_after_restart", {"run_id": root1["run_id"], "receipt_hash": result["receipt_hash"], "version": version, "restart_evidence_sha256": restart_hash})
            current = call(observer, "get_project", {"project_id": project})
            prior = call(observer, "get_project", {"project_id": project, "version": version})
            prior_cp = prior.get("checkpoint") or {}
            prior_cp_receipt = prior_cp.get("receipt_hash") or prior_cp.get("prior_receipt_hash")
            if prior.get("version") != version or prior_cp_receipt != result["receipt_hash"]:
                raise RuntimeError("Q5 exact previous version/receipt readback mismatch")
            body = {"project_id": project, "persona": persona,
                    "task": task(route, objective="Q5 architect continuation; assess checkpoint and delegate one bounded child",
                                 context=[f"q5_prior_run:{root1['run_id']}", f"q5_prior_receipt:{result['receipt_hash']}", f"q5_prior_version:{version}"]),
                    "request_key": "q5-root2-" + str(uuid.uuid4()), "expected_version": current["version"]}
            journal.append("root2_submit_intent", body)
            run2 = call(op, "submit_task", body)
            journal.append("root2_admitted", run2)
            print(json.dumps({"phase": "root2", "root1_receipt": result["receipt_hash"], "version_read": version, "new_run_id": run2["run_id"], "status": "independent root admitted; architect must assess question and spawn via native turn"}))
            return 0
        root2 = next((e["data"] for e in journal.rows if e["kind"] == "root2_admitted"), None)
        if not root2:
            raise RuntimeError("Q5 journal has no root2 admission")
        final_status = call(observer, "get_run_status", {"run_id": root2["run_id"]})
        if final_status.get("state") != "succeeded":
            raise RuntimeError("independent architect root is not terminal succeeded")
        terminal = call(observer, "get_result", {"run_id": root2["run_id"]})
        digest = terminal.get("receipt_hash")
        if not digest:
            raise RuntimeError("architect terminal receipt is absent")
        receipt_view = call(observer, "get_result", {"run_id": root2["run_id"], "digest": digest})
        try:
            receipt_raw = __import__("base64").b64decode(receipt_view["body_b64"], validate=True)
            if hashlib.sha256(receipt_raw).hexdigest() != digest:
                raise ValueError("architect receipt digest mismatch")
            receipt = json.loads(receipt_raw)
        except Exception as exc:
            raise RuntimeError("architect terminal receipt bytes are unavailable") from exc
        continuity = receipt.get("structured_result", {}).get("continuity") or {}
        if (continuity.get("prior_receipt_hash") != next((e["data"]["receipt_hash"] for e in journal.rows if e["kind"] == "root1_verified_after_restart"), None)
                or not continuity.get("child_run_id") or not continuity.get("child_result_digest")):
            raise RuntimeError("architect receipt does not bind the exact prior receipt and joined child result")
        listing = call(observer, "list_runs", {"project_id": project, "root_run_id": root2["run_id"]})
        children = [row for row in listing.get("items", []) if row.get("parent_run_id") == root2["run_id"]]
        if len(children) != 1 or children[0].get("run_id") != continuity["child_run_id"]:
            raise RuntimeError("native logical tree has no unique child bound to the architect receipt")
        child_status = call(observer, "get_run_status", {"run_id": continuity["child_run_id"]})
        if child_status.get("state") != "succeeded":
            raise RuntimeError("architect child is not terminal succeeded")
        child_res = call(observer, "get_result", {"run_id": continuity["child_run_id"]})
        child_digest = child_res.get("receipt_hash")
        if child_digest != continuity["child_result_digest"]:
            raise RuntimeError("architect child terminal receipt hash differs from architect record")
        child_view = call(observer, "get_result", {"run_id": continuity["child_run_id"], "digest": child_digest})
        try:
            child_raw = __import__("base64").b64decode(child_view.get("body_b64", ""), validate=True)
            if hashlib.sha256(child_raw).hexdigest() != child_digest:
                raise ValueError("child receipt digest mismatch")
        except Exception as exc:
            raise RuntimeError("architect child terminal receipt bytes failed digest verification") from exc
        artifact_pairs = [(continuity["prior_run_id"], continuity["prior_receipt_hash"]), (root2["run_id"], digest)]
        refs = sorted({ref for _, ref in artifact_pairs})
        already_raced = any(e["kind"] == "checkpoint_race_completed" for e in journal.rows)
        if not already_raced and any(e["kind"] == "checkpoint_race_intent" for e in journal.rows):
            raise RuntimeError("checkpoint race has an unknown disposition; reconcile persisted versions before any further write")
        if not already_raced:
            live = call(observer, "get_project", {"project_id": project})
            if len(refs) != 2:
                raise RuntimeError("Q5 checkpoint race requires two distinct terminal receipt artifacts")
            race_args = []
            for side in ("left", "right"):
                body = {"project_id": project, "expected_version": live["version"],
                    "checkpoint": {"race_candidate": side,
                                   "root1_receipt": continuity["prior_receipt_hash"],
                                   "root2_receipt": digest,
                                   "child_receipt": child_digest},
                    "open_questions": ["Resolve the checkpoint race winner without losing either candidate receipt."],
                    "next_action": "review winning checkpoint and preserved receipts", "state": "active",
                    "artifact_refs": refs, "request_key": f"q5-race-{root2['run_id']}-{side}"}
                journal.append("checkpoint_race_intent", body)
                race_args.append(body)

            gate = __import__("threading").Barrier(2)

            def race_one(body):
                with httpx.Client(base_url=url, headers=headers, verify=str(ca), timeout=20, trust_env=False) as client:
                    gate.wait(timeout=10)
                    return call_allow_error(client, "checkpoint_project", body)
            with ThreadPoolExecutor(max_workers=2) as pool:
                outcomes = list(pool.map(race_one, race_args))
            successes = [data for data, failed in outcomes if not failed]
            conflicts = [data for data, failed in outcomes if failed and (data.get("error") or {}).get("code") == "conflict"]
            if len(successes) != 1 or len(conflicts) != 1:
                raise RuntimeError("Q5 expected_version race did not yield exactly one success and one conflict")
            winner = call(observer, "get_project", {"project_id": project})
            if winner.get("version") != live["version"] + 1:
                raise RuntimeError("Q5 checkpoint race winner version did not advance by exactly one")
            if not set(refs) <= set(winner.get("artifact_refs") or []):
                raise RuntimeError("winning checkpoint lost one or more terminal receipt artifacts")
            journal.append("checkpoint_race_completed", {"version": winner["version"],
                "winning_candidate": winner["checkpoint"].get("race_candidate"),
                "receipt_artifacts": refs, "conflict_count": len(conflicts)})
        project_final = call(observer, "get_project", {"project_id": project})
        final_receipts = []
        for run_id, ref in artifact_pairs:
            artifact = call(observer, "get_result", {"run_id": run_id, "digest": ref})
            try:
                artifact_bytes = __import__("base64").b64decode(artifact.get("body_b64", ""), validate=True)
            except Exception as exc:
                raise RuntimeError("checkpoint race receipt artifact bytes are unavailable") from exc
            body_hash = hashlib.sha256(artifact_bytes).hexdigest()
            if artifact.get("digest") != ref or body_hash != ref:
                raise RuntimeError("checkpoint race receipt artifact is missing or out of scope")
            final_receipts.append({"run_id": run_id, "digest": ref, "body_sha256": body_hash})
        actual_live_digest = final_state_digest(project_final, final_receipts)
        if not args.restore_evidence:
            if not args.live_digest_output:
                raise RuntimeError("audit requires restore evidence or --live-digest-output for the restore-pending stage")
            payload = {"live_final_digest": actual_live_digest}
            args.live_digest_output.parent.mkdir(parents=True, exist_ok=True)
            with args.live_digest_output.open("x", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, sort_keys=True, indent=2) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            print(json.dumps({"phase": "audit", "state": "restore_pending", "native_q5_qualified": False,
                              "live_final_digest": actual_live_digest}))
            return 3
        evidence, restore_hash = read_restore_evidence(args.restore_evidence)
        expected = evidence["live_final_digest"]
        if expected != actual_live_digest:
            raise RuntimeError("operator live-state digest differs from current scoped MCP readback")
        journal.append("restore_verified", {"evidence_sha256": restore_hash, "final_digest": expected})
        print(json.dumps({"phase": "audit", "fixture_only": True, "native_q5_qualified": False,
                          "architect_run_id": root2["run_id"], "child_run_id": continuity["child_run_id"],
                          "root1_receipt": continuity["prior_receipt_hash"], "live_restore_digest": actual_live_digest}))
        return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"Q5 continuity gate failed: {exc}", file=sys.stderr)
        raise SystemExit(2)
