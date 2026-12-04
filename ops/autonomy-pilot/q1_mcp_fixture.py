"""Bounded Q1 fixture driver against a separately provisioned isolated gateway.

This is qualification-only evidence. It submits fixed synthetic tasks and never
calls a provider. The fixture turn factory's subprocess observations are not
provider traffic, route qualification, or AT-TRACE evidence.
"""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import uuid

import httpx


MANDATORY_TOOLS = {"submit_task", "spawn_subtask", "get_run_status", "list_runs",
                   "get_result", "schedule_task", "get_metrics"}
RESTART_UNITS = {"autonomy-q1-fixture-coordinator.service"}
HEX40 = re.compile(r"^[0-9a-f]{40}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
TERMINAL = {"succeeded", "partial", "blocked", "failed", "uncertain", "cancelled"}


class DropFirstSubmitAck(httpx.BaseTransport):
    """Deliver first submit, consume its response, and lose only that ACK."""
    def __init__(self, verify: str | bool):
        self.inner = httpx.HTTPTransport(verify=verify, trust_env=False)
        self.dropped = False
        self.dropped_run_id = None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self.inner.handle_request(request)
        body = response.read()
        try:
            packet = json.loads(request.content)
            is_submit = (packet.get("method") == "tools/call"
                         and packet.get("params", {}).get("name") == "submit_task")
        except (ValueError, AttributeError):
            is_submit = False
        if is_submit and not self.dropped:
            try:
                document = json.loads(body)
                result = document.get("result", {})
                ref = result.get("structuredContent", {})
                arguments = packet["params"]["arguments"]
                valid = (response.status_code == 200 and "error" not in document
                    and not result.get("isError") and isinstance(ref.get("run_id"), str)
                    and bool(ref["run_id"]) and ref.get("project_id") == arguments.get("project_id")
                    and ref.get("task_id") == arguments.get("task", {}).get("task_id"))
            except (ValueError, KeyError, TypeError, AttributeError):
                valid = False
            if valid:
                self.dropped_run_id = ref["run_id"]
                self.dropped = True
                response.close()
                raise httpx.ReadError("Q1 fixture deliberately discarded submit ACK", request=request)
        headers = response.headers
        status = response.status_code
        extensions = response.extensions
        response.close()
        return httpx.Response(status, headers=headers, content=body,
                              request=request, extensions=extensions)

    def close(self) -> None:
        self.inner.close()


def _env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


def _atomic_json(path: Path, payload: dict, *, exclusive: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.parent.chmod(0o700)
    data = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temporary, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if exclusive:
            os.link(temporary, path, follow_symlinks=False)
            temporary.unlink()
        else:
            os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _rpc(client: httpx.Client, method: str, params: dict | None = None):
    body = {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": method}
    if params is not None:
        body["params"] = params
    response = client.post(str(client.base_url).rstrip("/"), json=body)
    response.raise_for_status()
    result = response.json()
    if "error" in result:
        raise RuntimeError(f"MCP {method} returned JSON-RPC error")
    return result["result"]


def _tool(client: httpx.Client, name: str, arguments: dict, *, allow_error: bool = False):
    result = _rpc(client, "tools/call", {"name": name, "arguments": arguments})
    if result.get("isError") and not allow_error:
        detail = result.get("structuredContent", {}).get("error", {})
        raise RuntimeError(f"MCP {name} failed ({detail.get('code', 'unknown')})")
    return result


def _content(result: dict) -> dict:
    value = result.get("structuredContent")
    if not isinstance(value, dict):
        raise RuntimeError("MCP tool returned no structured object")
    return value


def _rows(result: dict) -> list[dict]:
    value = _content(result).get("items")
    if not isinstance(value, list):
        raise RuntimeError("list_runs returned no item list")
    return value


def _status(client: httpx.Client, run_id: str) -> dict:
    return _content(_tool(client, "get_run_status", {"run_id": run_id}))


def _wait_state(client: httpx.Client, run_id: str, wanted: set[str], deadline: float) -> dict:
    latest = {}
    while time.monotonic() < deadline:
        latest = _status(client, run_id)
        state = latest.get("domain_state", latest.get("state"))
        if state in wanted:
            return latest
        if state in TERMINAL and state not in wanted:
            raise RuntimeError(f"run reached unexpected terminal state {state}")
        time.sleep(0.2)
    raise TimeoutError("run did not reach the expected Q1 state before its deadline")


def _call_restart_hook(unit: str) -> None:
    if unit not in RESTART_UNITS:
        raise RuntimeError("restart unit must be one of the fixed Q1 fixture services")
    # The only operation is a restart of a new, dedicated fixture unit. No
    # command path, arguments, or shell text is accepted from the environment.
    completed = subprocess.run(["systemctl", "--user", "restart", unit], stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                               timeout=65, check=False, env={"PATH": "/usr/bin:/bin",
                                   "XDG_RUNTIME_DIR": f"/run/user/{os.getuid()}",
                                   "DBUS_SESSION_BUS_ADDRESS": f"unix:path=/run/user/{os.getuid()}/bus"})
    if completed.returncode != 0:
        raise RuntimeError("fixed Q1 fixture worker restart hook failed")


def _canonical_task_id(value: str | None) -> str:
    if value is None or not value.strip():
        return str(uuid.uuid4())
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError) as exc:
        raise RuntimeError("AUTONOMY_Q1_ROOT_TASK_ID must be a canonical UUID") from exc
    if str(parsed) != value:
        raise RuntimeError("AUTONOMY_Q1_ROOT_TASK_ID must be a canonical lowercase UUID")
    return value


def _slot_snapshot_path(evidence_path: Path, phase: str) -> Path:
    suffix = {"baseline": "worker-slots.baseline.json",
              "inflight": "worker-slots.inflight.json"}.get(phase)
    if suffix is None:
        raise RuntimeError("unsupported worker snapshot phase")
    return evidence_path.parent / suffix


def _read_worker_baseline(path: Path, *, project_id: str) -> dict:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("Q1 active-worker baseline is unavailable") from exc
    if (not isinstance(document, dict)
            or document.get("schema") != "q1_worker_slot_observation_v1"
            or document.get("source") != "hatchet_sdk.workers.list"
            or document.get("phase") != "baseline"
            or document.get("project_id") != project_id):
        raise RuntimeError("Q1 active-worker baseline does not match the isolated project")
    try:
        captured = datetime.fromisoformat(document["captured_at"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Q1 worker baseline timestamp is invalid") from exc
    age = (datetime.now(timezone.utc) - captured.astimezone(timezone.utc)).total_seconds() if captured.tzinfo else None
    if age is None or not -5 <= age <= 300:
        raise RuntimeError("Q1 active-worker baseline is stale")
    workers = document.get("workers")
    if not isinstance(workers, list) or len(workers) != 2:
        raise RuntimeError("Q1 baseline lacks exactly the fixed coordinator and agent")
    by_name = {row.get("name"): row for row in workers if isinstance(row, dict)}
    expected = {"autonomy-coordinator": (1, 1), "autonomy-agent": (1, 0)}
    if set(by_name) != set(expected):
        raise RuntimeError("Q1 baseline has unexpected active worker names")
    for name, (default_limit, durable_limit) in expected.items():
        row = by_name[name]
        pools = row.get("slot_config", {})
        if (row.get("status") != "ACTIVE"
                or type(pools.get("default", {}).get("limit")) is not int
                or pools["default"]["limit"] != default_limit
                or type(pools.get("durable", {}).get("limit")) is not int
                or pools["durable"]["limit"] != durable_limit
                or (row.get("evicted_durable_task_count") is not None
                    and (type(row["evicted_durable_task_count"]) is not int
                         or row["evicted_durable_task_count"] < 0))):
            raise RuntimeError("Q1 baseline worker configuration or eviction counter is incomplete")
        for pool in ("default", "durable"):
            capacity = pools[pool]
            if (type(capacity.get("available")) is not int
                    or not 0 <= capacity["available"] <= capacity["limit"]):
                raise RuntimeError("Q1 baseline worker slot availability is invalid")
    return document


def _wait_worker_baseline(evidence_path: Path, *, project_id: str,
                          timeout_seconds: int = 120) -> dict:
    path = _slot_snapshot_path(evidence_path, "baseline")
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if path.is_file() and not path.is_symlink():
            try:
                return _read_worker_baseline(path, project_id=project_id)
            except (OSError, json.JSONDecodeError):
                pass
        time.sleep(0.25)
    raise TimeoutError("read-only active-worker baseline did not arrive before commissioning")


def _verify_slot_snapshot(path: Path, *, project_id: str, root_id: str,
                          request_id: str, baseline: dict) -> dict:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("Q1 worker slot snapshot is unavailable or malformed") from exc
    if (not isinstance(document, dict)
            or document.get("schema") != "q1_worker_slot_observation_v1"
            or document.get("source") != "hatchet_sdk.workers.list"
            or document.get("phase") != "inflight"
            or document.get("project_id") != project_id
            or document.get("root_run_id") != root_id
            or document.get("request_id") != request_id):
        raise RuntimeError("Q1 in-flight worker snapshot does not match the exact root request")
    try:
        captured = datetime.fromisoformat(document["captured_at"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Q1 worker snapshot timestamp is invalid") from exc
    age = (datetime.now(timezone.utc) - captured.astimezone(timezone.utc)).total_seconds() if captured.tzinfo else None
    if age is None or not -5 <= age <= 25:
        raise RuntimeError("Q1 in-flight worker snapshot is stale")
    workers = document.get("workers")
    if not isinstance(workers, list) or len(workers) != 2:
        raise RuntimeError("Q1 worker snapshot lacks exactly the fixed coordinator and agent")
    by_name = {row.get("name"): row for row in workers if isinstance(row, dict)}
    expected = {"autonomy-coordinator": (1, 1), "autonomy-agent": (1, 0)}
    if set(by_name) != set(expected):
        raise RuntimeError("Q1 worker snapshot has unexpected active worker names")
    prior = {row.get("name"): row for row in baseline.get("workers", [])
             if isinstance(row, dict)}
    for name, (default_limit, durable_limit) in expected.items():
        row = by_name[name]
        pools = row.get("slot_config", {})
        if (row.get("status") != "ACTIVE"
                or type(pools.get("default", {}).get("limit")) is not int
                or pools["default"]["limit"] != default_limit
                or type(pools.get("durable", {}).get("limit")) is not int
                or pools["durable"]["limit"] != durable_limit):
            raise RuntimeError("Q1 active worker slot limits differ from the qualified configuration")
        for pool in ("default", "durable"):
            capacity = pools[pool]
            if (type(capacity.get("available")) is not int
                    or not 0 <= capacity["available"] <= capacity["limit"]):
                raise RuntimeError("Q1 active worker slot availability is invalid")
        count = row.get("evicted_durable_task_count")
        old_count = prior.get(name, {}).get("evicted_durable_task_count")
        if (count is not None and (type(count) is not int or count < 0
                or (old_count is not None and count < old_count))):
            raise RuntimeError("Q1 worker durable eviction count is missing or regressed")
    # Coordinator eviction count must advance while the durable A and B
    # continuations wait behind C's ordinary fixture execution.
    native_waits = document.get("native_waits")
    if not isinstance(native_waits, dict) or set(native_waits) != {"A", "B", "C"}:
        raise RuntimeError("Q1 native task status and event proof is missing")
    for label in ("A", "B"):
        row = native_waits[label]
        if (not isinstance(row, dict) or row.get("is_evicted_task_count", 0) < 1
                or row.get("durable_evicted_event_count", 0) < 1):
            raise RuntimeError("Q1 parent native run lacks current durable-evicted task/event proof")
    c_native = native_waits["C"]
    if not isinstance(c_native, dict) or c_native.get("running_task_count", 0) < 1:
        raise RuntimeError("Q1 C native run lacks active running-task evidence")
    c_evictions = by_name["autonomy-coordinator"]["evicted_durable_task_count"]
    baseline_evictions = prior.get("autonomy-coordinator", {}).get("evicted_durable_task_count")
    eviction_delta = None
    if c_evictions is not None:
        if baseline_evictions is None:
            if c_evictions < 2:
                raise RuntimeError("Q1 coordinator durable eviction count did not reach two")
            eviction_delta = c_evictions
        else:
            if c_evictions < baseline_evictions + 2:
                raise RuntimeError("Q1 did not observe both durable parent waits as coordinator evictions")
            eviction_delta = c_evictions - baseline_evictions
    processes = document.get("worker_processes")
    if (not isinstance(processes, dict) or set(processes) != {"coordinator", "agent"}
            or any(not isinstance(row, dict)
                or not isinstance(row.get("MainPID"), str) or not row["MainPID"].isdigit()
                or int(row["MainPID"]) <= 0
                or re.fullmatch(r"[0-9a-f]{32}", str(row.get("InvocationID", ""))) is None
                for row in processes.values())):
        raise RuntimeError("Q1 snapshot lacks complete worker process identities")
    return {"captured_at": document["captured_at"],
            "workers": workers,
            "worker_processes": processes,
            "native_waits": native_waits,
            "coordinator_durable_eviction_delta": eviction_delta}


def _request_and_wait_slot_snapshot(evidence_path: Path, *, project_id: str,
                                    root_id: str, logical_runs: dict, native_runs: dict,
                                    timeout_seconds: int = 35) -> dict:
    baseline_path = _slot_snapshot_path(evidence_path, "baseline")
    baseline = _read_worker_baseline(baseline_path, project_id=project_id)
    request_id = str(uuid.uuid4())
    request_path = evidence_path.parent / "worker-slots.request.json"
    snapshot_path = _slot_snapshot_path(evidence_path, "inflight")
    if request_path.exists() or snapshot_path.exists():
        raise RuntimeError("Q1 worker observation paths must be fresh")
    _atomic_json(request_path, {"schema": "q1_worker_slot_request_v1",
        "request_id": request_id, "project_id": project_id, "root_run_id": root_id,
        "requested_at": datetime.now(timezone.utc).isoformat(),
        "logical_runs": logical_runs,
        "native_runs": native_runs,
        "reason": "observe A/B durable waits while fixture C is active"}, exclusive=True)
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if snapshot_path.is_file() and not snapshot_path.is_symlink():
            return _verify_slot_snapshot(snapshot_path, project_id=project_id,
                root_id=root_id, request_id=request_id, baseline=baseline)
        time.sleep(0.25)
    raise TimeoutError("read-only Q1 in-flight worker snapshot was not produced")


def _wait_evicted_c(observer: httpx.Client, project_id: str, root_id: str,
                    deadline: float) -> dict:
    """Observe A and B awaiting their native child while C's fixture process runs."""
    while time.monotonic() < deadline:
        listing = _content(_tool(observer, "list_runs", {"project_id": project_id,
            "root_run_id": root_id, "limit": 20}))
        rows = listing.get("items", [])
        by_id = {row.get("run_id"): row for row in rows}
        root = by_id.get(root_id)
        if root:
            b_rows = [row for row in rows if row.get("parent_run_id") == root_id]
            if len(b_rows) == 1:
                child_b = b_rows[0]
                c_rows = [row for row in rows if row.get("parent_run_id") == child_b.get("run_id")]
                if len(c_rows) == 1:
                    child_c = c_rows[0]
                    a_state = root.get("domain_state", root.get("state"))
                    b_state = child_b.get("domain_state", child_b.get("state"))
                    active = {"accepted", "queued", "running", "waiting"}
                    native_match = (root.get("native_run_id") is not None
                        and child_b.get("native_parent_run_id") == root.get("native_run_id")
                        and child_b.get("native_run_id") is not None
                        and child_c.get("native_run_id") is not None
                        and child_c.get("native_parent_run_id") == child_b.get("native_run_id"))
                    c_attempts = _metrics_for(observer, project_id, child_c["run_id"])
                    c_running = any(a.get("provider_started") is True
                        and a.get("provider_kind") == "fixture"
                        and a.get("receipt_hash") is None for a in c_attempts)
                    a_result = _content(_tool(observer, "get_result", {"run_id": root_id}))
                    b_result = _content(_tool(observer, "get_result", {"run_id": child_b["run_id"]}))
                    a_waiting = (a_result.get("task_output", {}).get("status") == "partial"
                                 and a_result.get("turn") == 0)
                    b_waiting = (b_result.get("task_output", {}).get("status") == "partial"
                                 and b_result.get("turn") == 0)
                    if native_match and a_state == "waiting" and b_state == "waiting" and c_running and a_waiting and b_waiting:
                        return {"A_run_id": root_id, "B_run_id": child_b["run_id"],
                            "C_run_id": child_c["run_id"],
                            "A_native_run_id": root["native_run_id"],
                            "B_native_run_id": child_b["native_run_id"],
                            "C_native_run_id": child_c["native_run_id"],
                            "C_native_parent_run_id": child_c["native_parent_run_id"],
                            "A_state": a_state, "B_state": b_state,
                            "A_partial_turn_committed": True,
                            "B_partial_turn_committed": True,
                            "C_fixture_process_started": True}
        time.sleep(0.2)
    raise TimeoutError("did not observe A and B awaiting active C before the coordinator restart")


def _receipt_for_attempt(observer: httpx.Client, run_id: str, digest: str) -> dict:
    result = _content(_tool(observer, "get_result", {"run_id": run_id, "digest": digest}))
    # Final receipts may also be exposed as immutable artifacts. Both wire
    # shapes identify the exact bytes by digest; an optional receipt_hash must
    # agree rather than being required on the generic artifact shape.
    if (result.get("digest") != digest or result.get("receipt_hash") not in (None, digest)
            or not isinstance(result.get("body_b64"), str)):
        raise RuntimeError("attempt receipt digest readback is incomplete")
    raw = base64.b64decode(result["body_b64"], validate=True)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise RuntimeError("exact attempt receipt bytes do not match the journal digest")
    document = json.loads(raw)
    if document.get("execution_metadata", {}).get("provider_kind") == "live":
        raise RuntimeError("fixture receipt falsely claims a live provider kind")
    return document


def _metrics_for(observer: httpx.Client, project_id: str, run_id: str) -> list[dict]:
    value = _content(_tool(observer, "get_metrics", {"project_id": project_id, "run_id": run_id}))
    runs = value.get("runs")
    if not isinstance(runs, list):
        raise RuntimeError("get_metrics returned no run metrics")
    matches = [row for row in runs if row.get("run_id") == run_id]
    if len(matches) != 1 or not isinstance(matches[0].get("attempts"), list):
        raise RuntimeError("get_metrics omitted the exact run's attempt projection")
    return matches[0]["attempts"]


def _read_claim_export(path: Path, *, project_id: str, root_id: str) -> list[dict]:
    """Read a bounded read-only export made by the operator's fixed DB hook.

    The fixture never receives a SQL credential and has no SQL client. The
    hook must emit only the exact root's turn-admission rows joined to their
    attempt rows, with the schema below.
    """
    document = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(document, dict)
            or document.get("schema") != "q1_turn_claim_export_v1"
            or document.get("project_id") != project_id
            or document.get("root_run_id") != root_id
            or not isinstance(document.get("rows"), list)):
        raise RuntimeError("operator claim export is missing or outside this exact Q1 root")
    rows = document["rows"]
    for row in rows:
        if (not isinstance(row, dict)
                or set(row) != {"run_id", "turn", "attempt_id", "state", "turn_counted",
                                "provider_observed", "receipt_hash", "provider_kind"}
                or not isinstance(row["run_id"], str)
                or type(row["turn"]) is not int
                or not isinstance(row["attempt_id"], str)):
            raise RuntimeError("operator claim export row does not match the fixed schema")
    return rows


def _wait_claim_export(path: Path, *, project_id: str, root_id: str,
                       timeout_seconds: int = 60) -> list[dict]:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if path.is_file() and not path.is_symlink():
            try:
                return _read_claim_export(path, project_id=project_id, root_id=root_id)
            except (OSError, json.JSONDecodeError):
                pass  # The operator's atomic export may still be in progress.
        time.sleep(0.25)
    raise TimeoutError("fixed operator claim export was not available for this Q1 root")


def _verify_claim_rows(path: Path, *, project_id: str, root_id: str,
                       expected: dict[str, dict[int, tuple[str, str | None]]]) -> None:
    rows = _wait_claim_export(path, project_id=project_id, root_id=root_id)
    if len(rows) != sum(len(turns) for turns in expected.values()):
        raise RuntimeError("raw operator claim export has duplicate or missing run/turn rows")
    observed = {}
    for row in rows:
        key = (row["run_id"], row["turn"])
        if key in observed:
            raise RuntimeError("raw operator claim export duplicates a run/turn admission")
        observed[key] = row
    for run_id, turns in expected.items():
        for turn, (expected_state, digest) in turns.items():
            row = observed.get((run_id, turn))
            if (not row or row.get("state") != expected_state
                    or row.get("provider_kind") != "fixture"
                    or row.get("turn_counted") is not True
                    or row.get("provider_observed") is not True
                    or row.get("receipt_hash") != digest):
                raise RuntimeError("raw operator admission claim does not match fixture receipt evidence")


def _task(task_id: str, objective: str, repository: str, branch: str, revision: str) -> dict:
    return {
        "task_id": task_id, "objective": objective,
        "context": ["Fixed deterministic provider-free Q1 qualification fixture."],
        "repository": repository, "branch": branch, "base_commit": revision,
        "hydration_mode": "conversation", "allowed_actions": [],
        "model": "gpt-5.6-luna", "reasoning_effort": "medium",
        "constraints": ["Fixture only; no provider, external side effect, or repository write."],
        "time_limit_minutes": 2, "deliverable": "Canonical deterministic fixture receipt",
        "acceptance_criteria": ["Persist the canonical fixture turn receipt."],
    }


def _submit_with_lost_ack(client: httpx.Client, project_id: str, persona: str,
                          task: dict, key: str) -> dict:
    transport = client._transport
    if not isinstance(transport, DropFirstSubmitAck):
        raise RuntimeError("submit client lacks the controlled ACK-loss transport")
    try:
        _tool(client, "submit_task", {"project_id": project_id, "persona": persona,
            "request_key": key, "task": task})
    except httpx.ReadError:
        pass
    else:
        raise RuntimeError("first Q1 submit did not lose its deliberately discarded ACK")
    if not transport.dropped:
        raise RuntimeError("ACK-loss transport did not observe the root submission")
    replay = _content(_tool(client, "submit_task", {"project_id": project_id, "persona": persona,
        "request_key": key, "task": task}))
    if replay.get("run_id") != transport.dropped_run_id:
        raise RuntimeError("replayed admission differs from the successfully discarded ACK")
    return replay


def _project_run_ids(client: httpx.Client, project_id: str) -> set[str]:
    seen=set();cursor=None
    for _ in range(10):
        arguments={"project_id":project_id,"limit":100}
        if cursor:arguments["cursor"]=cursor
        page=_content(_tool(client,"list_runs",arguments))
        rows=page.get("items")
        if not isinstance(rows,list):raise RuntimeError("invalid Q1 project snapshot")
        for row in rows:
            rid=row.get("run_id")
            if not isinstance(rid,str) or not rid or rid in seen:
                raise RuntimeError("duplicate or missing run in Q1 project snapshot")
            seen.add(rid)
        cursor=page.get("next_cursor")
        if cursor is None:return seen
    raise RuntimeError("Q1 project exceeds bounded snapshot limit")


def _request_replay_inventory(evidence_path: Path, phase: str, project_id: str,
                              root_id: str) -> dict:
    request = {"phase": phase, "project_id": project_id, "root_run_id": root_id,
               "request_id": str(uuid.uuid4())}
    target = evidence_path.parent / ("replay-inventory." + phase + ".json")
    if target.exists():
        raise RuntimeError("replay inventory target already exists")
    _atomic_json(evidence_path.parent / "replay-inventory.request.json", request)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if target.exists():
            value = json.loads(target.read_text())
            if (value.get("schema") != "q1_replay_inventory_v1"
                    or any(value.get(key) != expected for key, expected in request.items())
                    or not isinstance(value.get("native_runs"), list)
                    or not isinstance(value.get("claims"), list)):
                raise RuntimeError("replay inventory has stale or mismatched scope")
            return value
        time.sleep(0.2)
    raise TimeoutError("fresh trusted replay inventory was not observed")


def _assert_selective_restart(before: dict, after: dict) -> None:
    try:
        proven = (before["coordinator"]["InvocationID"] != after["coordinator"]["InvocationID"]
                  and before["coordinator"]["MainPID"] != after["coordinator"]["MainPID"]
                  and before["agent"]["InvocationID"] == after["agent"]["InvocationID"]
                  and before["agent"]["MainPID"] == after["agent"]["MainPID"])
    except (KeyError, TypeError):
        proven = False
    if not proven:
        raise RuntimeError("full process identities do not prove selective coordinator restart")


def _assert_replay_unchanged(before: dict, after: dict, nodes: dict,
                             expected_claims: list[dict]) -> None:
    if any(before.get(key) != after.get(key) for key in ("project_id", "root_run_id")):
        raise RuntimeError("replay inventory scope changed")
    if after.get("replay_observation_seconds", 0) < 5:
        raise RuntimeError("completed replay lacks its bounded delayed-duplicate observation")
    by_logical = {node["run_id"]: node for node in nodes.values()}
    expected_pairs = {(node["run_id"], node["native_run_id"]) for node in nodes.values()}
    claims = {(row["run_id"], row["turn"], row["attempt_id"], row["receipt_hash"]) for row in expected_claims}
    if len(claims) != 5:
        raise RuntimeError("fixed Q1 receipt inventory lacks five unique claims")
    allowed_turns = {(r["run_id"], r["turn"]) for r in expected_claims}
    for inventory in (before, after):
        rows = inventory["native_runs"]
        ids = [row["native_run_id"] for row in rows]
        if len(set(ids)) != len(ids):
            raise RuntimeError("replay inventory repeats a native run")
        if any(row.get("run_id") not in by_logical for row in rows):
            raise RuntimeError("native-only orphan or unmatched logical run in Q1 inventory")
        coordinators = {(row["run_id"], row["native_run_id"]) for row in rows
                        if row.get("workflow_name") == "autonomy-coordinator-v1"}
        if coordinators != expected_pairs:
            raise RuntimeError("native coordinator logical/native pairings differ from the Q1 tree")
        links = inventory.get("native_claim_bindings", [])
        actual_claims = {(r["run_id"], r["turn"], r["attempt_id"], r["receipt_hash"]) for r in links}
        if len(links) != 5 or actual_claims != claims:
            raise RuntimeError("trusted native claim links differ from exact receipt/attempt inventory")
        linked_native = {r["native_activity_id"] for r in links}
        if len(linked_native) != 5 or any(not isinstance(n, str) or not n for n in linked_native):
            raise RuntimeError("claim inventory has missing or repeated native activity bindings")
        agent_native = set();binding_counts = {rid: 0 for rid in by_logical}
        for row in rows:
            node = by_logical[row["run_id"]];name = row.get("workflow_name")
            if row.get("status") != "COMPLETED":
                raise RuntimeError("Q1 inventory includes unfinished or failed native execution")
            if name == "autonomy-coordinator-v1":
                if (row.get("parent_run_id") != node.get("parent_run_id")
                        or row.get("parent_task_external_id") != node.get("native_parent_run_id")):
                    raise RuntimeError("native coordinator parent edge differs from the logical tree")
                continue
            if row.get("parent_task_external_id") != node["native_run_id"]:
                raise RuntimeError("ordinary native activity lacks its exact coordinator parent")
            if name == "autonomy-bind-native-run-v1":
                binding_counts[row["run_id"]] += 1
            elif name == "autonomy-agent-turn-v1":
                if type(row.get("turn")) is not int or (row["run_id"], row["turn"]) not in allowed_turns:
                    raise RuntimeError("native activity has an unexpected logical turn")
                if row.get("failure_code") == "technical_deferred:host_slot_busy":
                    if row["native_run_id"] in linked_native:
                        raise RuntimeError("deferred native activity has a provider launch claim")
                else:
                    agent_native.add(row["native_run_id"])
                    link = next((r for r in links if r["native_activity_id"] == row["native_run_id"]), None)
                    if link is None or link["run_id"] != row["run_id"] or link["turn"] != row.get("turn"):
                        raise RuntimeError("native execution does not bind this exact logical provider turn")
            else:
                raise RuntimeError("unexpected workflow type in fixed Q1 native tree")
        if agent_native != linked_native or any(count != 1 for count in binding_counts.values()):
            raise RuntimeError("native execution/binding inventory is not exhaustive")
    for key in ("native_runs", "claims", "native_claim_bindings"):
        if before[key] != after[key]:
            raise RuntimeError("completed replay changed native inventory or project turn claims")


def _verify_tree(observer: httpx.Client, project_id: str, root_id: str, *, baseline_run_ids: set[str]) -> dict:
    listing = _content(_tool(observer, "list_runs", {"project_id": project_id,
        "root_run_id": root_id, "limit": 20}))
    rows = listing.get("items")
    if not isinstance(rows, list) or listing.get("next_cursor") is not None:
        raise RuntimeError("Q1 tree did not fit in one bounded observer page")
    if len(rows) != 3:
        raise RuntimeError("Q1 project snapshot does not contain exactly A→B→C")
    by_id = {row.get("run_id"): row for row in rows}
    if len(by_id) != 3 or root_id not in by_id:
        raise RuntimeError("Q1 tree contains duplicate or missing logical run IDs")
    root = by_id[root_id]
    if (root.get("project_id") != project_id or root.get("parent_run_id") is not None
            or root.get("root_run_id") != root_id or root.get("origin") != "root_submit"):
        raise RuntimeError("root lineage does not match the isolated root submission")
    children = [row for row in rows if row.get("run_id") != root_id]
    if any(row.get("project_id") != project_id or row.get("root_run_id") != root_id
           or row.get("origin") != "agent_spawn" for row in children):
        raise RuntimeError("child lineage escaped its isolated project/root")
    by_parent = {}
    for row in children:
        by_parent.setdefault(row.get("parent_run_id"), []).append(row)
    if len(by_parent.get(root_id, [])) != 1:
        raise RuntimeError("root does not have exactly one native child")
    child_b = by_parent[root_id][0]
    if len(by_parent.get(child_b.get("run_id"), [])) != 1:
        raise RuntimeError("B does not have exactly one native child C")
    child_c = by_parent[child_b["run_id"]][0]
    if set(by_id) != {root_id, child_b["run_id"], child_c["run_id"]}:
        raise RuntimeError("unexpected descendant exists in the root tree")
    if (not root.get("native_run_id") or root.get("native_parent_run_id") is not None
            or child_b.get("native_parent_run_id") != root.get("native_run_id")
            or not child_b.get("native_run_id")
            or child_c.get("native_parent_run_id") != child_b.get("native_run_id")
            or not child_c.get("native_run_id")):
        raise RuntimeError("native Hatchet A→B→C parent bindings do not match logical lineage")
    if any(row.get("domain_state") != "succeeded" for row in rows):
        raise RuntimeError("one or more Q1 tree nodes did not finish successfully")
    if _project_run_ids(observer, project_id) - baseline_run_ids != set(by_id):
        raise RuntimeError("Q1 admission created an unexpected or duplicate root outside its tree")
    return {"root": root, "B": child_b, "C": child_c}


def _verify_receipts(observer: httpx.Client, project_id: str, nodes: dict[str, dict]) -> dict:
    expected_turns = {"root": {0, 1}, "B": {0, 1}, "C": {0}}
    per_run = {}
    intervals = []
    claim_bindings = []
    for label, row in nodes.items():
        run_id = row["run_id"]
        attempts = _metrics_for(observer, project_id, run_id)
        if len(attempts) != len(expected_turns[label]):
            raise RuntimeError(f"{label} attempt count does not equal its deterministic turn count")
        parsed = []
        for attempt in attempts:
            if (attempt.get("run_id") != run_id or attempt.get("provider_kind") != "fixture"
                    or attempt.get("provider_started") is not True
                    or attempt.get("effective_route_verified") is not True
                    or not attempt.get("receipt_hash")):
                raise RuntimeError(f"{label} attempt lacks fixture claim/route/receipt evidence")
            receipt = _receipt_for_attempt(observer, run_id, attempt["receipt_hash"])
            metadata = receipt.get("execution_metadata", {})
            if metadata.get("fixture_turn") not in expected_turns[label]:
                raise RuntimeError(f"{label} receipt has an unexpected fixture turn number")
            claim_bindings.append({"run_id": run_id, "turn": metadata["fixture_turn"],
                                   "attempt_id": attempt["attempt_id"], "receipt_hash": attempt["receipt_hash"]})
            start = datetime.fromisoformat(metadata["fixture_started_at"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(metadata["fixture_finished_at"].replace("Z", "+00:00"))
            if (start.tzinfo is None or end.tzinfo is None or end <= start
                    or type(metadata.get("fixture_duration_seconds")) not in (int, float)
                    or metadata["fixture_duration_seconds"] <= 0):
                raise RuntimeError("fixture attempt interval evidence is malformed")
            if (metadata.get("provider_process_supervised") is not True
                    or metadata.get("termination_confirmed") is not True
                    or metadata.get("provider_exit_code") != 0):
                raise RuntimeError("fixture child process cleanup evidence is incomplete")
            intervals.append((start, end, run_id, metadata["fixture_turn"]))
            parsed.append((metadata["fixture_turn"], receipt, attempt["receipt_hash"]))
        turns = [turn for turn, _, _ in parsed]
        if set(turns) != expected_turns[label] or len(turns) != len(set(turns)):
            raise RuntimeError(f"{label} has duplicate or missing executed-turn claims")
        per_run[label] = {turn: (receipt, digest) for turn, receipt, digest in parsed}
        final_digest = per_run[label][max(per_run[label])][1]
        if not HEX64.fullmatch(nodes[label].get("receipt_hash") or "") or nodes[label]["receipt_hash"] != final_digest:
            raise RuntimeError(f"{label} status does not identify its verified final-turn receipt")
    intervals.sort(key=lambda item: item[0])
    if any(current[0] < prior[1] for prior, current in zip(intervals, intervals[1:])):
        raise RuntimeError("fixture provider subprocess intervals overlap")

    for parent_label, child_label in (("root", "B"), ("B", "C")):
        parent_turn = per_run[parent_label][1][0]
        child_final_hash = nodes[child_label]["receipt_hash"]
        refs = parent_turn.get("structured_result", {}).get("result_refs")
        if refs != [{"run_id": nodes[child_label]["run_id"], "digest": child_final_hash}]:
            raise RuntimeError(f"{parent_label} continuation lacks its exact child receipt digest reference")
    for label, expected_name in (("root", "A"), ("B", "B"), ("C", "C")):
        final_turn = max(per_run[label])
        if per_run[label][final_turn][0].get("result") != f"Fixture node {expected_name} completed":
            raise RuntimeError(f"{label} receipt does not identify its fixed A→B→C fixture node")
    expected_claims = {}
    for label, node in nodes.items():
        run_id = node["run_id"]
        expected_claims[run_id] = {
            turn: ("complete", digest)
            for turn, (_receipt, digest) in per_run[label].items()
        }
    export_path = Path(_env("AUTONOMY_Q1_CLAIM_EXPORT_FILE"))
    _verify_claim_rows(export_path, project_id=project_id,
                       root_id=nodes["root"]["run_id"], expected=expected_claims)
    return {"attempts": len(intervals), "intervals": len(intervals),
            "receipt_hashes": [nodes[label]["receipt_hash"] for label in nodes],
            "raw_claim_rows": sum(len(turns) for turns in expected_claims.values()),
            "claim_bindings": sorted(claim_bindings, key=lambda row: (row["run_id"], row["turn"]))}


def _unknown_disposition(observer: httpx.Client, project_id: str, operator: httpx.Client,
                         persona: str, repository: str, branch: str, revision: str) -> dict:
    task = _task(str(uuid.uuid4()), "Q1 fixture unknown-after-launch", repository, branch, revision)
    key = "q1-unknown-" + str(uuid.uuid4())
    intent_path = Path(_env("AUTONOMY_Q1_EVIDENCE_FILE")).with_name(
        Path(_env("AUTONOMY_Q1_EVIDENCE_FILE")).name + ".unknown.json")
    baseline_run_ids = _project_run_ids(observer, project_id)
    unknown_intent = {"schema": "q1-fixture-unknown-admission-v1", "project_id": project_id,
        "persona": persona, "request_key": key, "task": task,
        "state": "prepared", "run_id": None,
        "created_at": datetime.now(timezone.utc).isoformat()}
    _atomic_json(intent_path, unknown_intent, exclusive=True)
    unknown_intent["state"] = "submitting"
    _atomic_json(intent_path, unknown_intent)
    response = _content(_tool(operator, "submit_task", {"project_id": project_id,
        "persona": persona, "task": task, "request_key": key}))
    run_id = response.get("run_id")
    if not isinstance(run_id, str):
        raise RuntimeError("unknown-disposition fixture admission returned no run ID")
    unknown_intent.update(state="submitted", run_id=run_id)
    _atomic_json(intent_path, unknown_intent)
    deadline = time.monotonic() + 180
    status = _wait_state(observer, run_id, {"uncertain"}, deadline)
    tree = _content(_tool(observer, "list_runs", {"project_id": project_id,
        "root_run_id": run_id, "limit": 20})).get("items")
    if not isinstance(tree, list) or len(tree) != 1 or tree[0].get("run_id") != run_id:
        raise RuntimeError("unknown-disposition stimulus created an unexpected descendant")
    attempts = _metrics_for(observer, project_id, run_id)
    if (len(attempts) != 1 or attempts[0].get("provider_kind") != "fixture"
            or attempts[0].get("provider_started") is not True
            or attempts[0].get("receipt_hash") is not None):
        raise RuntimeError("unknown disposition did not preserve exactly one unreceipted fixture launch claim")
    failure = status.get("failure") or {}
    if failure.get("code") != "native_failure_cleanup_unknown":
        raise RuntimeError("gateway did not report the unknown post-launch cleanup disposition")
    replay = _content(_tool(operator,"submit_task",{"project_id":project_id,"persona":persona,"task":task,"request_key":key}))
    if replay.get("run_id") != run_id or len(_metrics_for(observer,project_id,run_id)) != 1:
        raise RuntimeError("unknown post-launch replay created another run or attempt")
    if _project_run_ids(observer,project_id) - baseline_run_ids != {run_id}:
        raise RuntimeError("unknown post-launch admission created an orphan or duplicate root")
    export_path = Path(_env("AUTONOMY_Q1_UNKNOWN_CLAIM_EXPORT_FILE"))
    _verify_claim_rows(export_path, project_id=project_id, root_id=run_id,
        expected={run_id: {0: ("launched", None)}})
    return {"run_id": run_id, "state": "uncertain", "provider_claims": 1}


def main() -> int:
    if _env("AUTONOMY_Q1_FIXTURE_ONLY") != "1":
        raise RuntimeError("set AUTONOMY_Q1_FIXTURE_ONLY=1 for the isolated Q1 fixture driver")
    base = _env("AUTONOMY_MCP_URL")
    verify = _env("AUTONOMY_PILOT_TLS_CA_FILE")
    project_id = _env("AUTONOMY_PILOT_PROJECT_ID")
    operator_token = _env("AUTONOMY_OPERATOR_TOKEN")
    observer_token = _env("AUTONOMY_OBSERVER_TOKEN")
    persona = os.environ.get("AUTONOMY_Q1_FIXTURE_PERSONA", "trace")
    repository = _env("AUTONOMY_FIXTURE_REPOSITORY")
    branch = _env("AUTONOMY_FIXTURE_BRANCH")
    revision = _env("AUTONOMY_FIXTURE_SHA")
    evidence_path = Path(_env("AUTONOMY_Q1_EVIDENCE_FILE"))
    claim_export_path = Path(_env("AUTONOMY_Q1_CLAIM_EXPORT_FILE"))
    unknown_export_path = Path(_env("AUTONOMY_Q1_UNKNOWN_CLAIM_EXPORT_FILE"))
    restart_unit = _env("AUTONOMY_Q1_RESTART_UNIT")
    if restart_unit not in RESTART_UNITS:
        raise RuntimeError("AUTONOMY_Q1_RESTART_UNIT must name a fixed new Q1 fixture unit")
    if operator_token == observer_token:
        raise RuntimeError("commissioner and read-only observer credentials must be distinct")
    if not HEX40.fullmatch(revision):
        raise RuntimeError("fixture source revision must be a full lowercase commit SHA")
    unknown_intent_path = evidence_path.with_name(evidence_path.name + ".unknown.json")
    if any(path.exists() for path in (evidence_path, unknown_intent_path,
                                      claim_export_path, unknown_export_path)):
        raise RuntimeError("Q1 evidence/export path already exists; use fresh paths for a fresh run")

    worker_baseline = _wait_worker_baseline(evidence_path, project_id=project_id)

    root_task_id = _canonical_task_id(os.environ.get("AUTONOMY_Q1_ROOT_TASK_ID"))
    task = _task(root_task_id, "Q1 fixture node A", repository, branch, revision)
    request_key = "q1-root-" + str(uuid.uuid4())
    journal = {"schema": "q1-fixture-admission-v1", "project_id": project_id,
        "persona": persona, "request_key": request_key, "task": task,
        "state": "prepared", "run_id": None,
        "created_at": datetime.now(timezone.utc).isoformat()}
    _atomic_json(evidence_path, journal, exclusive=True)

    submit_transport = DropFirstSubmitAck(verify)
    with httpx.Client(base_url=base.rstrip("/"), verify=verify, timeout=15,
                      headers={"Authorization": "Bearer " + operator_token,
                               "Accept": "application/json"},
                      transport=submit_transport, trust_env=False) as operator:
        tools = _rpc(operator, "tools/list").get("tools", [])
        if not MANDATORY_TOOLS <= {tool.get("name") for tool in tools}:
            raise RuntimeError("isolated endpoint tools/list lacks a mandatory Q1 commissioning tool")
        baseline_run_ids = _project_run_ids(operator, project_id)
        journal["baseline_run_ids"] = sorted(baseline_run_ids)
        journal["state"] = "submitting"
        _atomic_json(evidence_path, journal)
        root_response = _submit_with_lost_ack(operator, project_id, persona, task, request_key)
        root_id = root_response.get("run_id")
        if not isinstance(root_id, str):
            raise RuntimeError("same-key Q1 submit replay returned no run ID")
        journal.update(state="submitted", run_id=root_id,
                       submit_replay_same_run=True)
        _atomic_json(evidence_path, journal)
        changed = dict(task)
        changed["objective"] = "Q1 fixture changed payload must conflict"
        conflict = _tool(operator, "submit_task", {"project_id": project_id,
            "persona": persona, "request_key": request_key, "task": changed}, allow_error=True)
        error = conflict.get("structuredContent", {}).get("error", {})
        if not conflict.get("isError") or error.get("code") != "conflict":
            raise RuntimeError("changed payload with the same idempotency key did not return typed conflict")

    if not submit_transport.dropped:
        raise RuntimeError("controlled root ACK loss was not observed")

    with httpx.Client(base_url=base.rstrip("/"), verify=verify, timeout=15,
                      headers={"Authorization": "Bearer " + observer_token,
                               "Accept": "application/json"}, trust_env=False) as observer:
        evicted_wait = _wait_evicted_c(observer, project_id, root_id,
                                       time.monotonic() + 150)
        worker_slots = _request_and_wait_slot_snapshot(evidence_path,
            project_id=project_id, root_id=root_id,
            logical_runs={"A": root_id, "B": evicted_wait["B_run_id"],
                          "C": evicted_wait["C_run_id"]},
            native_runs={"A": evicted_wait["A_native_run_id"],
                         "B": evicted_wait["B_native_run_id"],
                         "C": evicted_wait["C_native_run_id"]})
        _call_restart_hook(restart_unit)
        _wait_state(observer, root_id, {"succeeded"}, time.monotonic() + 180)
        nodes = _verify_tree(observer, project_id, root_id, baseline_run_ids=baseline_run_ids)
        receipt_proof = _verify_receipts(observer, project_id, nodes)
        root_result = _content(_tool(observer, "get_result", {"run_id": root_id}))
        if root_result.get("receipt_hash") != nodes["root"].get("receipt_hash"):
            raise RuntimeError("root result digest differs from its final lineage receipt")
        replay_before = _request_replay_inventory(evidence_path, "before", project_id, root_id)
        project_before = _project_run_ids(observer, project_id)
        with _operator_client(base, verify, operator_token) as operator:
            replay = _content(_tool(operator, "submit_task", {"project_id": project_id,
                "persona": persona, "request_key": request_key, "task": task}))
            if replay.get("run_id") != root_id:
                raise RuntimeError("completed same-key replay returned a different logical root")
            replay_result = _content(_tool(observer, "get_result", {"run_id": root_id}))
            if replay_result.get("receipt_hash") != root_result["receipt_hash"] or len(_metrics_for(observer, project_id, root_id)) != 2:
                raise RuntimeError("completed replay changed receipt or executed another root turn")
            replay_after = _request_replay_inventory(evidence_path, "after", project_id, root_id)
            _assert_replay_unchanged(replay_before, replay_after, nodes, receipt_proof["claim_bindings"])
            _assert_selective_restart(worker_slots.get("worker_processes", {}), replay_after.get("worker_processes", {}))
            if _project_run_ids(observer, project_id) != project_before:
                raise RuntimeError("completed replay changed the full project run inventory")
            replay_nodes = _verify_tree(observer, project_id, root_id, baseline_run_ids=baseline_run_ids)
            if _verify_receipts(observer, project_id, replay_nodes) != receipt_proof:
                raise RuntimeError("completed replay changed any tree claim or receipt")
            unknown = _unknown_disposition(observer, project_id, operator,
                persona, repository, branch, revision)

    result = {"qualification": "Q1 deterministic fixture only", "result": "pass",
        "root_run_id": root_id,
        "native_run_ids": {key: value.get("native_run_id") for key, value in nodes.items()},
        "lineage_count": len(nodes), "receipt_proof": receipt_proof,
        "worker_slots_baseline": worker_baseline,
        "worker_slots_during_wait": worker_slots,
        "evicted_wait": evicted_wait, "restart_unit": restart_unit, "changed_payload_conflict": True,
        "same_key_replay_same_run": True, "stable_root_receipt_hash": root_result["receipt_hash"],
        "replay_inventory": {"before": replay_before, "after": replay_after},
        "unknown_disposition": unknown,
        "evidence_file": str(evidence_path)}
    journal.update(state="complete", qualification=result)
    _atomic_json(evidence_path, journal)
    print(json.dumps(result, sort_keys=True))
    return 0


def _operator_client(base: str, verify: str, token: str) -> httpx.Client:
    """Fresh commissioning transport for the independent unknown stimulus."""
    return httpx.Client(base_url=base.rstrip("/"), verify=verify, timeout=15,
        headers={"Authorization": "Bearer " + token, "Accept": "application/json"},
        trust_env=False)


if __name__ == "__main__":
    raise SystemExit(main())
