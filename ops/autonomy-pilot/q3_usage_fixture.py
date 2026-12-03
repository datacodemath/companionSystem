"""Q3 recorded usage qualification against the private pilot application DB.

Run without arguments for the plan. An authorized VPS operator may supply
--qualify, a fresh --project-id, and both reviewed release pins. The existing
pilot app environment supplies the Unix-socket DSN. The fixture records
synthetic historical attempts and suppresses their outbox rows before commit.
It loads no engine client, provider runtime, or task worker.
"""

from __future__ import annotations

import argparse
import base64
from collections import defaultdict
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
from itertools import permutations
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
from uuid import UUID, uuid4


DIMENSIONS = ("task_id", "project_id", "model", "provider")
MEASURES = ("tokens_in", "tokens_out", "cost_usd")
QUOTA_FIELDS = ("quota_bucket", "unit", "window_start", "window_end", "reason")
APP_ROOT = Path(__file__).resolve().parents[2]
PILOT_SOCKET = "/var/lib/autonomy-v1/postgres-socket"
SOURCE = "recorded-q3-fixture"
WINDOW = {"quota_bucket": "X", "unit": "requests", "window_start": "2026-12-01T00:00:00Z",
          "window_end": "2026-12-08T00:00:00Z"}
UNKNOWN_BUCKET = dict.fromkeys(WINDOW)


class QualificationError(RuntimeError):
    """An acceptance check failed with a message safe to emit."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise QualificationError(message)


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _known(value: int | str) -> dict:
    return {"value": value, "unavailable": False, "source": SOURCE}


def _missing(reason: str) -> dict:
    return {"value": None, "unavailable": True, "reason": reason}


def _stimuli() -> dict:
    return {
        "A": {"tokens_in": _known(10), "tokens_out": _known(4), "cost_usd": _known("0.02000000"),
              "quota": [{**WINDOW, "consumed": _known("2")}]},
        "B": {"tokens_in": _known(5), "tokens_out": _missing("incomplete"),
              "cost_usd": _missing("price_unknown"),
              "quota": [{**UNKNOWN_BUCKET, "consumed": _missing("provider_omitted")}]},
        "quota": {"tokens_in": _known(0), "tokens_out": _known(0), "cost_usd": _known("0.00000000"),
                  "quota": [{**WINDOW, "consumed": value} for value in (
                      _known("0"), _missing("reset_crossed"), _missing("shared_window"))]},
    }


def _summary(values: list[dict], *, integer: bool) -> dict:
    present = [value["value"] for value in values if value["unavailable"] is False]
    _require(sum(value["unavailable"] is True and value["value"] is None for value in values)
             == len(values) - len(present), "raw metric has invalid availability")
    if integer:
        _require(all(type(value) is int and value >= 0 for value in present),
                 "raw token metric has invalid integer value")
        subtotal = sum(present)
    else:
        _require(all(isinstance(value, str) for value in present), "raw decimal lost its string representation")
        subtotal = format(sum((Decimal(value) for value in present), Decimal(0)), "f")
    missing_count = len(values) - len(present)
    return {"observed_subtotal": subtotal, "available_count": len(present),
            "unavailable_count": missing_count, "complete": missing_count == 0,
            "total": None if missing_count else subtotal}


def recompute_groups(rows: list[dict], dimensions: tuple[str, ...]) -> list[dict]:
    """Independently recompute from persisted rows without the service aggregator."""
    _require(len({row["invocation_id"] for row in rows}) == len(rows), "duplicate persisted invocation ID")
    grouped = defaultdict(list)
    for row in rows:
        grouped[tuple(row[field] for field in dimensions)].append(row)
    groups = []
    for key, calls in grouped.items():
        quota = defaultdict(list)
        for call in calls:
            for entry in call["quota"]:
                cell = entry["consumed"]
                identity = tuple(entry[field] for field in QUOTA_FIELDS[:-1])
                quota[(*identity, cell.get("reason"))].append(cell)
        metrics = {field: _summary([call[field] for call in calls], integer=field != "cost_usd")
                   for field in MEASURES}
        metrics["quota"] = [{**dict(zip(QUOTA_FIELDS, entry)), **_summary(values, integer=False)}
                            for entry, values in quota.items()]
        metrics["invocations"] = len(calls)
        groups.append({"key": dict(zip(dimensions, key)), "metrics": metrics})
    return _ordered_groups(groups)


def _ordered_groups(groups: list[dict]) -> list[dict]:
    return sorted(({**group, "metrics": {**group["metrics"],
        "quota": sorted(group["metrics"]["quota"], key=_json_bytes)}} for group in groups), key=_json_bytes)


def _check_fixture_totals(base: list[dict], supplemental: list[dict]) -> dict:
    _require(len(base) == 2 and len(supplemental) == 1, "unexpected raw Q3 invocation counts")
    baseline = recompute_groups(base, ())[0]["metrics"]
    _require(baseline["tokens_in"] == _total(15, 2, 0), "Q3 input token total differs")
    _require(baseline["tokens_out"] == _total(4, 1, 1), "Q3 output token completeness differs")
    _require(baseline["cost_usd"] == _total("0.02000000", 1, 1), "Q3 cost completeness differs")
    _require(baseline["quota"] == _quota_rows([
        {**WINDOW, "reason": None, **_total("2", 1, 0)},
        {**UNKNOWN_BUCKET, "reason": "provider_omitted", **_total("0", 0, 1)},
    ]), "Q3 observed quota and unknown bucket differ")
    extra = recompute_groups(supplemental, ())[0]["metrics"]
    _require(all(extra[field] == _total(0, 1, 0) for field in MEASURES[:2])
             and extra["cost_usd"] == _total("0.00000000", 1, 0), "Q3 real zero measures were lost")
    _require(extra["quota"] == _quota_rows([
        {**WINDOW, "reason": None, **_total("0", 1, 0)},
        {**WINDOW, "reason": "reset_crossed", **_total("0", 0, 1)},
        {**WINDOW, "reason": "shared_window", **_total("0", 0, 1)},
    ]), "Q3 reset and shared-window reasons or real zero quota were lost")
    return {"baseline": baseline, "supplemental": extra}


def _quota_rows(values: list[dict]) -> list[dict]:
    return sorted(values, key=_json_bytes)


def _total(subtotal: int | str, known: int, missing: int) -> dict:
    return {"observed_subtotal": subtotal, "available_count": known, "unavailable_count": missing,
            "complete": missing == 0, "total": None if missing else subtotal}


def _release_pins(gateway_pin: str, task_pin: str) -> dict:
    _require(os.environ.get("AUTONOMY_PILOT_ENVIRONMENT") == "pilot", "the private pilot environment is required")
    _require(APP_ROOT.is_relative_to(Path("/opt/autonomy/releases")) and APP_ROOT.name == "app",
             "run from an exact private pilot release")
    executor = APP_ROOT.parent / "source/task-system"
    _require(Path(os.environ.get("AUTONOMY_EXECUTOR_SOURCE", "")).resolve() == executor,
             "executor source differs from the private release")
    manifest = json.loads((APP_ROOT.parent / "release.json").read_bytes())
    _require(manifest.get("gateway_pin") == gateway_pin and manifest.get("task_pin") == task_pin,
             "release manifest differs from the requested pins")
    archive = manifest.get("archive_sha256", "")
    _require(isinstance(archive, str) and re.fullmatch(r"[a-f0-9]{64}", archive) is not None,
             "release archive digest is missing")
    return {"gateway_pin": gateway_pin, "task_pin": task_pin, "archive_sha256": archive,
            "requirements_lock_sha256": _sha((Path(__file__).parent / "requirements.lock").read_bytes())}


@contextmanager
def _connection(*, read_only: bool = False):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
    from psycopg.rows import dict_row

    dsn = os.environ.get("AUTONOMY_DB_APP_URL")
    _require(bool(dsn), "the private pilot app connection is required")
    params = conninfo_to_dict(dsn)
    _require(params.get("host") == PILOT_SOCKET and params.get("dbname") == "autonomy"
             and params.get("user") == "autonomy_app" and bool(params.get("password"))
             and not any(params.get(key) for key in ("hostaddr", "service"))
             and not any(os.environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE")),
             "the connection does not name the pilot app role and Unix socket")
    with psycopg.connect(host=PILOT_SOCKET, port=5432, dbname="autonomy", user="autonomy_app",
                         password=params["password"], row_factory=dict_row, connect_timeout=5,
                         options="-c statement_timeout=5000 -c lock_timeout=1500") as conn:
        if read_only:
            conn.read_only = True
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        row = conn.execute("""SELECT current_database() AS database, current_user AS role,
            session_user AS login, inet_server_addr() IS NULL AS via_socket""").fetchone()
        _require(row == {"database": "autonomy", "role": "autonomy_app", "login": "autonomy_app",
                         "via_socket": True}, "connected application database identity differs")
        yield conn


def _submit_fixture(service, conn, task_model, project_id: str, principal: str, model: str, name: str) -> dict:
    task = task_model(task_id=str(uuid4()), objective=f"Recorded Q3 fixture {name}",
        repository="https://q3-fixture.invalid/no-repository", branch="no-provider", model=model,
        hydration_mode="conversation", reasoning_effort="medium", deliverable="Recorded usage fixture",
        acceptance_criteria=["Verify persisted usage and grouping."], allowed_actions=[])
    run = service.submit_task(principal, project_id, "q3-fixture", task, name, 1)
    suppressed = conn.execute("""UPDATE autonomy_outbox SET state='suppressed'
        WHERE kind='root_run' AND entity_id=%s AND state='pending' AND attempts=0
          AND payload->>'project_id'=%s AND payload->>'task_id'=%s RETURNING id""",
        (run["run_id"], project_id, task.task_id)).fetchone()
    _require(suppressed is not None, "fixture root outbox could not be suppressed before commit")
    return run


def _recorded_receipt(run: dict, model: str, name: str, attempt_no: int, now: datetime) -> tuple[dict, str, dict, bytes]:
    attempt_id = str(uuid4())
    session = f"q3-recorded-{attempt_id}"
    status = "failed" if name == "B" else "done"
    evidence = {"session_id": session, "model": model, "fixture": name, "source": SOURCE}
    evidence_hash = _sha(_json_bytes(evidence))
    call = {"invocation_id": f"{run['project_id']}:q3:{name}", "provider": "openai", "model": model,
            "observed_at": now.isoformat(), **_stimuli()[name], "evidence_hash": evidence_hash,
            "source": SOURCE, "price_version": "recorded-q3" if name in {"A", "quota"} else None}
    raw = _json_bytes({"contract_version": "1.0", "execution_id": attempt_id,
        "input_sha256": _sha(_json_bytes(run)), "status": "failed" if status == "failed" else "completed",
        "session_id": session, "result": "Synthetic Q3 recorded usage fixture", "structured_result": None,
        "task_outcome": status, "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
        "result_is_partial": False, "error": {"code": "recorded_failure"} if status == "failed" else None,
        "execution_metadata": {"receipt_state": "terminal", "receipt_persisted": True, "provider_kind": "fixture",
            "recorded_usage_fixture": True, "autonomy_usage": [call], "usage_evidence": {evidence_hash: evidence}},
        "requested_session_id": session, "observed_session_id": session})
    attempt = {"attempt_id": attempt_id, "run_id": run["run_id"], "attempt_no": attempt_no, "turn": 0,
        "observed_profile": "q3-fixture", "hydration_mode": "conversation", "started_at": now,
        "provider_session_id": session, "effective_route": f"{model}/medium", "effective_route_verified": True,
        "provider_started": True, "provider_kind": "fixture", "cleanup_state": "clean"}
    return attempt, status, call, raw


def _append_fixture(service, conn, run: dict, model: str, name: str, attempt_no: int) -> dict:
    now = datetime.now(timezone.utc)
    attempt, status, call, raw = _recorded_receipt(run, model, name, attempt_no, now)
    attempt_id = attempt["attempt_id"]
    digest = _sha(raw)
    service.start_attempt(attempt)
    service.finish_attempt(attempt_id, finished_at=now, cleanup_state="clean", receipt_hash=digest, domain_status=status)
    # These are historical fixture bytes. The live finish callback requires a
    # supervised provider launch, so store the bytes without creating a launch claim.
    stored = conn.execute("""INSERT INTO autonomy_attempt_receipts(attempt_id,run_id,receipt_hash,body)
        SELECT a.attempt_id,r.run_id,%s,%s FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id)
        WHERE a.attempt_id=%s AND a.provider_kind='fixture' AND a.receipt_hash=%s
          AND r.run_id=%s AND r.project_id=%s RETURNING attempt_id""",
        (digest, raw, attempt_id, digest, run["run_id"], run["project_id"])).fetchone()
    _require(stored is not None, "synthetic receipt could not be bound to the fixture attempt")
    binding = {key: run[key] for key in ("run_id", "task_id", "project_id")}
    binding.update(attempt_id=attempt_id, receipt_hash=digest)
    body = base64.b64encode(raw).decode("ascii")
    service.append_attempt_usage(binding, [call], receipt_hash=digest, receipt_body_b64=body)
    if name == "A":
        service.append_attempt_usage(binding, [call], receipt_hash=digest, receipt_body_b64=body)
    return {**binding, "attempt_no": attempt_no, "domain_status": status, "invocation_id": call["invocation_id"],
            "evidence_hash": call["evidence_hash"], "receipt_body_b64": body}


def _write_fixture(service, conn, task_model, project_id: str, principal: str) -> dict:
    models = ("q3-recorded-main", "q3-recorded-quota")
    route = {"default_model": models[0], "default_reasoning_effort": "medium",
             "allowed_routes": [{"model": model, "reasoning_effort": "medium"} for model in models]}
    service.seed_project(project_id, "pilot", "Recorded Q3 metrics only", {"fixture": SOURCE}, route_policy=route)
    service.grant_project(principal, project_id, ["submit", "metrics"], ["q3-fixture"])
    base = _submit_fixture(service, conn, task_model, project_id, principal, models[0], "baseline")
    extra = _submit_fixture(service, conn, task_model, project_id, principal, models[1], "quota")
    receipts = {"A": _append_fixture(service, conn, base, models[0], "A", 1),
                "B": _append_fixture(service, conn, base, models[0], "B", 2),
                "quota": _append_fixture(service, conn, extra, models[1], "quota", 1)}
    for run in (base, extra):
        row = conn.execute("""UPDATE autonomy_runs SET admission_closed=true, state='failed', finished_at=now()
            WHERE run_id=%s AND project_id=%s AND task_id=%s AND state='accepted' AND native_run_id IS NULL
            RETURNING run_id""", (run["run_id"], project_id, run["task_id"])).fetchone()
        _require(row is not None, "synthetic root could not be terminally fenced before commit")
    return receipts


def _read_fixture(service, conn, project_id: str, principal: str, receipts: dict) -> dict:
    rows = conn.execute("""SELECT invocation_id,attempt_id::text,run_id::text,task_id,project_id,model,provider,
        tokens_in,tokens_out,cost_usd,quota,evidence_hash,receipt_hash,source,price_version FROM autonomy_usage
        WHERE project_id=%s ORDER BY invocation_id""", (project_id,)).fetchall()
    indexed = {row["invocation_id"]: row for row in rows}
    _require(len(rows) == len(indexed) == 3, "unexpected number of persisted Q3 invocations")
    for name, receipt in receipts.items():
        attempt = conn.execute("""SELECT a.attempt_no,a.domain_status,a.provider_kind,a.provider_pid,
            a.cleanup_state,a.effective_route_verified,r.state,r.admission_closed,r.native_run_id,
            o.state AS outbox_state,o.attempts AS dispatch_attempts,ar.receipt_hash,ar.body,
            NOT EXISTS (SELECT 1 FROM autonomy_turn_admissions claim WHERE claim.run_id=r.run_id) AS no_launch_claim
            FROM autonomy_attempts a JOIN autonomy_runs r USING(run_id)
            JOIN autonomy_attempt_receipts ar USING(attempt_id,run_id)
            JOIN autonomy_outbox o ON o.kind='root_run' AND o.entity_id=r.run_id::text
            WHERE a.attempt_id=%s AND r.project_id=%s AND r.task_id=%s""",
            (receipt["attempt_id"], project_id, receipt["task_id"])).fetchone()
        _require(attempt is not None and attempt["attempt_no"] == receipt["attempt_no"]
                 and attempt["domain_status"] == receipt["domain_status"] and attempt["provider_kind"] == "fixture"
                 and attempt["provider_pid"] is None and attempt["native_run_id"] is None
                 and attempt["effective_route_verified"] is True and attempt["cleanup_state"] == "clean"
                 and attempt["state"] == "failed" and attempt["admission_closed"] is True
                 and attempt["outbox_state"] == "suppressed" and attempt["dispatch_attempts"] == 0
                 and attempt["no_launch_claim"] is True,
                 "fixture attempt, terminal fence or suppressed outbox differs")
        raw = base64.b64decode(receipt["receipt_body_b64"], validate=True)
        _require(bytes(attempt["body"]) == raw and attempt["receipt_hash"] == _sha(raw) == receipt["receipt_hash"],
                 "persisted raw receipt bytes or digest differ")
        row = indexed.get(receipt["invocation_id"])
        keys = ("attempt_id", "run_id", "task_id", "project_id", "evidence_hash", "receipt_hash")
        _require(row is not None and all(row[key] == receipt[key] for key in keys), "persisted usage binding differs")
        recorded = json.loads(raw)["execution_metadata"]["autonomy_usage"][0]
        _require(all(row[key] == recorded[key] for key in ("model", "provider", "source", "price_version")),
                 "persisted usage provenance differs from the fixture receipt")
        _require(all(row[key] == value for key, value in _stimuli()[name].items()), "persisted fixture measures differ")

    baseline = [indexed[receipts[name]["invocation_id"]] for name in ("A", "B")]
    supplemental = [indexed[receipts["quota"]["invocation_id"]]]
    _require(baseline[0]["run_id"] == baseline[1]["run_id"] and baseline[0]["task_id"] == baseline[1]["task_id"],
             "A and B do not share the same logical task")
    totals = _check_fixture_totals(baseline, supplemental)
    for part, selected in (("baseline", baseline), ("supplemental", supplemental)):
        aggregate = service.get_metrics(principal, project_id=project_id, run_id=selected[0]["run_id"], group_by=[])
        _require(_ordered_groups(aggregate["groups"]) == [{"key": {}, "metrics": totals[part]}],
                 "run-scoped service totals differ from the Q3 gate")
    group_checks = []
    for size in range(len(DIMENSIONS) + 1):
        for dimensions in permutations(DIMENSIONS, size):
            actual = _ordered_groups(service.get_metrics(principal, project_id=project_id,
                                                         group_by=list(dimensions))["groups"])
            _require(actual == recompute_groups(rows, dimensions), "service grouping differs from raw-row recomputation")
            group_checks.append({"group_by": list(dimensions), "groups": len(actual), "sha256": _sha(_json_bytes(actual))})
    return {"raw_usage_rows": rows, "totals": totals, "group_checks": group_checks}


def _qualify(project_id: str, pins: dict) -> dict:
    sys.path.insert(0, str(APP_ROOT))
    from profile_os.autonomy_pilot import _canonical_models
    from profile_os.autonomy_store import PostgresAutonomyService

    task_model, _ = _canonical_models()
    principal = f"q3-recorded:{project_id}"
    with _connection() as conn:
        service = PostgresAutonomyService(lambda: nullcontext(conn), canonical_task_model=task_model)
        receipts = _write_fixture(service, conn, task_model, project_id, principal)
    with _connection(read_only=True) as conn:
        service = PostgresAutonomyService(lambda: nullcontext(conn), canonical_task_model=task_model)
        evidence = _read_fixture(service, conn, project_id, principal, receipts)
    return {"qualification": "Q3 recorded usage fixture", "result": "pass", "project_id": project_id,
            "provider_kind": "fixture", "actual_provider_starts": 0, "native_starts": 0,
            "receipt_bindings": receipts, "pins": pins, **evidence}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="show the plan without connecting to PostgreSQL (default)")
    mode.add_argument("--qualify", action="store_true", help="run the recorded qualification against the authorized pilot app DB")
    parser.add_argument("--project-id", type=UUID, help="fresh isolated metrics project UUID")
    parser.add_argument("--gateway-pin")
    parser.add_argument("--task-pin")
    args = parser.parse_args(argv)
    if not args.qualify:
        print(_json_bytes({"qualification": "Q3 recorded usage fixture", "result": "dry_run",
                           "database_connected": False, "stimuli": _stimuli(), "group_dimensions": DIMENSIONS}).decode())
        return 0
    if args.project_id is None or any(not re.fullmatch(r"[a-f0-9]{40}", pin or "")
                                      for pin in (args.gateway_pin, args.task_pin)):
        parser.error("--qualify requires a fresh --project-id and full --gateway-pin and --task-pin")
    project_id = str(args.project_id)
    try:
        result = _qualify(project_id, _release_pins(args.gateway_pin, args.task_pin))
    except QualificationError as exc:
        result = {"result": "failed", "project_id": project_id, "check": str(exc)}
    except Exception as exc:
        # Exception messages from database/connection failures can expose configuration.
        result = {"result": "failed", "project_id": project_id, "error_type": type(exc).__name__}
    print(_json_bytes(result).decode())
    return 0 if result["result"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
