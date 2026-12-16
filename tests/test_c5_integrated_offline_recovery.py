"""C5 contract coverage against an isolated gateway PostgreSQL schema."""

import base64
import hashlib
import json
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_store import PostgresAutonomyService
from test_autonomy_commission import example, signed
from test_autonomy_store import admit, service


@pytest.mark.parametrize(
    ("fence", "admission_code", "stop_reason"),
    [
        ("cancel", "conflict", "cancellation"),
        ("deadline", "budget_exhausted", "root_deadline"),
        ("turn_ceiling", "budget_exhausted", None),
    ],
)
def test_fenced_followup_preserves_last_usable_artifact(
    service, fence, admission_code, stop_reason
):
    gateway, connect, _ = service
    prior = admit(gateway, task_id="c5-tested-version")
    body = b"Last tested C5 artifact.\n"
    digest = hashlib.sha256(body).hexdigest()
    receipt_hash = gateway.commit_result(
        prior["run_id"],
        {
            "task_id": prior["task_id"],
            "status": "done",
            "summary": "Fixture version tested and retained.",
            "evidence": [{"description": "Tested artifact", "reference": digest, "verified": True}],
        },
        {"attempt": "synthetic-c5-prior"},
        [{"body": body, "digest": digest, "media_type": "text/plain"}],
    )
    gateway.checkpoint_project(
        "owner", "garden", 1, {"run_id": prior["run_id"]}, [],
        "Review follow-up", "active", [digest], "c5-known-good",
    )

    task, policy, commission, key = example()
    commission.update(project_version=2, max_provider_turns=1)
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_projects SET route_policy=%s WHERE project_id='garden'",
            (json.dumps(policy),),
        )
    gateway.grant_project("owner", "garden", ["submit", "read", "cancel"], ["coordinator"])
    run = gateway.submit_task(
        "owner", "garden", "coordinator", task, "c5-follow-up", 2,
        approval=signed(commission, key),
    )
    run_id = run["run_id"]
    # Seed the running state. The provider observation below uses fixture identifiers.
    with connect() as conn:
        conn.execute("UPDATE autonomy_runs SET state='running' WHERE run_id=%s", (run_id,))
    route = {"model": task.model, "reasoning_effort": task.reasoning_effort}
    attempts = [str(uuid4()), str(uuid4())]
    for turn, attempt_id in enumerate(attempts):
        gateway.start_attempt({
            "attempt_id": attempt_id, "run_id": run_id, "turn": turn, "attempt_no": 1,
            "observed_profile": "coordinator", "profile_mode": "workbench",
            "hydration_mode": "workbench", "sandbox_id": "c5-synthetic",
            "provider_session_id": f"c5-session-{turn}", "requested_route": route,
            "started_at": datetime.now(timezone.utc), "cleanup_state": "prepared",
        })

    first, followup = attempts
    assert gateway.admit_provider_turn(run_id, 0, first)["new"] is True
    gateway.authorize_provider_launch(first)
    gateway.record_provider_pid(first, 12345, supervised=True)
    gateway.record_effective_route(
        first, session_id="c5-session-0", **route, proof={"runtime_routes": [route]},
    )

    # The commission allows review, so the trusted publication RPC denies this exact target.
    with pytest.raises(GatewayError, match="publication target exceeds") as permission:
        gateway.authorize_engineering_publication(
            first, task.repository, task.branch, task.base_commit, "b" * 40,
        )
    assert permission.value.code == "forbidden"

    if fence == "cancel":
        gateway.cancel_run("owner", run_id, "c5-interrupt")
    elif fence == "deadline":
        with connect() as conn:
            conn.execute(
                "UPDATE autonomy_root_budgets SET deadline_at=now()-interval '1 second' "
                "WHERE root_run_id=%s", (run_id,),
            )

    stop = gateway.check_attempt_stop(first)
    assert (stop["stop_requested"], stop["reason"]) == (stop_reason is not None, stop_reason)
    if fence == "turn_ceiling":
        # An unresolved attempt takes precedence over exhaustion. A terminal receipt
        # makes the turn count the deciding fence for the optional next step.
        with pytest.raises(GatewayError) as unresolved:
            gateway.admit_provider_turn(run_id, 1, followup)
        assert unresolved.value.code == "indeterminate"
        receipt = {
            "contract_version": "1.0", "execution_id": str(uuid4()), "input_sha256": "a" * 64,
            "status": "completed", "session_id": "c5-session-0", "result": "Review complete.",
            "structured_result": None, "task_outcome": "done",
            "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
            "result_is_partial": False, "error": None,
            "execution_metadata": {
                "receipt_state": "terminal", "receipt_persisted": True,
                "provider_started": True, "provider_process_supervised": True,
                "provider_process_id": 12345, "provider_exit_code": 0, "termination_confirmed": True,
            },
            "requested_session_id": "c5-session-0", "observed_session_id": "c5-session-0",
        }
        raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
        attempt_receipt_hash = hashlib.sha256(raw).hexdigest()
        gateway.finish_provider_attempt(
            first, disposition="complete", receipt_hash=attempt_receipt_hash,
            receipt_body_b64=base64.b64encode(raw).decode(), finished_at=datetime.now(timezone.utc),
            cleanup_state="reaped", domain_status="completed",
        )
        replay = gateway.admit_provider_turn(run_id, 0, first)
        assert replay["new"] is False and replay["receipt_hash"] == attempt_receipt_hash

    with pytest.raises(GatewayError) as denied:
        gateway.admit_provider_turn(run_id, 1, followup)
    assert denied.value.code == admission_code
    if fence == "turn_ceiling":
        assert "root agent-turn ceiling" in str(denied.value)
    with pytest.raises(GatewayError, match="no root-budget admission") as launch:
        gateway.authorize_provider_launch(followup)
    assert launch.value.code == "forbidden"
    with pytest.raises(GatewayError, match="requires an admitted provider attempt") as publication:
        gateway.authorize_engineering_publication(
            followup, task.repository, task.branch, task.base_commit, "b" * 40,
        )
    assert publication.value.code == "forbidden"

    # Read through a fresh service instance using a separate read-only principal.
    gateway.grant_project("c5-reader", "garden", ["read"], ["coordinator"])
    reader = PostgresAutonomyService(connect)
    latest = reader.get_project("c5-reader", "garden")
    assert latest["version"] == 2 and latest["artifact_refs"] == [digest]
    assert latest["checkpoint"]["run_id"] == prior["run_id"]
    recovered = reader.get_result("c5-reader", latest["checkpoint"]["run_id"], digest)
    assert base64.b64decode(recovered["body_b64"]) == body
    assert reader.get_result("c5-reader", prior["run_id"], None)["receipt_hash"] == receipt_hash

    with connect() as conn:
        admissions = conn.execute(
            "SELECT attempt_id, provider_observed FROM autonomy_turn_admissions WHERE run_id=%s",
            (run_id,),
        ).fetchall()
        assert [(str(row["attempt_id"]), row["provider_observed"]) for row in admissions] == [
            (first, True),
        ]
        assert conn.execute(
            "SELECT count(*) AS n FROM autonomy_engineering_publication_admissions"
        ).fetchone()["n"] == 0
