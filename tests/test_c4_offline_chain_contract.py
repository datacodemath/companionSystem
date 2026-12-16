"""C4 signed three-tier contract with a synthetic engine and provider."""

import asyncio
import base64
import hashlib
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import FastAPI

from profile_os.autonomy_commission import PRIVATE_BROKER_URL
from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_worker_http import PARAMETERS, WorkerGrant, install_worker_routes
from test_c3_paired_real_gateway_offline import (
    _make_worker_client,
    _sign_commission,
    paired_modules,
    pg_gateway,
)

PROJECT = "offline-c4"
ROLES = {
    "manager": ("gpt-6-sol", "medium", ["sol-low"], False),
    "sol-low": ("gpt-6-sol", "low", ["luna"], False),
    "luna": ("gpt-6-luna", "low", [], True),
}


def route(role):
    model, effort, _, _ = ROLES[role]
    return {"model": model, "reasoning_effort": effort}


def denied(code, operation, *args, **kwargs):
    with pytest.raises(GatewayError) as error:
        operation(*args, **kwargs)
    assert error.value.code == code


def test_c4_three_tier_signed_chain(paired_modules, pg_gateway, monkeypatch):
    from autonomy_hatchet import CoordinatorInput, TurnResult, build_coordinator
    from autonomy_live_factory import trusted_runtime_packet
    from autonomy_worker_runtime import AttemptLifecycle, TurnContextLoader

    svc, connect, _ = pg_gateway
    svc.fixture_receipts_allowed = False
    svc.verify_turn_capability = svc._verify_turn_capability
    Input = paired_modules.io_models.TaskInput
    Output = paired_modules.io_models.TaskOutput
    key = Ed25519PrivateKey.generate()
    policy = {
        "default_model": "gpt-6-sol",
        "default_reasoning_effort": "low",
        "allowed_routes": [route(role) for role in ROLES],
        "profile_modes": dict.fromkeys(ROLES, "workbench"),
        "commission_owner_public_key": base64.b64encode(
            key.public_key().public_bytes_raw()
        ).decode(),
    }
    monkeypatch.setattr("profile_os.autonomy_store.load_public_companion_catalog", lambda: {
        "items": [{"id": role, "display_name": role, "lane": "test"} for role in ROLES],
    })
    svc.seed_project(PROJECT, "isolated", "Synthetic C4 chain", {}, route_policy=policy)
    svc.grant_project("owner", PROJECT, ["submit", "spawn", "read"], list(ROLES))
    root = Input(
        task_id="synthetic-manager", objective="Verify the synthetic contract",
        repository="datacodemath/offline-c4-fixture", branch="work/synthetic",
        base_commit="a" * 40, constraints=["stay on the pinned target"],
        allowed_actions=["spawn_subtask"], time_limit_minutes=10,
        deliverable="Synthetic result", acceptance_criteria=["Return evidence"],
        **route("manager"),
    )
    deadline = (datetime.now(timezone.utc) + timedelta(minutes=8)).strftime("%Y-%m-%dT%H:%M:%SZ")
    commission = {
        "version": "autonomy-commission-v1", "project_id": PROJECT,
        "environment": "isolated", "project_version": 1, "root_persona": "manager",
        "root_task": root.model_dump(mode="json"), "deadline_utc": deadline,
        "max_tasks": 3, "max_provider_turns": 5,
        "roles": {role: {**route(role), "delegates_to": children, "engineering": engineering}
                  for role, (_, _, children, engineering) in ROLES.items()},
    }

    def submit(request, approval=None, task=root):
        return svc.submit_task("owner", PROJECT, "manager", task, request, 1, approval=approval)

    approval = _sign_commission(commission, key)
    denied("forbidden", submit, "unsigned")
    denied("forbidden", submit, "tampered", approval, root.model_copy(update={"branch": "main"}))
    root_id = submit("signed", approval)["run_id"]
    assert submit("signed", approval)["run_id"] == root_id
    app = FastAPI()
    install_worker_routes(
        app, service=svc, settings=None,
        grants={("isolated", "c4"): WorkerGrant(
            "isolated", "owner", frozenset({PROJECT}),
            frozenset(PARAMETERS.keys() - {"authorize_engineering_publication"}),
        )},
        canonical_task_model=Input, canonical_output_model=Output,
        binding_matcher=lambda _, token: (
            SimpleNamespace(route="isolated", worker_id="c4") if token == "c4-worker-fixture" else None
        ),
    )
    gateway, http = _make_worker_client(app, "c4-worker-fixture", Input)
    loader = TurnContextLoader(gateway, PRIVATE_BROKER_URL)
    native_proofs = {}
    svc.native_adapter = SimpleNamespace(
        verify_root_native_identity=lambda *, logical_run_id, native_run_id: native_proofs[native_run_id],
        verify_child_native_identity=lambda *, logical_run_id, native_run_id, native_parent_run_id:
            native_proofs[native_run_id],
    )
    observed = []
    terminal = {}
    target = (root.repository, root.branch, root.base_commit, "b" * 40)

    class Workflow:
        def durable_task(self, **_):
            def register(handler):
                self.handler = handler
                return handler
            return register

        async def aio_run(self, input, child_key=None):
            assert child_key == input.run_id
            return {"coordinate": await run_coordinator(input)}

    class Binding:
        async def aio_run(self, input, child_key=None):
            assert child_key == f"{input.run_id}:native-binding"
            if input.native_parent_run_id is None:
                return gateway.bind_root_native(input.run_id, input.native_run_id)
            return gateway.bind_child_native(input.run_id, input.native_run_id, input.native_parent_run_id)

    def state(run_id):
        with connect() as conn:
            return conn.execute(
                "SELECT state FROM autonomy_runs WHERE run_id=%s", (run_id,),
            ).fetchone()["state"]

    def child_input(task, role):
        return root.model_copy(update={
            "task_id": f"synthetic-{role}", "parent_id": task.task_id,
            "constraints": [*task.constraints, f"delegated by {task.task_id}"],
            "time_limit_minutes": task.time_limit_minutes - 1,
            "allowed_actions": ["engineering"] if role == "luna" else ["spawn_subtask"],
            **route(role),
        })

    class Activity:
        async def aio_run(self, input, child_key=None):
            return self.execute(input)

        def execute(self, value):
            context = SimpleNamespace(
                task_run_id=f"activity-{value.run_id}-{value.turn}",
                parent_workflow_run_id=f"native-{value.run_id}",
            )
            task, role, bound = loader(value, context)
            _, _, children, engineering = ROLES[role]
            packet = bound.authorized_packet
            assert packet["commission"]["engineering"] is engineering
            assert list(packet["commission"]["child_routes"]) == children
            assert bound.requested_route == route(role)
            if value.turn:
                assert len(value.result_refs) == 1
                child = packet["joined_results"][0]
                assert child["persona"] == children[0]
                assert child["digest"] == terminal[children[0]]
                assert child["output"]["status"] == "done"
                forged = value.model_copy(update={"result_refs": [
                    value.result_refs[0].model_copy(update={"digest": "f" * 64}),
                ]})
                denied("forbidden", loader, forged, context)

            assert trusted_runtime_packet(packet, value, bound.trusted)["commission"]["engineering"] is engineering
            if role == "manager" and not value.turn:
                forged_packet = {**packet, "commission": {**packet["commission"], "engineering": True}}
                with pytest.raises(ValueError, match="trusted runtime boundary"):
                    trusted_runtime_packet(forged_packet, value, bound.trusted)

            attempt = AttemptLifecycle(gateway, bound.trusted, value, provider_kind="fixture")
            activity = attempt.start()
            aid = activity.attempt_id
            session = activity.broker_session_nonce
            pid = 8100 + len(observed)
            attempt("hydrated", {"attempt_id": aid, "hydration_proof": {"source": "synthetic C4"}})
            attempt("launch_authorized", {"attempt_id": aid})
            attempt("provider_started", {"attempt_id": aid, "provider_pid": pid, "supervised": True})
            if role == "manager" and not value.turn:
                denied("forbidden", gateway.record_effective_route, aid, session_id=session,
                       **route("luna"), proof={"runtime_routes": [route("luna")]})
            attempt("session_observed", {
                "attempt_id": aid, "provider_session_id": session, "runtime_routes": [route(role)],
                "effective_route_verified": True,
            })
            assert state(value.run_id) == "running"
            with connect() as conn:
                active = conn.execute(
                    "SELECT attempt_id FROM autonomy_turn_admissions WHERE state='launched'",
                ).fetchall()
                assert [str(row["attempt_id"]) for row in active] == [aid]

            direct = http.post("/autonomy-worker/authorize_engineering_publication",
                               json={"arguments": {}},
                               headers={"Authorization": f"Bearer {activity.broker_token}"})
            assert direct.status_code == 403
            if engineering:
                denied("forbidden", gateway.authorize_engineering_publication,
                       aid, root.repository, "main", *target[2:])
                assert gateway.authorize_engineering_publication(aid, *target) == {"admitted": True}
                denied("conflict", gateway.authorize_engineering_publication, aid, *target)
            else:
                denied("forbidden", gateway.authorize_engineering_publication, aid, *target)

            status = "done"
            if children and not value.turn:
                next_role = children[0]
                child = child_input(task, next_role)

                def spawn(persona, proposal, request):
                    return svc.spawn_subtask(
                        "owner", value.run_id, persona, proposal, [], request,
                        activity.broker_token, caller_session_id=session,
                    )

                denied("forbidden", spawn, next_role, child.model_copy(update={"branch": "main"}), "branch")
                substituted_model = "gpt-6-sol" if next_role == "luna" else "gpt-6-luna"
                denied("forbidden", spawn, next_role, child.model_copy(update={"model": substituted_model}), "route")
                if role == "manager":
                    denied("forbidden", spawn, "luna", child_input(task, "luna"), "skip-sol")
                    denied("forbidden", spawn, next_role, child.model_copy(update={"allowed_actions": ["engineering"]}), "sol-write")
                else:
                    denied("forbidden", spawn, next_role, child.model_copy(update={
                        "time_limit_minutes": task.time_limit_minutes + 1,
                    }), "parent-duration")
                    denied("forbidden", spawn, next_role, child.model_copy(update={"constraints": root.constraints}), "parent-constraint")
                result = spawn(next_role, child, f"delegate-{role}")
                assert spawn(next_role, child, f"delegate-{role}") == result
                child_run = result["run_id"]
                register_proof(child_run, child.task_id, value.run_id)
                denied("conflict", gateway.bind_child_native,
                       child_run, f"native-{child_run}", f"native-{value.run_id}")
                if role == "sol-low":
                    denied("budget_exhausted", spawn, next_role,
                           child.model_copy(update={"task_id": "extra-luna"}), "task-ceiling")
                status = "partial"

            output = Output.model_validate_json(json.dumps({
                "task_id": task.task_id, "status": status,
                "summary": f"Synthetic {role} turn {value.turn}",
                "remaining_work": "Join the direct child's receipt" if status == "partial" else None,
                "evidence": [{"description": "Synthetic turn observation", "reference": f"fixture://{aid}",
                              "verified": True}] if status == "done" else [],
            }))
            receipt = {
                "contract_version": "1.0", "execution_id": str(uuid4()), "input_sha256": "a" * 64,
                "status": "completed", "session_id": session, "result": output.summary,
                "structured_result": None, "task_outcome": status,
                "result_validation": {"status": "not_requested", "schema_sha256": None, "errors": []},
                "result_is_partial": status == "partial", "error": None,
                "execution_metadata": {
                    "receipt_state": "terminal", "receipt_persisted": True, "provider_started": True,
                    "provider_process_supervised": True, "provider_process_id": pid,
                    "provider_exit_code": 0, "termination_confirmed": True,
                },
                "requested_session_id": session, "observed_session_id": session,
            }
            raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
            digest = hashlib.sha256(raw).hexdigest()
            encoded = base64.b64encode(raw).decode()
            gateway.finish_provider_attempt(
                aid, disposition="complete", receipt_hash=digest, receipt_body_b64=encoded,
                finished_at=datetime.now(timezone.utc).isoformat(), cleanup_state="reaped",
                domain_status=paired_modules.io_models.TaskStatus(status),
            )
            committed = gateway.commit_turn(value, task, output, digest)["children"]
            assert len(committed) == (1 if status == "partial" else 0)
            if status == "partial":
                assert state(value.run_id) == "waiting"
                assert svc.authenticate_turn_token(activity.broker_token) is None
            else:
                denied("indeterminate", loader, value, context)
                if role == "manager":
                    extra = value.model_copy(update={"turn": value.turn + 1, "result_refs": []})
                    extra_context = SimpleNamespace(
                        task_run_id=f"activity-{value.run_id}-{extra.turn}",
                        parent_workflow_run_id=context.parent_workflow_run_id,
                    )
                    _, _, extra_bound = loader(extra, extra_context)
                    denied("budget_exhausted", AttemptLifecycle(
                        gateway, extra_bound.trusted, extra, provider_kind="fixture",
                    ).start)
                assert gateway.commit_result(
                    value.run_id, output, receipt, [], receipt_body_b64=encoded,
                ) == digest
                assert state(value.run_id) == "succeeded"
                terminal[role] = digest
            replay = loader(value, context).result
            assert replay.receipt_ref == digest
            assert [item.model_dump(mode="json") for item in replay.children] == committed
            denied("indeterminate", loader, value, SimpleNamespace(
                task_run_id=context.task_run_id + "-forged",
                parent_workflow_run_id=context.parent_workflow_run_id,
            ))

            observed.append((role, value.turn, value.run_id, aid, digest))
            return TurnResult.model_validate(
                {"status": status, "receipt_ref": digest, "children": committed}, strict=False,
            ).model_dump(mode="json")

    def register_proof(run_id, task_id, parent_run_id):
        native_proofs[f"native-{run_id}"] = {
            "run_id": run_id, "root_run_id": root_id, "parent_run_id": parent_run_id,
            "project_id": PROJECT, "task_id": task_id,
        }

    workflow = build_coordinator(
        SimpleNamespace(workflow=lambda **_: Workflow()), Activity(), Binding(), bind_roots=True,
    )

    async def run_coordinator(value):
        return await workflow.handler(value, SimpleNamespace(
            workflow_run_id=f"native-{value.run_id}", _supports_durable_eviction=True,
            parent_workflow_run_id=(f"native-{value.parent_run_id}" if value.parent_run_id else None),
        ))

    try:
        register_proof(root_id, root.task_id, None)
        with http:
            final = asyncio.run(run_coordinator(CoordinatorInput(
                project_id=PROJECT, task_id=root.task_id, run_id=root_id,
                root_run_id=root_id, deadline_at=deadline,
            )))
        assert final["status"] == "done" and final["receipt_ref"] == terminal["manager"]
        assert [(role, turn) for role, turn, *_ in observed] == [
            ("manager", 0), ("sol-low", 0), ("luna", 0), ("sol-low", 1), ("manager", 1),
        ]
        with connect() as conn:
            assert conn.execute("SELECT turns_used FROM autonomy_root_budgets").fetchone()["turns_used"] == 5
            assert conn.execute("SELECT count(*) AS n FROM autonomy_turn_admissions").fetchone()["n"] == 5
            assert conn.execute("SELECT count(*) AS n FROM autonomy_attempt_receipts").fetchone()["n"] == 5
            assert conn.execute("SELECT count(*) AS n FROM autonomy_turn_result_refs").fetchone()["n"] == 2
            assert conn.execute(
                "SELECT count(*) AS n FROM autonomy_engineering_publication_admissions",
            ).fetchone()["n"] == 1
            for role, turn, run_id, attempt_id, digest in observed:
                row = conn.execute(
                    """SELECT a.effective_route, a.cleanup_state, a.native_activity_id, raw.body
                       FROM autonomy_attempts a JOIN autonomy_attempt_receipts raw USING (attempt_id)
                       WHERE a.attempt_id=%s AND a.run_id=%s AND a.turn=%s""",
                    (attempt_id, run_id, turn),
                ).fetchone()
                assert row["native_activity_id"] == f"activity-{run_id}-{turn}"
                assert row["effective_route"] == "/".join(route(role).values())
                assert row["cleanup_state"] == "reaped"
                assert hashlib.sha256(bytes(row["body"])).hexdigest() == digest
                print(f"{role} turn={turn} run={run_id} activity={row['native_activity_id']} "
                      f"attempt={attempt_id} route={row['effective_route']} receipt={digest}")
    finally:
        gateway.close()
        http.close()


@pytest.mark.parametrize("role", ["manager", "sol-low"])
def test_c4_coordinator_workspace_mount_is_read_only(paired_modules, tmp_path, monkeypatch, role):
    """Check the real worker/executor mount request at the fake Podman boundary."""
    wiring = paired_modules.wiring
    monkeypatch.chdir(paired_modules.pair_dir)
    env = wiring.live_env.__wrapped__(tmp_path)
    fixture = next(env)
    try:
        deadline = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()
        task = paired_modules.io_models.TaskInput(
            task_id=f"mount-{role}", objective="Read isolated source",
            repository="datacodemath/demo-repo", branch="main",
            base_commit=fixture["revision"], allowed_actions=["spawn_subtask"],
            time_limit_minutes=1, deliverable="Synthetic read", acceptance_criteria=["No workspace write"],
            **route(role),
        )
        logical_id = str(uuid4())
        value = wiring.TurnInput(
            project_id=PROJECT, task_id=task.task_id, run_id=logical_id,
            root_run_id=logical_id, deadline_at=deadline, depth=0, turn=0, result_refs=[],
        )
        gateway = wiring._RecordingGateway(task, profile_id=role, deadline_at=deadline)

        class Hydrator:
            def hydrate(self, companion, invocation, op_deadline):
                return {"profile": role}, {
                    "receipt_id": "c4-mount-fixture", "profile_id": role, "mode": "workbench",
                }

        settings = wiring.LiveExecutorSettings.load(fixture["config_path"])
        factory = wiring.build_live_socket_turn_factory(
            settings, wiring.RemoteSettings(fixture["socket_path"], poll_seconds=0.01),
            hydrator_factory=lambda _: Hydrator(), transport=fixture["transport"],
        )
        runner = wiring.BoundRunner(gateway, factory, provider_kind="live", host_admission_remote=True)
        loader = wiring.TurnContextLoader(gateway, fixture["broker_url"])
        loaded, profile, context = loader(value, wiring._FakeHatchetContext())
        result = runner(value, loaded, profile, context)
        assert result.output.status == paired_modules.io_models.TaskStatus.DONE
        mounts = [
            arg for line in (tmp_path / "operations.jsonl").read_text().splitlines()
            for arg in json.loads(line) if ":/workspace:" in arg
        ]
        assert mounts == [f"{tmp_path}/workspaces/{context.attempt_id}/workspace:/workspace:ro"]
        print(f"{role} trusted executor requested /workspace:ro (fake Podman)")
    finally:
        with pytest.raises(StopIteration):
            next(env)
