"""C5 S5 integration using the pinned C3 fake-provider and gateway fixtures."""

import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from types import SimpleNamespace
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import FastAPI
import pytest

from profile_os.autonomy_commission import PRIVATE_BROKER_URL
from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_worker_http import PARAMETERS, WorkerGrant, install_worker_routes
from test_c3_paired_real_gateway_offline import (
    _git, _make_worker_client, _sign_commission, paired_modules, pg_gateway,
)


@pytest.mark.parametrize(
    "variant",
    ["withheld_by_role", "withheld_by_task", "authorized", "revoked_before_admission"],
)
def test_c5_s5_tested_candidate_with_independent_publication(
    paired_modules,
    pg_gateway,
    tmp_path,
    monkeypatch,
    variant,
):
    svc, connect, _ = pg_gateway
    svc.fixture_receipts_allowed = False
    publish_enabled = variant in {"authorized", "revoked_before_admission"}
    role_allows_publication = variant != "withheld_by_role"
    wiring = paired_modules.wiring
    autonomy_repo_publication = paired_modules.autonomy_repo_publication
    io_models = paired_modules.io_models
    TaskInput = io_models.TaskInput
    TaskStatus = io_models.TaskStatus

    # Build isolated live_env from the pinned worker test fixture, pointing its
    # broker_url at the real gateway's PRIVATE_BROKER_URL.
    monkeypatch.chdir(paired_modules.pair_dir)
    env_gen = wiring.live_env.__wrapped__(tmp_path)
    live_env = next(env_gen)
    try:
        root = live_env["tmp_path"]
        project = "project-engineering"
        repository = "datacodemath/demo-repo"
        source = root / "sources/demo-repo"
        helper = root / "trusted-helper.py"
        helper.write_text("# Offline helper fixture\n")
        helper.chmod(0o600)
        config = json.loads(live_env["config_path"].read_text())
        config.update(
            broker_url=PRIVATE_BROKER_URL,
            engineering_projects={project: {"repository": repository, "branch": "main"}},
            github_app_helper=str(helper),
        )
        live_env["config_path"].write_text(json.dumps(config))
        settings = wiring.LiveExecutorSettings.load(live_env["config_path"])
        runtime = live_env["runtime"]
        runtime.broker_url = PRIVATE_BROKER_URL
        runtime.engineering_projects = settings.engineering_projects
        runtime.github_app_helper = settings.github_app_helper

        # Advance local bare remote past the initial source pin to exercise sync.
        upstream = root / "upstream"
        _git(root, "clone", str(source), str(upstream))
        (upstream / "fixture.py").write_text("assert 1 + 1 == 2\n")
        _git(upstream, "add", "fixture.py")
        _git(
            upstream,
            "-c", "user.name=Test",
            "-c", "user.email=test@example.invalid",
            "commit", "-m", "remote update",
        )
        remote_commit = _git(upstream, "rev-parse", "HEAD")
        remote = root / "remote"
        _git(root, "clone", "--bare", str(upstream), str(remote))
        assert remote_commit != live_env["revision"]

        # Seed project with ephemeral Ed25519 owner key and signed commission.
        owner_key = Ed25519PrivateKey.generate()
        now = datetime.now(timezone.utc)
        deadline_dt = now + timedelta(minutes=15)
        deadline_iso = deadline_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        manager_route = {"model": "gpt-6-sol", "reasoning_effort": "low"}
        engineer_route = {"model": "gpt-6-luna", "reasoning_effort": "low"}
        policy = {
            "default_model": "gpt-6-sol",
            "default_reasoning_effort": "low",
            "allowed_routes": [manager_route, engineer_route],
            "profile_modes": {"coordinator": "workbench", "limo": "workbench"},
            "commission_owner_public_key": base64.b64encode(
                owner_key.public_key().public_bytes_raw()
            ).decode(),
        }
        svc.seed_project(
            project,
            "isolated",
            "Offline C5 S5 regression",
            {"goal": "verify signed publication"},
            route_policy=policy,
        )
        svc.grant_project(
            "owner",
            project,
            ["submit", "spawn", "read", "cancel", "checkpoint"],
            ["coordinator", "limo"],
        )

        root_task = TaskInput(
            task_id=f"c5-root-{variant}",
            objective="Coordinate signed engineering turn",
            repository=repository,
            branch="main",
            base_commit=remote_commit,
            allowed_actions=["spawn_subtask"],
            deliverable="Verified fixture update",
            acceptance_criteria=["A test runs"],
            time_limit_minutes=5,
            model="gpt-6-sol",
            reasoning_effort="low",
        )
        commission_data = {
            "version": "autonomy-commission-v2",
            "project_id": project,
            "environment": "isolated",
            "project_version": 1,
            "root_persona": "coordinator",
            "root_task": root_task.model_dump(mode="json"),
            "deadline_utc": deadline_iso,
            "max_tasks": 2,
            "max_provider_turns": 2,
            "roles": {
                "coordinator": {
                    **manager_route,
                    "engineering": False,
                    "publication": False,
                    "delegates_to": ["limo"],
                },
                "limo": {
                    **engineer_route,
                    "engineering": True,
                    "publication": role_allows_publication,
                    "delegates_to": [],
                },
            },
        }
        illegal_root = root_task.model_copy(update={"allowed_actions": ["engineering", "publish_engineering"]})
        illegal_commission = {**commission_data, "root_task": illegal_root.model_dump(mode="json")}
        with pytest.raises(GatewayError, match="role's authority"):
            svc.submit_task("owner", project, "coordinator", illegal_root, "manager-write", 1,
                            approval=_sign_commission(illegal_commission, owner_key))
        approval = _sign_commission(commission_data, owner_key)
        root_accepted = svc.submit_task(
            "owner", project, "coordinator", root_task, f"root-{variant}", 1, approval=approval
        )
        root_id = root_accepted["run_id"]
        hatchet_ctx = wiring._FakeHatchetContext()
        with connect() as conn:
            conn.execute(
                "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
                (f"native-root-{variant}", root_id),
            )

        child_task = TaskInput(
            task_id=f"c5-child-{variant}",
            parent_id=root_task.task_id,
            objective="Update fixture and test it",
            repository=repository,
            branch="main",
            base_commit=remote_commit,
            allowed_actions=["engineering", "publish_engineering"] if publish_enabled else ["engineering"],
            deliverable="Updated fixture",
            acceptance_criteria=["A test runs"],
            time_limit_minutes=1,
            model="gpt-6-luna",
            reasoning_effort="low",
        )
        with pytest.raises(GatewayError, match="route or role"):
            svc.spawn_subtask("owner", root_id, "limo",
                              child_task.model_copy(update={"model": "gpt-6-sol"}),
                              [], "route-substitution", "signed-parent-token")
        with pytest.raises(GatewayError, match="role's authority"):
            svc.spawn_subtask("owner", root_id, "limo",
                              child_task.model_copy(update={"allowed_actions": ["publish_engineering"]}),
                              [], "unauthorized-publish", "signed-parent-token")
        if not role_allows_publication:
            with pytest.raises(GatewayError, match="role's authority"):
                svc.spawn_subtask("owner", root_id, "limo", child_task.model_copy(
                    update={"allowed_actions": ["engineering", "publish_engineering"]}),
                    [], "escalate-publication", "signed-parent-token")
        child_accepted = svc.spawn_subtask(
            "owner", root_id, "limo", child_task, [], f"child-{variant}", "signed-parent-token"
        )
        child_id = child_accepted["run_id"]
        with connect() as conn:
            conn.execute(
                "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
                (hatchet_ctx.parent_workflow_run_id, child_id),
            )

        # Install real gateway worker HTTP RPC routes. Note that
        # authorize_engineering_publication is NOT granted separately; it must
        # work through the existing authorize_provider_launch grant.
        app = FastAPI()
        grant = WorkerGrant(
            "isolated",
            "owner",
            frozenset({project}),
            frozenset(PARAMETERS.keys() - {"authorize_engineering_publication"}),
        )
        install_worker_routes(
            app,
            service=svc,
            settings=None,
            grants={("isolated", "worker-c3"): grant},
            canonical_task_model=TaskInput,
            canonical_output_model=io_models.TaskOutput,
            binding_matcher=lambda _s, token: (
                SimpleNamespace(route="isolated", worker_id="worker-c3")
                if token == "worker-c5-token"
                else None
            ),
        )
        gateway, test_client = _make_worker_client(app, "worker-c5-token", TaskInput)

        # Verify existing permission check: model turn capability cannot call
        # the private worker publication RPC.
        denied = test_client.post(
            "/autonomy-worker/authorize_engineering_publication",
            json={
                "arguments": {
                    "attempt_id": str(uuid.uuid4()),
                    "repository": repository,
                    "branch": "main",
                    "base_commit": remote_commit,
                    "candidate_commit": "b" * 40,
                }
            },
            headers={"Authorization": "Bearer model-turn-capability"},
        )
        assert denied.status_code == 403

        # Track real gateway publication RPC calls and simulate delayed local
        # stop polling for revoked_before_admission so the durable gateway
        # decision itself is what blocks the push.
        admission_calls = []
        original_authorize = gateway.authorize_engineering_publication
        root_revoked = False

        def tracked_admission(attempt_id, repo, branch, base_commit, candidate_commit):
            nonlocal root_revoked
            if variant == "revoked_before_admission" and not root_revoked:
                svc.cancel_run("owner", root_id, "durable revoke before admission")
                root_revoked = True
            admission_calls.append(
                {
                    "attempt_id": attempt_id,
                    "repository": repo,
                    "branch": branch,
                    "base_commit": base_commit,
                    "candidate_commit": candidate_commit,
                }
            )
            return original_authorize(attempt_id, repo, branch, base_commit, candidate_commit)

        gateway.authorize_engineering_publication = tracked_admission
        if variant == "revoked_before_admission":
            # Delayed local stop: executor never sees stop_requested=True before
            # hitting the real gateway publication admission RPC / readback.
            gateway.check_attempt_stop = lambda attempt_id: {"stop_requested": False}

        class Hydrator:
            def hydrate(self, companion, invocation, op_deadline):
                return (
                    {"profile": "limo"},
                    {"receipt_id": "hydration-fixture", "profile_id": "limo", "mode": "workbench"},
                )

        accesses = []
        remote_verifications = []
        pushes = []
        target_handler = autonomy_repo_publication._target
        publish_handler = autonomy_repo_publication.publish_workspace
        original_git = autonomy_repo_publication._git

        def local_transport(repo, branch, commit):
            assert (repo, branch, commit) == (repository, "main", remote_commit)
            _, ref = target_handler(repo, branch, commit)
            return str(remote), ref

        def verify_remote(method, endpoint, *, auth):
            assert (method, endpoint, auth) == (
                "GET",
                f"/repos/{repository}/git/ref/heads/main",
                "Bearer read",
            )
            observed = _git(remote, "rev-parse", "refs/heads/main")
            remote_verifications.append(observed)
            return SimpleNamespace(
                data={"ref": "refs/heads/main", "object": {"type": "commit", "sha": observed}}
            )

        @contextmanager
        def app_access(path, requested_repository, contents):
            assert (path, requested_repository) == (helper, repository)
            accesses.append(contents)
            yield SimpleNamespace(api=SimpleNamespace(request=verify_remote)), contents, None

        def publish(workspace, **kwargs):
            assert not kwargs["cancelled"]()
            assert not list((root / "resources").iterdir())
            assert (root / "test-ran").is_file()
            retained = publish_handler(workspace, **kwargs)
            if not publish_enabled:
                with pytest.raises(GatewayError) as denied:
                    original_authorize(context.attempt_id, repository, "main", remote_commit,
                                       retained["candidate_commit"])
                assert denied.value.code == "forbidden"
            return retained

        def push_probe(directory, *args, **kwargs):
            nonlocal root_revoked
            if args[0] != "push":
                return original_git(directory, *args, **kwargs)
            pushes.append(args)
            assert variant != "revoked_before_admission"
            assert len(admission_calls) == 1
            with pytest.raises(GatewayError) as denied:
                original_authorize(context.attempt_id, repository, "main", remote_commit,
                                   admission_calls[0]["candidate_commit"])
            assert denied.value.code == "conflict"
            return original_git(directory, *args, **kwargs)

        monkeypatch.setattr(autonomy_repo_publication, "_target", local_transport)
        monkeypatch.setattr(autonomy_repo_publication, "_app_access", app_access)
        monkeypatch.setattr(autonomy_repo_publication, "publish_workspace", publish)
        monkeypatch.setattr(autonomy_repo_publication, "_git", push_probe)

        value = wiring.TurnInput(
            project_id=project,
            task_id=child_task.task_id,
            run_id=child_id,
            root_run_id=root_id,
            deadline_at=deadline_iso,
            depth=1,
            turn=0,
            result_refs=[],
        )
        factory = wiring.build_live_socket_turn_factory(
            settings,
            wiring.RemoteSettings(live_env["socket_path"], poll_seconds=0.01),
            hydrator_factory=lambda _: Hydrator(),
            transport=live_env["transport"],
        )
        runner = wiring.BoundRunner(
            gateway, factory, provider_kind="live", host_admission_remote=True
        )
        loader = wiring.TurnContextLoader(gateway, PRIVATE_BROKER_URL)
        loaded_task, profile, context = loader(value, hatchet_ctx)

        workspace = root / "workspaces" / context.attempt_id / "workspace"
        commands = (
            "from pathlib import Path\nimport subprocess\n"
            f"workspace = Path({str(workspace)!r})\n"
            "(workspace / 'fixture.py').write_text('assert 2 + 2 == 4\\n')\n"
            f"subprocess.run(['/usr/bin/python3', '-X', 'pycache_prefix={root / 'build'}', '-m', 'py_compile', str(workspace / 'fixture.py')], check=True)\n"
            "subprocess.run(['/usr/bin/python3', str(workspace / 'fixture.py')], check=True)\n"
            f"Path({str(root / 'test-ran')!r}).touch()\n"
        )
        report = paired_modules.codex_container_execution.FAKE_PROVIDER.replace(
            '["fake provider"]', '["py_compile fixture.py and python3 fixture.py exited 0"]'
        )
        monkeypatch.setattr("codex_container_execution.FAKE_PROVIDER", commands + report)

        result = runner(value, loaded_task, profile, context)
        receipt_files = list((root / "receipts").rglob("turn-0.execution.json"))
        assert len(receipt_files) == 1
        receipt = json.loads(receipt_files[0].read_text())
        metadata = receipt["execution_metadata"]

        publication = metadata["publication"]
        candidate = publication["candidate_commit"]
        artifact = publication["candidate_artifact"]
        patch = base64.b64decode(artifact["body_b64"])
        assert metadata["engineering_contract_version"] == 3
        assert hashlib.sha256(patch).hexdigest() == artifact["digest"]
        assert b"+assert 2 + 2 == 4" in patch
        assert (root / "test-ran").is_file()
        assert list((root / "build").rglob("fixture.cpython-*.pyc"))
        readback = svc.get_result("owner", child_id, artifact["digest"])
        assert base64.b64decode(readback["body_b64"]) == patch
        receipt_readback = svc.get_result("owner", child_id, result.receipt_ref)
        assert base64.b64decode(receipt_readback["body_b64"]) == receipt_files[0].read_bytes()
        assert any(ev.verified and ev.reference == artifact["digest"] for ev in result.output.evidence)
        probe_commit = candidate
        if variant == "authorized":
            assert publication["status"] == "verified"
            assert result.output.status == TaskStatus.DONE
            assert len(pushes) == 1 and len(admission_calls) == 1
            assert remote_verifications == [candidate]
            assert _git(remote, "rev-parse", "refs/heads/main") == candidate
            assert _git(remote, "show", f"{candidate}:fixture.py") == "assert 2 + 2 == 4"
            assert accesses.count("write") == 1
        else:
            assert not pushes and "write" not in accesses and not remote_verifications
            assert _git(remote, "rev-parse", "refs/heads/main") == remote_commit
            if variant == "revoked_before_admission":
                assert root_revoked and len(admission_calls) == 1
                assert publication["status"] == "rejected"
                assert result.output.status == TaskStatus.FAILED
            else:
                assert not admission_calls
                assert publication["status"] == "withheld"
                assert result.output.status == TaskStatus.DONE

        with pytest.raises(GatewayError):
            original_authorize(context.attempt_id, repository, "main", remote_commit, probe_commit)
        with connect() as conn:
            rows = conn.execute("SELECT candidate_commit FROM autonomy_engineering_publication_admissions").fetchall()
            assert [row["candidate_commit"] for row in rows] == ([candidate] if variant == "authorized" else [])
        runner.publish_terminal(value, result, context)
        assert base64.b64decode(svc.get_result("owner", child_id, artifact["digest"])["body_b64"]) == patch
        print(f"S5 {variant}: {publication['status']} candidate={candidate} patch={artifact['digest']} "
              f"receipt={result.receipt_ref} pushes={len(pushes)}")
        assert _git(source, "rev-parse", "HEAD") == live_env["revision"]
        gateway.close()
        test_client.close()
    finally:
        try:
            next(env_gen)
        except StopIteration:
            pass


def test_legacy_commission_signing_bytes_and_scope_are_preserved():
    from profile_os.autonomy_commission import Commission, may_publish, signing_bytes
    from test_autonomy_commission import child_of, example, verify

    root, policy, data, key = example()
    original = b"datacodemath/autonomy/commission/v1\n" + json.dumps(
        data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()
    commission = Commission.model_validate(data)
    assert commission.model_dump(mode="json") == data
    assert signing_bytes(commission) == original
    approval = {"commission": data, "signature": base64.b64encode(key.sign(original)).decode()}
    assert may_publish(verify(root, policy, approval), "builder", child_of(root))


@pytest.mark.parametrize("invalid", ["legacy-extra", "v2-missing", "v2-null", "manager-publish", "v2-nonboolean"])
def test_split_version_rejects_ambiguous_role_grants(invalid):
    from pydantic import ValidationError
    from profile_os.autonomy_commission import Commission
    from test_autonomy_commission import example

    _, _, data, _ = example()
    if invalid == "legacy-extra":
        data["roles"]["builder"]["publication"] = False
    else:
        data["version"] = "autonomy-commission-v2"
        for role in data["roles"].values():
            role["publication"] = False
        if invalid == "v2-missing":
            del data["roles"]["builder"]["publication"]
        elif invalid == "v2-null":
            data["roles"]["builder"]["publication"] = None
        elif invalid == "manager-publish":
            data["roles"]["coordinator"]["publication"] = True
        else:
            data["roles"]["builder"]["publication"] = "false"
    with pytest.raises(ValidationError):
        Commission.model_validate(data)


def test_v2_publication_grant_cannot_be_tampered_after_signing():
    from test_autonomy_commission import example, signed, verify

    root, policy, data, key = example()
    data["version"] = "autonomy-commission-v2"
    for role in data["roles"].values():
        role["publication"] = False
    approval = signed(data, key)
    verify(root, policy, approval)
    approval["commission"]["roles"]["builder"]["publication"] = True
    with pytest.raises(GatewayError, match="signature"):
        verify(root, policy, approval)
