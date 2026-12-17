"""Offline C3 paired regression across real gateway, pinned worker, and trusted executor.

Exercises the signed publication and revocation contract using:
- Real PostgresAutonomyService + install_worker_routes + WorkerGatewayClient
  backed by an isolated PostgreSQL schema and ephemeral Ed25519 keys.
- Pinned worker (d657ba97dadb4f4c45236abc8a984f6e8dcf6dd3) and pinned trusted
  executor (250feff71befe0ac3e97a3c3a04b121f71d55801) staged in an isolated
  paired directory.
- Fake Codex provider, fake Podman fixture, and local bare Git remote only.

No live service, production data, real owner key, or paid provider is used.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row

from profile_os.autonomy_commission import (
    Commission,
    PRIVATE_BROKER_URL,
    signing_bytes,
)
from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_store import PostgresAutonomyService
from profile_os.autonomy_worker_http import (
    PARAMETERS,
    WorkerGatewayClient,
    WorkerGrant,
    install_worker_routes,
)

PINNED_WORKER_COMMIT = "d657ba97dadb4f4c45236abc8a984f6e8dcf6dd3"
PINNED_TRUSTED_EXECUTOR_COMMIT = "250feff71befe0ac3e97a3c3a04b121f71d55801"
TRUSTED_EXECUTOR_FILES = (
    "autonomy_repo_publication.py",
    "codex_container_execution.py",
    "codex_container_supervisor.py",
    "codex_executor_service.py",
)
DEFAULT_BASE = Path("/home/agent/work/c3-combined-paired-regression")


def _git(directory: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(directory), *args],
        text=True,
    ).strip()


def _resolve_pinned_repos() -> tuple[Path, Path]:
    worker_repo = Path(os.environ.get("C3_WORKER_REPO", str(DEFAULT_BASE / "worker")))
    trusted_repo = Path(
        os.environ.get("C3_TRUSTED_EXECUTOR_REPO", str(DEFAULT_BASE / "trusted-executor"))
    )
    if not (worker_repo / ".git").exists() or not (trusted_repo / ".git").exists():
        pytest.skip("C3_WORKER_REPO / C3_TRUSTED_EXECUTOR_REPO not available")
    worker_head = _git(worker_repo, "rev-parse", "HEAD")
    trusted_head = _git(trusted_repo, "rev-parse", "HEAD")
    assert worker_head == PINNED_WORKER_COMMIT, (
        f"Expected pinned worker {PINNED_WORKER_COMMIT}, got {worker_head}"
    )
    assert trusted_head == PINNED_TRUSTED_EXECUTOR_COMMIT, (
        f"Expected pinned trusted executor {PINNED_TRUSTED_EXECUTOR_COMMIT}, got {trusted_head}"
    )
    for repo in (worker_repo, trusted_repo):
        assert not _git(repo, "status", "--porcelain", "--untracked-files=no"), repo
    return worker_repo, trusted_repo


@pytest.fixture(scope="module")
def paired_modules(tmp_path_factory):
    worker_repo, trusted_repo = _resolve_pinned_repos()
    pair_dir = tmp_path_factory.mktemp("c3-paired-tree")
    tracked = subprocess.check_output(
        ["git", "-C", str(worker_repo), "ls-files", "-z"]
    ).decode().split("\0")
    for name in filter(None, tracked):
        dst = pair_dir / name
        dst.parent.mkdir(parents=True, exist_ok=True)
        if not dst.exists():
            dst.symlink_to(worker_repo / name)
    for name in TRUSTED_EXECUTOR_FILES:
        dst = pair_dir / name
        if dst.is_symlink() or dst.exists():
            dst.unlink()
        dst.symlink_to(trusted_repo / name)

    pair_str = str(pair_dir)
    vendor_str = str(pair_dir / "vendor" / "task-system-executor")
    sys.path.insert(0, vendor_str)
    sys.path.insert(0, pair_str)
    try:
        spec = importlib.util.spec_from_file_location(
            "c3_paired_worker_wiring",
            pair_dir / "test_live_codex_worker_wiring.py",
        )
        wiring = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(wiring)
        from paired_worker_preflight import bind_worker_preflight
        bind_worker_preflight(wiring, worker_repo, trusted_repo)
        import autonomy_repo_publication
        import codex_container_execution
        import io_models

        yield SimpleNamespace(
            pair_dir=pair_dir,
            wiring=wiring,
            autonomy_repo_publication=autonomy_repo_publication,
            codex_container_execution=codex_container_execution,
            io_models=io_models,
        )
    finally:
        for entry in (pair_str, vendor_str):
            if entry in sys.path:
                sys.path.remove(entry)


@pytest.fixture
def pg_gateway(paired_modules, monkeypatch):
    dsn = os.environ.get("AUTONOMY_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("AUTONOMY_TEST_DATABASE_URL is not configured")
    schema = "autonomy_c3_pair_" + uuid.uuid4().hex
    with psycopg.connect(dsn, row_factory=dict_row, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')

    def connect():
        conn = psycopg.connect(dsn, row_factory=dict_row)
        conn.execute(f'SET search_path TO "{schema}"')
        return conn

    io_models = paired_modules.io_models
    svc = PostgresAutonomyService(
        connect,
        canonical_task_model=io_models.TaskInput,
        canonical_output_model=io_models.TaskOutput,
        fixture_receipts_allowed=True,
        turn_capability_verifier=lambda principal, parent, cap: (
            {"capability_id": "cap-1", "turn_id": 0}
            if cap == "signed-parent-token"
            else None
        ),
    )
    svc.bootstrap()
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "offline-c3-pair-fixture-key")
    monkeypatch.setattr(
        "profile_os.autonomy_store.load_public_companion_catalog",
        lambda: {
            "items": [
                {"id": "coordinator", "display_name": "Coordinator", "lane": "test"},
                {"id": "limo", "display_name": "Limo", "lane": "test"},
            ]
        },
    )
    try:
        yield svc, connect, schema
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


def _sign_commission(data: dict, key: Ed25519PrivateKey) -> dict:
    approval = Commission.model_validate(data)
    return {
        "commission": deepcopy(data),
        "signature": base64.b64encode(key.sign(signing_bytes(approval))).decode(),
    }


def _make_worker_client(app: FastAPI, token: str, task_model) -> tuple[WorkerGatewayClient, TestClient]:
    test_client = TestClient(app)

    def dispatch(request: httpx.Request) -> httpx.Response:
        resp = test_client.request(
            request.method,
            request.url.path,
            content=request.content,
            headers=dict(request.headers),
        )
        return httpx.Response(
            status_code=resp.status_code,
            headers=resp.headers,
            content=resp.content,
            request=request,
        )

    client = WorkerGatewayClient(
        "https://gateway.example.invalid",
        token,
        canonical_task_model=task_model,
        transport=httpx.MockTransport(dispatch),
    )
    return client, test_client


@pytest.mark.parametrize(
    "variant",
    ["authorized", "revoked_before_admission", "admitted_before_revocation"],
)
def test_c3_signed_publication_and_revocation_across_real_gateway(
    paired_modules,
    pg_gateway,
    tmp_path,
    monkeypatch,
    variant,
):
    svc, connect, _ = pg_gateway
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
            "Offline C3 paired regression",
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
            task_id=f"c3-root-{variant}",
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
            "version": "autonomy-commission-v1",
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
                    "delegates_to": ["limo"],
                },
                "limo": {
                    **engineer_route,
                    "engineering": True,
                    "delegates_to": [],
                },
            },
        }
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
            task_id=f"c3-child-{variant}",
            parent_id=root_task.task_id,
            objective="Update fixture and test it",
            repository=repository,
            branch="main",
            base_commit=remote_commit,
            allowed_actions=["engineering"],
            deliverable="Updated fixture",
            acceptance_criteria=["A test runs"],
            time_limit_minutes=1,
            model="gpt-6-luna",
            reasoning_effort="low",
        )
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
                if token == "worker-c3-token"
                else None
            ),
        )
        gateway, test_client = _make_worker_client(app, "worker-c3-token", TaskInput)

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
        if variant in {"revoked_before_admission", "admitted_before_revocation"}:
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
            return publish_handler(workspace, **kwargs)

        def push_probe(directory, *args, **kwargs):
            nonlocal root_revoked
            if args[0] != "push":
                return original_git(directory, *args, **kwargs)
            pushes.append(args)
            assert variant != "revoked_before_admission"
            assert len(admission_calls) == 1
            result = original_git(directory, *args, **kwargs)
            if variant == "admitted_before_revocation":
                svc.cancel_run("owner", root_id, "durable revoke after push")
                root_revoked = True
                # Simulate lost push response after the remote accepted the push.
                raise subprocess.TimeoutExpired("git push", 1)
            return result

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
            "subprocess.run(['/usr/bin/python3', str(workspace / 'fixture.py')], check=True)\n"
            f"Path({str(root / 'test-ran')!r}).touch()\n"
        )
        report = paired_modules.codex_container_execution.FAKE_PROVIDER.replace(
            '["fake provider"]', '["python3 fixture.py exited 0"]'
        )
        monkeypatch.setattr("codex_container_execution.FAKE_PROVIDER", commands + report)

        result = runner(value, loaded_task, profile, context)
        receipt_files = list((root / "receipts").rglob("turn-0.execution.json"))
        assert len(receipt_files) == 1
        receipt = json.loads(receipt_files[0].read_text())
        metadata = receipt["execution_metadata"]

        assert len(admission_calls) == 1
        assert admission_calls[0]["attempt_id"] == context.attempt_id
        assert (
            admission_calls[0]["repository"],
            admission_calls[0]["branch"],
            admission_calls[0]["base_commit"],
        ) == (repository, "main", remote_commit)

        if variant == "revoked_before_admission":
            assert root_revoked is True
            assert result.output.status == TaskStatus.FAILED
            assert metadata["publication"]["status"] == "rejected"
            assert (
                metadata["publication"]["candidate_commit"]
                == admission_calls[0]["candidate_commit"]
            )
            assert not pushes
            assert not remote_verifications
            assert _git(remote, "rev-parse", "refs/heads/main") == remote_commit
            with connect() as conn:
                row = conn.execute(
                    "SELECT admission_closed FROM autonomy_runs WHERE run_id=%s",
                    (child_id,),
                ).fetchone()
                assert row["admission_closed"] is True
        else:
            assert len(pushes) == 1
            assert result.output.status == TaskStatus.DONE
            commit = _git(remote, "rev-parse", "refs/heads/main")
            publication = metadata["publication"]
            assert publication["status"] == "verified"
            assert publication["commit"] == publication["verification"]["sha"] == commit
            assert remote_verifications == [commit]
            assert _git(remote, "rev-parse", f"{commit}^") == remote_commit
            assert _git(remote, "show", f"{commit}:fixture.py") == "assert 2 + 2 == 4"
            assert any(
                ev.verified and ev.reference.endswith("/" + commit)
                for ev in result.output.evidence
            )
            # One-time admission check against the real gateway: a second
            # publication request for the same attempt must be rejected.
            with pytest.raises(GatewayError):
                original_authorize(
                    context.attempt_id, repository, "main", remote_commit, commit
                )
            if variant == "admitted_before_revocation":
                assert root_revoked is True
            else:
                runner.publish_terminal(value, result, context)

        assert _git(source, "rev-parse", "HEAD") == live_env["revision"]
        gateway.close()
        test_client.close()
    finally:
        try:
            next(env_gen)
        except StopIteration:
            pass
