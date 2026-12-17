"""Offline AGY real-gateway lifecycle qualification suite.

Exercises the final AGY worker and trusted AGY adapter against the real
candidate gateway (PostgresAutonomyService + install_worker_routes +
WorkerGatewayClient) backed by an isolated PostgreSQL schema and synthetic
provider responses only:
- Gateway base commit: 203eb5a22f99153ec50bd124f8cf207d44d17100
- Pinned worker / AGY adapter: d657ba97dadb4f4c45236abc8a984f6e8dcf6dd3
- Pinned split trusted Codex executor: 250feff71befe0ac3e97a3c3a04b121f71d55801

Verifies:
1. Authorized AGY route: real gateway admission, truthful requested/effective
   route attribution, durable terminal receipt and retrieval, lease release,
   and zero Codex socket calls.
2. Unobserved model/session identity: never fabricated from requested route;
   fenced closed in durable gateway state with lease release.
3. Denied AGY launch & no silent Codex fallback:
   a. Gateway route policy denial rejects AGY route without Codex substitution.
   b. Gateway cancellation before launch blocks provider start.
   c. Missing AGY socket fails closed (agy_executor_not_configured) with zero
      Codex socket calls.
4. Cancellation & cleanup: active AGY run cancelled via real gateway
   cancel_run terminates process group, releases shared Host Lease Broker slot,
   and records durable cancelled state.
5. Shared Host Lease Broker exclusion: AGY executor and split trusted Codex
   executor sharing one Host Lease Broker cannot overlap; after AGY releases
   the lease, Codex can acquire it cleanly.

No live service, production data, real credentials, or real provider calls.
"""
from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import uuid

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg.rows import dict_row

from profile_os.autonomy_commission import PRIVATE_BROKER_URL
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
DEFAULT_BASE = Path("/home/agent/work/agy-real-gateway-offline-lifecycle")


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
    pair_dir = tmp_path_factory.mktemp("agy-paired-tree")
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
            "agy_paired_worker_wiring",
            pair_dir / "test_live_codex_worker_wiring.py",
        )
        wiring = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(wiring)
        from paired_worker_preflight import bind_worker_preflight
        bind_worker_preflight(wiring, worker_repo, trusted_repo)
        import agy_executor_adapter
        import codex_executor_remote
        import codex_executor_service
        import host_lease_broker
        import io_models

        yield SimpleNamespace(
            pair_dir=pair_dir,
            wiring=wiring,
            agy_executor_adapter=agy_executor_adapter,
            codex_executor_remote=codex_executor_remote,
            codex_executor_service=codex_executor_service,
            host_lease_broker=host_lease_broker,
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
    schema = "autonomy_agy_qual_" + uuid.uuid4().hex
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
    monkeypatch.setenv("AUTONOMY_TURN_CAPABILITY_KEY", "offline-agy-qual-fixture-key")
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


def _make_worker_client(
    app: FastAPI, token: str, task_model
) -> tuple[WorkerGatewayClient, TestClient]:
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


def _install_gateway(svc: PostgresAutonomyService, project: str, io_models):
    app = FastAPI()
    grant = WorkerGrant(
        "isolated",
        "owner",
        frozenset({project}),
        frozenset(PARAMETERS.keys()),
    )
    install_worker_routes(
        app,
        service=svc,
        settings=None,
        grants={("isolated", "worker-agy"): grant},
        canonical_task_model=io_models.TaskInput,
        canonical_output_model=io_models.TaskOutput,
        binding_matcher=lambda _s, token: (
            SimpleNamespace(route="isolated", worker_id="worker-agy")
            if token == "worker-agy-token"
            else None
        ),
    )
    return _make_worker_client(app, "worker-agy-token", io_models.TaskInput)


def _canonical_report_json(
    *, outcome: str = "done", summary: str = "AGY_OK", result: str = "AGY_OK"
) -> str:
    return json.dumps(
        {
            "task_outcome": outcome,
            "summary": summary,
            "result": result,
            "evidence": ["synthetic offline AGY fixture"],
            "blocker": None,
            "remaining_work": None,
            "subtasks": [],
        }
    )


class _FakeHydrator:
    def hydrate(self, companion, invocation, op_deadline):
        return (
            {"profile": "limo"},
            {"receipt_id": "hydration-agy-fixture", "profile_id": "limo", "mode": "workbench"},
        )


class _SpyCodexApi:
    """Records any request sent to the Codex socket so tests prove zero fallback."""

    def __init__(self) -> None:
        self.requests: list[dict] = []

    def handle(self, request: dict) -> dict:
        self.requests.append(request)
        return {"error": {"code": "unexpected_codex_fallback", "message": "Codex must not be called"}}


def _start_socket_server(paired_modules, sock_path: Path, api):
    server = paired_modules.codex_executor_service.Server(sock_path, api)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
    )
    thread.start()
    return server, thread


def _stop_socket_server(server, thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5.0)


def _prepare_live_settings(paired_modules, tmp_path: Path, project: str):
    """Create minimal LiveExecutorSettings for AGY workbench turns."""
    root = tmp_path / "live-root"
    root.mkdir(mode=0o700)
    receipts = root / "receipts"
    workspaces = root / "workspaces"
    source = root / "source-repo"
    auth_home = root / "auth-home"
    receipts.mkdir(mode=0o700)
    workspaces.mkdir(mode=0o700)
    source.mkdir(mode=0o700)
    auth_home.mkdir(mode=0o700)
    (auth_home / "auth.json").write_text('{"tokens": {"access_token": "synthetic-token"}}\n', encoding="utf-8")
    (auth_home / "auth.json").chmod(0o600)
    fake_codex_bin = root / "fake-codex"
    fake_codex_bin.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    fake_codex_bin.chmod(0o700)

    _git(source, "init", "-b", "main")
    _git(source, "remote", "add", "origin", "https://github.com/datacodemath/demo-repo.git")
    (source / "README.md").write_text("offline AGY fixture\n", encoding="utf-8")
    _git(source, "add", "README.md")
    _git(
        source,
        "-c", "user.name=Test",
        "-c", "user.email=test@example.invalid",
        "commit", "-m", "initial",
    )
    commit = _git(source, "rev-parse", "HEAD")

    config_path = root / "live-executor.json"
    config_path.write_text(
        json.dumps(
            {
                "broker_url": PRIVATE_BROKER_URL,
                "receipts_root": str(receipts),
                "workspaces_root": str(workspaces),
                "sources": {
                    "datacodemath/demo-repo": {
                        "main": str(source),
                    }
                },
                "executable": str(fake_codex_bin),
                "authentication_home": str(auth_home),
            }
        ),
        encoding="utf-8",
    )
    config_path.chmod(0o600)
    settings = paired_modules.wiring.LiveExecutorSettings.load(config_path)
    return root, settings, commit


@pytest.fixture
def sock_dir():
    d = Path(tempfile.mkdtemp(prefix="agysock-", dir="/tmp"))
    d.chmod(0o700)
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_agy_authorized_lifecycle_truthful_route_and_durable_receipt(
    paired_modules, pg_gateway, tmp_path, sock_dir
):
    """Authorized AGY route executes through real gateway, records truthful route & durable receipt."""
    svc, connect, _ = pg_gateway
    wiring = paired_modules.wiring
    io_models = paired_modules.io_models
    agy_mod = paired_modules.agy_executor_adapter
    RemoteSettings = paired_modules.codex_executor_remote.RemoteSettings
    Broker = paired_modules.host_lease_broker.Broker

    project = "project-agy-qual"
    root, settings, base_commit = _prepare_live_settings(paired_modules, tmp_path, project)

    agy_route = {"model": "gemini-4-neon-low", "reasoning_effort": "low"}
    svc.seed_project(
        project,
        "isolated",
        "Offline AGY real-gateway lifecycle qualification",
        {"goal": "verify authorized AGY lifecycle"},
        route_policy={
            "default_model": "gemini-4-neon-low",
            "default_reasoning_effort": "low",
            "allowed_routes": [agy_route],
            "profile_modes": {"limo": "workbench"},
        },
    )
    svc.grant_project("owner", project, ["submit", "spawn", "read", "cancel", "checkpoint"], ["limo"])

    deadline_iso = (datetime.now(timezone.utc) + timedelta(minutes=10)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    task = io_models.TaskInput(
        task_id="agy-auth-1",
        objective="Return AGY_OK using synthetic provider",
        repository="datacodemath/demo-repo",
        branch="main",
        base_commit=base_commit,
        allowed_actions=["inspect"],
        deliverable="AGY_OK",
        acceptance_criteria=["Truthful route and durable receipt recorded"],
        time_limit_minutes=2,
        model="gemini-4-neon-low",
        reasoning_effort="low",
    )
    accepted = svc.submit_task("owner", project, "limo", task, "idem-agy-auth-1", 1)
    run_id = accepted["run_id"]
    hatchet_ctx = wiring._FakeHatchetContext()
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
            (hatchet_ctx.parent_workflow_run_id, run_id),
        )
        row = conn.execute(
            "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_id,)
        ).fetchone()
    deadline_iso = row["deadline_at"].astimezone(timezone.utc).isoformat()

    gateway, _ = _install_gateway(svc, project, io_models)

    # Synthetic AGY CLI returning canonical report + observed model/effort/session/usage
    report_str = _canonical_report_json(outcome="done", summary="AGY_OK", result="AGY_OK")
    fake_agy = tmp_path / "fake-agy-ok.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json\n"
        f"print(json.dumps({{'result': {report_str!r}, 'model': 'gemini-4-neon-low', 'effort': 'low', 'session_id': 'agy-synth-sess-1', 'usage': {{'input_tokens': 21, 'output_tokens': 9}}}}))\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    broker = Broker(tmp_path / "hlb.sqlite3")
    agy_state = tmp_path / "agy-state"
    agy_state.mkdir(mode=0o700)
    agy_sock = sock_dir / "agy.sock"
    codex_sock = sock_dir / "codex.sock"
    codex_spy = _SpyCodexApi()

    agy_api = agy_mod.create_agy_executor_api(
        agy_state,
        config=agy_mod.AgyProviderConfig(
            binary=str(fake_agy),
            allowed_workspace_roots=(root,),
        ),
        host_leases=broker,
    )
    agy_srv, agy_thr = _start_socket_server(paired_modules, agy_sock, agy_api)
    codex_srv, codex_thr = _start_socket_server(paired_modules, codex_sock, codex_spy)
    try:
        factory = wiring.build_live_socket_turn_factory(
            settings,
            RemoteSettings(codex_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            agy_remote_settings=RemoteSettings(agy_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            hydrator_factory=lambda _: _FakeHydrator(),
        )
        runner = wiring.BoundRunner(
            gateway, factory, provider_kind="fixture", host_admission_remote=True
        )
        loader = wiring.TurnContextLoader(gateway, PRIVATE_BROKER_URL)
        value = wiring.TurnInput(
            project_id=project,
            task_id=task.task_id,
            run_id=run_id,
            root_run_id=run_id,
            deadline_at=deadline_iso,
            depth=0,
            turn=0,
            result_refs=[],
        )
        loaded_task, profile, context = loader(value, hatchet_ctx)
        result = runner(value, loaded_task, profile, context)

        assert result.output.status == io_models.TaskStatus.DONE, f"Unexpected output: {result.output}"
        assert result.output.summary == "AGY_OK"
        assert codex_spy.requests == [], "Codex socket must not be called for AGY route"

        # Verify durable gateway PostgreSQL state: attempt route attribution & receipt
        with connect() as conn:
            attempt = conn.execute(
                "SELECT * FROM autonomy_attempts WHERE run_id=%s", (run_id,)
            ).fetchone()
        assert attempt is not None
        assert attempt["provider_session_id"] == "agy-synth-sess-1"
        assert attempt["requested_route"] == "gemini-4-neon-low/low"
        assert attempt["effective_route"] == "gemini-4-neon-low/low"
        assert attempt["effective_route_verified"] is True
        assert attempt["provider_started"] is True
        assert attempt["provider_pid"] is not None
        assert attempt["receipt_hash"] is not None

        # Verify durable terminal receipt file exists and matches
        receipt_files = list((root / "receipts").rglob("turn-0.execution.json"))
        assert len(receipt_files) == 1
        receipt = json.loads(receipt_files[0].read_text(encoding="utf-8"))
        assert receipt["execution_metadata"]["backend"] == "agy-executor"
        assert receipt["execution_metadata"]["provider"] == "agy"
        assert receipt["execution_metadata"]["requested_model"] == "gemini-4-neon-low"
        assert receipt["execution_metadata"]["observed_model"] == "gemini-4-neon-low"
        assert receipt["execution_metadata"]["effective_route"] == "gemini-4-neon-low/low"

        # Verify shared Host Lease Broker slot was acquired and cleanly released
        snap = broker.snapshot()
        assert len(snap["leases"]) == 1
        assert snap["leases"][0]["state"] == "released"
    finally:
        _stop_socket_server(codex_srv, codex_thr)
        _stop_socket_server(agy_srv, agy_thr)
        agy_api.close()


def test_agy_unobserved_model_identity_never_fabricated_and_fenced(
    paired_modules, pg_gateway, tmp_path, sock_dir
):
    """When AGY CLI omits observed model/session, gateway fences attempt and never fabricates identity."""
    svc, connect, _ = pg_gateway
    wiring = paired_modules.wiring
    io_models = paired_modules.io_models
    agy_mod = paired_modules.agy_executor_adapter
    RemoteSettings = paired_modules.codex_executor_remote.RemoteSettings
    Broker = paired_modules.host_lease_broker.Broker

    project = "project-agy-unobserved"
    root, settings, base_commit = _prepare_live_settings(paired_modules, tmp_path, project)

    agy_route = {"model": "gemini-4-neon-low", "reasoning_effort": "low"}
    svc.seed_project(
        project,
        "isolated",
        "Offline AGY unobserved route fence test",
        {"goal": "verify no fabricated observed model identity"},
        route_policy={
            "default_model": "gemini-4-neon-low",
            "default_reasoning_effort": "low",
            "allowed_routes": [agy_route],
            "profile_modes": {"limo": "workbench"},
        },
    )
    svc.grant_project("owner", project, ["submit", "spawn", "read", "cancel", "checkpoint"], ["limo"])

    deadline_iso = (datetime.now(timezone.utc) + timedelta(minutes=10)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    task = io_models.TaskInput(
        task_id="agy-unobs-1",
        objective="Return raw text without observed model",
        repository="datacodemath/demo-repo",
        branch="main",
        base_commit=base_commit,
        allowed_actions=["inspect"],
        deliverable="AGY_OK",
        acceptance_criteria=["No fabricated observed model identity"],
        time_limit_minutes=2,
        model="gemini-4-neon-low",
        reasoning_effort="low",
    )
    accepted = svc.submit_task("owner", project, "limo", task, "idem-agy-unobs-1", 1)
    run_id = accepted["run_id"]
    hatchet_ctx = wiring._FakeHatchetContext()
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
            (hatchet_ctx.parent_workflow_run_id, run_id),
        )
        row = conn.execute(
            "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_id,)
        ).fetchone()
    deadline_iso = row["deadline_at"].astimezone(timezone.utc).isoformat()

    gateway, _ = _install_gateway(svc, project, io_models)

    fake_agy = tmp_path / "fake-agy-raw.py"
    fake_agy.write_text("#!/usr/bin/env python3\nprint('AGY_OK')\n", encoding="utf-8")
    fake_agy.chmod(0o755)

    broker = Broker(tmp_path / "hlb-unobs.sqlite3")
    agy_state = tmp_path / "agy-state"
    agy_state.mkdir(mode=0o700)
    agy_sock = sock_dir / "agy.sock"
    codex_sock = sock_dir / "codex.sock"
    codex_spy = _SpyCodexApi()

    agy_api = agy_mod.create_agy_executor_api(
        agy_state,
        config=agy_mod.AgyProviderConfig(
            binary=str(fake_agy),
            allowed_workspace_roots=(root,),
        ),
        host_leases=broker,
    )
    agy_srv, agy_thr = _start_socket_server(paired_modules, agy_sock, agy_api)
    codex_srv, codex_thr = _start_socket_server(paired_modules, codex_sock, codex_spy)
    try:
        factory = wiring.build_live_socket_turn_factory(
            settings,
            RemoteSettings(codex_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            agy_remote_settings=RemoteSettings(agy_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            hydrator_factory=lambda _: _FakeHydrator(),
        )
        runner = wiring.BoundRunner(
            gateway, factory, provider_kind="fixture", host_admission_remote=True
        )
        loader = wiring.TurnContextLoader(gateway, PRIVATE_BROKER_URL)
        value = wiring.TurnInput(
            project_id=project,
            task_id=task.task_id,
            run_id=run_id,
            root_run_id=run_id,
            deadline_at=deadline_iso,
            depth=0,
            turn=0,
            result_refs=[],
        )
        loaded_task, profile, context = loader(value, hatchet_ctx)
        # Unobserved model: adapter emits explicit unknown-usage placeholder,
        # real gateway append_attempt_usage admits and persists it bound to the
        # terminal receipt, and worker cleanly fences the unverified attempt
        # with ExecutionFenced (never GatewayError, never fabricated route).
        from autonomy_worker_runtime import ExecutionFenced
        with pytest.raises(ExecutionFenced):
            runner(value, loaded_task, profile, context)
        assert codex_spy.requests == []

        with connect() as conn:
            attempt = conn.execute(
                "SELECT * FROM autonomy_attempts WHERE run_id=%s", (run_id,)
            ).fetchone()
            usage_rows = conn.execute(
                "SELECT * FROM autonomy_usage WHERE attempt_id=%s", (attempt["attempt_id"],)
            ).fetchall()
            receipt_row = conn.execute(
                "SELECT receipt_hash, body FROM autonomy_attempt_receipts WHERE attempt_id=%s",
                (attempt["attempt_id"],),
            ).fetchone()
        assert attempt is not None
        assert attempt["effective_route"] is None, "Must never fabricate effective_route from requested_route"
        assert attempt["effective_route_verified"] is False
        assert attempt["provider_session_id"] is None
        assert attempt["cleanup_state"] == "cleanup_unverified"
        assert receipt_row is not None
        assert receipt_row["receipt_hash"] == attempt["receipt_hash"]

        # Explicit unknown usage persisted once, never fabricated
        assert len(usage_rows) == 1
        u = usage_rows[0]
        assert u["model"] == "unknown"
        assert u["source"] == "agy_executor_usage_unavailable"
        assert u["tokens_in"]["unavailable"] is True and u["tokens_in"]["reason"] == "incomplete"
        assert u["tokens_out"]["unavailable"] is True and u["tokens_out"]["reason"] == "incomplete"
        assert u["cost_usd"]["unavailable"] is True and u["cost_usd"]["reason"] == "not_billable"
        assert u["receipt_hash"] == attempt["receipt_hash"]

        # Idempotent replay: duplicate append_attempt_usage must not double-account
        receipt_doc = json.loads(bytes(receipt_row["body"]).decode("utf-8"))
        replay_inv = receipt_doc["execution_metadata"]["autonomy_usage"]
        svc.append_attempt_usage(
            {"attempt_id": str(attempt["attempt_id"]), "run_id": run_id,
             "task_id": task.task_id, "project_id": project,
             "receipt_hash": attempt["receipt_hash"]},
            replay_inv,
            receipt_hash=attempt["receipt_hash"],
            receipt_body_b64=base64.b64encode(bytes(receipt_row["body"])).decode("ascii"),
        )
        with connect() as conn:
            assert conn.execute(
                "SELECT count(*) AS n FROM autonomy_usage WHERE attempt_id=%s",
                (attempt["attempt_id"],),
            ).fetchone()["n"] == 1

        snap = broker.snapshot()
        assert len(snap["leases"]) == 1
        assert snap["leases"][0]["state"] == "released"
    finally:
        _stop_socket_server(codex_srv, codex_thr)
        _stop_socket_server(agy_srv, agy_thr)
        agy_api.close()


def test_agy_denied_launch_and_no_silent_codex_fallback(
    paired_modules, pg_gateway, tmp_path, sock_dir
):
    """Verify gateway route denial, pre-launch cancellation denial, and missing AGY socket fail closed."""
    svc, connect, _ = pg_gateway
    wiring = paired_modules.wiring
    io_models = paired_modules.io_models
    agy_mod = paired_modules.agy_executor_adapter
    RemoteSettings = paired_modules.codex_executor_remote.RemoteSettings

    # Subcase A: Gateway route policy denies AGY route when only Codex is allowed
    project_codex_only = "project-codex-only"
    root, settings, base_commit = _prepare_live_settings(
        paired_modules, tmp_path, project_codex_only
    )
    svc.seed_project(
        project_codex_only,
        "isolated",
        "Codex-only policy project",
        {"goal": "verify AGY route denial"},
        route_policy={
            "default_model": "gpt-6-luna",
            "default_reasoning_effort": "low",
            "allowed_routes": [{"model": "gpt-6-luna", "reasoning_effort": "low"}],
            "profile_modes": {"limo": "workbench"},
        },
    )
    svc.grant_project("owner", project_codex_only, ["submit", "spawn", "read", "cancel", "checkpoint"], ["limo"])

    agy_task_denied = io_models.TaskInput(
        task_id="agy-policy-denied-1",
        objective="Attempt disallowed AGY route",
        repository="datacodemath/demo-repo",
        branch="main",
        base_commit=base_commit,
        allowed_actions=["inspect"],
        deliverable="Denied",
        acceptance_criteria=["Rejected at gateway admission"],
        time_limit_minutes=2,
        model="gemini-4-neon-low",
        reasoning_effort="low",
    )
    with pytest.raises(GatewayError):
        svc.submit_task(
            "owner", project_codex_only, "limo", agy_task_denied, "idem-denied-1", 1
        )

    # Subcase B & C: Project allowing AGY route
    project_agy = "project-agy-deny-fallback"
    svc.seed_project(
        project_agy,
        "isolated",
        "AGY denial & no-fallback project",
        {"goal": "verify pre-launch denial and missing AGY socket fail-closed"},
        route_policy={
            "default_model": "gemini-4-neon-low",
            "default_reasoning_effort": "low",
            "allowed_routes": [{"model": "gemini-4-neon-low", "reasoning_effort": "low"}],
            "profile_modes": {"limo": "workbench"},
        },
    )
    svc.grant_project("owner", project_agy, ["submit", "spawn", "read", "cancel", "checkpoint"], ["limo"])
    gateway, _ = _install_gateway(svc, project_agy, io_models)

    deadline_iso = (datetime.now(timezone.utc) + timedelta(minutes=10)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    codex_sock = sock_dir / "codex-spy.sock"
    codex_spy = _SpyCodexApi()
    codex_srv, codex_thr = _start_socket_server(paired_modules, codex_sock, codex_spy)

    # Subcase B: Missing AGY socket -> must fail closed with agy_executor_not_configured, ZERO Codex calls
    try:
        task_no_sock = io_models.TaskInput(
            task_id="agy-no-sock-1",
            objective="Run AGY without configured AGY socket",
            repository="datacodemath/demo-repo",
            branch="main",
            base_commit=base_commit,
            allowed_actions=["inspect"],
            deliverable="Blocked",
            acceptance_criteria=["Refuses silent Codex fallback"],
            time_limit_minutes=2,
            model="gemini-4-neon-low",
            reasoning_effort="low",
        )
        acc_no_sock = svc.submit_task(
            "owner", project_agy, "limo", task_no_sock, "idem-no-sock-1", 1
        )
        run_no_sock = acc_no_sock["run_id"]
        hatchet_ctx = wiring._FakeHatchetContext()
        with connect() as conn:
            conn.execute(
                "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
                (hatchet_ctx.parent_workflow_run_id, run_no_sock),
            )
            row_ns = conn.execute(
                "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_no_sock,)
            ).fetchone()
        deadline_iso_ns = row_ns["deadline_at"].astimezone(timezone.utc).isoformat()
        factory_no_agy = wiring.build_live_socket_turn_factory(
            settings,
            RemoteSettings(codex_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            agy_remote_settings=None,
            hydrator_factory=lambda _: _FakeHydrator(),
        )
        runner_no_agy = wiring.BoundRunner(
            gateway, factory_no_agy, provider_kind="fixture", host_admission_remote=True
        )
        loader = wiring.TurnContextLoader(gateway, PRIVATE_BROKER_URL)
        val_no_sock = wiring.TurnInput(
            project_id=project_agy,
            task_id=task_no_sock.task_id,
            run_id=run_no_sock,
            root_run_id=run_no_sock,
            deadline_at=deadline_iso_ns,
            depth=0,
            turn=0,
            result_refs=[],
        )
        lt, prof, ctx = loader(val_no_sock, hatchet_ctx)
        out_no_sock = runner_no_agy(val_no_sock, lt, prof, ctx)
        assert out_no_sock.output.status == "blocked"
        assert "agy_executor_not_configured" in (out_no_sock.output.blocker or "") or "AGY executor socket" in (out_no_sock.output.summary or "")
        assert codex_spy.requests == [], "Must never silently fall back to Codex socket"

        # Subcase C: Cancelled before provider launch -> gateway denies authorize_provider_launch
        marker = tmp_path / "should-not-launch.flag"
        fake_agy = tmp_path / "fake-agy-never.sh"
        fake_agy.write_text(f"#!/bin/sh\ntouch {marker}\nexit 0\n", encoding="utf-8")
        fake_agy.chmod(0o755)
        agy_state = tmp_path / "agy-state-deny"
        agy_state.mkdir(mode=0o700)
        agy_sock = sock_dir / "agy-deny.sock"
        agy_api = agy_mod.create_agy_executor_api(
            agy_state,
            config=agy_mod.AgyProviderConfig(
                binary=str(fake_agy), allowed_workspace_roots=(root,)
            ),
        )
        agy_srv, agy_thr = _start_socket_server(paired_modules, agy_sock, agy_api)
        try:
            task_pre_cancel = io_models.TaskInput(
                task_id="agy-precancel-1",
                objective="Cancelled before launch",
                repository="datacodemath/demo-repo",
                branch="main",
                base_commit=base_commit,
                allowed_actions=["inspect"],
                deliverable="Cancelled",
                acceptance_criteria=["Provider never launched"],
                time_limit_minutes=2,
                model="gemini-4-neon-low",
                reasoning_effort="low",
            )
            acc_pre = svc.submit_task(
                "owner", project_agy, "limo", task_pre_cancel, "idem-precancel-1", 1
            )
            run_pre = acc_pre["run_id"]
            hatchet_ctx2 = wiring._FakeHatchetContext()
            with connect() as conn:
                conn.execute(
                    "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
                    (hatchet_ctx2.parent_workflow_run_id, run_pre),
                )
                row_pre = conn.execute(
                    "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_pre,)
                ).fetchone()
            deadline_iso_pre = row_pre["deadline_at"].astimezone(timezone.utc).isoformat()
            val_pre = wiring.TurnInput(
                project_id=project_agy,
                task_id=task_pre_cancel.task_id,
                run_id=run_pre,
                root_run_id=run_pre,
                deadline_at=deadline_iso_pre,
                depth=0,
                turn=0,
                result_refs=[],
            )
            lt2, prof2, ctx2 = loader(val_pre, hatchet_ctx2)
            # Cancel run in real gateway BEFORE authorize_provider_launch
            svc.cancel_run("owner", run_pre, "denied before launch")

            factory_with_agy = wiring.build_live_socket_turn_factory(
                settings,
                RemoteSettings(codex_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
                agy_remote_settings=RemoteSettings(agy_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
                hydrator_factory=lambda _: _FakeHydrator(),
            )
            runner_with_agy = wiring.BoundRunner(
                gateway, factory_with_agy, provider_kind="fixture", host_admission_remote=True
            )
            with pytest.raises(GatewayError):
                runner_with_agy(val_pre, lt2, prof2, ctx2)
            assert not marker.exists(), "AGY provider must not launch after gateway cancellation"
            assert codex_spy.requests == []
        finally:
            _stop_socket_server(agy_srv, agy_thr)
            agy_api.close()
    finally:
        _stop_socket_server(codex_srv, codex_thr)


def test_agy_cancellation_and_cleanup_across_real_gateway(
    paired_modules, pg_gateway, tmp_path, sock_dir
):
    """Active AGY run cancelled via real gateway terminates process group and releases lease."""
    svc, connect, _ = pg_gateway
    wiring = paired_modules.wiring
    io_models = paired_modules.io_models
    agy_mod = paired_modules.agy_executor_adapter
    RemoteSettings = paired_modules.codex_executor_remote.RemoteSettings
    Broker = paired_modules.host_lease_broker.Broker

    project = "project-agy-cancel"
    root, settings, base_commit = _prepare_live_settings(paired_modules, tmp_path, project)
    svc.seed_project(
        project,
        "isolated",
        "AGY cancellation cleanup project",
        {"goal": "verify live cancellation and cleanup"},
        route_policy={
            "default_model": "gemini-4-neon-low",
            "default_reasoning_effort": "low",
            "allowed_routes": [{"model": "gemini-4-neon-low", "reasoning_effort": "low"}],
            "profile_modes": {"limo": "workbench"},
        },
    )
    svc.grant_project("owner", project, ["submit", "spawn", "read", "cancel", "checkpoint"], ["limo"])
    gateway, _ = _install_gateway(svc, project, io_models)

    deadline_iso = (datetime.now(timezone.utc) + timedelta(minutes=10)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    task = io_models.TaskInput(
        task_id="agy-cancel-active-1",
        objective="Sleep until cancelled by gateway",
        repository="datacodemath/demo-repo",
        branch="main",
        base_commit=base_commit,
        allowed_actions=["inspect"],
        deliverable="Cancelled",
        acceptance_criteria=["Process group killed and lease released"],
        time_limit_minutes=2,
        model="gemini-4-neon-low",
        reasoning_effort="low",
    )
    accepted = svc.submit_task("owner", project, "limo", task, "idem-agy-cancel-1", 1)
    run_id = accepted["run_id"]
    hatchet_ctx = wiring._FakeHatchetContext()
    with connect() as conn:
        conn.execute(
            "UPDATE autonomy_runs SET state='running', native_run_id=%s WHERE run_id=%s",
            (hatchet_ctx.parent_workflow_run_id, run_id),
        )
        row = conn.execute(
            "SELECT deadline_at FROM autonomy_root_budgets WHERE root_run_id=%s", (run_id,)
        ).fetchone()
    deadline_iso = row["deadline_at"].astimezone(timezone.utc).isoformat()

    fake_agy = tmp_path / "fake-agy-sleep.sh"
    fake_agy.write_text(
        "#!/bin/sh\ntrap '' TERM\n(trap '' TERM; sleep 30) &\nsleep 30\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    broker = Broker(tmp_path / "hlb-cancel.sqlite3")
    agy_state = tmp_path / "agy-state-cancel"
    agy_state.mkdir(mode=0o700)
    agy_sock = sock_dir / "agy-cancel.sock"
    codex_sock = sock_dir / "codex-cancel.sock"
    codex_spy = _SpyCodexApi()

    agy_api = agy_mod.create_agy_executor_api(
        agy_state,
        config=agy_mod.AgyProviderConfig(
            binary=str(fake_agy), allowed_workspace_roots=(root,)
        ),
        host_leases=broker,
    )
    agy_srv, agy_thr = _start_socket_server(paired_modules, agy_sock, agy_api)
    codex_srv, codex_thr = _start_socket_server(paired_modules, codex_sock, codex_spy)
    try:
        # Trigger gateway cancel_run as soon as provider_pid is recorded in PostgreSQL
        orig_record_pid = gateway.record_provider_pid
        recorded_pids: list[int] = []

        def cancel_on_pid(attempt_id, pid, *, supervised=False):
            recorded_pids.append(pid)
            res = orig_record_pid(attempt_id, pid, supervised=supervised)
            svc.cancel_run("owner", run_id, "operator cancel active AGY run")
            return res

        gateway.record_provider_pid = cancel_on_pid

        factory = wiring.build_live_socket_turn_factory(
            settings,
            RemoteSettings(codex_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            agy_remote_settings=RemoteSettings(agy_sock, poll_seconds=0.02, observation_seconds=10.0, minimum_attempt_seconds=45),
            hydrator_factory=lambda _: _FakeHydrator(),
        )
        runner = wiring.BoundRunner(
            gateway, factory, provider_kind="fixture", host_admission_remote=True
        )
        loader = wiring.TurnContextLoader(gateway, PRIVATE_BROKER_URL)
        val = wiring.TurnInput(
            project_id=project,
            task_id=task.task_id,
            run_id=run_id,
            root_run_id=run_id,
            deadline_at=deadline_iso,
            depth=0,
            turn=0,
            result_refs=[],
        )
        lt, prof, ctx = loader(val, hatchet_ctx)
        # Cancelled AGY run: adapter terminates process group, releases HLB
        # slot, emits explicit unknown-usage placeholder, real gateway admits
        # and persists usage bound to the terminal interrupted/cancelled
        # receipt, and worker cleanly fences with ExecutionFenced.
        from autonomy_worker_runtime import ExecutionFenced
        with pytest.raises(ExecutionFenced):
            runner(val, lt, prof, ctx)
        assert len(recorded_pids) == 1
        assert codex_spy.requests == []

        # Provider process must be dead
        with pytest.raises(ProcessLookupError):
            os.kill(recorded_pids[0], 0)

        # Shared Host Lease Broker slot must be released
        snap = broker.snapshot()
        assert len(snap["leases"]) == 1
        assert snap["leases"][0]["state"] == "released"

        # Durable gateway state reflects cancelling (operator cancel recorded;
        # Hatchet coordinator finalizes cancelling -> cancelled after turn exit)
        status = svc.get_run_status("owner", run_id)
        assert status["state"] == "cancelling"

        # Persisted attempt, terminal interrupted/cancelled receipt, and
        # single explicit unknown-usage row (idempotent on replay)
        with connect() as conn:
            attempt = conn.execute(
                "SELECT * FROM autonomy_attempts WHERE run_id=%s", (run_id,)
            ).fetchone()
            usage_rows = conn.execute(
                "SELECT * FROM autonomy_usage WHERE attempt_id=%s", (attempt["attempt_id"],)
            ).fetchall()
            receipt_row = conn.execute(
                "SELECT receipt_hash, body FROM autonomy_attempt_receipts WHERE attempt_id=%s",
                (attempt["attempt_id"],),
            ).fetchone()
        assert attempt is not None
        assert attempt["effective_route"] is None
        assert attempt["effective_route_verified"] is False
        assert attempt["cleanup_state"] == "cleanup_unverified"
        assert receipt_row is not None
        assert receipt_row["receipt_hash"] == attempt["receipt_hash"]
        receipt_doc = json.loads(bytes(receipt_row["body"]).decode("utf-8"))
        assert receipt_doc["status"] == "interrupted"
        assert receipt_doc["error"]["code"] == "cancelled"

        assert len(usage_rows) == 1
        u = usage_rows[0]
        assert u["model"] == "unknown"
        assert u["source"] == "agy_executor_usage_unavailable"
        assert u["tokens_in"]["unavailable"] is True and u["tokens_in"]["reason"] == "incomplete"
        assert u["tokens_out"]["unavailable"] is True and u["tokens_out"]["reason"] == "incomplete"
        assert u["cost_usd"]["unavailable"] is True and u["cost_usd"]["reason"] == "not_billable"
        assert u["receipt_hash"] == attempt["receipt_hash"]

        svc.append_attempt_usage(
            {"attempt_id": str(attempt["attempt_id"]), "run_id": run_id,
             "task_id": task.task_id, "project_id": project,
             "receipt_hash": attempt["receipt_hash"]},
            receipt_doc["execution_metadata"]["autonomy_usage"],
            receipt_hash=attempt["receipt_hash"],
            receipt_body_b64=base64.b64encode(bytes(receipt_row["body"])).decode("ascii"),
        )
        with connect() as conn:
            assert conn.execute(
                "SELECT count(*) AS n FROM autonomy_usage WHERE attempt_id=%s",
                (attempt["attempt_id"],),
            ).fetchone()["n"] == 1
    finally:
        _stop_socket_server(codex_srv, codex_thr)
        _stop_socket_server(agy_srv, agy_thr)
        agy_api.close()


def test_agy_and_codex_shared_host_lease_exclusion(paired_modules, tmp_path):
    """AGY executor and split trusted Codex executor sharing one Host Lease Broker cannot overlap."""
    agy_mod = paired_modules.agy_executor_adapter
    Broker = paired_modules.host_lease_broker.Broker
    from test_agy_executor_adapter import _base_input

    broker_db = tmp_path / "shared-hlb.sqlite3"
    broker = Broker(broker_db)

    payload = _base_input(tmp_path)
    ws = Path(payload["working_directory"])
    started_flag = ws / "agy.started"
    release_flag = ws / "agy.release"
    report_str = _canonical_report_json()

    fake_agy = tmp_path / "fake-agy-hold.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, pathlib, time\n"
        f"pathlib.Path({str(started_flag)!r}).write_text('started')\n"
        "deadline = time.monotonic() + 10.0\n"
        f"while not pathlib.Path({str(release_flag)!r}).exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.05)\n"
        f"print(json.dumps({{'result': {report_str!r}, 'model': 'gemini-4-neon-low', 'effort': 'low', 'session_id': 'agy-lease-1'}}))\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    agy_state = tmp_path / "agy-state-lease"
    agy_state.mkdir(mode=0o700)
    agy_api = agy_mod.create_agy_executor_api(
        agy_state,
        config=agy_mod.AgyProviderConfig(
            binary=str(fake_agy), allowed_workspace_roots=(tmp_path,)
        ),
        host_leases=broker,
    )
    try:
        payload["execution_limits"] = {"timeout_seconds": 15}
        admitted = agy_api.handle(
            {
                "api_version": "1",
                "operation": "execute",
                "execution_id": "agy-lease-hold-1",
                "input": payload,
            }
        )
        assert admitted["execution_id"] == "agy-lease-hold-1"

        # Wait until fake AGY is actively running and holding the shared host lease
        wait_until = time.monotonic() + 5.0
        while not started_flag.exists() and time.monotonic() < wait_until:
            time.sleep(0.05)
        assert started_flag.exists(), "AGY provider did not start"

        # Verify shared Host Lease Broker rejects a concurrent Codex lease acquisition
        LeaseError = paired_modules.host_lease_broker.LeaseError
        codex_broker = Broker(broker_db)
        with pytest.raises(LeaseError) as exc_info:
            codex_broker.acquire(
                "codex-concurrent-1",
                {"provider_stream": 1, "build_test": 1},
                ttl=30,
            )
        assert exc_info.value.code == "busy"

        # Release AGY and wait for terminal state
        release_flag.write_text("go", encoding="utf-8")
        done_until = time.monotonic() + 10.0
        done = None
        while time.monotonic() < done_until:
            st = agy_api.handle(
                {
                    "api_version": "1",
                    "operation": "status",
                    "execution_id": "agy-lease-hold-1",
                }
            )
            if st["state"] == "terminal":
                done = st
                break
            time.sleep(0.05)
        assert done is not None
        assert done["receipt"]["status"] == "completed"

        # After AGY releases the lease, Codex can acquire and release it cleanly
        codex_after = codex_broker.acquire(
            "codex-after-agy-1",
            {"provider_stream": 1, "build_test": 1},
            ttl=30,
        )
        codex_broker.mutate("release", codex_after["id"], codex_after["token"])
        snap = broker.snapshot()
        assert len(snap["leases"]) == 2
        assert all(lease["state"] == "released" for lease in snap["leases"])
    finally:
        agy_api.close()
