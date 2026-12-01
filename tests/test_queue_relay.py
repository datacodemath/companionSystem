import base64
from contextlib import closing
import hashlib
import json
import logging
from pathlib import Path
import sqlite3
import tempfile
import urllib.parse
from unittest.mock import patch

from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator
import pytest

from profile_os.mcp_server import (
    MCPSettings,
    QUEUE_MCP_TOOLS,
    QueueCallerBinding,
    QueueWorkerBinding,
    create_mcp_app,
)
from profile_os.queue_relay import MAX_BODY
from test_mcp_server import FakeBridge, ORIGIN, PUBLIC_BASE, _rpc


CHAT1_TOKEN = "owner-andres-chat-1-secret"
CHAT2_TOKEN = "owner-andres-chat-2-secret"
OTHER_OWNER_TOKEN = "owner-other-secret"
UNPRIVILEGED_MCP_TOKEN = "connector-no-queue-secret"
WORKER_YOGA_TOKEN = "worker-yoga-route-secret"
WORKER_OTHER_TOKEN = "worker-other-route-secret"


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _headers(token: str | None = None, *, origin: str | None = ORIGIN) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if origin is not None:
        headers["Origin"] = origin
    return headers


def _call_mcp(client: TestClient, token: str | None, method: str, params: dict | None = None, req_id: int = 1):
    return client.post(
        "/mcp",
        json=_rpc(method, params, req_id),
        headers=_headers(token),
    )


def _call_tool(client: TestClient, token: str, name: str, arguments: dict, req_id: int = 10):
    return _call_mcp(client, token, "tools/call", {"name": name, "arguments": arguments}, req_id)


def _make_settings(tmp_path: Path, **overrides) -> MCPSettings:
    defaults = dict(
        auth_required=True,
        connector_tokens=[UNPRIVILEGED_MCP_TOKEN],
        allowed_origins=[ORIGIN],
        public_base_url=PUBLIC_BASE,
        oauth_issuer=PUBLIC_BASE,
        oauth_signing_key="test-queue-oauth-signing-key",
        closeout_code_state_file=str(tmp_path / "closeout.sqlite3"),
        queue_db_path=str(tmp_path / "queue-relay.sqlite3"),
        queue_default_route="yoga-primary",
        # Unit tests explicitly opt routes into control-capable behavior.
        queue_control_routes=["yoga-primary", "other-route"],
        queue_callers=[
            QueueCallerBinding(
                token=CHAT1_TOKEN,
                owner="andres",
                route="yoga-primary",
                label="chat-session-1",
            ),
            QueueCallerBinding(
                token=CHAT2_TOKEN,
                owner="andres",
                route="yoga-primary",
                label="chat-session-2",
            ),
            QueueCallerBinding(
                token=OTHER_OWNER_TOKEN,
                owner="other-owner",
                route="other-route",
                label="other-owner-chat",
            ),
        ],
        queue_workers=[
            QueueWorkerBinding(
                token=WORKER_YOGA_TOKEN,
                route="yoga-primary",
                worker_id="yoga-worker",
            ),
            QueueWorkerBinding(
                token=WORKER_OTHER_TOKEN,
                route="other-route",
                worker_id="other-worker",
            ),
        ],
    )
    defaults.update(overrides)
    return MCPSettings(**defaults)


def _make_client(tmp_path: Path, *, clock=None, **settings_overrides) -> TestClient:
    settings = _make_settings(tmp_path, **settings_overrides)
    app = create_mcp_app(
        bridge=FakeBridge(),
        settings=settings,
        queue_clock=clock,
    )
    return TestClient(app)


def _oauth_mint_token(client: TestClient, client_name: str) -> tuple[str, str]:
    reg = client.post("/oauth/register", json={
        "client_name": client_name,
        "redirect_uris": ["https://claude.ai/oauth/callback"],
    })
    assert reg.status_code == 201
    client_id = reg.json()["client_id"]
    verifier = f"verifier-{client_id}-" + ("X" * 32)
    challenge = _b64url(hashlib.sha256(verifier.encode("ascii")).digest())
    redirect_uri = "https://claude.ai/oauth/callback"
    authz = client.post(
        "/oauth/authorize",
        data={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st",
            "resource": f"{PUBLIC_BASE}/mcp",
            "admin_secret": "root-secret",
            "totp_code": "123456",
        },
        follow_redirects=False,
    )
    assert authz.status_code == 303
    code = urllib.parse.parse_qs(urllib.parse.urlparse(authz.headers["location"]).query)["code"][0]
    tok = client.post("/oauth/token", data={
        "grant_type": "authorization_code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "code": code,
        "code_verifier": verifier,
    })
    assert tok.status_code == 200
    return client_id, tok.json()["access_token"]


def test_tool_discovery_and_output_schemas(tmp_path, monkeypatch):
    monkeypatch.setenv("MCP_OMIT_OUTPUT_SCHEMAS", "0")
    with _make_client(tmp_path) as client:
        # Authorized caller sees queue_task and get_task.
        r = _call_mcp(client, CHAT1_TOKEN, "tools/list")
        assert r.status_code == 200
        tools = {tool["name"]: tool for tool in r.json()["result"]["tools"]}
        assert {"queue_task", "get_task"} <= set(tools)
        assert tools["get_task"]["annotations"]["readOnlyHint"] is True
        assert tools["queue_task"]["annotations"]["idempotentHint"] is True

        # Authenticated caller without queue permission does NOT see queue tools.
        r_unpriv = _call_mcp(client, UNPRIVILEGED_MCP_TOKEN, "tools/list")
        assert r_unpriv.status_code == 200
        unpriv_names = {tool["name"] for tool in r_unpriv.json()["result"]["tools"]}
        assert not (unpriv_names & {"queue_task", "get_task"})

        # Output schemas validate real structuredContent responses.
        schema_by_name = {tool["name"]: tool["outputSchema"] for tool in QUEUE_MCP_TOOLS}
        submitted = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "schema-check-1",
            "task": "Verify schema compliance",
            "companion": "limo",
            "requester": "siro",
            "executor": "limo",
        }).json()["result"]
        assert submitted["isError"] is False
        Draft202012Validator(schema_by_name["queue_task"]).validate(submitted["structuredContent"])

        fetched = _call_tool(client, CHAT2_TOKEN, "get_task", {
            "job_id": submitted["structuredContent"]["job_id"],
        }).json()["result"]
        assert fetched["isError"] is False
        Draft202012Validator(schema_by_name["get_task"]).validate(fetched["structuredContent"])


def test_worker_job_id_exact_survives_javascript_rounding(tmp_path):
    with _make_client(tmp_path) as client:
        store = client.app.state.queue_store
        identifiers = [(1 << 62) + 20, (1 << 62) + 83]
        assert float(identifiers[0]) == float(identifiers[1])
        for worker_id in identifiers:
            _call_tool(client, CHAT1_TOKEN, "queue_task", {
                "request_id": str(worker_id), "task": "Autonomy readback fixture",
            })
            claim, = store.worker("yoga-primary", "claim", {"version": 1, "limit": 1})["claims"]
            store.worker("yoga-primary", "ack", {
                "version": 1, "bridge_id": claim["bridge_id"],
                "lease_id": claim["lease_id"], "job_id": worker_id,
            })
        page = _call_tool(client, CHAT2_TOKEN, "list_jobs", {}).json()["result"]["structuredContent"]
        assert {item["worker_job_id_exact"] for item in page["items"]} == set(map(str, identifiers))
        for item in page["items"]:
            detail = _call_tool(client, CHAT2_TOKEN, "get_task", {
                "worker_job_id": item["worker_job_id_exact"],
            }).json()["result"]["structuredContent"]
            assert detail["job_id"] == item["job_id"]


def test_owner_scoped_job_browse_filters_pagination_and_numeric_correlation(tmp_path, monkeypatch):
    monkeypatch.setenv("MCP_OMIT_OUTPUT_SCHEMAS", "0")
    with _make_client(tmp_path) as client:
        listed_tools = _call_mcp(client, CHAT1_TOKEN, "tools/list").json()["result"]["tools"]
        assert {"list_jobs", "get_task"} <= {tool["name"] for tool in listed_tools}
        assert next(tool for tool in listed_tools if tool["name"] == "list_jobs")["annotations"]["readOnlyHint"] is True

        empty = _call_tool(client, CHAT1_TOKEN, "list_jobs", {}).json()["result"]["structuredContent"]
        assert empty["items"] == [] and empty["total"] == 0 and empty["next_cursor"] is None

        first = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "browse-one", "task": "Numeric worker correlation\nDetailed instructions",
            "backend": "codex", "requester": "andres", "executor": "limo", "companion": "limo",
            "task_kind": "implementation",
        }).json()["result"]["structuredContent"]
        second = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "browse-two", "task": "Second task", "backend": "agy",
        }).json()["result"]["structuredContent"]

        store = client.app.state.queue_store
        claimed = store.worker("yoga-primary", "claim", {"version": 1, "limit": 8})
        claim = next(item for item in claimed["claims"] if item["bridge_id"])
        store.worker("yoga-primary", "ack", {
            "version": 1, "bridge_id": claim["bridge_id"], "lease_id": claim["lease_id"], "job_id": 77,
        })
        store.worker("yoga-primary", "status", {
            "version": 1, "bridge_id": claim["bridge_id"], "job_id": 77,
            "snapshot": {"id": 77, "priority": 0, "state": "running", "attempts": 1, "result": None, "finished": None},
        })

        page = _call_tool(client, CHAT2_TOKEN, "list_jobs", {
            "limit": 1, "offset": 0, "state": "running", "backend": "codex",
            "requester": "andres", "executor": "limo", "companion": "limo",
        }).json()["result"]["structuredContent"]
        assert page["total"] == 1 and len(page["items"]) == 1
        record = page["items"][0]
        assert record["job_id"] == first["job_id"]
        assert record["worker_job_id"] == 77
        assert record["title"] == "Numeric worker correlation"
        assert record["instructions"] == "Numeric worker correlation\nDetailed instructions"
        assert record["state"] == "running"
        assert record["created_at"] > 0 and record["observed_at"] > 0
        assert record["routing"]["backend"] == "codex"
        assert record["routing"]["queue_route"] == "yoga-primary"
        Draft202012Validator(next(t for t in listed_tools if t["name"] == "list_jobs")["outputSchema"]).validate(page)

        detail = _call_tool(client, CHAT2_TOKEN, "get_task", {"worker_job_id": 77}).json()["result"]["structuredContent"]
        assert detail["job_id"] == first["job_id"]
        assert detail["receipt"] is None
        page2 = _call_tool(client, CHAT1_TOKEN, "list_jobs", {"limit": 1, "offset": 1}).json()["result"]["structuredContent"]
        assert page2["total"] == 2 and page2["items"][0]["job_id"] == first["job_id"]

        # Cursor pagination remains anchored when newer rows arrive between pages.
        cursor_page = _call_tool(client, CHAT1_TOKEN, "list_jobs", {"limit": 1}).json()["result"]["structuredContent"]
        assert cursor_page["items"][0]["job_id"] == second["job_id"]
        assert cursor_page["next_cursor"] is not None
        with sqlite3.connect(store.path) as db:
            before = db.execute(
                "SELECT job_id, delivery, worker_job_id, snapshot, observed_at FROM relay_requests ORDER BY seq"
            ).fetchall()
        _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "browse-newer", "task": "Arrived between pages",
        })
        cursor_next = _call_tool(client, CHAT1_TOKEN, "list_jobs", {
            "limit": 1, "cursor": cursor_page["next_cursor"],
        }).json()["result"]["structuredContent"]
        assert cursor_next["items"][0]["job_id"] == first["job_id"]
        with sqlite3.connect(store.path) as db:
            after = db.execute(
                "SELECT job_id, delivery, worker_job_id, snapshot, observed_at FROM relay_requests ORDER BY seq"
            ).fetchall()
        assert before == after[:len(before)]

        other_page = _call_tool(client, OTHER_OWNER_TOKEN, "list_jobs", {}).json()["result"]["structuredContent"]
        assert other_page["total"] == 0 and other_page["items"] == []
        denied = _call_tool(client, UNPRIVILEGED_MCP_TOKEN, "list_jobs", {}).json()["result"]
        assert denied["isError"] is True and denied["structuredContent"]["error"]["status"] == 403


@pytest.mark.parametrize("terminal_state", ["done", "partial", "blocked", "failed"])
def test_round_trip_dedup_cross_chat_receipt_and_attribution(tmp_path, terminal_state):
    now = [1_000.0]
    with _make_client(tmp_path, clock=lambda: now[0]) as client:
        # 1. Companion in Chat 1 submits a task with companion attribution labels.
        submit1 = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "smoke-2026-11-21-01",
            "task": "Inspect status and emit DONE Queue API round-trip",
            "backend": "codex",
            "priority": 5,
            "companion": "limo",
            "requester": "siro",
            "executor": "limo",
            "task_kind": "review",
        }).json()["result"]
        assert submit1["isError"] is False
        rec1 = submit1["structuredContent"]
        job_id = rec1["job_id"]
        assert job_id.startswith("qjob_")
        assert rec1["request_id"] == "smoke-2026-11-21-01"
        assert rec1["delivery_state"] == "pending"
        assert rec1["state"] is None
        assert rec1["worker_job_id"] is None
        assert rec1["companion"] == "limo"
        assert rec1["requester"] == "siro"
        assert rec1["executor"] == "limo"
        assert "task" not in rec1
        assert "bridge_id" not in rec1

        # 2. Retry the exact same request from Chat 2 (including explicit default fields).
        submit2 = _call_tool(client, CHAT2_TOKEN, "queue_task", {
            "request_id": "smoke-2026-11-21-01",
            "task": "Inspect status and emit DONE Queue API round-trip",
            "backend": "codex",
            "model": None,
            "priority": 5,
            "codex_fallback_authorized": False,
            "delegation_mode": "queue_only",
            "companion": "limo",
            "requester": "siro",
            "executor": "limo",
            "task_kind": "review",
        }).json()["result"]
        assert submit2["isError"] is False
        assert submit2["structuredContent"]["job_id"] == job_id
        assert submit2["structuredContent"] == rec1

        # Conflicting companion and executor labels fail fast at intake (400).
        bad_labels = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "bad-labels-1",
            "task": "Invalid companion/executor pair",
            "companion": "siro",
            "executor": "limo",
        }).json()["result"]
        assert bad_labels["isError"] is True
        assert bad_labels["structuredContent"]["error"]["status"] == 400

        # 3. Changed payload with same request_id conflicts (409).
        conflict = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "smoke-2026-11-21-01",
            "task": "Different task text",
        }).json()["result"]
        assert conflict["isError"] is True
        assert conflict["structuredContent"]["error"]["status"] == 409

        # 4. Yoga worker pulls outbound under its separate worker credential.
        claim_resp = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 8},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        )
        assert claim_resp.status_code == 200
        claim_body = claim_resp.json()
        assert claim_body["version"] == 1
        assert len(claim_body["claims"]) == 1
        assert claim_body["bindings"] == []
        claim = claim_body["claims"][0]
        assert claim["request"]["task"] == "Inspect status and emit DONE Queue API round-trip"
        assert claim["request"]["companion"] == "limo"
        assert claim["request"]["requester"] == "siro"
        assert claim["request"]["executor"] == "limo"

        # A second claim while leased yields zero claims (runs only once!).
        second_claim = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 8},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        )
        assert second_claim.status_code == 200
        assert second_claim.json()["claims"] == []

        # 5. Worker acks local commit (and repeating the exact ack is idempotent).
        ack_payload = {
            "version": 1,
            "bridge_id": claim["bridge_id"],
            "lease_id": claim["lease_id"],
            "job_id": 42,
        }
        assert client.post(
            "/queue/worker/ack",
            json=ack_payload,
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json() == {"version": 1, "ok": True}
        assert client.post(
            "/queue/worker/ack",
            json=ack_payload,
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json() == {"version": 1, "ok": True}

        # 6. Next poll offers the delivered non-terminal binding for status sync.
        poll2 = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 8},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()
        assert poll2["claims"] == []
        assert poll2["bindings"] == [{"bridge_id": claim["bridge_id"], "job_id": 42}]

        # 7. Worker publishes running status, then terminal done receipt.
        now[0] = 1_010.0
        running_snap = {
            "id": 42, "priority": 5, "state": "running", "attempts": 1,
            "result": None, "finished": None,
        }
        assert client.post(
            "/queue/worker/status",
            json={"version": 1, "bridge_id": claim["bridge_id"], "job_id": 42, "snapshot": running_snap},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).status_code == 200

        now[0] = 1_150.0  # > 120s stale window while unfinished
        stale_read = _call_tool(client, CHAT2_TOKEN, "get_task", {"job_id": job_id}).json()["result"]["structuredContent"]
        assert stale_read["state"] is None
        assert stale_read["snapshot"] is None
        assert stale_read["stale"] is True

        now[0] = 1_160.0
        terminal_receipt = {
            "status": "completed", "task_outcome": terminal_state,
            "execution_metadata": {"domain_state": terminal_state},
        }
        done_snap = {
            "id": 42, "priority": 5, "state": terminal_state, "attempts": 1,
            "result": terminal_receipt,
            "finished": now[0],
        }
        assert client.post(
            "/queue/worker/status",
            json={"version": 1, "bridge_id": claim["bridge_id"], "job_id": 42, "snapshot": done_snap},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).status_code == 200

        # Conflicting update after terminal receipt is rejected with 409.
        tamper = client.post(
            "/queue/worker/status",
            json={
                "version": 1,
                "bridge_id": claim["bridge_id"],
                "job_id": 42,
                "snapshot": {**done_snap, "result": {"receipt": "TAMPERED"}},
            },
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        )
        assert tamper.status_code == 409

        # 8. Another authorized chat retrieves the receipt by job_id AND by request_id.
        by_job_id = _call_tool(client, CHAT2_TOKEN, "get_task", {"job_id": job_id}).json()["result"]["structuredContent"]
        by_req_id = _call_tool(client, CHAT2_TOKEN, "get_task", {"request_id": "smoke-2026-11-21-01"}).json()["result"]["structuredContent"]
        assert by_job_id == by_req_id
        assert by_job_id["job_id"] == job_id
        assert by_job_id["delivery_state"] == "delivered"
        assert by_job_id["state"] == terminal_state
        assert by_job_id["worker_job_id"] == 42
        assert by_job_id["receipt"] == terminal_receipt
        listed = _call_tool(client, CHAT2_TOKEN, "list_jobs", {"state": terminal_state}).json()["result"]
        assert listed["structuredContent"]["items"][0]["job_id"] == job_id
        assert listed["structuredContent"]["items"][0]["receipt"] == terminal_receipt
        assert by_job_id["snapshot"] == done_snap
        assert by_job_id["stale"] is False
        assert by_job_id["companion"] == "limo"
        assert by_job_id["requester"] == "siro"
        assert by_job_id["executor"] == "limo"

        # Terminal job is no longer offered in bindings.
        poll3 = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 8},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()
        assert poll3 == {"version": 1, "claims": [], "bindings": []}


def test_authorization_boundaries_and_credential_separation(tmp_path):
    with _make_client(tmp_path) as client:
        # Owner "andres" submits a task attributed to companion "limo".
        created = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "private-job-1",
            "task": "Owner private task",
            "companion": "limo",
            "requester": "andres",
        }).json()["result"]["structuredContent"]
        job_id = created["job_id"]

        # 1. Unauthenticated caller cannot submit or read (HTTP 401).
        assert _call_mcp(client, None, "tools/call", {
            "name": "queue_task", "arguments": {"request_id": "x", "task": "y"},
        }).status_code == 401
        assert _call_mcp(client, "bogus-token", "tools/call", {
            "name": "get_task", "arguments": {"job_id": job_id},
        }).status_code == 401
        assert client.post("/queue/worker/claim", json={"version": 1, "limit": 1}).status_code == 401
        assert client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 1},
            headers={"Authorization": "Bearer bogus-worker-token"},
        ).status_code == 401

        # 2. Authenticated MCP caller WITHOUT queue grant cannot submit or read (403).
        for name, args in (
            ("queue_task", {"request_id": "unpriv-1", "task": "should fail"}),
            ("get_task", {"job_id": job_id}),
            ("get_task", {"request_id": "private-job-1"}),
        ):
            res = _call_tool(client, UNPRIVILEGED_MCP_TOKEN, name, args).json()["result"]
            assert res["isError"] is True
            assert res["structuredContent"]["error"]["status"] == 403

        # 3. Different authenticated owner CANNOT read andres's task by job_id or request_id.
        for args in ({"job_id": job_id}, {"request_id": "private-job-1"}):
            res = _call_tool(client, OTHER_OWNER_TOKEN, "get_task", args).json()["result"]
            assert res["isError"] is True
            assert res["structuredContent"]["error"]["status"] == 404

        # Even if other-owner submits with companion="limo" and same request_id,
        # it is isolated to other-owner and other-route; it does not collide with andres.
        other_created = _call_tool(client, OTHER_OWNER_TOKEN, "queue_task", {
            "request_id": "private-job-1",
            "task": "Other owner task",
            "companion": "limo",
            "requester": "andres",
        }).json()["result"]["structuredContent"]
        assert other_created["job_id"] != job_id

        # 4. Worker credential CANNOT call /mcp (HTTP 403).
        assert _call_mcp(client, WORKER_YOGA_TOKEN, "tools/list").status_code == 403
        assert _call_mcp(client, WORKER_YOGA_TOKEN, "tools/call", {
            "name": "get_task", "arguments": {"job_id": job_id},
        }).status_code == 403

        # 5. Owner credentials CANNOT call /queue/worker/* (HTTP 403).
        for owner_tok in (CHAT1_TOKEN, UNPRIVILEGED_MCP_TOKEN):
            for path in ("/queue/worker/claim", "/queue/worker/ack", "/queue/worker/status"):
                r = client.post(
                    path,
                    json={"version": 1, "limit": 1},
                    headers={"Authorization": f"Bearer {owner_tok}"},
                )
                assert r.status_code == 403

        # 6. Worker on route B CANNOT claim or ack route A's job.
        claim_a = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 8},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()["claims"][0]
        cross_ack = client.post(
            "/queue/worker/ack",
            json={
                "version": 1,
                "bridge_id": claim_a["bridge_id"],
                "lease_id": claim_a["lease_id"],
                "job_id": 99,
            },
            headers={"Authorization": f"Bearer {WORKER_OTHER_TOKEN}"},
        )
        assert cross_ack.status_code == 404


def test_overlapping_worker_and_owner_credentials_rejected_at_startup(tmp_path):
    with pytest.raises(ValueError, match="distinct"):
        _make_client(
            tmp_path,
            queue_workers=[QueueWorkerBinding(token=CHAT1_TOKEN, route="yoga-primary")],
        )
    with pytest.raises(ValueError, match="distinct"):
        _make_client(
            tmp_path,
            queue_workers=[
                QueueWorkerBinding(token=WORKER_YOGA_TOKEN, route="route-a"),
                QueueWorkerBinding(token=WORKER_YOGA_TOKEN, route="route-b"),
            ],
        )


def test_settings_from_env_parses_queue_configuration(tmp_path, monkeypatch):
    assert MCPSettings().queue_control_routes == []
    monkeypatch.setenv("MCP_QUEUE_DB_PATH", str(tmp_path / "env-relay.sqlite3"))
    monkeypatch.setenv("MCP_QUEUE_DEFAULT_ROUTE", "yoga-env")
    monkeypatch.setenv("MCP_QUEUE_CONTROL_ROUTES", "yoga-env,yoga-staging")
    monkeypatch.setenv("MCP_QUEUE_OAUTH_OWNER", "andres")
    monkeypatch.setenv("MCP_QUEUE_OAUTH_ALLOWED_CLIENTS", "c1,c2")
    monkeypatch.setenv("MCP_QUEUE_WORKER_TOKEN", "env-worker-secret")
    monkeypatch.setenv("MCP_QUEUE_WORKER_ID", "yoga-env-poller")
    monkeypatch.setenv(
        "MCP_QUEUE_CALLERS_JSON",
        json.dumps([{"token": "env-caller-secret", "owner": "andres", "route": "yoga-env", "label": "env-chat"}]),
    )
    settings = MCPSettings.from_env()
    assert settings.queue_db_path == str(tmp_path / "env-relay.sqlite3")
    assert settings.queue_default_route == "yoga-env"
    assert settings.queue_control_routes == ["yoga-env", "yoga-staging"]
    assert settings.queue_oauth_owner == "andres"
    assert settings.queue_oauth_allowed_clients == ["c1", "c2"]
    assert len(settings.queue_callers) == 1
    assert settings.queue_callers[0].owner == "andres"
    assert len(settings.queue_workers) == 1
    assert settings.queue_workers[0].route == "yoga-env"
    assert settings.queue_workers[0].worker_id == "yoga-env-poller"


def test_auth_disabled_fails_closed_for_queue_tools(tmp_path):
    with _make_client(tmp_path, auth_required=False) as client:
        listed = _call_mcp(client, None, "tools/list").json()["result"]["tools"]
        assert not ({t["name"] for t in listed} & {"queue_task", "get_task"})
        res = _call_mcp(client, None, "tools/call", {
            "name": "queue_task",
            "arguments": {"request_id": "anon-1", "task": "blocked"},
        }).json()["result"]
        assert res["isError"] is True
        assert res["structuredContent"]["error"]["status"] == 403


def test_oauth_multi_session_owner_sharing_and_allowlist(tmp_path):
    async def fake_admin_verify(secret: str, totp_code: str) -> bool:
        return secret == "root-secret" and totp_code == "123456"

    settings = _make_settings(
        tmp_path,
        queue_oauth_owner="andres",
        queue_default_route="yoga-primary",
    )
    app = create_mcp_app(bridge=FakeBridge(), settings=settings, admin_verify=fake_admin_verify)
    with TestClient(app) as client:
        _, token_session_1 = _oauth_mint_token(client, "Claude Chat 1")
        client_id_2, token_session_2 = _oauth_mint_token(client, "ChatGPT Chat 2")

        # Chat 1 submits via OAuth.
        submitted = _call_tool(client, token_session_1, "queue_task", {
            "request_id": "oauth-req-1",
            "task": "Cross-client OAuth test",
            "companion": "limo",
        }).json()["result"]
        assert submitted["isError"] is False
        job_id = submitted["structuredContent"]["job_id"]

        # Chat 2 (different OAuth client_id, same owner) reads and retries idempotently.
        retried = _call_tool(client, token_session_2, "queue_task", {
            "request_id": "oauth-req-1",
            "task": "Cross-client OAuth test",
            "companion": "limo",
        }).json()["result"]["structuredContent"]
        assert retried["job_id"] == job_id

        fetched = _call_tool(client, token_session_2, "get_task", {"job_id": job_id}).json()["result"]["structuredContent"]
        assert fetched["job_id"] == job_id

        # OAuth owner token is still rejected on worker routes (403).
        assert client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 1},
            headers={"Authorization": f"Bearer {token_session_1}"},
        ).status_code == 403

        # Restricting queue_oauth_allowed_clients denies non-listed OAuth clients.
        settings.queue_oauth_allowed_clients = [client_id_2]
        denied = _call_tool(client, token_session_1, "get_task", {"job_id": job_id}).json()["result"]
        assert denied["isError"] is True
        assert denied["structuredContent"]["error"]["status"] == 403


def test_worker_http_limits_leases_persistence_and_redacted_logs(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    now = [2_000.0]
    secret_task_text = "TOP-SECRET-TASK-PAYLOAD-XYZ"
    secret_receipt_text = "TOP-SECRET-RECEIPT-BODY-999"

    # First process: submit and test lease expiry + worker error handling.
    with _make_client(tmp_path, clock=lambda: now[0], queue_worker_rate_limit_per_minute=20) as client:
        sub = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "durable-restart-1",
            "task": secret_task_text,
            "companion": "limo",
        }).json()["result"]["structuredContent"]
        job_id = sub["job_id"]

        # Oversized worker body (> 1 MiB) is rejected with 413 before parsing.
        oversized = client.post(
            "/queue/worker/claim",
            content=b"{" + (b" " * MAX_BODY) + b"}",
            headers={
                "Authorization": f"Bearer {WORKER_YOGA_TOKEN}",
                "Content-Type": "application/json",
            },
        )
        assert oversized.status_code == 413

        # Malformed JSON -> 400.
        bad_json = client.post(
            "/queue/worker/claim",
            content=b"{not-json",
            headers={
                "Authorization": f"Bearer {WORKER_YOGA_TOKEN}",
                "Content-Type": "application/json",
            },
        )
        assert bad_json.status_code == 400

        # Expired lease enters delivery_uncertain and rejects late ack (409).
        claim = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 1},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()["claims"][0]
        now[0] = claim["deadline"]
        read_uncertain = _call_tool(client, CHAT2_TOKEN, "get_task", {"job_id": job_id}).json()["result"]["structuredContent"]
        assert read_uncertain["delivery_state"] == "delivery_uncertain"
        late_ack = client.post(
            "/queue/worker/ack",
            json={
                "version": 1,
                "bridge_id": claim["bridge_id"],
                "lease_id": claim["lease_id"],
                "job_id": 1,
            },
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        )
        assert late_ack.status_code == 409

        # Submit a second task and complete it to check receipt redaction in logs.
        sub2 = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "durable-restart-2",
            "task": secret_task_text,
            "companion": "siro",
        }).json()["result"]["structuredContent"]
        claim2 = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 1},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()["claims"][0]
        assert client.post(
            "/queue/worker/ack",
            json={"version": 1, "bridge_id": claim2["bridge_id"], "lease_id": claim2["lease_id"], "job_id": 2},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).status_code == 200
        assert client.post(
            "/queue/worker/status",
            json={
                "version": 1,
                "bridge_id": claim2["bridge_id"],
                "job_id": 2,
                "snapshot": {
                    "id": 2, "priority": 0, "state": "done", "attempts": 1,
                    "result": {"receipt": secret_receipt_text}, "finished": now[0],
                },
            },
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).status_code == 200

    # Second process (simulated restart): same SQLite DB retains jobs and deduplication!
    with _make_client(tmp_path, clock=lambda: now[0]) as restarted:
        retry = _call_tool(restarted, CHAT2_TOKEN, "queue_task", {
            "request_id": "durable-restart-2",
            "task": secret_task_text,
            "companion": "siro",
        }).json()["result"]["structuredContent"]
        assert retry["job_id"] == sub2["job_id"]
        assert retry["state"] == "done"
        assert retry["receipt"] == {"receipt": secret_receipt_text}

    # Verify logs contain NO credentials, task payload, or receipt content.
    assert CHAT1_TOKEN not in caplog.text
    assert CHAT2_TOKEN not in caplog.text
    assert WORKER_YOGA_TOKEN not in caplog.text
    assert secret_task_text not in caplog.text
    assert secret_receipt_text not in caplog.text


def test_worker_rate_limit_enforced(tmp_path):
    with _make_client(tmp_path, queue_worker_rate_limit_per_minute=2) as client:
        headers = {"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"}
        assert client.post("/queue/worker/claim", json={"version": 1, "limit": 1}, headers=headers).status_code == 200
        assert client.post("/queue/worker/claim", json={"version": 1, "limit": 1}, headers=headers).status_code == 200
        limited = client.post("/queue/worker/claim", json={"version": 1, "limit": 1}, headers=headers)
        assert limited.status_code == 429


def test_worker_heartbeat_records_liveness_and_enforces_auth(tmp_path):
    now = [3_000.0]
    with _make_client(tmp_path, clock=lambda: now[0]) as client:
        sub = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "hb-check-1",
            "task": "Verify heartbeat visibility",
        }).json()["result"]["structuredContent"]
        assert sub["worker_heartbeat_at"] is None

        # Unauthenticated and owner credentials rejected on heartbeat.
        assert client.post("/queue/worker/heartbeat", json={"version": 1, "worker_state": "running"}).status_code == 401
        assert client.post(
            "/queue/worker/heartbeat",
            json={"version": 1, "worker_state": "running"},
            headers={"Authorization": f"Bearer {CHAT1_TOKEN}"},
        ).status_code == 403

        # Invalid worker_state rejected with 400.
        assert client.post(
            "/queue/worker/heartbeat",
            json={"version": 1, "worker_state": "bogus"},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).status_code == 400

        # Valid heartbeat from Yoga worker updates observed_at surfaced in get_task.
        now[0] = 3_045.5
        hb = client.post(
            "/queue/worker/heartbeat",
            json={"version": 1, "worker_state": "running", "queued_local": 1, "running_local": 0},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        )
        assert hb.status_code == 200
        assert hb.json() == {"version": 1, "ok": True, "observed_at": 3_045.5}

        fetched = _call_tool(client, CHAT2_TOKEN, "get_task", {"job_id": sub["job_id"]}).json()["result"]["structuredContent"]
        assert fetched["worker_heartbeat_at"] == 3_045.5


def test_tier_medium_alias_normalizes_to_mid(tmp_path):
    with _make_client(tmp_path) as client:
        sub = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "tier-medium-alias-check",
            "task": "Verify medium tier alias",
            "backend": "codex",
            "tier": "medium",
        }).json()["result"]
        assert sub["isError"] is False
        retry = _call_tool(client, CHAT2_TOKEN, "queue_task", {
            "request_id": "tier-medium-alias-check",
            "task": "Verify medium tier alias",
            "backend": "codex",
            "tier": "mid",
        }).json()["result"]
        assert retry["isError"] is False
        assert retry["structuredContent"]["job_id"] == sub["structuredContent"]["job_id"]
        claim = client.post(
            "/queue/worker/claim",
            json={"version": 1, "limit": 1},
            headers={"Authorization": f"Bearer {WORKER_YOGA_TOKEN}"},
        ).json()["claims"][0]
        assert claim["request"]["tier"] == "mid"


def test_jobqueue_relay_client_end_to_end_round_trip(tmp_path):
    """Exercise actual jobqueue.relay_client.RelayClient + local queue DB
    against the Companions MCP FastAPI app when /home/agent/work is on sys.path."""
    relay_client = pytest.importorskip("jobqueue.relay_client")
    local_worker = pytest.importorskip("taskqueue.worker")

    with _make_client(tmp_path) as client:
        # 1. Companion in Chat 1 submits a task.
        first = _call_tool(client, CHAT1_TOKEN, "queue_task", {
            "request_id": "yoga-e2e-001",
            "task": "Verify queue relay round trip and reply DONE Queue round-trip ok",
            "backend": "codex",
            "priority": 10,
            "effort": "medium",
            "requester": "siro",
            "executor": "limo",
            "task_kind": "review",
            "delegation_mode": "queue_only",
        }).json()["result"]["structuredContent"]
        stable_job_id = first["job_id"]

        # 2. Retry the exact same request from Chat 2 -> identical job ID, no duplicate.
        retry = _call_tool(client, CHAT2_TOKEN, "queue_task", {
            "request_id": "yoga-e2e-001",
            "task": "Verify queue relay round trip and reply DONE Queue round-trip ok",
            "backend": "codex",
            "priority": 10,
            "effort": "medium",
            "requester": "siro",
            "executor": "limo",
            "task_kind": "review",
            "delegation_mode": "queue_only",
        }).json()["result"]["structuredContent"]
        assert retry["job_id"] == stable_job_id

        # 3. Unauthorized caller cannot submit or read.
        unauth = _call_tool(client, UNPRIVILEGED_MCP_TOKEN, "get_task", {"job_id": stable_job_id}).json()["result"]
        assert unauth["isError"] is True
        assert unauth["structuredContent"]["error"]["status"] == 403

        # 4. Yoga's real RelayClient pulls outbound using its separate worker credential.
        def asgi_transport(host, port, path, headers, body, timeout):
            assert host == "companions.local"
            assert port == 443
            assert path.startswith("/queue/worker/")
            resp = client.post(path, content=body, headers=headers)
            if resp.status_code != 200:
                raise relay_client.RelayError(f"Relay returned HTTP {resp.status_code}")
            return resp.content

        with tempfile.TemporaryDirectory() as yoga_state_dir:
            with patch.object(local_worker, "STATE", Path(yoga_state_dir)):
                poller = relay_client.RelayClient(
                    "https://companions.local",
                    WORKER_YOGA_TOKEN,
                    transport=asgi_transport,
                )
                hb = poller.heartbeat("idle", queued_local=0, running_local=0)
                assert hb["ok"] is True

                poll1 = poller.poll_once()
                assert poll1 == {"delivered": 1, "published": 0, "rejected": 0}

                # Confirm Yoga's local DB has exactly ONE job and ONE intake mapping.
                with closing(local_worker.connect()) as local_db:
                    jobs = local_db.execute("SELECT id, state FROM jobs").fetchall()
                    intakes = local_db.execute("SELECT request_id, job_id FROM intake_requests").fetchall()
                    prompt = local_db.execute(
                        "SELECT backend, effort, companion, requester, executor, task_kind, delegation_mode "
                        "FROM prompts WHERE job_id = 1"
                    ).fetchone()
                    assert [tuple(j) for j in jobs] == [(1, "queued")]
                    assert len(intakes) == 1
                    assert tuple(prompt) == ("codex", "medium", "limo", "siro", "limo", "review", "queue_only")

                    # Simulate Yoga local worker completing the single execution and recording its receipt.
                    local_db.execute(
                        "UPDATE jobs SET state = 'done', attempts = 1, result = ?, finished = ? WHERE id = 1",
                        (json.dumps({"receipt": "DONE Queue round-trip ok", "worker": "yoga"}), 1_795_290_500.0),
                    )
                    local_db.commit()

                # Poll again to push the terminal snapshot back to Companions MCP.
                poll2 = poller.poll_once()
                assert poll2 == {"delivered": 0, "published": 1, "rejected": 0}

                # Further poll sees nothing pending and nothing non-terminal.
                poll3 = poller.poll_once()
                assert poll3 == {"delivered": 0, "published": 0, "rejected": 0}

        # 5. Second authorized chat retrieves the terminal receipt by job_id and request_id.
        receipt_by_job = _call_tool(client, CHAT2_TOKEN, "get_task", {"job_id": stable_job_id}).json()["result"]["structuredContent"]
        receipt_by_req = _call_tool(client, CHAT2_TOKEN, "get_task", {"request_id": "yoga-e2e-001"}).json()["result"]["structuredContent"]
        assert receipt_by_job == receipt_by_req
        assert receipt_by_job["job_id"] == stable_job_id
        assert receipt_by_job["delivery_state"] == "delivered"
        assert receipt_by_job["state"] == "done"
        assert receipt_by_job["worker_job_id"] == 1
        assert receipt_by_job["worker_heartbeat_at"] is not None
        assert receipt_by_job["receipt"] == {"receipt": "DONE Queue round-trip ok", "worker": "yoga"}
        assert receipt_by_job["companion"] is None
        assert receipt_by_job["requester"] == "siro"
        assert receipt_by_job["executor"] == "limo"

        # Confirm relay SQLite has exactly 1 row total.
        with closing(sqlite3.connect(tmp_path / "queue-relay.sqlite3")) as relay_db:
            count = relay_db.execute("SELECT COUNT(*) FROM relay_requests").fetchone()[0]
            assert count == 1


def test_control_authorization_idempotency_priority_and_withdrawal(tmp_path):
    callers = [
        QueueCallerBinding(CHAT1_TOKEN, "andres", "prod", routes=("prod", "dev")),
        QueueCallerBinding(CHAT2_TOKEN, "andres", "prod"),
        QueueCallerBinding(OTHER_OWNER_TOKEN, "other", "dev"),
    ]
    workers = [QueueWorkerBinding(WORKER_YOGA_TOKEN, "prod"), QueueWorkerBinding(WORKER_OTHER_TOKEN, "dev")]
    settings = dict(queue_default_route="prod", queue_environment_routes={"production": "prod", "development": "dev"},
                    queue_control_routes=["prod", "dev"],
                    queue_callers=callers, queue_workers=workers, queue_operator_owners=["andres"])

    def call(http, name, arguments, token=CHAT1_TOKEN):
        return _call_tool(http, token, name, arguments).json()["result"]["structuredContent"]

    def worker(http, token, operation="control", expected=200, **fields):
        response = http.post(f"/queue/worker/{operation}", headers=_headers(token),
                             json={"version": 1, **fields})
        assert response.status_code == expected, response.text
        return response.json()

    with _make_client(tmp_path, **settings) as http:
        for name in ("first", "move", "withdraw", "skip"):
            job = call(http, "queue_task", {"request_id": name, "task": name, "environment": "development"})
            assert job["routing"]["queue_route"] == "dev"
        first, move, withdraw, skip = [
            call(http, "get_task", {"request_id": name})["job_id"]
            for name in ("first", "move", "withdraw", "skip")
        ]
        call(http, "queue_task", {"request_id": "prod", "task": "production"})
        args = {"request_id": "move-early", "action": "reorder", "job_id": move,
                "priority": 50, "environment": "development"}
        assert call(http, "queue_control", args, CHAT2_TOKEN)["error"]["status"] == 403
        assert call(http, "queue_control", args, UNPRIVILEGED_MCP_TOKEN)["error"]["status"] == 403
        other_args = {key: value for key, value in args.items() if key != "environment"}
        assert call(http, "queue_control", other_args, OTHER_OWNER_TOKEN)["error"]["status"] == 404
        assert call(http, "queue_control", {"request_id": "pause", "action": "pause"},
                    OTHER_OWNER_TOKEN)["error"]["status"] == 403
        assert call(http, "queue_control", args)["outcome"] == "reordered"
        assert call(http, "queue_control", {**args, "priority": 90})["error"]["status"] == 409
        for action, target, outcome in (("cancel", withdraw, "cancelled"), ("skip", skip, "skipped")):
            control = {"request_id": action, "action": action, "job_id": target, "environment": "development"}
            receipt = call(http, "queue_control", control)
            assert receipt["outcome"] == outcome and receipt == call(http, "queue_control", control)
            task = call(http, "get_task", {"job_id": target})
            assert task["delivery_state"] == "withdrawn" and task["worker_job_id"] is None
            assert task["snapshot"]["attempts"] == 0
            assert task["receipt"]["error"]["code"] == f"queue_{outcome}"
        assert call(http, "list_jobs", {"environment": "development"})["total"] == 4
        assert call(http, "list_jobs", {}, CHAT2_TOKEN)["total"] == 1
        assert call(http, "get_task", {"job_id": first}, CHAT2_TOKEN)["error"]["status"] == 404
        claims = worker(http, WORKER_OTHER_TOKEN, "claim", limit=8)["claims"]
        assert [(claim["request"]["task"], claim["request"]["priority"]) for claim in claims] == [
            ("move", 50), ("first", 0),
        ]
        assert call(http, "queue_control", {**args, "action": "cancel", "request_id": "leased-cancel"}
                    | {"priority": None})["error"]["status"] == 400
        assert call(http, "queue_control", {"action": "cancel", "job_id": move,
                    "request_id": "leased-cancel", "environment": "development"})["error"]["status"] == 409
        worker(http, WORKER_OTHER_TOKEN, "ack", bridge_id=claims[0]["bridge_id"],
               lease_id=claims[0]["lease_id"], job_id=11)
        stop = {"request_id": "stop", "action": "stop", "job_id": move, "environment": "development"}
        submitted = call(http, "queue_control", stop)
        assert submitted["state"] == "pending"
        assert worker(http, WORKER_YOGA_TOKEN)["control"] is None
        worker(http, CHAT1_TOKEN, expected=403)
        worker(http, WORKER_YOGA_TOKEN, expected=404, control_id=submitted["control_id"],
               outcome="stop_requested")
        control = worker(http, WORKER_OTHER_TOKEN)["control"]
        assert control["control_id"] == submitted["control_id"]
        assert control["bridge_id"] == claims[0]["bridge_id"]
        assert worker(http, WORKER_OTHER_TOKEN)["control"] == control  # No ACK yet.

    with _make_client(tmp_path, **settings) as restarted:
        assert worker(restarted, WORKER_OTHER_TOKEN)["control"] == control
        for _ in range(2):
            worker(restarted, WORKER_OTHER_TOKEN, control_id=control["control_id"], outcome="stop_requested")
        worker(restarted, WORKER_OTHER_TOKEN, expected=409,
               control_id=control["control_id"], outcome="not_running")
        assert call(restarted, "queue_control", stop)["outcome"] == "stop_requested"
        assert worker(restarted, WORKER_OTHER_TOKEN)["control"] is None


def test_control_routes_default_disabled_for_primary_and_development(tmp_path):
    settings = {
        "queue_default_route": "yoga-primary",
        "queue_environment_routes": {"production": "yoga-primary", "development": "yoga-development"},
        "queue_callers": [QueueCallerBinding(
            CHAT1_TOKEN, "andres", "yoga-primary", routes=("yoga-primary", "yoga-development"),
        )],
        "queue_workers": [
            QueueWorkerBinding(WORKER_YOGA_TOKEN, "yoga-primary"),
            QueueWorkerBinding(WORKER_OTHER_TOKEN, "yoga-development"),
        ],
        "queue_operator_owners": ["andres"],
        "queue_control_routes": [],
    }
    with _make_client(tmp_path, **settings) as http:
        primary = _call_tool(http, CHAT1_TOKEN, "queue_task", {
            "request_id": "primary-still-accepts", "task": "Existing intake remains enabled",
        }).json()["result"]["structuredContent"]
        development = _call_tool(http, CHAT1_TOKEN, "queue_task", {
            "request_id": "development-still-accepts", "task": "Existing staging intake remains enabled",
            "environment": "development",
        }).json()["result"]["structuredContent"]
        assert primary["routing"]["queue_route"] == "yoga-primary"
        assert development["routing"]["queue_route"] == "yoga-development"
        names = {tool["name"] for tool in _call_mcp(http, CHAT1_TOKEN, "tools/list").json()["result"]["tools"]}
        assert {"queue_task", "get_task", "list_jobs", "queue_control"} <= names

        primary_control = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "cancel", "request_id": "disabled-primary-cancel", "job_id": primary["job_id"],
        }).json()["result"]["structuredContent"]
        development_control = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "cancel", "request_id": "disabled-development-cancel", "job_id": development["job_id"],
            "environment": "development",
        }).json()["result"]["structuredContent"]
        assert primary_control["error"]["status"] == 403
        assert development_control["error"]["status"] == 403
        assert "disabled" in primary_control["error"]["message"]
        assert "disabled" in development_control["error"]["message"]

        assert _call_tool(http, CHAT1_TOKEN, "get_task", {"job_id": primary["job_id"]}).json()[
            "result"]["structuredContent"]["delivery_state"] == "pending"
        assert _call_tool(http, CHAT1_TOKEN, "list_jobs", {"environment": "development"}).json()[
            "result"]["structuredContent"]["total"] == 1
        with closing(sqlite3.connect(http.app.state.queue_store.path)) as db:
            assert db.execute("SELECT COUNT(*) FROM relay_controls").fetchone()[0] == 0


def test_disabled_control_route_allows_existing_receipt_replay_only(tmp_path):
    with _make_client(tmp_path, queue_control_routes=["yoga-primary"],
                      queue_operator_owners=["andres"]) as http:
        accepted = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "pause", "request_id": "accepted-before-disable",
        }).json()["result"]["structuredContent"]
        assert accepted["state"] == "pending"
        http.app.state.settings.queue_control_routes = []

        replay = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "pause", "request_id": "accepted-before-disable",
        }).json()["result"]["structuredContent"]
        denied = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "resume", "request_id": "new-while-disabled",
        }).json()["result"]["structuredContent"]
        assert replay == accepted
        assert denied["error"]["status"] == 403
        http.app.state.settings.queue_operator_owners = []
        revoked_replay = _call_tool(http, CHAT1_TOKEN, "queue_control", {
            "action": "pause", "request_id": "accepted-before-disable",
        }).json()["result"]["structuredContent"]
        assert revoked_replay["error"]["status"] == 403
