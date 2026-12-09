"""Tests separating Queue task closeouts from companion conversations and memories."""

from pathlib import Path
import pytest
from fastapi.testclient import TestClient

from profile_os.api import create_app
from profile_os.bridge import ToolBridge
from profile_os.mcp_server import (
    CloseoutCodeState,
    MCPSettings,
    QueueCallerBinding,
    QueueWorkerBinding,
    create_mcp_app,
)
from profile_os.storage import Store


def test_task_participation_memory_upsert_and_conversation_independence(tmp_path):
    store = Store(tmp_path / "data")
    store.create_profile("limo", "Limo", "Thunder gecko.", "Build software.")
    store.closeout("limo", "Conversation facts stay separate", "dry thunder", "Andres: check\nLimo: ok")
    initial_state = store.boot("limo")["compact_state"]
    initial_log = store.recent_session_log("limo")
    initial_exchanges = store.recent_exchanges("limo")

    first = store.upsert_task_participation_memory(
        "limo",
        "job-64",
        content="Participated in job-64 (Separate task closeouts) as executor; outcome: blocked.",
        tags=["task_outcome:blocked"],
    )
    second = store.upsert_task_participation_memory(
        "limo",
        "job-64",
        content="Participated in job-64 (Separate task closeouts) as executor; outcome: done.",
        tags=["task_outcome:done"],
    )
    assert first["id"] == second["id"]
    memories = store.all_memories("limo")
    assert len(memories) == 1
    assert "outcome: done" in memories[0]["content"]
    assert "task_participation:job-64" in memories[0]["tags"]

    # Conversation lifecycle artifacts remain completely independent.
    assert store.boot("limo")["compact_state"] == initial_state
    assert store.recent_session_log("limo") == initial_log
    assert store.recent_exchanges("limo") == initial_exchanges
    assert len(store.recent_closeouts("limo", limit=10)) == 1


def test_task_memories_endpoint_auth_and_upsert(tmp_path):
    app = create_app(data_dir=str(tmp_path / "auth_data"), auth_enabled=True, do_seed=False)
    app.state.store.create_profile("limo", "Limo", "Gecko.", "Ship code.")
    app.state.store.create_profile("tara", "Tara", "Helper.", "Coordinate.")
    principal = app.state.access.create_principal("bridge", "Bridge")
    token = "test-bridge-secret"
    app.state.access.create_credential(principal["id"], "test", token)
    app.state.access.grant(principal["id"], "remember", profile_id="limo")

    with TestClient(app) as client:
        # Unauthenticated rejected
        assert client.post("/profiles/limo/task-memories", json={"task_key": "job-1", "content": "x"}).status_code == 401
        # Missing grant for tara rejected
        assert client.post(
            "/profiles/tara/task-memories",
            headers={"Authorization": f"Bearer {token}"},
            json={"task_key": "job-1", "content": "x"},
        ).status_code == 403
        # Authorized upsert succeeds and updates in place
        r1 = client.post(
            "/profiles/limo/task-memories",
            headers={"Authorization": f"Bearer {token}"},
            json={"task_key": "job-64", "content": "Participated in job-64 as executor; outcome: blocked."},
        )
        assert r1.status_code == 200
        r2 = client.post(
            "/profiles/limo/task-memories",
            headers={"Authorization": f"Bearer {token}"},
            json={"task_key": "job-64", "content": "Participated in job-64 as executor; outcome: done."},
        )
        assert r2.status_code == 200
        assert r1.json()["id"] == r2.json()["id"]
        assert len(app.state.store.all_memories("limo")) == 1
