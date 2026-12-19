"""C-01: automatic selection is disjoint; explicit recall retains existing ACLs."""
import json

import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from profile_os.api import create_app
from profile_os.bridge import ToolBridge, ToolBridgeError
from profile_os.mcp_server import MCPToolRunner, CloseoutCodeState
from profile_os.storage import Store
from profile_os.tool_schemas import START_SESSION, MCP_CLOSEOUT

TECHNICAL = dict(
    objective="TECHNICAL_CANARY: split continuity", outcome="completed",
    changes="Added category selection in isolated worktree.",
    validation="pytest: focused assertions passed; live acceptance not run.",
    deployment_status="Not deployed. No live service changes.",
    remaining_work="Owner review and separately authorized deployment.",
    risks="Historical records retain conversational default; no prose classification.",
    references="repo/path.py; branch c01; test result artifact.",
)


@pytest.fixture
def env(tmp_path):
    app = create_app(data_dir=str(tmp_path / "data"), auth_enabled=False)
    with TestClient(app) as c:
        b = ToolBridge(client=c)
        r = MCPToolRunner(b, closeout_signing_key="test",
                         closeout_code_state=CloseoutCodeState(str(tmp_path / "codes.db")))
        yield app.state.store, c, b, r


def technical_close(r, **payload):
    prepared = r.call("closeout", {"profile_id": "tara", "category": "technical"})
    Draft202012Validator(MCP_CLOSEOUT).validate(prepared)
    assert prepared["category"] == "technical"
    assert "validation" in str(prepared["instructions"])
    completed = r.call("closeout", {"code": prepared["code"], "technical": payload or TECHNICAL})
    Draft202012Validator(MCP_CLOSEOUT).validate(completed)
    return completed["closeout"]


def test_modes_select_corresponding_memories_state_logs_and_examples(env):
    s,c,b,r = env
    r.call("remember", dict(profile_id="tara", kind="note", content="CONVERSATIONAL_MEMORY"))
    r.call("remember", dict(profile_id="tara", kind="decision", content="TECHNICAL_MEMORY", category="technical"))
    b.closeout("tara", "CONVERSATIONAL_FACT", "CONVERSATIONAL_TEXTURE", "User: CONVERSATIONAL_EXCHANGE")
    before = s.boot("tara")["compact_state"]
    technical_close(r)
    assert s.boot("tara")["compact_state"] == before
    for args in ({}, {"mode":"conversation"}, {"mode":"conversation","hydration":"full"},
                 {"mode":"secondary"}, {"mode":"forum"}, {"mode":"forum","hydration":"full"}):
        packet = r.call("summon_companion", {"profile_id":"tara", **args})
        Draft202012Validator(START_SESSION).validate(packet)
        text = json.dumps(packet)
        assert "CONVERSATIONAL_MEMORY" in text
        assert "CONVERSATIONAL_EXCHANGE" in text
        assert "TECHNICAL_" not in text
    for hydration in ("full", "delta"):
        packet = r.call("summon_companion", dict(profile_id="tara", mode="workbench", hydration=hydration,
                       session={"available_sections":["system_contracts"]}))
        Draft202012Validator(START_SESSION).validate(packet)
        assert "memories" not in packet
        assert "soul" not in packet
        assert "TECHNICAL_CANARY" in packet["compact_state"]
        assert "TECHNICAL_CANARY" not in str(packet["recent_session_log"])
        assert "CONVERSATIONAL_" not in json.dumps(packet)
        assert "recent_exchanges" not in packet
        # Technical memories remain retrievable on demand via search_memories.
        hits = b.search_memories("tara", "TECHNICAL_MEMORY")
        assert any(h["content"] == "TECHNICAL_MEMORY" for h in hits)
    # Writing another conversation must not erase the latest technical state.
    b.closeout("tara", "new conversation", "texture", "User: bye")
    assert "TECHNICAL_CANARY" in s.boot("tara", category="technical")["compact_state"]
    for mode in ("editor", "actor"):
        packet = r.call("summon_companion", dict(profile_id="tara", mode=mode, hydration="full"))
        assert not {"memories","compact_state","recent_session_log"} & packet.keys()


def test_search_and_exact_read_cross_categories_and_reclassification(env):
    s,c,b,r = env
    ev = b.remember("tara", "note", "category needle", category="technical")
    conv = b.closeout("tara", "category needle", "texture", "User: bye")
    tech = technical_close(r, **{**TECHNICAL, "objective":"category needle"})
    hits = b.search_context("tara", "category needle")
    assert {h["item"]["id"] for h in hits} == {ev["id"],conv["id"],tech["id"]}
    assert {h["item"]["category"] for h in hits} == {"conversational","technical"}
    assert b.get_closeout("tara", tech["id"])["technical"] == tech["technical"]
    assert b.get_closeout("tara", conv["id"])["category"] == "conversational"
    updated = r.call("update_memory", dict(profile_id="tara", event_id=ev["id"], category="conversational"))
    assert updated["id"] == ev["id"]
    assert not s.boot("tara", category="technical")["recent_memories"]
    assert s.boot("tara")["recent_memories"][0]["id"] == ev["id"]


def test_contract_validation_code_binding_retry_and_replay(env):
    s,c,b,r = env
    prepared = r.call("closeout", dict(profile_id="tara",category="technical"))
    code = prepared["code"]
    for args in ({"facts":"x","texture":"x","exchange":"x"},
                 {"technical": TECHNICAL,"category":"conversational"},
                 {"technical": {"objective":"missing fields"}},
                 {"technical": {**TECHNICAL,"validation":"  "}},
                 {"technical": {**TECHNICAL,"outcome":"done"}}):
        with pytest.raises(ToolBridgeError):
            r.call("closeout", {"code":code, **args})
    assert not s.search_closeouts("tara", "CANARY")
    r.call("closeout", {"code":code, "technical":TECHNICAL})
    with pytest.raises(ToolBridgeError, match="already been used"):
        r.call("closeout", {"code":code, "technical":TECHNICAL})
    conversational = r.call("closeout", {"profile_id":"tara"})
    with pytest.raises(ToolBridgeError, match="category bound"):
        r.call("closeout", {"code":conversational["code"],"technical":TECHNICAL})
    # Direct HTTP must enforce the same mutually exclusive contract.
    for body in ({"category":"technical"}, {"category":"technical","technical":TECHNICAL,"texture":"x"},
                 {"technical":TECHNICAL}, {"facts":"x"}, {"category":"unknown"}):
        assert c.post("/profiles/tara/closeout",json=body).status_code == 422
    assert c.post("/profiles/tara/memories",json=dict(kind="note", content="x",category="unknown")).status_code == 422


def test_additive_migration_preserves_historical_rows_and_mirror(tmp_path):
    path = tmp_path / "data"
    s = Store(path)
    s.create_profile("fox", "Fox", "A fox", "Maintain systems")
    old = s.remember("fox", dict(kind="note",content="legacy event"))
    close = s.closeout("fox", "legacy fact", "legacy texture", "User: old exchange")
    mirror = (path/"profiles/fox/closeouts.jsonl").read_bytes()
    # Recreate an actual pre-C-01 schema while retaining the historical records.
    with s.db:
        s.db.execute("ALTER TABLE memory_events DROP COLUMN category")
        s.db.execute("ALTER TABLE closeouts DROP COLUMN category")
        s.db.execute("ALTER TABLE closeouts DROP COLUMN technical")
    s.db.close()
    migrated = Store(path)
    assert migrated.search("fox","legacy")[0] == {**old, "category":"conversational"}
    assert migrated.get_closeout("fox",close["id"]) == close
    assert (path/"profiles/fox/closeouts.jsonl").read_bytes() == mirror
    assert migrated.boot("fox", category="technical")["compact_state"] == ""
    assert migrated.boot("fox", category="technical")["recent_memories"] == []
    Store(path)  # migration is idempotent
    assert len(migrated.search_closeouts("fox","legacy")) == 1


def test_existing_grants_apply_to_both_categories(tmp_path):
    app = create_app(data_dir=str(tmp_path/"data"), auth_enabled=True)
    access = app.state.access
    p = access.create_principal("app", "C01 scoped test")
    access.create_credential(p["id"],"test","test-secret")
    headers = {"Authorization":"Bearer test-secret"}
    with TestClient(app) as c:
        b = ToolBridge(client=c, bearer="test-secret")
        for category in ("conversational","technical"):
            assert c.post("/profiles/tara/session",json={"mode":"workbench"},headers=headers).status_code == 403
            assert c.post("/profiles/tara/memories",json=dict(kind="note",content="x",category=category),headers=headers).status_code == 403
        for grant in ("boot","remember","closeout","search","records:read"):
            access.grant(p["id"],grant,profile_id="tara")
        for category in ("conversational","technical"):
            b.remember("tara","note","both searchable", category=category)
        tech = b.closeout("tara",category="technical",technical=TECHNICAL)
        b.closeout("tara","both searchable","texture","User: done")
        assert len(b.search_memories("tara","both searchable")) == 2
        assert b.get_closeout("tara",tech["id"])["category"] == "technical"
        assert c.get(f"/profiles/sidra/closeouts/{tech['id']}",headers=headers).status_code == 403
        assert c.get(f"/profiles/tara/closeouts/{tech['id']}").status_code == 401
        assert c.get("/profiles/tara/context/search",params={"q":"both searchable"},headers=headers).status_code == 200
        # No mode-scoped permission was introduced.
        assert c.post("/profiles/tara/session",json={"mode":"workbench"},headers=headers).status_code == 200


def test_category_filter_precedes_limits_and_old_codes_still_work(env):
    import base64
    import hashlib
    import hmac
    s,c,b,r = env
    b.remember("tara","note","keep technical", category="technical")
    technical_close(r)
    for i in range(12):
        b.remember("tara","note",f"conversation {i}")
        b.closeout("tara",f"conversation {i}","texture","User: conversation")
    assert s.boot("tara",recent_events=1,category="technical")["recent_memories"][0]["content"] == "keep technical"
    assert len(s.recent_session_log("tara",1,category="technical")) == 1
    assert "TECHNICAL_CANARY" in s.recent_session_log("tara",1,category="technical")[0]["summary"]
    # A signed v1 payload issued before C-01 has no category field.
    prepared = r.call("closeout",dict(profile_id="tara"))
    prefix,version,encoded,signature = prepared["code"].split(".")
    payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    del payload["category"]
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    signature = base64.urlsafe_b64encode(hmac.new(b"test",encoded.encode(),hashlib.sha256).digest()).decode().rstrip("=")
    result = r.call("closeout",dict(code=f"{prefix}.{version}.{encoded}.{signature}",facts="old client",texture="texture",exchange="User: bye"))
    assert result["closeout"]["category"] == "conversational"


@pytest.mark.parametrize("notes", [None, 42, ["invalid"], "x" * 701])
@pytest.mark.parametrize("category", ["conversational", "technical"])
def test_invalid_notes_leave_history_and_state_unchanged(env, notes, category):
    from profile_os.errors import MalformedRecord
    s,c,b,r = env
    b.closeout("tara", "previous fact", "previous texture", "User: previous exchange")
    technical_close(r)
    before_state = s.boot("tara")["compact_state"]
    before_technical = s.boot("tara", category="technical")["compact_state"]
    before_rows = s.db.execute("SELECT COUNT(*) FROM closeouts").fetchone()[0]
    before_mirror = (s.profiles_dir / "tara" / "closeouts.jsonl").read_bytes()
    payload = {"technical": TECHNICAL} if category == "technical" else {
        "facts": "new fact", "texture": "new texture", "exchange": "User: new exchange"}
    with pytest.raises(MalformedRecord):
        s.closeout("tara", category=category, notes=notes, **payload)
    assert s.boot("tara")["compact_state"] == before_state
    assert s.boot("tara", category="technical")["compact_state"] == before_technical
    assert s.db.execute("SELECT COUNT(*) FROM closeouts").fetchone()[0] == before_rows
    assert (s.profiles_dir / "tara" / "closeouts.jsonl").read_bytes() == before_mirror
