"""Tool bridge for local runners and the remote MCP adapter.

A thin client that exposes the backend's operational endpoints as named
tools with JSON-schema inputs (`TOOLS`), callable via `ToolBridge.call()`.
The deployable remote MCP server in `profile_os.mcp_server` reuses this
client while exposing a narrower Claude-facing tool set. See TOOL_BRIDGE.md.

Auth stance (see ACCESS_CONTROL.md): the bridge owns the credential, not
the model and not a profile. The secret comes from env/config and is sent
as `Authorization: Bearer <secret>` on every request; the backend does all
authorization. Nothing here bypasses or weakens route enforcement — a
missing grant surfaces as the backend's own 401/403. No LLM calls, no
storage, no business logic.

Env:
    PROFILE_OS_BRIDGE_BASE_URL  backend base URL (default http://127.0.0.1:8000)
    PROFILE_OS_BRIDGE_BEARER    bearer secret (optional when auth is disabled)
    PROFILE_OS_BRIDGE_KEY_ID          Ed25519 credential id (alternative to bearer)
    PROFILE_OS_BRIDGE_PRIVATE_KEY     base64 raw 32-byte Ed25519 private key

When both a bearer secret and a keypair are configured, the bearer wins
(it is the simpler, more common bridge setup). The keypair path exists for
self-enrolled `agent` principals from PLAN_AGENT_ENROLLMENT.md, which only
ever hold a signing key, not a shared secret.

Admin lifecycle tools (approve/reject/archive) are deliberately NOT exposed:
a bridge credential is operational, never `stores:approve`.
"""

from __future__ import annotations

import base64
import json
import os
import urllib.parse

import httpx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from .continuity import CATEGORY_SCHEMA, TECHNICAL_SCHEMA
from .sign import sign_request
from .invocation import input_properties
from .tool_schemas import (
    APPROVAL,
    AUDIT_EVENT,
    BOOT,
    CLOSEOUT,
    CONTEXT_RESULT,
    DELETED_FILE,
    DELETED_MEMORY,
    DYNAMIC_RECORD,
    DYNAMIC_STORE,
    FILE_CONTENT,
    SHARED_FILE_META, SHARED_FILE_CONTENT, SHARED_FILE_LIST,
    FILE_META,
    IDENTITY,
    IRONSWORN_MOVE,
    IRONSWORN_ORACLE,
    IRONSWORN_SHEET,
    IRONSWORN_DICE,
    MEMORY_EVENT,
    MEMORY_KINDS,
    MESSAGE,
    PROFILE,
    PROFILE_RESOLUTION,
    PREPARE_CLOSEOUT,
    QUESTION_DRAW,
    QUESTION_GRADE,
    QUESTION_REVISION,
    QUESTION_WEAKNESS_REPORT,
    START_SESSION,
    array_of,
)

DEFAULT_BASE_URL = "http://127.0.0.1:8000"


class ToolBridgeError(Exception):
    """Backend refused or failed the call; carries the HTTP status.

    401/403 mean the bridge credential is missing/invalid or lacks the
    grant for (operation, profile) — fix grants, don't retry.
    """

    def __init__(self, status_code: int, detail: str):
        super().__init__(f"backend returned {status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


def _tool(name, description, properties, required):
    return {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": properties,
                            "required": required},
            "outputSchema": BRIDGE_OUTPUT_SCHEMAS[name]}


_PID = {"type": "string", "description": "assistant profile id, e.g. 'tara'"}

BRIDGE_OUTPUT_SCHEMAS = {
    "whoami": IDENTITY,
    # Legacy implementation retained for start_session's internal fallback;
    # it is intentionally no longer registered as a companion-callable tool.
    # "resolve_companion": PROFILE_RESOLUTION,
    "boot": BOOT,
    "start_session": START_SESSION,
    "propose_prompt_edit": APPROVAL,
    "retract_approval": APPROVAL,
    # Legacy admin compatibility remains on ToolBridge, but companions no
    # longer receive a callable path to the obsolete description field.
    # "update_own_description": PROFILE,
    "remember": MEMORY_EVENT,
    "search_memories": array_of(MEMORY_EVENT),
    "search_context": array_of(CONTEXT_RESULT),
    "get_closeout": CLOSEOUT,
    "update_memory": MEMORY_EVENT,
    "forget": DELETED_MEMORY,
    "send_message": MESSAGE,
    "read_inbox": array_of(MESSAGE),
    "set_messages_read_status": array_of(MESSAGE),
    "create_shared_file": SHARED_FILE_META,
    "list_shared_files": SHARED_FILE_LIST,
    "read_shared_file": SHARED_FILE_CONTENT,
    "write_file": FILE_META,
    "list_files": array_of(FILE_META),
    "read_file": FILE_CONTENT,
    "get_ironsworn_move": IRONSWORN_MOVE,
    "get_ironsworn_oracle": IRONSWORN_ORACLE,
    "get_ironsworn_sheet": IRONSWORN_SHEET,
    "update_ironsworn_sheet": IRONSWORN_SHEET,
    "roll_ironsworn_dice": IRONSWORN_DICE,
    "delete_file": DELETED_FILE,
    "closeout": CLOSEOUT,
    "prepare_closeout": PREPARE_CLOSEOUT,
    "propose_store": DYNAMIC_STORE,
    "update_pending_store": DYNAMIC_STORE,
    "withdraw_pending_store": DYNAMIC_STORE,
    "list_stores": array_of(DYNAMIC_STORE),
    "get_store": DYNAMIC_STORE,
    "add_record": DYNAMIC_RECORD,
    "bulk_add_records": array_of(DYNAMIC_RECORD),
    "add_records": array_of(DYNAMIC_RECORD),
    "query_records": array_of(DYNAMIC_RECORD),
    "filter_records": array_of(DYNAMIC_RECORD),
    "draw_exam_questions": QUESTION_DRAW,
    "grade_exam_questions": QUESTION_GRADE,
    "regrade_exam_questions": QUESTION_GRADE,
    "diagnose_exam_weaknesses": QUESTION_WEAKNESS_REPORT,
    "revise_exam_question_answer": QUESTION_REVISION,
    "get_record": DYNAMIC_RECORD,
    "update_record": DYNAMIC_RECORD,
    "delete_record": {"type": "object"},
    "audit": array_of(AUDIT_EVENT),
}

TOOLS = [
    _tool("whoami", "Canonical 'who am I talking to' identity file. Overrides"
                    " your memory on conflict — file wins, drift gets logged"
                    " by the human. Call this when unsure about personal facts.",
          {}, []),
    # resolve_companion intentionally not exposed. start_session performs the
    # same resolution internally after an exact canonical-id miss.
    _tool("boot", "Boot a profile: compact state, prompts, recent memories.",
          {"profile_id": _PID}, ["profile_id"]),
    _tool("start_session", "Call this on your first response in a conversation instead"
                          " of boot: returns identity (whoami), prompts, compact_state,"
                          " the global companion contract for conversational profiles,"
                          " bounded self-authored soul,"
                          " a bounded semantic memory slice (no IDs, tags, or full"
                          " history), and the current server date/time (server_time, including Madrid time)"
                          " in one call.",
          {"profile_id": _PID, **input_properties()}, ["profile_id"]),
    _tool("propose_prompt_edit", "Propose a change to your own canonical prompt sections."
                                " Held pending until the human approves it with a live"
                                " TOTP code from their authenticator app.",
          {"profile_id": _PID,
           "who_you_are": {"type": "string"},
           "signature": {"type": "string"}, "lane": {"type": "string"},
           "voice": {"type": "string"},
           "what_you_do": {"type": "string"},
           "how_you_keep_context": {"type": "string"},
           "closeout_rules": {"type": "string"}},
          ["profile_id"]),
    _tool("retract_approval", "Retract your own pending approval proposal.",
          {"approval_id": {"type": "string"}}, ["approval_id"]),
    # update_own_description intentionally not exposed. The legacy method and
    # backend route remain available to administrative clients.
    _tool("remember", "Append a memory event to a profile.",
          {"category": CATEGORY_SCHEMA, "profile_id": _PID,
           "kind": {"type": "string", "enum": MEMORY_KINDS,
                    "description": "memory kind; use 'note' when unsure"},
           "content": {"type": "string"},
           "tags": {"type": "array", "items": {"type": "string"}}},
          ["profile_id", "kind", "content"]),
    _tool("search_memories", "Full-text search over a profile's memory events.",
          {"profile_id": _PID,
           "query": {"type": "string"},
           "limit": {"type": "integer", "default": 20}},
          ["profile_id", "query"]),
    _tool("search_context", "Search memories, historical closeouts, profile stores, and joined shared"
                            " projects in one call. Results identify their source. Closeout matching"
                            " is a case-insensitive literal substring over text fields; closeout IDs"
                            " are excluded. Use get_closeout for an exact ID.",
          {"profile_id": _PID, "query": {"type": "string"},
           "limit": {"type": "integer", "default": 20}},
          ["profile_id", "query"]),
    _tool("get_closeout", "Read one historical closeout by exact ID. Requires records:read for"
                          " the requested profile. IDs are not searched in closeout text.",
          {"profile_id": _PID, "closeout_id": {"type": "string"}},
          ["profile_id", "closeout_id"]),
    _tool("update_memory", "Revise one of your own memory events (kind/content/tags/category)."
                          " Self-service — no approval needed, same as remembering one.",
          {"category": CATEGORY_SCHEMA, "profile_id": _PID,
           "event_id": {"type": "string"},
           "kind": {"type": "string", "enum": MEMORY_KINDS},
           "content": {"type": "string"},
           "tags": {"type": "array", "items": {"type": "string"}}},
          ["profile_id", "event_id"]),
    _tool("forget", "Permanently erase one of your own memory events."
                   " Self-service — no approval needed.",
          {"profile_id": _PID, "event_id": {"type": "string"}},
          ["profile_id", "event_id"]),
    _tool("send_message", "Send a message to another profile's inbox — for handing"
                         " something off to another companion without a human"
                         " copy-pasting between conversations.",
          {"profile_id": _PID,
           "to_profile_id": {"type": "string", "description": "recipient profile id"},
           "content": {"type": "string"}},
          ["profile_id", "to_profile_id", "content"]),
    _tool("read_inbox", "Read messages sent to you by other profiles and atomically mark only the fetched messages read. Unfetched messages stay unread.",
          {"profile_id": _PID,
           "unread_only": {"type": "boolean", "default": True},
           "limit": {"type": "integer", "default": 50}},
          ["profile_id"]),
    _tool("set_messages_read_status", "Set the read state for 1–200 of your inbox messages."
          " Use read=false to restore messages"
          " to the unread inbox. The explicit state is safe to retry.",
          {"profile_id": _PID,
           "message_ids": {"type": "array", "items": {"type": "string"},
                           "minItems": 1, "maxItems": 200, "uniqueItems": True,
                           "description": "Distinct inbox message ids."},
           "read": {"type": "boolean"}},
          ["profile_id", "message_ids", "read"]),
    _tool("create_shared_file", "Publish a new UTF-8 file visible to every companion. Create only: existing files cannot be overwritten or deleted, even by their author. Max 256KB; use a new filename for revisions.", {"profile_id": _PID, "filename": {"type": "string"}, "content": {"type": "string"}}, ["profile_id", "filename", "content"]),
    _tool("list_shared_files", "List the shared shelf, visible to every companion. Pass next_after as after for the next page.", {"profile_id": _PID, "limit": {"type": "integer", "minimum": 1, "maximum": 200, "default": 100}, "after": {"type": "string"}}, ["profile_id"]),
    _tool("read_shared_file", "Read a shared shelf file and its author, creation time and checksum.", {"profile_id": _PID, "filename": {"type": "string"}}, ["profile_id", "filename"]),
    _tool("write_file", "Write (or overwrite) a plain file in your own scratch file"
                       " store — for scripts, notes, anything that doesn't belong as"
                       " a structured record. Self-service, never in git, never a"
                       " database blob. Max 256KB.",
          {"profile_id": _PID,
           "filename": {"type": "string",
                       "description": "e.g. 'notes.md' or 'script.py'; no path separators"},
           "content": {"type": "string"}},
          ["profile_id", "filename", "content"]),
    _tool("list_files", "List files in your scratch file store.",
          {"profile_id": _PID}, ["profile_id"]),
    _tool("read_file", "Read a file from your scratch file store.",
          {"profile_id": _PID, "filename": {"type": "string"}},
          ["profile_id", "filename"]),
    _tool("get_ironsworn_move", "Return the full authoritative Lodestar text for"
                                " one move. Read the move index file at session start,"
                                " then call this before applying a move's rules.",
          {"profile_id": _PID,
           "move_name": {"type": "string", "description": "Exact move name from the index"}},
          ["profile_id", "move_name"]),
    _tool("get_ironsworn_oracle", "Return the full authoritative Lodestar text for"
                                  " one oracle. Read the oracle index at session start"
                                  " and pass its exact indexed name.",
          {"profile_id": _PID,
           "oracle_name": {"type": "string", "description": "Exact oracle name from the index"}},
          ["profile_id", "oracle_name"]),
    _tool("get_ironsworn_sheet", "Read Oak's editable JSON character sheet."
                                 " This applies no game rules.",
          {"profile_id": _PID}, ["profile_id"]),
    _tool("update_ironsworn_sheet", "Set exact existing fields on Oak's sheet by"
                                    " dotted path. No arithmetic, caps, burns, move"
                                    " outcomes, or other rules are applied.",
          {"profile_id": _PID,
           "updates": {"type": "object", "additionalProperties": True,
                       "description": "Exact assignments, e.g. {'momentum': 3, 'vows.find_joy.ticks': 2}"}},
          ["profile_id", "updates"]),
    _tool("roll_ironsworn_dice", "Roll one raw d6 action die and two raw d10"
                                  " challenge dice. Returns no modifiers, score, hit"
                                  " category, or state change.",
          {"profile_id": _PID}, ["profile_id"]),
    _tool("delete_file", "Delete a file from your scratch file store.",
          {"profile_id": _PID, "filename": {"type": "string"}},
          ["profile_id", "filename"]),
    _tool("prepare_closeout", "Use this when the user says they are done with the session. This gives instructions on how to update stores and use closeout when done.",
          {"category": CATEGORY_SCHEMA, "profile_id": _PID}, ["profile_id"]),
    _tool("closeout", "Close a conversational session with facts, texture and exchange, or category=technical with the structured technical contract; notes are optional.",
          {"category": CATEGORY_SCHEMA, "profile_id": _PID,
           "technical": TECHNICAL_SCHEMA, "facts": {"type": "string", "maxLength": 1200},
           "texture": {"type": "string", "maxLength": 700,
                       "description": "Concrete cues that help the next session retain rapport and tone; not a generic adjective. Preserve only what remains relevant."},
           "exchange": {"type": "string", "maxLength": 800},
           "notes": {"type": "string"},
          },
          ["profile_id"]),
    _tool("propose_store", "Propose a dynamic store (needs admin approval before writes).",
          {"profile_id": _PID,
           "name": {"type": "string"},
           "purpose": {"type": "string"},
           "schema": {"type": "object",
                      "description": "{'fields': {name: {'type': ..., 'required': ...}}}"}},
          ["profile_id", "name", "purpose", "schema"]),
    _tool("update_pending_store", "Modify your own pending store proposal; it issues a fresh approval.",
          {"profile_id": _PID, "name": {"type": "string"}, "purpose": {"type": "string"}, "schema": {"type": "object"}},
          ["profile_id", "name", "purpose", "schema"]),
    _tool("withdraw_pending_store", "Withdraw your own pending store proposal.",
          {"profile_id": _PID, "name": {"type": "string"}}, ["profile_id", "name"]),
    _tool("list_stores", "List a profile's dynamic store definitions.",
          {"profile_id": _PID}, ["profile_id"]),
    _tool("get_store", "Get one dynamic store definition (schema, status, version).",
          {"profile_id": _PID, "name": {"type": "string"}},
          ["profile_id", "name"]),
    _tool("add_record", "Add a schema-validated record to an approved dynamic store.",
          {"profile_id": _PID,
           "store_name": {"type": "string"},
           "data": {"type": "object"}},
          ["profile_id", "store_name", "data"]),
    _tool("bulk_add_records", "Atomically import 1–200 validated records into an approved store for a migration.",
          {"profile_id": _PID, "store_name": {"type": "string"}, "records": {"type": "array", "items": {"type": "object"}}},
          ["profile_id", "store_name", "records"]),
    _tool("add_records", "Add 1–200 schema-validated records to an approved dynamic store.",
          {"profile_id": _PID, "store_name": {"type": "string"}, "records": {"type": "array", "items": {"type": "object"}}},
          ["profile_id", "store_name", "records"]),
    _tool("query_records", "Query records of a dynamic store.",
          {"profile_id": _PID,
           "store_name": {"type": "string"},
           "contains": {"type": "string"},
           "limit": {"type": "integer", "default": 50}},
          ["profile_id", "store_name"]),
    _tool("filter_records", "Filter, sort, and project fields from dynamic records.",
          {"profile_id": _PID, "store_name": {"type": "string"},
           "where": {"type": "object"}, "fields": {"type": "array", "items": {"type": "string"}},
           "order_by": {"type": "string"}, "descending": {"type": "boolean"},
           "limit": {"type": "integer", "default": 50}}, ["profile_id", "store_name"]),
    _tool("draw_exam_questions", "Draw weighted questions from Nyx and Rita's shared bank. Filter with where.exam.",
          {"companion_name": {"type": "string"}, "where": {"type": "object"},
           "count": {"type": "integer", "default": 1}}, ["companion_name"]),
    _tool("grade_exam_questions", "Grade every question in a live exam-question attempt.",
          {"companion_name": {"type": "string"}, "attempt_code": {"type": "string"},
           "answers": {"type": "array", "items": {"type": "object"}}},
          ["companion_name", "attempt_code", "answers"]),
    _tool("regrade_exam_questions", "Correct a consumed graded attempt and replay its learning statistics.",
          {"companion_name": {"type": "string"}, "attempt_code": {"type": "string"},
           "answers": {"type": "array", "items": {"type": "object"}},
           "reason": {"type": "string"}}, ["companion_name", "attempt_code", "answers", "reason"]),
    _tool("diagnose_exam_weaknesses", "Rank shared Nyx/Rita question-bank weaknesses by exam, domain, and sub-skill.",
          {"companion_name": {"type": "string"}}, ["companion_name"]),
    _tool("revise_exam_question_answer", "Override, nullify, or restore a drawn question answer key.",
          {"companion_name": {"type": "string"}, "attempt_code": {"type": "string"},
           "position": {"type": "integer"}, "action": {"type": "string"},
           "selected": {"type": "array", "items": {"type": "string"}},
           "reason": {"type": "string"}},
          ["companion_name", "attempt_code", "position", "action", "reason"]),
    _tool("get_record", "Read one dynamic record, optionally selecting fields.",
          {"profile_id": _PID, "store_name": {"type": "string"}, "record_id": {"type": "string"},
           "fields": {"type": "array", "items": {"type": "string"}}},
          ["profile_id", "store_name", "record_id"]),
    _tool("update_record", "Patch one dynamic record and revalidate its complete data.",
          {"profile_id": _PID, "store_name": {"type": "string"}, "record_id": {"type": "string"},
           "patch": {"type": "object"}}, ["profile_id", "store_name", "record_id", "patch"]),
    _tool("delete_record", "Delete one dynamic record.",
          {"profile_id": _PID, "store_name": {"type": "string"}, "record_id": {"type": "string"}},
          ["profile_id", "store_name", "record_id"]),
    _tool("audit", "Read the store lifecycle audit trail (profile-wide or one store).",
          {"profile_id": _PID,
           "store_name": {"type": "string"},
           "limit": {"type": "integer", "default": 100}},
          ["profile_id"]),
]


class ToolBridge:
    """HTTP client exposing backend endpoints as tools. 1:1, no logic.

    `client` injection exists for tests (any httpx.Client-compatible
    object, e.g. fastapi.testclient.TestClient); production callers rely
    on env/config.
    """

    def __init__(self, base_url: str | None = None, bearer: str | None = None,
                 client: httpx.Client | None = None, key_id: str | None = None,
                 private_key: Ed25519PrivateKey | None = None):
        self._base_url = (base_url
                          or os.environ.get("PROFILE_OS_BRIDGE_BASE_URL")
                          or DEFAULT_BASE_URL)
        self._bearer = bearer if bearer is not None else os.environ.get(
            "PROFILE_OS_BRIDGE_BEARER")
        self._key_id = key_id or os.environ.get("PROFILE_OS_BRIDGE_KEY_ID")
        self._private_key = private_key
        if self._private_key is None:
            raw = os.environ.get("PROFILE_OS_BRIDGE_PRIVATE_KEY")
            if raw:
                self._private_key = Ed25519PrivateKey.from_private_bytes(
                    base64.b64decode(raw))
        self._client = client or httpx.Client(base_url=self._base_url)

    def close(self):
        self._client.close()

    def _request(self, method: str, path: str, *, json: dict | None = None,
                 params: dict | None = None):
        headers = {}
        params = {k: v for k, v in (params or {}).items() if v is not None}
        if self._bearer:
            headers["Authorization"] = f"Bearer {self._bearer}"
        elif self._private_key and self._key_id:
            body_bytes = b"" if json is None else __import__("json").dumps(json).encode()
            headers["Authorization"] = sign_request(
                self._private_key, self._key_id, method, path, body_bytes)
        r = self._client.request(method, path, json=json, params=params,
                                 headers=headers)
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail", r.text)
            except ValueError:
                detail = r.text
            raise ToolBridgeError(r.status_code, detail)
        if r.status_code == 204 or not r.content:
            return None
        return r.json()

    # -- tools (names match TOOLS) -------------------------------------------

    def whoami(self):
        return self._request("GET", "/identity")

    def list_profiles(self):
        return self._request("GET", "/profiles")

    def resolve_companion(self, query: str):
        return self._request("GET", "/profiles/resolve", params={"q": query})

    def boot_profile(self, profile_id: str):
        return self.boot(profile_id)

    def boot(self, profile_id: str):
        return self._request("POST", f"/profiles/{profile_id}/boot")

    def start_session(self, profile_id: str, options: dict | None = None, **invocation_options):
        if invocation_options:
            if options is not None:
                raise ValueError("pass options or invocation fields, not both")
            options = invocation_options
        if options is None:
            return self._request("POST", f"/profiles/{profile_id}/session")
        return self._request("POST", f"/profiles/{profile_id}/session", json=options)

    def inspect_session(self, profile_id: str, totp_code: str):
        """TOTP-gated, read-only copy of ``start_session`` for the web inspector."""
        return self._request("POST", f"/profiles/{profile_id}/session-inspect",
                             json={"totp_code": totp_code})

    def propose_prompt_edit(self, profile_id: str, who_you_are: str | None = None,
                            what_you_do: str | None = None, *, signature: str | None = None,
                            lane: str | None = None, voice: str | None = None,
                            how_you_keep_context: str | None = None,
                            closeout_rules: str | None = None):
        return self._request("POST", f"/profiles/{profile_id}/prompt",
                             json={"who_you_are": who_you_are, "signature": signature,
                                   "lane": lane, "voice": voice, "what_you_do": what_you_do,
                                   "how_you_keep_context": how_you_keep_context,
                                   "closeout_rules": closeout_rules})

    def retract_approval(self, approval_id: str):
        return self._request("POST", f"/approvals/{approval_id}/retract")

    def update_own_description(self, profile_id: str, description: str | None = None,
                               signature: str | None = None):
        return self._request("PUT", f"/profiles/{profile_id}/description",
                             json={"description": description, "signature": signature})

    def get_approval(self, approval_id: str):
        """Not an MCP tool: used by the mcp service's public /approvals/{id}
        link page, authenticated with this bridge's own bearer (which holds
        approvals:totp_decide) — the human never needs the bridge secret."""
        return self._request("GET", f"/approvals/{approval_id}")

    def decide_approval(self, approval_id: str, approve: bool,
                        totp_code: str | None = None):
        return self._request("POST", f"/approvals/{approval_id}/decide",
                             json={"approve": approve, "totp_code": totp_code})

    def create_profile_totp(self, profile_id: str, display_name: str,
                            who_you_are: str, what_you_do: str, totp_code: str,
                            description: str = "", signature: str = "",
                            profile_kind: str = "companion"):
        """Not an MCP tool: used by the mcp service's public /create-profile
        page — the backend route itself is TOTP-authenticated (public at
        the transport layer), so this bridge's own bearer is incidental."""
        return self._request("POST", "/profiles/totp-create", json={
            "id": profile_id, "display_name": display_name,
            "who_you_are": who_you_are, "what_you_do": what_you_do,
            "description": description, "signature": signature,
            "profile_kind": profile_kind,
            "totp_code": totp_code,
        })

    def remember(self, profile_id: str, kind: str, content: str,
                 tags: list[str] | None = None, category: str = "conversational"):
        return self._request("POST", f"/profiles/{profile_id}/memories",
                             json={"kind": kind, "content": content,
                                   "tags": tags or [], "category": category})

    def upsert_task_participation_memory(
        self,
        profile_id: str,
        task_key: str,
        *,
        content: str,
        kind: str = "note",
        tags: list[str] | None = None,
    ):
        return self._request(
            "POST",
            f"/profiles/{profile_id}/task-memories",
            json={
                "task_key": task_key,
                "content": content,
                "kind": kind,
                "tags": tags or [],
            },
        )

    def set_recent_work(
        self,
        profile_id: str,
        content: str,
        *,
        window_days: int = 7,
        window_start: float | None = None,
        window_end: float | None = None,
    ):
        return self._request(
            "PUT",
            f"/profiles/{profile_id}/recent-work",
            json={
                "content": content,
                "window_days": window_days,
                "window_start": window_start,
                "window_end": window_end,
            },
        )

    def search_memories(self, profile_id: str, query: str, limit: int = 20):
        return self._request("GET", f"/profiles/{profile_id}/memories/search",
                             params={"q": query, "limit": limit})

    def search_context(self, profile_id: str, query: str, limit: int = 20):
        return self._request("GET", f"/profiles/{profile_id}/context/search",
                             params={"q": query, "limit": limit})

    def get_closeout(self, profile_id: str, closeout_id: str):
        closeout_path_id = urllib.parse.quote(closeout_id, safe="")
        return self._request(
            "GET", f"/profiles/{profile_id}/closeouts/{closeout_path_id}")

    def update_memory(self, profile_id: str, event_id: str, kind: str | None = None,
                      content: str | None = None, tags: list[str] | None = None, category: str | None = None):
        body = {"kind": kind, "content": content, "tags": tags, "category": category}
        return self._request("PATCH", f"/profiles/{profile_id}/memories/{event_id}",
                             json=body)

    def forget(self, profile_id: str, event_id: str):
        self._request("DELETE", f"/profiles/{profile_id}/memories/{event_id}")
        return {"deleted": True, "event_id": event_id}

    def send_message(self, profile_id: str, to_profile_id: str, content: str):
        return self._request("POST", f"/profiles/{profile_id}/messages",
                             json={"to_profile_id": to_profile_id, "content": content})

    def read_inbox(self, profile_id: str, unread_only: bool = True, limit: int = 50):
        return self._request("POST", f"/profiles/{profile_id}/inbox/read",
                             params={"unread_only": unread_only, "limit": limit})

    def mark_message_read(self, profile_id: str, message_id: str):
        """Legacy direct bridge method retained for older callers."""
        return self._request("POST", f"/profiles/{profile_id}/inbox/{message_id}/read")

    def set_messages_read_status(self, profile_id: str, message_ids: list[str],
                                 read: bool):
        return self._request("PUT", f"/profiles/{profile_id}/inbox/read-status",
                             json={"message_ids": message_ids, "read": read})

    def create_shared_file(self, profile_id: str, filename: str, content: str):
        return self._request("POST", f"/profiles/{profile_id}/shared-files/{filename}",
                             json={"content": content})

    def list_shared_files(self, profile_id: str, limit: int = 100, after: str | None = None):
        params = {"limit": limit}
        if after is not None:
            params["after"] = after
        return self._request("GET", f"/profiles/{profile_id}/shared-files", params=params)

    def read_shared_file(self, profile_id: str, filename: str):
        return self._request("GET", f"/profiles/{profile_id}/shared-files/{filename}")

    def write_file(self, profile_id: str, filename: str, content: str):
        return self._request("PUT", f"/profiles/{profile_id}/files/{filename}",
                             json={"content": content})

    def list_files(self, profile_id: str):
        return self._request("GET", f"/profiles/{profile_id}/files")

    def read_file(self, profile_id: str, filename: str):
        return self._request("GET", f"/profiles/{profile_id}/files/{filename}")

    def get_ironsworn_move(self, profile_id: str, move_name: str):
        return self._request("GET", f"/profiles/{profile_id}/ironsworn/move",
                             params={"name": move_name})

    def get_ironsworn_oracle(self, profile_id: str, oracle_name: str):
        return self._request("GET", f"/profiles/{profile_id}/ironsworn/oracle",
                             params={"name": oracle_name})

    def get_ironsworn_sheet(self, profile_id: str):
        return self._request("GET", f"/profiles/{profile_id}/ironsworn/sheet")

    def update_ironsworn_sheet(self, profile_id: str, updates: dict):
        return self._request("PATCH", f"/profiles/{profile_id}/ironsworn/sheet",
                             json={"updates": updates})

    def roll_ironsworn_dice(self, profile_id: str):
        return self._request("POST", f"/profiles/{profile_id}/ironsworn/dice")

    def delete_file(self, profile_id: str, filename: str):
        self._request("DELETE", f"/profiles/{profile_id}/files/{filename}")
        return {"deleted": True, "filename": filename}

    def closeout(self, profile_id: str, facts: str = "", texture: str = "", exchange: str = "",
                 notes: str = "", category: str = "conversational", technical: dict | None = None):
        return self._request("POST", f"/profiles/{profile_id}/closeout",
                             json={"facts": facts, "texture": texture,
                                   "exchange": exchange, "notes": notes,
                                   "category": category, "technical": technical})

    def prepare_closeout(self, profile_id: str, category: str = "conversational"):
        return self._request("POST", f"/profiles/{profile_id}/closeout/prepare",
                             params={"category": category})

    def create_project(self, profile_id: str, name: str, purpose: str, schema: dict):
        return self._request("POST", f"/profiles/{profile_id}/projects",
                             json={"name": name, "purpose": purpose, "schema": schema})

    def list_projects(self, profile_id: str, available: bool = False):
        return self._request("GET", f"/profiles/{profile_id}/projects",
                             params={"available": available})

    def join_project(self, profile_id: str, project_id: str):
        return self._request("POST", f"/projects/{project_id}/join",
                             json={"profile_id": profile_id})

    def leave_project(self, profile_id: str, project_id: str):
        return self._request("DELETE", f"/projects/{project_id}/members/{profile_id}")

    def add_project_record(self, profile_id: str, project_id: str, data: dict):
        return self._request("POST", f"/projects/{project_id}/records",
                             params={"profile_id": profile_id}, json={"data": data})

    def query_project_records(self, profile_id: str, project_id: str,
                              contains: str = "", limit: int = 50):
        return self._request("GET", f"/projects/{project_id}/records",
                             params={"profile_id": profile_id, "contains": contains,
                                     "limit": limit})

    def propose_store(self, profile_id: str, name: str, purpose: str,
                      schema: dict):
        return self._request("POST", f"/profiles/{profile_id}/stores",
                             json={"name": name, "purpose": purpose,
                                   "proposed_by": f"bridge:{profile_id}",
                                   "schema": schema})

    def list_stores(self, profile_id: str):
        return self._request("GET", f"/profiles/{profile_id}/stores")

    def update_pending_store(self, profile_id: str, name: str, purpose: str, schema: dict):
        return self._request("PATCH", f"/profiles/{profile_id}/stores/{name}",
                             json={"purpose": purpose, "schema": schema})

    def withdraw_pending_store(self, profile_id: str, name: str):
        return self._request("DELETE", f"/profiles/{profile_id}/stores/{name}")

    def get_store(self, profile_id: str, name: str):
        return self._request("GET", f"/profiles/{profile_id}/stores/{name}")

    def add_record(self, profile_id: str, store_name: str, data: dict):
        return self._request(
            "POST", f"/profiles/{profile_id}/stores/{store_name}/records",
            json={"data": data})

    def bulk_add_records(self, profile_id: str, store_name: str, records: list[dict]):
        return self._request("POST", f"/profiles/{profile_id}/stores/{store_name}/records/bulk",
                             json={"records": records})

    def add_records(self, profile_id: str, store_name: str, records: list[dict]):
        """Consolidated record writer used by the remote MCP surface."""
        return self.bulk_add_records(profile_id, store_name, records)

    def query_records(self, profile_id: str, store_name: str,
                      contains: str | None = None, where: dict | None = None,
                      fields: list[str] | None = None, order_by: str | None = None,
                      descending: bool = True, limit: int = 50):
        if where is not None or fields is not None or order_by is not None:
            return self._request(
                "POST", f"/profiles/{profile_id}/stores/{store_name}/records/query",
                json={"contains": contains, "where": where or {}, "fields": fields,
                      "order_by": order_by, "descending": descending, "limit": limit})
        return self._request(
            "GET", f"/profiles/{profile_id}/stores/{store_name}/records",
            params={"contains": contains, "limit": limit})

    def filter_records(self, profile_id: str, store_name: str, where: dict | None = None,
                       fields: list[str] | None = None, order_by: str | None = None,
                       descending: bool = True, limit: int = 50):
        return self._request("POST", f"/profiles/{profile_id}/stores/{store_name}/records/query",
                             json={"where": where or {}, "fields": fields, "order_by": order_by,
                             "descending": descending, "limit": limit})

    def draw_weighted_records(self, profile_id: str, store_name: str, weight_field: str,
                              where: dict | None = None, count: int = 1):
        return self._request(
            "POST", f"/profiles/{profile_id}/stores/{store_name}/records/draw",
            json={"weight_field": weight_field, "where": where or {}, "count": count})

    def draw_exam_questions(self, companion_name: str, where: dict | None = None,
                            count: int = 1):
        return self._request("POST", "/questions/draw",
                             json={"companion_name": companion_name,
                                   "where": where or {}, "count": count})

    def grade_exam_questions(self, companion_name: str, attempt_code: str,
                             answers: list[dict]):
        return self._request("POST", "/questions/grade",
                             json={"companion_name": companion_name,
                                   "attempt_code": attempt_code, "answers": answers})

    def regrade_exam_questions(self, companion_name: str, attempt_code: str,
                               answers: list[dict], reason: str):
        return self._request("POST", "/questions/regrade",
                             json={"companion_name": companion_name,
                                   "attempt_code": attempt_code, "answers": answers,
                                   "reason": reason})

    def diagnose_exam_weaknesses(self, companion_name: str):
        return self._request("POST", "/questions/weaknesses",
                             json={"companion_name": companion_name})

    def revise_exam_question_answer(self, companion_name: str, attempt_code: str,
                                    position: int, action: str, reason: str,
                                    selected: list[str] | None = None):
        return self._request("POST", "/questions/revise-answer",
                             json={"companion_name": companion_name,
                                   "attempt_code": attempt_code, "position": position,
                                   "action": action, "selected": selected, "reason": reason})

    def get_record(self, profile_id: str, store_name: str, record_id: str,
                   fields: list[str] | None = None):
        return self._request("GET", f"/profiles/{profile_id}/stores/{store_name}/records/{record_id}",
                             params={"fields": ",".join(fields) if fields else None})

    def update_record(self, profile_id: str, store_name: str, record_id: str, patch: dict):
        return self._request("PATCH", f"/profiles/{profile_id}/stores/{store_name}/records/{record_id}",
                             json={"patch": patch})

    def delete_record(self, profile_id: str, store_name: str, record_id: str):
        return self._request("DELETE", f"/profiles/{profile_id}/stores/{store_name}/records/{record_id}")

    def audit(self, profile_id: str, store_name: str | None = None,
              limit: int = 100):
        if store_name is None:
            return self._request("GET", f"/profiles/{profile_id}/audit",
                                 params={"limit": limit})
        return self._request(
            "GET", f"/profiles/{profile_id}/stores/{store_name}/audit",
            params={"limit": limit})

    # -- generic dispatch for local hosted-assistant runners ------------------

    def call(self, name: str, arguments: dict):
        if name not in {t["name"] for t in TOOLS}:
            raise ToolBridgeError(404, f"unknown tool {name!r}")
        return getattr(self, name)(**arguments)
