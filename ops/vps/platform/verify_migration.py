#!/usr/bin/env python3
"""Parity & protocol verification suite for migrating Companions to rootless Podman/Quadlet.

Prints ONLY counts, booleans, statuses, and non-sensitive IDs — never companion
memory contents, identity text, or secrets.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def read_env_value(env_path: Path, key: str) -> str:
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        if k.strip() == key:
            return v.strip().strip('"').strip("'")
    return ""


def sqlite_counts(db_path: Path) -> tuple[str, dict[str, int]]:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        cur = conn.cursor()
        integrity = cur.execute("PRAGMA integrity_check").fetchone()[0]
        tables = [
            r[0]
            for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
            )
        ]
        counts = {t: int(cur.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0]) for t in tables}
        return integrity, counts
    finally:
        conn.close()


def http_call(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    payload: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, str], bytes]:
    hdrs = dict(headers or {})
    data = None
    if payload is not None:
        hdrs.setdefault("Content-Type", "application/json")
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, method=method, headers=hdrs, data=data)
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        resp = exc
    with resp:
        return int(resp.status), {k.lower(): v for k, v in resp.headers.items()}, resp.read()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend-url", required=True)
    parser.add_argument("--mcp-base-url", required=True)
    parser.add_argument("--secrets-env", type=Path, required=True)
    parser.add_argument("--src-db", type=Path, required=True)
    parser.add_argument("--dst-db", type=Path, required=True)
    args = parser.parse_args()

    report: dict[str, Any] = {"passed": False, "checks": {}}

    # 1. SQLite integrity & row-count parity
    src_int, src_counts = sqlite_counts(args.src_db)
    dst_int, dst_counts = sqlite_counts(args.dst_db)
    if src_int != "ok" or dst_int != "ok":
        raise SystemExit(f"Integrity check failed: src={src_int} dst={dst_int}")
    # Note: bootstrap_bridge may be idempotent; verify all core tables match or >= for audit
    mismatches = {}
    for table, cnt in src_counts.items():
        dst_cnt = dst_counts.get(table)
        if dst_cnt != cnt:
            mismatches[table] = {"src": cnt, "dst": dst_cnt}
    report["checks"]["sqlite"] = {
        "src_integrity": src_int,
        "dst_integrity": dst_int,
        "table_count": len(dst_counts),
        "profiles": dst_counts.get("profiles"),
        "memory_events": dst_counts.get("memory_events"),
        "closeouts": dst_counts.get("closeouts"),
        "dynamic_records": dst_counts.get("dynamic_records"),
        "mismatches": mismatches,
    }
    # Allow zero mismatches on all domain data tables (only access_credentials/access_audit could differ if bootstrap adds anything)
    critical_tables = {"profiles", "memory_events", "closeouts", "compact_state", "dynamic_stores", "dynamic_records", "messages", "question_attempts"}
    for t in critical_tables:
        if t in mismatches:
            raise SystemExit(f"Critical table count mismatch on {t}: {mismatches[t]}")

    # 2. Backend health & /code/login route
    st_bh, _, _ = http_call("GET", f"{args.backend_url.rstrip('/')}/health")
    assert st_bh == 200, f"backend /health={st_bh}"
    st_code, _, _ = http_call("GET", f"{args.backend_url.rstrip('/')}/code/login")
    assert st_code in (200, 302, 303, 401, 403, 404), f"backend /code/login={st_code}"
    report["checks"]["backend"] = {"health": st_bh, "code_login_status": st_code}

    # 3. MCP health & session-inspector route (used by companions-forum)
    mcp_base = args.mcp_base_url.rstrip("/")
    st_mh, _, _ = http_call("GET", f"{mcp_base}/health")
    assert st_mh == 200, f"mcp /health={st_mh}"
    st_si, _, _ = http_call("GET", f"{mcp_base}/session-inspector")
    assert st_si in (200, 401, 403), f"mcp /session-inspector={st_si}"
    report["checks"]["mcp_routes"] = {"health": st_mh, "session_inspector_status": st_si}

    # 4. Full MCP transport + auth + live summon_companion(limo) + discover_companions
    token = read_env_value(args.secrets_env, "MCP_CONNECTOR_TOKEN")
    if not token:
        tokens = read_env_value(args.secrets_env, "MCP_CONNECTOR_TOKENS")
        token = tokens.split(",")[0].strip()
    assert token, "Missing MCP_CONNECTOR_TOKEN"
    mcp_url = f"{mcp_base}/mcp"
    base_headers = {"Authorization": f"Bearer {token}"}

    tool_count = 0
    for version in ("2025-03-26", "2025-06-18", "2025-11-25"):
        for accept in ("application/json", "application/json, text/event-stream"):
            hdrs = {**base_headers, "MCP-Protocol-Version": version, "Accept": accept}

            def rpc(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
                st, _, body = http_call(
                    "POST",
                    mcp_url,
                    headers=hdrs,
                    payload={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
                )
                assert st == 200, f"{version}/{accept} {method} -> HTTP {st}"
                if body.startswith(b"event:"):
                    body = next(line[6:] for line in body.splitlines() if line.startswith(b"data: "))
                parsed = json.loads(body.decode("utf-8"))
                assert "error" not in parsed, f"RPC error: {parsed.get('error')}"
                return parsed["result"]

            init = rpc(
                "initialize",
                {"protocolVersion": version, "capabilities": {}, "clientInfo": {"name": "migration-verify", "version": "1"}},
            )
            assert init["protocolVersion"] == version
            st_n, _, b_n = http_call(
                "POST", mcp_url, headers=hdrs, payload={"jsonrpc": "2.0", "method": "notifications/initialized"}
            )
            assert st_n == 202 and not b_n, f"notifications/initialized={st_n}"
            st_g, rh_g, b_g = http_call("GET", mcp_url, headers={**hdrs, "Accept": "text/event-stream"})
            assert st_g == 405 and rh_g.get("allow") == "POST" and not b_g, f"GET /mcp={st_g} allow={rh_g.get('allow')}"
            tools = rpc("tools/list")["tools"]
            assert any(t["name"] == "summon_companion" for t in tools)
            tool_count = len(tools)

            if version == "2025-11-25" and accept == "application/json":
                # Verify real data round-trip: discover_companions + summon_companion(limo)
                disc = rpc("tools/call", {"name": "discover_companions", "arguments": {}})
                assert not disc.get("isError"), "discover_companions returned isError"
                disc_data = disc.get("structuredContent") or json.loads(
                    next(c["text"] for c in disc["content"] if c["type"] == "text")
                )
                comp_list = disc_data.get("companions") or disc_data.get("items") or disc_data
                comp_count = len(comp_list) if isinstance(comp_list, list) else len(comp_list.keys())

                summon = rpc("tools/call", {"name": "summon_companion", "arguments": {"profile_id": "limo"}})
                assert not summon.get("isError"), "summon_companion(limo) returned isError"
                s_data = summon.get("structuredContent") or json.loads(
                    next(c["text"] for c in summon["content"] if c["type"] == "text")
                )
                assert s_data["selection"]["profile_id"] == "limo"
                assert s_data["signature"] == "🦎🔧⚡"
                assert len(s_data.get("memories", [])) > 0
                assert len(s_data.get("recent_session_log", [])) > 0
                assert len(s_data.get("companion_directory", [])) == dst_counts.get("profiles")
                report["checks"]["real_data_mcp"] = {
                    "discover_count": comp_count,
                    "summon_profile": s_data["selection"]["profile_id"],
                    "memories_returned": len(s_data.get("memories", [])),
                    "recent_sessions_returned": len(s_data.get("recent_session_log", [])),
                    "directory_count": len(s_data.get("companion_directory", [])),
                    "has_soul": bool(s_data.get("soul")),
                    "has_identity": bool(s_data.get("identity")),
                }

    # Auth/Origin/Version negative gates
    assert http_call("GET", mcp_url, headers={"Accept": "text/event-stream"})[0] == 401
    assert http_call("POST", mcp_url, headers={"MCP-Protocol-Version": "2025-11-25", "Accept": "application/json"}, payload={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})[0] == 401
    assert http_call("GET", mcp_url, headers={**base_headers, "Origin": "https://evil.example"})[0] == 403
    assert http_call("GET", mcp_url, headers={**base_headers, "MCP-Protocol-Version": "2099-01-01"})[0] == 400

    report["checks"]["mcp_transport"] = {
        "versions_tested": 3,
        "accept_modes_tested": 2,
        "tool_count": tool_count,
        "unauth_401": True,
        "bad_origin_403": True,
        "bad_version_400": True,
        "get_405_allow_post": True,
    }
    report["passed"] = True
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
