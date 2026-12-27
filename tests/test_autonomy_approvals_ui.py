"""Unit and security tests for the TOTP-protected Autonomy Web Approvals UI."""

from __future__ import annotations

from unittest import mock
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient

from profile_os.autonomy_approvals_ui import (
    _csrf_token_for_cookie,
    _render_page,
    _verify_companions_cookie,
    install_approvals_ui_routes,
)
from profile_os.autonomy_mcp import GatewayError


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _FakeConn:
    def __init__(self, pending, recent):
        self._pending = pending
        self._recent = recent

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        if "r.state = 'awaiting_approval'" in sql:
            return _FakeResult(self._pending)
        return _FakeResult(self._recent)


class _FakeService:
    def __init__(self, pending=None, recent=None, approve_result=None, approve_error=None):
        self.pending = pending or []
        self.recent = recent or []
        self.approve_result = approve_result or {"run_id": "11111111-1111-1111-1111-111111111111", "state": "accepted"}
        self.approve_error = approve_error
        self.approve_calls = []

    def connect(self):
        return _FakeConn(self.pending, self.recent)

    def approve_run(self, principal_id, run_id, request_key, decision="approve",
                    reason=None, human_response=None, totp_code=None):
        self.approve_calls.append({
            "principal_id": principal_id,
            "run_id": run_id,
            "request_key": request_key,
            "decision": decision,
            "reason": reason,
            "human_response": human_response,
            "totp_code": totp_code,
        })
        if self.approve_error:
            raise self.approve_error
        return self.approve_result


def _make_client(service):
    app = FastAPI()
    install_approvals_ui_routes(app, service=service, owner_principal="autonomy-v1-commissioner")
    return TestClient(app)


def test_unauthenticated_get_and_post_redirect_to_companions_login():
    client = _make_client(_FakeService())
    for method, path in [("GET", "/approvals-ui/"), ("POST", "/approvals-ui/decide")]:
        resp = client.request(method, path, follow_redirects=False)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/code/login"
        assert resp.headers["x-frame-options"] == "DENY"
        assert "default-src 'none'" in resp.headers["content-security-policy"]


def test_forged_or_missing_cookie_fails_closed():
    assert _verify_companions_cookie(None) is False
    assert _verify_companions_cookie("other=1") is False


def test_post_rejects_missing_csrf_and_foreign_origin_fail_closed():
    run_id = str(uuid4())
    svc = _FakeService()
    client = _make_client(svc)
    csrf = _csrf_token_for_cookie("valid")
    with mock.patch("profile_os.autonomy_approvals_ui._verify_companions_cookie", return_value=True):
        # Missing CSRF token -> 403 even with valid Origin
        r_no_csrf = client.post(
            "/approvals-ui/decide",
            data={"run_id": run_id, "decision": "approve"},
            headers={"Cookie": "profile_os_code=valid", "Origin": "https://rumbo.datacodemath.com"},
            follow_redirects=False,
        )
        assert r_no_csrf.status_code == 403
        # Foreign Origin -> 403 even with valid CSRF token
        r_foreign = client.post(
            "/approvals-ui/decide",
            data={"run_id": run_id, "decision": "approve", "csrf_token": csrf},
            headers={"Cookie": "profile_os_code=valid", "Origin": "https://evil.example"},
            follow_redirects=False,
        )
        assert r_foreign.status_code == 403
        # Cross-site Sec-Fetch-Site -> 403
        r_cross = client.post(
            "/approvals-ui/decide",
            data={"run_id": run_id, "decision": "approve", "csrf_token": csrf},
            headers={"Cookie": "profile_os_code=valid", "Sec-Fetch-Site": "cross-site"},
            follow_redirects=False,
        )
        assert r_cross.status_code == 403
    assert svc.approve_calls == []


def test_post_allows_null_origin_with_valid_csrf_and_same_origin_fetch():
    run_id = str(uuid4())
    svc = _FakeService(approve_result={"run_id": run_id, "state": "accepted"})
    client = _make_client(svc)
    csrf = _csrf_token_for_cookie("valid")
    with mock.patch("profile_os.autonomy_approvals_ui._verify_companions_cookie", return_value=True):
        resp = client.post(
            "/approvals-ui/decide",
            data={"run_id": run_id, "decision": "approve", "csrf_token": csrf},
            headers={"Cookie": "profile_os_code=valid", "Origin": "null", "Sec-Fetch-Site": "same-origin"},
            follow_redirects=False,
        )
    assert resp.status_code == 303
    assert resp.headers["location"].startswith("./?ok=")
    assert len(svc.approve_calls) == 1


def test_authenticated_render_escapes_html_and_shows_totp_only_when_required():
    r1 = str(uuid4())
    r2 = str(uuid4())
    pending = [
        {
            "run_id": r1,
            "project_id": "jobops",
            "task_id": "task-<script>alert(1)</script>",
            "state": "awaiting_approval",
            "accepted_at": "2026-12-26T17:00:00Z",
            "failure": None,
            "human_interaction": {
                "question": "Missing <img src=x onerror=alert(2)>",
                "remaining_work": "Run pytest",
                "requires_totp": False,
            },
            "persona": "limo",
            "repository": "datacodemath/jobops",
            "branch": "dev/test",
            "objective": "obj",
        },
        {
            "run_id": r2,
            "project_id": "core",
            "task_id": "push-main",
            "state": "awaiting_approval",
            "accepted_at": "2026-12-26T17:01:00Z",
            "failure": None,
            "human_interaction": {
                "question": "Protected main push",
                "requires_totp": True,
            },
            "persona": "faro",
            "repository": "datacodemath/core",
            "branch": "main",
            "objective": "obj",
        },
    ]
    html_out = _render_page(pending, [], flash_ok="<b>ok</b>")
    assert "<script>alert(1)</script>" not in html_out
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html_out
    assert "<img src=x" not in html_out
    assert "&lt;b&gt;ok&lt;/b&gt;" in html_out
    assert html_out.count('name="totp_code"') == 1


def test_authenticated_post_approves_and_redirects():
    run_id = str(uuid4())
    resumed_id = str(uuid4())
    svc = _FakeService(approve_result={"run_id": run_id, "resumed_run_id": resumed_id, "state": "accepted"})
    client = _make_client(svc)
    csrf = _csrf_token_for_cookie("valid")
    with mock.patch("profile_os.autonomy_approvals_ui._verify_companions_cookie", return_value=True):
        resp = client.post(
            "/approvals-ui/decide",
            data={
                "run_id": run_id,
                "decision": "approve",
                "human_response": "Proceed with offline deps",
                "totp_code": "123456",
                "csrf_token": csrf,
            },
            headers={
                "Cookie": "profile_os_code=valid",
                "Origin": "https://rumbo.datacodemath.com",
            },
            follow_redirects=False,
        )
    assert resp.status_code == 303
    assert resp.headers["location"].startswith("./?ok=")
    assert len(svc.approve_calls) == 1
    call = svc.approve_calls[0]
    assert call["principal_id"] == "autonomy-v1-commissioner"
    assert call["run_id"] == run_id
    assert call["decision"] == "approve"
    assert call["human_response"] == "Proceed with offline deps"
    assert call["totp_code"] == "123456"


def test_authenticated_post_surfaces_gateway_error_safely():
    run_id = str(uuid4())
    svc = _FakeService(approve_error=GatewayError("forbidden", "valid Companions TOTP code is required"))
    client = _make_client(svc)
    csrf = _csrf_token_for_cookie("valid")
    with mock.patch("profile_os.autonomy_approvals_ui._verify_companions_cookie", return_value=True):
        resp = client.post(
            "/approvals-ui/decide",
            data={"run_id": run_id, "decision": "approve", "csrf_token": csrf},
            headers={
                "Cookie": "profile_os_code=valid",
                "Origin": "https://rumbo.datacodemath.com",
            },
            follow_redirects=False,
        )
    assert resp.status_code == 303
    assert resp.headers["location"].startswith("./?err=")
