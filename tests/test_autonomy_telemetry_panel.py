import json
from unittest.mock import Mock, patch
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient

from profile_os.autonomy_approvals_ui import install_approvals_ui_routes
from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_telemetry_panel import SOURCES, load_yoga_observations


def test_panel_auth_phases_quota_and_external_usage(monkeypatch, tmp_path):
    project, task, run_id = "project", "<task>", str(uuid4())
    known = dict(value=0, unavailable=False, source="receipt")
    unknown = dict(value=None, unavailable=True, reason="incomplete")
    invocation = dict(invocation_id="call", task_id=task, project_id=project, provider="google",
                      model="gemini-helium", tokens_in=known, tokens_out=unknown,
                      cost_usd=unknown, quota=[dict(consumed=unknown)])
    service = Mock()
    service.get_metrics.return_value = {"runs": [
        {"run_id": run_id, "task_id": task, "state": "running", "attempts": [
            {"turn": 1, "attempt_no": 2, "provider_started": True, "cleanup_state": "active",
             "usage": [invocation]},
        ]},
    ]}
    feed_path = tmp_path / "yoga.json"
    old = dict(source=SOURCES[0], pool="AGY Gemini", window="weekly",
               observed_at="2026-12-27T00:00:00Z", remaining_pct=80)
    latest = dict(old, observed_at="2026-12-28T00:00:00Z", remaining_pct=0)
    external = dict(latest, pool="External AGY usage", task_id="ignored", run_id="ignored",
                    tokens_in=123, tokens_out=None)
    feed_path.write_text(json.dumps({"quota": [old, latest], "external_usage": [external]}))
    monkeypatch.setenv("AUTONOMY_YOGA_TELEMETRY_FILE", str(feed_path))

    app = FastAPI()
    install_approvals_ui_routes(app, service=service, owner_principal="owner")
    path = "/approvals-ui/telemetry"
    with TestClient(app) as client:
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 303
        service.get_metrics.assert_not_called()
        with patch("profile_os.autonomy_approvals_ui._verify_companions_cookie", return_value=True):
            response = client.get(path, params={"project_id": project, "task_id": task, "run_id": run_id})
            assert client.get(path, params={"run_id": "invalid"}).status_code == 400
            service.get_metrics.side_effect = GatewayError("forbidden", "denied")
            assert client.get(path, params={"project_id": "denied"}).status_code == 403
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert "Turn 1 / attempt 2" in response.text
    assert "&lt;task&gt;" in response.text and task not in response.text
    assert "<td>0</td><td>Unknown</td>" in response.text
    assert "<td>0%</td>" in response.text and "<td>80%</td>" not in response.text
    assert "<td>Unknown</td><td>Unknown</td><td>External AGY usage</td><td>123</td>" in response.text
    assert "<td>Unknown</td><td>Unknown</td><td>Unknown</td><td>Unknown</td>" in response.text
    service.get_metrics.assert_any_call(
        "owner", project_id=project, task_id=task, run_id=run_id, _recent_run_limit=50,
    )


def test_yoga_observations_are_empty_for_missing_or_invalid_feed(monkeypatch, tmp_path):
    feed_path = tmp_path / "yoga.json"
    monkeypatch.setenv("AUTONOMY_YOGA_TELEMETRY_FILE", str(feed_path))
    assert load_yoga_observations() == ([], [])
    feed_path.write_text("invalid json")
    assert load_yoga_observations() == ([], [])
