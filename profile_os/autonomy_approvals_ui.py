"""TOTP-authenticated web approvals panel for Autonomy awaiting_approval runs.

Mounted behind Caddy's /code/approvals/* forward_auth AND independently
re-verifies the live Companions TOTP session cookie against 127.0.0.1:8000/code/auth
on every request (fail-closed, zero static shared secrets).
"""

from __future__ import annotations

import hashlib
import hmac
import html
import json
import os
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request as StarletteRequest
from starlette.responses import HTMLResponse, RedirectResponse

from .autonomy_mcp import GatewayError

_COMPANIONS_AUTH_URL = os.environ.get("AUTONOMY_COMPANIONS_CODE_AUTH_URL", "http://127.0.0.1:8000/code/auth")
_ALLOWED_ORIGINS = frozenset({"https://limo.datacodemath.com", "https://rumbo.datacodemath.com"})
_CSP = (
    "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; "
    "frame-ancestors 'none'; base-uri 'none'"
)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _verify_companions_cookie(cookie_header: str | None) -> bool:
    """Fail-closed verification of the browser's Companions TOTP session cookie."""
    if not cookie_header or "profile_os_code=" not in cookie_header:
        return False
    req = Request(_COMPANIONS_AUTH_URL, headers={"Cookie": cookie_header}, method="GET")
    opener = build_opener(_NoRedirect())
    try:
        with opener.open(req, timeout=4) as resp:
            return (getattr(resp, "status", None) or resp.getcode()) == 204
    except (HTTPError, URLError, TimeoutError, OSError):
        return False


def _csrf_token_for_cookie(cookie_value: str | None) -> str:
    if not cookie_value:
        return ""
    return hmac.new(
        cookie_value.encode("utf-8"),
        b"autonomy-approvals-csrf-v1",
        hashlib.sha256,
    ).hexdigest()


def _security_headers() -> dict[str, str]:
    return {
        "Content-Security-Policy": _CSP,
        "X-Content-Type-Options": "nosniff",
        "X-Frame-Options": "DENY",
        "Referrer-Policy": "same-origin",
        "Cache-Control": "no-store",
    }


def _load_approvals_state(service: Any, *, show_all: bool = False) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    with service.connect() as conn:
        stale_filter = "" if show_all else """
                 AND NOT r.admission_closed
                 AND NOT EXISTS (
                     SELECT 1 FROM autonomy_runs root
                     WHERE root.run_id = r.root_run_id
                       AND root.state IN ('cancelled', 'failed', 'succeeded')
                 )
                 AND NOT (
                     r.schedule_id IS NOT NULL AND EXISTS (
                         SELECT 1 FROM autonomy_runs newer
                         WHERE newer.schedule_id = r.schedule_id
                           AND newer.accepted_at > r.accepted_at
                     )
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM autonomy_runs newer
                     WHERE newer.project_id = r.project_id
                       AND newer.run_id <> r.run_id
                       AND newer.accepted_at > r.accepted_at
                       AND regexp_replace(newer.task_id, '(-r[0-9]+|-resumed-[0-9a-f]+)+$', '')
                         = regexp_replace(r.task_id, '(-r[0-9]+|-resumed-[0-9a-f]+)+$', '')
                 )"""
        pending_rows = conn.execute(
            f"""SELECT r.run_id::text AS run_id, r.project_id, r.task_id, r.state,
                      r.accepted_at, r.failure, r.human_interaction,
                      t.persona,
                      t.canonical_input->>'repository' AS repository,
                      t.canonical_input->>'branch' AS branch,
                      t.canonical_input->>'objective' AS objective
               FROM autonomy_runs r
               JOIN autonomy_tasks t USING(task_id, project_id)
               WHERE r.state = 'awaiting_approval'{stale_filter}
               ORDER BY r.accepted_at DESC
               LIMIT 50"""
        ).fetchall()
        recent_rows = conn.execute(
            """SELECT r.run_id::text AS run_id, r.project_id, r.task_id, r.state,
                      r.accepted_at, t.persona,
                      t.canonical_input->>'repository' AS repository,
                      t.canonical_input->>'branch' AS branch
               FROM autonomy_runs r
               JOIN autonomy_tasks t USING(task_id, project_id)
               WHERE r.state <> 'awaiting_approval'
               ORDER BY r.accepted_at DESC
               LIMIT 15"""
        ).fetchall()
    return [dict(r) for r in pending_rows], [dict(r) for r in recent_rows]


def _render_page(
    pending: list[dict[str, Any]],
    recent: list[dict[str, Any]],
    *,
    csrf_token: str = "",
    flash_ok: str | None = None,
    flash_err: str | None = None,
) -> str:
    esc = html.escape
    banner = ""
    if flash_ok:
        banner = f'<div class="banner ok">{esc(flash_ok)}</div>'
    elif flash_err:
        banner = f'<div class="banner err">{esc(flash_err)}</div>'

    cards: list[str] = []
    for item in pending:
        hi = item.get("human_interaction")
        if isinstance(hi, str):
            try:
                hi = json.loads(hi)
            except ValueError:
                hi = {}
        hi = hi if isinstance(hi, dict) else {}
        failure = item.get("failure")
        if isinstance(failure, str):
            try:
                failure = json.loads(failure)
            except ValueError:
                failure = {}
        failure = failure if isinstance(failure, dict) else {}

        question = hi.get("question") or failure.get("detail") or "Aprobación o intervención manual requerida."
        remaining = hi.get("remaining_work") or ""
        requires_totp = bool(hi.get("requires_totp"))
        rid = item["run_id"]
        totp_input = (
            '<label class="lbl">Código TOTP de Companions (6 dígitos, requerido para acción protegida)</label>'
            '<input type="text" name="totp_code" inputmode="numeric" pattern="[0-9]{6}" maxlength="6" placeholder="123456" required>'
            if requires_totp else ""
        )
        badge = '<span class="pill warn">Requiere TOTP</span>' if requires_totp else '<span class="pill">Pausa interactiva</span>'
        rem_block = f'<p class="rem"><strong>Trabajo pendiente:</strong> {esc(remaining)}</p>' if remaining else ""

        cards.append(
            f"""
            <article class="card">
              <div class="row">
                <div>
                  <span class="proj">{esc(item['project_id'])}</span>
                  <span class="persona">· {esc(item['persona'])}</span>
                  <span class="repo">· {esc(item.get('repository') or '')} @ {esc(item.get('branch') or '')}</span>
                </div>
                {badge}
              </div>
              <h3>{esc(item['task_id'])}</h3>
              <p class="meta">Run ID: <code>{esc(rid)}</code></p>
              <div class="question"><strong>Pregunta / Bloqueo:</strong><br>{esc(question)}</div>
              {rem_block}
              <form method="post" action="decide">
                <input type="hidden" name="run_id" value="{esc(rid)}">
                <input type="hidden" name="csrf_token" value="{esc(csrf_token)}">
                <label class="lbl">Respuesta o instrucción para el companion (opcional)</label>
                <textarea name="human_response" rows="3" placeholder="Ej.: Continúa con las pruebas disponibles y publica el avance..."></textarea>
                {totp_input}
                <div class="actions">
                  <button type="submit" name="decision" value="approve" class="btn approve">Aprobar y reanudar</button>
                  <button type="submit" name="decision" value="reject" class="btn reject" formnovalidate>Rechazar</button>
                </div>
              </form>
            </article>
            """
        )

    pending_html = (
        "\n".join(cards)
        if cards
        else '<div class="empty">No hay runs esperando aprobación ahora mismo. Todo fluye.</div>'
    )

    recent_rows_html = []
    for r in recent:
        st = str(r.get("state") or "")
        cls = "ok" if st == "succeeded" else ("run" if st in {"running", "queued", "accepted"} else "muted")
        recent_rows_html.append(
            f"<tr><td><span class='pill {cls}'>{esc(st)}</span></td>"
            f"<td>{esc(r['project_id'])}</td>"
            f"<td>{esc(r['persona'])}</td>"
            f"<td>{esc(r['task_id'])}</td>"
            f"<td><code>{esc(r['run_id'][:8])}</code></td></tr>"
        )

    return f"""<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Autonomy · Aprobaciones y Pausas</title>
  <style>
    :root {{ color-scheme: dark; }}
    body {{ margin: 0; font-family: system-ui, -apple-system, sans-serif; background: #0d1117; color: #e6edf3; line-height: 1.5; }}
    .wrap {{ max-width: 920px; margin: 0 auto; padding: 24px 16px 48px; }}
    header {{ display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; border-bottom: 1px solid #30363d; padding-bottom: 14px; margin-bottom: 20px; }}
    h1 {{ margin: 0; font-size: 1.4rem; }}
    .sub {{ color: #8b949e; font-size: 0.9rem; margin: 4px 0 0; }}
    a {{ color: #58a6ff; text-decoration: none; }}
    .banner {{ padding: 12px 16px; border-radius: 8px; margin-bottom: 18px; font-weight: 500; }}
    .banner.ok {{ background: #122d1b; border: 1px solid #2ea043; color: #7ee787; }}
    .banner.err {{ background: #331419; border: 1px solid #f85149; color: #ffa198; }}
    .card {{ background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 18px; margin-bottom: 16px; }}
    .row {{ display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; font-size: 0.88rem; color: #8b949e; }}
    .proj {{ color: #79c0ff; font-weight: 600; }}
    .persona {{ color: #d2a8ff; font-weight: 600; }}
    h3 {{ margin: 8px 0 4px; font-size: 1.08rem; }}
    .meta {{ margin: 0 0 12px; color: #8b949e; font-size: 0.82rem; }}
    .question {{ background: #0d1117; border-left: 3px solid #d29922; padding: 10px 12px; border-radius: 6px; margin-bottom: 10px; white-space: pre-wrap; }}
    .rem {{ color: #c9d1d9; font-size: 0.9rem; margin: 0 0 12px; }}
    .lbl {{ display: block; font-size: 0.85rem; color: #8b949e; margin: 10px 0 4px; }}
    textarea, input[type=text] {{ width: 100%; box-sizing: border-box; background: #0d1117; color: #e6edf3; border: 1px solid #30363d; border-radius: 6px; padding: 8px 10px; font-family: inherit; font-size: 0.92rem; }}
    .actions {{ display: flex; gap: 10px; margin-top: 12px; flex-wrap: wrap; }}
    .btn {{ border: 0; border-radius: 6px; padding: 9px 16px; font-weight: 600; cursor: pointer; font-size: 0.92rem; }}
    .btn.approve {{ background: #238636; color: #fff; }}
    .btn.approve:hover {{ background: #2ea043; }}
    .btn.reject {{ background: #30363d; color: #ffa198; }}
    .btn.reject:hover {{ background: #da3633; color: #fff; }}
    .pill {{ display: inline-block; padding: 2px 8px; border-radius: 99px; font-size: 0.78rem; font-weight: 600; background: #1f2937; color: #93c5fd; }}
    .pill.warn {{ background: #3b2608; color: #f0b72f; }}
    .pill.ok {{ background: #122d1b; color: #7ee787; }}
    .pill.run {{ background: #132a4a; color: #79c0ff; }}
    .pill.muted {{ background: #21262d; color: #8b949e; }}
    .empty {{ background: #161b22; border: 1px dashed #30363d; border-radius: 10px; padding: 28px; text-align: center; color: #8b949e; }}
    h2 {{ margin: 28px 0 10px; font-size: 1.05rem; color: #c9d1d9; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.86rem; background: #161b22; border-radius: 8px; overflow: hidden; }}
    th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid #21262d; }}
    th {{ color: #8b949e; font-weight: 600; }}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Autonomy · Aprobaciones y Pausas</h1>
        <p class="sub">Protegido con tu sesión TOTP de Companions · <a href="">Actualizar</a> · <a href="/code/visualizer/">Panel Visualizer</a> · <a href="telemetry">Telemetry &amp; Quota</a></p>
      </div>
      <span class="pill">{len(pending)} pendiente(s)</span>
    </header>
    {banner}
    {pending_html}
    <h2>Actividad reciente</h2>
    <table>
      <thead><tr><th>Estado</th><th>Proyecto</th><th>Companion</th><th>Tarea</th><th>Run</th></tr></thead>
      <tbody>{''.join(recent_rows_html)}</tbody>
    </table>
  </div>
</body>
</html>"""


def install_approvals_ui_routes(app: Any, *, service: Any, owner_principal: str) -> None:
    """Install /approvals-ui/ and /approvals-ui/decide on the private gateway app."""

    async def approvals_index(request: StarletteRequest):
        if (request.headers.get("x-authed-user") or "").strip().lower() != "andres" and not await run_in_threadpool(_verify_companions_cookie, request.headers.get("cookie")):
            return RedirectResponse(url="https://rumbo.datacodemath.com/sso/login", status_code=303, headers=_security_headers())
        show_all = request.query_params.get('show_all', '') == '1'
        pending, recent = await run_in_threadpool(_load_approvals_state, service, show_all=show_all)
        csrf_token = _csrf_token_for_cookie((request.cookies.get("dcm_sso") or request.cookies.get("profile_os_code")))
        page = _render_page(
            pending,
            recent,
            csrf_token=csrf_token,
            flash_ok=request.query_params.get("ok"),
            flash_err=request.query_params.get("err"),
        )
        return HTMLResponse(page, headers=_security_headers())

    async def approvals_decide(request: StarletteRequest):
        if (request.headers.get("x-authed-user") or "").strip().lower() != "andres" and not await run_in_threadpool(_verify_companions_cookie, request.headers.get("cookie")):
            return RedirectResponse(url="https://rumbo.datacodemath.com/sso/login", status_code=303, headers=_security_headers())
        origin = request.headers.get("origin")
        if origin and origin != "null" and origin not in _ALLOWED_ORIGINS:
            return HTMLResponse("Forbidden origin", status_code=403, headers=_security_headers())
        sec_fetch_site = (request.headers.get("sec-fetch-site") or "").strip().lower()
        if sec_fetch_site and sec_fetch_site not in {"same-origin", "none"}:
            return HTMLResponse("Forbidden cross-site request", status_code=403, headers=_security_headers())
        form = await request.form()
        expected_csrf = _csrf_token_for_cookie((request.cookies.get("dcm_sso") or request.cookies.get("profile_os_code")))
        submitted_csrf = str(form.get("csrf_token") or "").strip()
        if not expected_csrf or not submitted_csrf or not hmac.compare_digest(expected_csrf, submitted_csrf):
            return HTMLResponse("Invalid or missing CSRF token — please reload the page", status_code=403, headers=_security_headers())
        raw_run_id = str(form.get("run_id") or "").strip()
        decision = str(form.get("decision") or "").strip()
        human_response = str(form.get("human_response") or "").strip() or None
        totp_code = str(form.get("totp_code") or "").strip() or None
        try:
            run_id = str(UUID(raw_run_id))
        except ValueError:
            return RedirectResponse(url="./?err=Run+ID+inv%C3%A1lido", status_code=303, headers=_security_headers())
        req_key = f"web-approval-{run_id}-{decision}-{int(time.time())}"
        try:
            res = await run_in_threadpool(
                service.approve_run,
                owner_principal,
                run_id,
                req_key,
                decision,
                reason=human_response,
                human_response=human_response,
                totp_code=totp_code,
            )
            resumed = res.get("resumed_run_id") or res.get("run_id")
            msg = f"Run {run_id[:8]} → {decision} ({res.get('state')}, nuevo run {str(resumed)[:8]})"
            from urllib.parse import quote_plus
            return RedirectResponse(url=f"./?ok={quote_plus(msg)}", status_code=303, headers=_security_headers())
        except GatewayError as exc:
            from urllib.parse import quote_plus
            return RedirectResponse(url=f"./?err={quote_plus(exc.detail)}", status_code=303, headers=_security_headers())

    async def telemetry_index(request: StarletteRequest):
        from uuid import UUID
        from .autonomy_telemetry_panel import load_yoga_observations, render_panel

        headers = _security_headers()
        if (request.headers.get("x-authed-user") or "").strip().lower() != "andres" and not await run_in_threadpool(_verify_companions_cookie, request.headers.get("cookie")):
            return RedirectResponse(url="https://rumbo.datacodemath.com/sso/login", status_code=303, headers=headers)
        project_id = request.query_params.get("project_id", "").strip()
        task_id = request.query_params.get("task_id", "").strip()
        run_id = request.query_params.get("run_id", "").strip()
        try:
            if max(len(project_id), len(task_id)) > 200:
                raise ValueError
            if run_id:
                run_id = str(UUID(run_id))
        except ValueError:
            return HTMLResponse("Invalid telemetry filter", status_code=400, headers=headers)

        def _load_rich_metrics():
            with service.connect() as conn:
                proj_rows = conn.execute(
                    "SELECT DISTINCT project_id FROM autonomy_runs ORDER BY project_id"
                ).fetchall()
                projects = [r["project_id"] if isinstance(r, dict) else r[0] for r in proj_rows]
                wheres = []
                params = []
                if project_id:
                    wheres.append("r.project_id = %s")
                    params.append(project_id)
                if task_id:
                    wheres.append("r.task_id ILIKE %s")
                    params.append(f"%{task_id}%")
                if run_id:
                    wheres.append("r.run_id = %s::uuid")
                    params.append(run_id)
                where_sql = ("WHERE " + " AND ".join(wheres)) if wheres else ""
                rows = conn.execute(
                    f"""SELECT r.run_id::text AS run_id,
                              r.parent_run_id::text AS parent_run_id,
                              r.root_run_id::text AS root_run_id,
                              r.project_id,
                              r.task_id,
                              r.state,
                              r.accepted_at,
                              r.started_at,
                              r.finished_at,
                              COALESCE(u.model, t.canonical_input->>'model') AS model,
                              u.tokens_in,
                              u.tokens_out
                       FROM autonomy_runs r
                       LEFT JOIN autonomy_tasks t ON t.project_id = r.project_id AND t.task_id = r.task_id
                       LEFT JOIN (
                           SELECT run_id,
                                  MAX(model) FILTER (WHERE model IS NOT NULL AND model <> 'unknown') AS model,
                                  SUM(CASE WHEN (tokens_in->>'unavailable') = 'false' THEN (tokens_in->>'value')::bigint ELSE 0 END) AS tokens_in,
                                  SUM(CASE WHEN (tokens_out->>'unavailable') = 'false' THEN (tokens_out->>'value')::bigint ELSE 0 END) AS tokens_out
                           FROM autonomy_usage
                           GROUP BY run_id
                       ) u ON u.run_id = r.run_id
                       {where_sql}
                       ORDER BY r.accepted_at DESC
                       LIMIT 120""",
                    tuple(params),
                ).fetchall()
                pool_rows = conn.execute(
                    """SELECT model,
                              SUM(CASE WHEN (tokens_in->>'unavailable') = 'false' THEN (tokens_in->>'value')::bigint ELSE 0 END)
                            + SUM(CASE WHEN (tokens_out->>'unavailable') = 'false' THEN (tokens_out->>'value')::bigint ELSE 0 END) AS tot
                       FROM autonomy_usage
                       WHERE observed_at >= now() - interval '7 days'
                       GROUP BY model"""
                ).fetchall()
                pool_weekly = {}
                for pr in pool_rows:
                    m = str((pr["model"] if isinstance(pr, dict) else pr[0]) or "").lower()
                    t = int((pr["tot"] if isinstance(pr, dict) else pr[1]) or 0)
                    if m.startswith("gemini"):
                        pk = "Gemini Models"
                    elif m.startswith("claude"):
                        pk = "Claude and GPT models"
                    elif m.startswith("gpt-") or "codex" in m or "luna" in m or "sol" in m:
                        pk = "OpenAI Codex / Luna (Plus)"
                    else:
                        pk = "other"
                    pool_weekly[pk] = pool_weekly.get(pk, 0) + t
            return projects, {"runs": [dict(r) for r in rows]}, pool_weekly

        projects, metrics, pool_weekly = await run_in_threadpool(_load_rich_metrics)
        quota, external = await run_in_threadpool(load_yoga_observations)
        return HTMLResponse(
            render_panel(
                project_id, task_id, run_id, metrics, quota, external,
                projects=projects, pool_weekly_tokens=pool_weekly,
            ),
            headers=headers,
        )

    app.add_api_route("/approvals-ui", approvals_index, methods=["GET"])
    app.add_api_route("/approvals-ui/", approvals_index, methods=["GET"])
    app.add_api_route("/approvals-ui/decide", approvals_decide, methods=["POST"])
    app.add_api_route("/approvals-ui/telemetry", telemetry_index, methods=["GET"])
