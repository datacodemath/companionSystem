"""Operator-friendly Autonomy Telemetry & Quota panel."""

from __future__ import annotations

import html
import json
import os
from datetime import datetime
from typing import Any

SOURCES = ("agy usage --json", "quota_extract.py report --timeout 30")


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.utcoffset() is not None:
                return parsed
        except ValueError:
            pass
    return None


def _short_dt(value: Any) -> str:
    dt = _timestamp(value)
    if dt is None:
        return "—"
    return dt.strftime("%b %d %H:%M")


def _short_dur(start: Any, end: Any) -> str:
    s, e = _timestamp(start), _timestamp(end)
    if s is None or e is None:
        return "—"
    secs = max(0, int((e - s).total_seconds()))
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m {secs % 60:02d}s"
    return f"{secs // 3600}h {(secs % 3600) // 60:02d}m"


def _fmt_tokens(val: int | None) -> str:
    if val is None or val <= 0:
        return "—"
    if val >= 1_000_000:
        return f"{val / 1_000_000:.2f}M"
    if val >= 1_000:
        return f"{val / 1_000:.1f}k"
    return str(val)


def load_yoga_observations() -> tuple[list[dict], list[dict]]:
    """Read the operator-installed normalized export without invoking provider CLIs."""
    path = os.environ.get("AUTONOMY_YOGA_TELEMETRY_FILE")
    if not path:
        return [], []
    try:
        with open(path, "rb") as stream:
            raw = stream.read(1_000_001)
        feed = json.loads(raw) if len(raw) <= 1_000_000 else None
    except (OSError, ValueError, RecursionError):
        return [], []
    if not isinstance(feed, dict):
        return [], []

    def observations(key: str) -> list[dict]:
        rows = feed.get(key)
        if not isinstance(rows, list):
            return []
        rows = [
            row for row in rows
            if isinstance(row, dict) and row.get("source") in SOURCES
            and isinstance(row.get("pool"), str) and row["pool"]
            and _timestamp(row.get("observed_at")) is not None
        ]
        return sorted(rows, key=lambda row: _timestamp(row["observed_at"]), reverse=True)

    latest = {}
    for row in observations("quota"):
        window = row.get("window")
        if isinstance(window, str) and window:
            latest.setdefault((row["pool"], window), row)
    return list(latest.values()), observations("external_usage")[:50]


def _bar_color(pct: float) -> str:
    if pct >= 50:
        return "#3fb950"
    if pct >= 20:
        return "#d29922"
    return "#f85149"


def _state_pill(state: str) -> str:
    cls = {
        "succeeded": "ok",
        "running": "run",
        "waiting": "wait",
        "queued": "wait",
        "accepted": "wait",
        "awaiting_approval": "warn",
        "failed": "bad",
        "cancelled": "muted",
        "blocked": "bad",
    }.get(state, "muted")
    return f'<span class="pill {cls}">{html.escape(state)}</span>'


def _build_tree_rows(runs: list[dict[str, Any]]) -> list[tuple[dict[str, Any], int]]:
    by_id = {str(r["run_id"]): r for r in runs}
    children: dict[str, list[dict[str, Any]]] = {}
    roots: list[dict[str, Any]] = []
    for r in runs:
        pid = str(r.get("parent_run_id") or "")
        if pid and pid in by_id and pid != str(r["run_id"]):
            children.setdefault(pid, []).append(r)
        else:
            roots.append(r)

    ordered: list[tuple[dict[str, Any], int]] = []

    def visit(node: dict[str, Any], depth: int) -> None:
        ordered.append((node, depth))
        nid = str(node["run_id"])
        for ch in sorted(children.get(nid, []), key=lambda x: str(x.get("accepted_at") or "")):
            visit(ch, min(depth + 1, 4))

    for root in roots:
        visit(root, 0)
    return ordered


def render_panel(
    project_id: str,
    task_id: str,
    run_id: str,
    metrics: dict,
    quota: list[dict],
    external_usage: list[dict],
    *,
    projects: list[str] | None = None,
    pool_weekly_tokens: dict[str, int] | None = None,
) -> str:
    esc = html.escape

    def _pool_key(model_name: str) -> str:
        m = model_name.lower()
        if m.startswith("gemini"):
            return "Gemini Models"
        if m.startswith("claude"):
            return "Claude and GPT models"
        if m.startswith("gpt-") or "codex" in m or "luna" in m or "sol" in m:
            return "OpenAI Codex / Luna (Plus)"
        return "other"

    def _render_qcard(row: dict) -> str:
        raw_pct = row.get("remaining_pct")
        if isinstance(raw_pct, (int, float)) and 0 <= raw_pct <= 100:
            pct = float(raw_pct)
            color = _bar_color(pct)
            pct_label = f"{pct:.1f}%" if pct % 1 else f"{int(pct)}%"
            bar_html = (
                f'<div class="bar-bg"><div class="bar-fill" '
                f'style="width:{pct:.1f}%;background:{color}"></div></div>'
            )
        else:
            pct_label = "—"
            bar_html = '<div class="bar-bg"></div>'
        obs = _short_dt(row.get("observed_at"))
        rst_dt = _timestamp(row.get("reset_at"))
        if rst_dt is not None:
            rst_txt = f"Resets {rst_dt.strftime('%b %d %H:%M')} UTC"
        else:
            rst_txt = "Reset —"
        return (
            f'<div class="qcard">'
            f'  <div class="qtop"><span class="qpool">{esc(str(row.get("pool")))}</span>'
            f'  <span class="qwin">{esc(str(row.get("window")))}</span></div>'
            f'  <div class="qpct">{pct_label} <span class="qsub">remaining</span></div>'
            f'  {bar_html}'
            f'  <div class="qmeta">{esc(rst_txt)} · seen {esc(obs)}</div>'
            f'</div>'
        )

    def _is_weekly(w: str) -> bool:
        return "week" in w.lower()

    def _is_5h(w: str) -> bool:
        wl = w.lower()
        return wl in ("5h", "five_hour") or "5" in wl

    pool_order = ["Gemini Models", "Claude and GPT models", "OpenAI Codex / Luna (Plus)"]
    def _sort_key(r: dict) -> tuple[int, str]:
        pname = str(r.get("pool") or "")
        return (pool_order.index(pname) if pname in pool_order else 99, pname)

    weekly_rows = sorted([r for r in quota if _is_weekly(str(r.get("window") or ""))], key=_sort_key)
    five_h_rows = sorted([r for r in quota if _is_5h(str(r.get("window") or ""))], key=_sort_key)
    weekly_used_by_pool = {
        str(r.get("pool")): max(0.0, 100.0 - float(r["remaining_pct"]))
        for r in weekly_rows
        if isinstance(r.get("remaining_pct"), (int, float)) and 0 <= r["remaining_pct"] <= 100
    }
    pool_tokens = pool_weekly_tokens or {}

    if quota:
        quota_html = (
            '<div class="qrow-label">Weekly Quota</div>'
            '<div class="qgrid3">' + "".join(_render_qcard(r) for r in weekly_rows) + '</div>'
            '<div class="qrow-label" style="margin-top:10px">5-Hour Quota</div>'
            '<div class="qgrid3">' + "".join(_render_qcard(r) for r in five_h_rows) + '</div>'
        )
    else:
        quota_html = '<p class="muted">No live quota snapshot uploaded yet from Yoga.</p>'

    # 2. Project dropdown
    opts = ['<option value="">All projects</option>']
    for pid in (projects or []):
        sel = " selected" if pid == project_id else ""
        opts.append(f'<option value="{esc(pid)}"{sel}>{esc(pid)}</option>')
    filter_html = (
        '<form method="get" class="filters">'
        f'<label>Project <select name="project_id" onchange="this.form.submit()">{"".join(opts)}</select></label>'
        f'<label>Task filter <input name="task_id" value="{esc(task_id)}" placeholder="optional substring"></label>'
        '<button type="submit">Apply</button>'
        '</form>'
    )

    # 3. Tree-structured runs table with project + tokens + compact time
    runs = metrics.get("runs") or []
    tree_rows = _build_tree_rows(runs)
    total_in = sum(int(r.get("tokens_in") or 0) for r in runs)
    total_out = sum(int(r.get("tokens_out") or 0) for r in runs)
    tbody = []
    for r, depth in tree_rows:
        indent = "&nbsp;&nbsp;&nbsp;" * depth + ("↳ " if depth else "")
        tid = str(r.get("task_id") or "")
        rid = str(r.get("run_id") or "")
        proj = str(r.get("project_id") or project_id or "—")
        st = str(r.get("state") or "unknown")
        model = str(r.get("model") or "—")
        tin = _fmt_tokens(r.get("tokens_in"))
        tout = _fmt_tokens(r.get("tokens_out"))
        tok_txt = f"{tin} / {tout}" if (tin != "—" or tout != "—") else "—"
        run_tot = int(r.get("tokens_in") or 0) + int(r.get("tokens_out") or 0)
        pkey = _pool_key(model)
        p_tok = int(pool_tokens.get(pkey) or 0)
        p_used = weekly_used_by_pool.get(pkey)
        if run_tot > 0 and p_tok > 0 and p_used is not None:
            pct_eq = (run_tot / p_tok) * p_used
            pct_eq_txt = f"~{pct_eq:.2f}%" if pct_eq >= 0.01 else "<0.01%"
            pct_eq_title = f"Rule-of-3 upper bound: {run_tot:,} / {p_tok:,} pool tokens * {p_used:.1f}% weekly used"
        else:
            pct_eq_txt = "—"
            pct_eq_title = "No observed token share for this pool"
        started = _short_dt(r.get("started_at") or r.get("accepted_at"))
        dur = _short_dur(r.get("started_at"), r.get("finished_at"))
        tbody.append(
            f'<tr class="d{depth}">'
            f'<td><span class="proj">{esc(proj)}</span></td>'
            f'<td class="task" title="{esc(tid)} · {esc(rid)}">{indent}{esc(tid)}</td>'
            f'<td>{_state_pill(st)}</td>'
            f'<td class="mono">{esc(model)}</td>'
            f'<td class="mono num">{esc(tok_txt)}</td>'
            f'<td class="mono num" title="{esc(pct_eq_title)}">{esc(pct_eq_txt)}</td>'
            f'<td class="mono time">{esc(started)} <span class="muted">({esc(dur)})</span></td>'
            f'</tr>'
        )
    if not tbody:
        tbody.append('<tr><td colspan="7" class="muted">No runs matched this filter.</td></tr>')

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Autonomy · Telemetry &amp; Quota</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; background: #0d1117; color: #e6edf3; margin: 0; padding: 20px 24px; }}
  .wrap {{ max-width: 1180px; margin: 0 auto; }}
  header {{ display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; margin-bottom: 18px; }}
  h1 {{ margin: 0; font-size: 1.35rem; }}
  h2 {{ margin: 22px 0 10px; font-size: 1rem; color: #c9d1d9; }}
  .sub {{ color: #8b949e; font-size: 0.88rem; margin: 4px 0 0; }}
  .sub a {{ color: #58a6ff; text-decoration: none; }}
  .qgrid3 {{ display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; }}
  @media (max-width: 720px) {{ .qgrid3 {{ grid-template-columns: 1fr; }} }}
  .qrow-label {{ font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.06em; color: #8b949e; margin-bottom: 6px; font-weight: 600; }}
  .qcard {{ background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 12px 14px; }}
  .qtop {{ display: flex; justify-content: space-between; font-size: 0.8rem; color: #8b949e; }}
  .qwin {{ text-transform: uppercase; letter-spacing: 0.04em; background: #21262d; padding: 1px 6px; border-radius: 999px; }}
  .qpct {{ font-size: 1.45rem; font-weight: 700; margin: 6px 0; }}
  .qsub {{ font-size: 0.78rem; font-weight: 400; color: #8b949e; }}
  .bar-bg {{ height: 8px; background: #21262d; border-radius: 999px; overflow: hidden; }}
  .bar-fill {{ height: 100%; border-radius: 999px; }}
  .qmeta {{ font-size: 0.72rem; color: #6e7681; margin-top: 6px; }}
  .filters {{ display: flex; gap: 10px; flex-wrap: wrap; align-items: end; margin: 16px 0 10px; }}
  .filters label {{ display: flex; flex-direction: column; font-size: 0.75rem; color: #8b949e; gap: 4px; }}
  select, input {{ background: #161b22; color: #e6edf3; border: 1px solid #30363d; border-radius: 6px; padding: 6px 10px; font-size: 0.85rem; }}
  button {{ background: #238636; color: #fff; border: 0; border-radius: 6px; padding: 7px 14px; font-size: 0.85rem; cursor: pointer; }}
  .table {{ background: #161b22; border: 1px solid #30363d; border-radius: 10px; overflow-x: auto; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.84rem; }}
  th {{ text-align: left; color: #8b949e; font-weight: 600; padding: 9px 10px; border-bottom: 1px solid #30363d; white-space: nowrap; }}
  td {{ padding: 8px 10px; border-bottom: 1px solid #21262d; vertical-align: middle; }}
  tr:last-child td {{ border-bottom: 0; }}
  td.task {{ max-width: 230px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
  tr.d0 td.task {{ font-weight: 600; }}
  tr.d1 td.task, tr.d2 td.task, tr.d3 td.task {{ color: #c9d1d9; }}
  .proj {{ background: #21262d; color: #c9d1d9; padding: 2px 7px; border-radius: 6px; font-size: 0.76rem; white-space: nowrap; }}
  .pill {{ padding: 2px 8px; border-radius: 999px; font-size: 0.74rem; font-weight: 600; white-space: nowrap; }}
  .pill.ok {{ background: #1f4d2b; color: #7ee787; }}
  .pill.run {{ background: #1c3a5e; color: #79c0ff; }}
  .pill.wait {{ background: #3d3112; color: #e3b341; }}
  .pill.warn {{ background: #4a2a12; color: #ffa657; }}
  .pill.bad {{ background: #4d1f24; color: #ff7b72; }}
  .pill.muted {{ background: #21262d; color: #8b949e; }}
  .mono {{ font-family: ui-monospace, SFMono-Regular, monospace; font-size: 0.78rem; white-space: nowrap; }}
  .num {{ text-align: right; }}
  .time {{ white-space: nowrap; }}
  .muted {{ color: #8b949e; }}
</style></head><body><div class="wrap">
<header>
  <div>
    <h1>Telemetry &amp; Quota</h1>
    <p class="sub"><a href="./">← Aprobaciones</a> · <a href="">Actualizar</a> · <a href="/code/visualizer/">Visualizer</a></p>
  </div>
  <span class="muted">Shown: <strong>{len(runs)}</strong> runs · Tokens: <strong>{_fmt_tokens(total_in)}</strong> in / <strong>{_fmt_tokens(total_out)}</strong> out</span>
</header>
{quota_html}
<h2>Runs &amp; Token Tree</h2>
{filter_html}
<div class="table"><table>
<thead><tr><th>Project</th><th>Task</th><th>State</th><th>Model</th><th style="text-align:right">Tokens (in / out)</th><th style="text-align:right">% wk eq*</th><th>Started (dur)</th></tr></thead>
<tbody>{"".join(tbody)}</tbody>
</table></div>
<p class="muted" style="font-size:0.74rem;margin-top:8px">* Rule-of-3 upper-bound estimate: run tokens ÷ 7-day observed Autonomy pool tokens × pool weekly used %. Non-Autonomy chat usage shares the same pool, so actual per-run cost is lower.</p>
</div></body></html>"""
