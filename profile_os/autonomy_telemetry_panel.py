"""Read-only operator panel built from authorized metrics and Yoga observations."""

from __future__ import annotations

import html
import json
import os
from datetime import datetime
from typing import Any

from .autonomy_metrics import aggregate_usage

SOURCES = ("agy usage --json", "quota_extract.py report --timeout 30")
UNKNOWN = "Unknown"


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            if parsed.utcoffset() is not None:
                return parsed
        except ValueError:
            pass
    return None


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


def _cell(value: Any) -> str:
    return html.escape(str(value) if value is not None else UNKNOWN)


def _table(headers: tuple[str, ...], rows: list[tuple]) -> str:
    head = "".join(f'<th scope="col">{_cell(label)}</th>' for label in headers)
    body = "".join("<tr>" + "".join(f"<td>{_cell(cell)}</td>" for cell in row) + "</tr>" for row in rows)
    if not body:
        body = f'<tr><td colspan="{len(headers)}">No observations available</td></tr>'
    return f'<div class="table"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def _tokens(value: Any) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _token_total(metric: dict) -> int | str | None:
    if metric["complete"]:
        return metric["total"]
    if metric["available_count"]:
        return f'{metric["observed_subtotal"]} observed + unknown'
    return None


def render_panel(
    project_id: str, task_id: str, run_id: str, metrics: dict,
    quota: list[dict], external_usage: list[dict],
) -> str:
    """Render bounded run history and account observations without pooling them."""
    phases, usage = [], []
    for run in metrics.get("runs", []):
        task, rid = run["task_id"], run["run_id"]
        phases.append((
            task, rid, run["state"], run.get("accepted_at"),
            run.get("started_at"), run.get("finished_at"),
        ))
        for attempt in run.get("attempts", []):
            provider_started = attempt.get("provider_started")
            phase = attempt.get("cleanup_state") or UNKNOWN
            started = "Provider started" if provider_started else "No provider start observed"
            phases.append((
                task, rid,
                f'Turn {attempt["turn"]} / attempt {attempt["attempt_no"]} · {started} · {phase}',
                None, attempt.get("started_at"), attempt.get("finished_at"),
            ))
            for group in aggregate_usage(attempt["usage"], ["provider", "model"]):
                key, totals = group["key"], group["metrics"]
                usage.append((
                    task, rid, f'{attempt["turn"]}/{attempt["attempt_no"]}',
                    key["provider"], key["model"], _token_total(totals["tokens_in"]),
                    _token_total(totals["tokens_out"]),
                ))

    remaining = []
    observed_sources = set()
    for row in quota:
        value = row.get("remaining_pct")
        pct = f"{value}%" if type(value) in (int, float) and 0 <= value <= 100 else None
        observed_sources.add(row["source"])
        remaining.append((row["pool"], row["window"], pct, row["observed_at"], row["source"]))
    for source in SOURCES:
        if source not in observed_sources:
            remaining.append((None, None, None, None, source))

    external = [
        (None, None, row["pool"], _tokens(row.get("tokens_in")), _tokens(row.get("tokens_out")),
         row["observed_at"], row["source"])
        for row in external_usage
    ]

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Autonomy · Telemetry &amp; Quota</title>
<style>
:root {{ color-scheme: dark; }}
body {{ background: #0d1117; color: #e6edf3; font: 1rem/1.5 system-ui; margin: auto;
        padding: 1.5rem; max-width: 76rem; }}
a {{ color: #79c0ff; }}
form {{ display: flex; flex-wrap: wrap; align-items: end; gap: .75rem; }}
label {{ display: grid; gap: .25rem; }}
input, button {{ font: inherit; padding: .4rem; }}
h2 {{ margin-top: 2rem; }}
.table {{ overflow-x: auto; }}
table {{ border-collapse: collapse; width: 100%; background: #161b22; }}
th, td {{ text-align: left; vertical-align: top; border-bottom: 1px solid #30363d; padding: .5rem; }}
</style></head>
<body><main>
<a href="./">Approvals</a>
<h1>Telemetry &amp; Quota</h1>
<form method="get" action="telemetry">
<label>Project ID <input name="project_id" value="{_cell(project_id)}" required maxlength="200"></label>
<label>Task ID <input name="task_id" value="{_cell(task_id)}" maxlength="200"></label>
<label>Run ID <input name="run_id" value="{_cell(run_id)}" maxlength="36"></label>
<button>View runs</button>
</form>
<h2>Execution phases</h2>
<p>Up to 50 most recently accepted runs for the selected project and filters.</p>
{_table(("Task ID", "Run ID", "Phase", "Accepted", "Started", "Finished"), phases)}
<h2>Historical run usage</h2>
{_table(("Task ID", "Run ID", "Turn/attempt", "Provider", "Model", "Input tokens", "Output tokens"), usage)}
<h2>Remaining account quota</h2>
<p>Latest observed account balances by pool and window.</p>
{_table(("Pool", "Window", "Remaining at observation", "Observed at", "Source"), remaining)}
<h2>External usage</h2>
{_table(("Task ID", "Run ID", "Pool", "Input tokens", "Output tokens", "Observed at", "Source"), external)}
</main></body></html>"""
