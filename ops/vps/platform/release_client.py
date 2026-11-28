#!/usr/bin/env python3
"""Scoped HTTPS release client for Yoga (zero SSH, image digest only).

Reads `PLATFORM_DEPLOY_URL` and `PLATFORM_DEPLOY_TOKEN` from environment or
`--env-file` (default: `/home/agent/work/vps-platform/.deploy.env`, chmod 600).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def load_env(env_file: Path | None) -> dict[str, str]:
    vals: dict[str, str] = {}
    if env_file and env_file.is_file():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            vals[k.strip()] = v.strip().strip('"').strip("'")
    for key in ("PLATFORM_DEPLOY_URL", "PLATFORM_DEPLOY_TOKEN"):
        if os.environ.get(key):
            vals[key] = os.environ[key]
    return vals


def api_request(
    method: str,
    url: str,
    token: str | None = None,
    payload: dict[str, Any] | None = None,
    timeout: float = 300.0,
) -> tuple[int, dict[str, Any]]:
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, method=method, headers=headers, data=data)
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        resp = exc
    with resp:
        raw = resp.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"raw": raw}
        return int(resp.status), body


def main() -> int:
    parser = argparse.ArgumentParser(description="Submit immutable OCI digest releases over HTTPS.")
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path("/home/agent/work/vps-platform/.deploy.env"),
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health")

    dep = sub.add_parser("deploy")
    dep.add_argument("--service", required=True)
    dep.add_argument("--image", required=True, help="Immutable digest ref: repo@sha256:...")
    dep.add_argument("--extra-json", default=None, help="Optional extra JSON fields (for negative policy tests).")

    rec = sub.add_parser("receipt")
    rec.add_argument("release_id")

    sub.add_parser("list")

    args = parser.parse_args()
    cfg = load_env(args.env_file)
    base_url = cfg.get("PLATFORM_DEPLOY_URL", "").rstrip("/")
    token = cfg.get("PLATFORM_DEPLOY_TOKEN", "").strip()
    if not base_url:
        sys.stderr.write("Missing PLATFORM_DEPLOY_URL\n")
        return 2

    if args.cmd == "health":
        code, body = api_request("GET", f"{base_url}/v1/health")
    elif args.cmd == "list":
        code, body = api_request("GET", f"{base_url}/v1/releases", token=token)
    elif args.cmd == "receipt":
        code, body = api_request("GET", f"{base_url}/v1/releases/{args.release_id}", token=token)
    elif args.cmd == "deploy":
        payload: dict[str, Any] = {"service": args.service, "image": args.image}
        if args.extra_json:
            payload.update(json.loads(args.extra_json))
        code, body = api_request("POST", f"{base_url}/v1/releases", token=token, payload=payload)
    else:
        return 2

    print(json.dumps({"http_status": code, "body": body}, indent=2, sort_keys=True))
    return 0 if 200 <= code < 300 else 1


if __name__ == "__main__":
    raise SystemExit(main())
