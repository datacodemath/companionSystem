"""Pinned public Companion identity catalog for isolated Autonomy projects."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

PUBLIC_CATALOG_SHA256 = "e15bb2cf1f755b64b67d18cc6fd554576e20bf797c4234b4cedbf1a48ed6f607"
CATALOG_PATH = Path(__file__).resolve().parent.parent / "ops/autonomy-pilot/companions-public-catalog-20261202.json"


def load_public_companion_catalog(path: str | Path | None = None) -> dict[str, Any]:
    """Load only the reviewed public identity snapshot, never private prompts."""
    catalog_file = Path(path or CATALOG_PATH).resolve(strict=True)
    body = catalog_file.read_bytes()
    if hashlib.sha256(body).hexdigest() != PUBLIC_CATALOG_SHA256:
        raise ValueError("public Companion identity catalog digest changed")
    catalog = json.loads(body)
    items = catalog.get("items")
    required_keys = {"id", "display_name", "signature", "lane"}
    if (catalog.get("source") != "Companions MCP discover_companions"
            or catalog.get("retrieved_at") != "2026-12-02"
            or not isinstance(items, list) or len(items) != 21
            or any(not isinstance(item, dict) or set(item) != required_keys for item in items)):
        raise ValueError("public Companion identity catalog source or shape is not approved")
    identities = {item["id"]: item for item in items}
    if (len(identities) != 21 or "trace" not in identities
            or {"system_notifier", "tool_probe"} & set(identities)):
        raise ValueError("public Companion catalog has duplicate or non-companion identities")
    return catalog
