#!/usr/bin/env python3
"""Private local owner command for the pinned HLB SQLite ledger."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

TRIGGER = """CREATE TRIGGER autonomy_lease_maintenance_fence
BEFORE INSERT ON leases
WHEN NOT EXISTS (SELECT 1 FROM autonomy_lease_maintenance WHERE id=1 AND closed=0)
BEGIN SELECT RAISE(ABORT, 'lease admission is closed for maintenance'); END"""


def ledger_identity(path):
    path = Path(path)
    info = path.lstat()
    parent = path.parent.stat()
    if (path.resolve(strict=True) != path or not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_nlink != 1
            or parent.st_uid != os.getuid() or parent.st_mode & 0o077
            or path.name != "leases.sqlite3"):
        raise ValueError("HLB ledger must be the existing private owned database")
    machine_id = Path("/etc/machine-id").read_bytes().strip()
    if not re.fullmatch(rb"[a-f0-9]{32}", machine_id) or machine_id == b"0" * 32:
        raise ValueError("HLB host identity unavailable")
    return {
        "path": str(path),
        "host": hashlib.sha256(b"hlb-maintenance-host-v1\0" + machine_id).hexdigest(),
        "device": info.st_dev,
        "inode": info.st_ino,
    }


def verify_identity(path, expected_identity):
    observed = ledger_identity(path)
    if json.dumps(observed, sort_keys=True, separators=(",", ":")) != expected_identity:
        raise ValueError("HLB ledger identity mismatch")
    return observed


def transition(path, operation, generation, *, expected_identity):
    path = Path(path)
    verify_identity(path, expected_identity)
    with sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=5) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        verify_identity(path, expected_identity)
        policy = db.execute("SELECT body FROM policy WHERE id=1").fetchone()
        if not policy or set(json.loads(policy[0])) != {"provider_stream", "build_test"}:
            raise ValueError("Unrecognized HLB policy")
        if operation == "close":
            db.execute("""CREATE TABLE IF NOT EXISTS autonomy_lease_maintenance (
                id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL,
                closed INTEGER NOT NULL CHECK(closed IN (0,1)))""")
            db.execute("""INSERT INTO autonomy_lease_maintenance VALUES(1,?,1)
                ON CONFLICT(id) DO UPDATE SET generation=excluded.generation,closed=1
                WHERE excluded.generation >= autonomy_lease_maintenance.generation""", (generation,))
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='autonomy_lease_maintenance_fence'").fetchone():
                db.execute(TRIGGER)
        trigger = db.execute("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?",
                             ("autonomy_lease_maintenance_fence",)).fetchone()
        if not trigger or trigger[0] != TRIGGER:
            raise ValueError("HLB lease admission trigger is missing or changed")
        row = db.execute("SELECT generation,closed FROM autonomy_lease_maintenance WHERE id=1").fetchone()
        if not row or row[0] != generation:
            raise ValueError("HLB maintenance generation mismatch")
        idle = db.execute("SELECT NOT EXISTS (SELECT 1 FROM leases WHERE state!='released')").fetchone()[0]
        if operation == "open":
            if not row[1] or not idle:
                raise ValueError("Reopening HLB requires a closed idle generation")
            db.execute("UPDATE autonomy_lease_maintenance SET closed=0 WHERE id=1")
            row = db.execute("SELECT generation,closed FROM autonomy_lease_maintenance WHERE id=1").fetchone()
        identity = verify_identity(path, expected_identity)
        return {"generation": row[0], "closed": bool(row[1]), "idle": bool(idle), "ledger_identity": identity}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--expected-identity", required=True)
    parser.add_argument("operation", choices=("close", "observe", "open"))
    parser.add_argument("generation", type=int)
    args = parser.parse_args()
    print(json.dumps(transition(args.db, args.operation, args.generation, expected_identity=args.expected_identity)))


if __name__ == "__main__":
    main()
