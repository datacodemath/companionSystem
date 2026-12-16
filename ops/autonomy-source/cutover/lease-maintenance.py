#!/usr/bin/env python3
"""Private local owner command for the pinned HLB SQLite ledger."""

import argparse
import json
import os
from pathlib import Path
import sqlite3
import stat

TRIGGER = """CREATE TRIGGER autonomy_lease_maintenance_fence
BEFORE INSERT ON leases
WHEN NOT EXISTS (SELECT 1 FROM autonomy_lease_maintenance WHERE id=1 AND closed=0)
BEGIN SELECT RAISE(ABORT, 'lease admission is closed for maintenance'); END"""


def transition(path, operation, generation):
    path = Path(path)
    info = path.lstat()
    parent = path.parent.stat()
    if (path.resolve(strict=True) != path or not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_nlink != 1
            or parent.st_uid != os.getuid() or parent.st_mode & 0o077
            or path.name != "leases.sqlite3"):
        raise ValueError("HLB ledger must be the existing private owned database")
    with sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=5) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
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
        return {"generation": row[0], "closed": bool(row[1]), "idle": bool(idle)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("operation", choices=("close", "observe", "open"))
    parser.add_argument("generation", type=int)
    args = parser.parse_args()
    print(json.dumps(transition(args.db, args.operation, args.generation)))


if __name__ == "__main__":
    main()
