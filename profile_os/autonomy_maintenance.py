"""Private maintenance state shared by all gateway admission transactions."""

import json
from pathlib import PurePosixPath
import re

from .autonomy_mcp import GatewayError

# Dedicate one database-scoped advisory key to maintenance. Admission takes it
# before root/project/outbox locks. The controller takes the exclusive form.
LOCK_KEY = 7187317352122671249

SCHEMA = """
CREATE TABLE IF NOT EXISTS autonomy_maintenance (
 singleton boolean PRIMARY KEY CHECK (singleton),
 admission_open boolean NOT NULL,
 generation bigint NOT NULL CHECK (generation >= 0),
 drained boolean NOT NULL CHECK (NOT drained OR NOT admission_open)
);
"""


def canonical_ledger_identity(identity):
    """Validate the independently provisioned HLB filesystem identity."""
    if (not isinstance(identity, dict) or set(identity) != {"path", "host", "device", "inode"}
            or not isinstance(identity["path"], str)
            or not isinstance(identity["host"], str) or not re.fullmatch(r"[a-f0-9]{64}", identity["host"])
            or type(identity["device"]) is not int or identity["device"] < 0
            or type(identity["inode"]) is not int or identity["inode"] <= 0):
        raise ValueError("invalid HLB ledger identity")
    path = PurePosixPath(identity["path"])
    if (not path.is_absolute() or path.root != "/" or path.name != "leases.sqlite3"
            or ".." in path.parts or "\x00" in identity["path"] or str(path) != identity["path"]):
        raise ValueError("invalid HLB ledger path")
    return json.dumps(identity, sort_keys=True, separators=(",", ":"))


def read_fence(conn, *, lock=None):
    if lock == "shared":
        conn.execute("SELECT pg_advisory_xact_lock_shared(%s)", (LOCK_KEY,))
    elif lock == "exclusive":
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
    row = conn.execute("""SELECT admission_open, generation, drained
        FROM autonomy_maintenance
        WHERE singleton AND current_setting('transaction_isolation') = 'read committed'""").fetchone()
    if row is None:
        raise GatewayError("unavailable", "maintenance state is missing or transaction isolation is unsupported")
    if isinstance(row, dict):
        return row
    return dict(zip(("admission_open", "generation", "drained"), row, strict=True))


def require_open(fence):
    if not fence["admission_open"]:
        raise GatewayError("unavailable", "admission is closed for maintenance")


def durable_blockers(conn):
    """Count work that cannot be declared idle from durable evidence."""
    queries = {
        "logical": """SELECT count(*) FROM autonomy_runs
            WHERE state NOT IN ('succeeded','partial','blocked','failed','cancelled')""",
        "outbox": """SELECT count(*) FROM autonomy_outbox
            WHERE state NOT IN ('bound','suppressed')""",
        "schedules": "SELECT count(*) FROM autonomy_schedules WHERE enabled",
        "attempts": """SELECT count(*) FROM autonomy_attempts
            WHERE finished_at IS NULL OR cleanup_state NOT IN ('clean','reaped')
               OR NOT cleanup_verified OR receipt_hash IS NULL""",
        "turns": """SELECT count(*) FROM autonomy_turn_admissions
            WHERE state NOT IN ('complete','not_started_failed')""",
        "registrations": """SELECT count(*) FROM autonomy_native_attempt_registrations r
            WHERE NOT EXISTS (SELECT 1 FROM autonomy_attempts a WHERE a.attempt_id=r.attempt_id)""",
        "capabilities": """SELECT count(*) FROM autonomy_turn_capabilities WHERE committed_at IS NULL""",
    }
    return {
        name: conn.execute(query).fetchone()["count"]
        for name, query in queries.items()
    }


class MaintenanceController:
    """Controller-only operations. External probes run under the DB fence lock."""

    def __init__(self, connect, native_idle, lease, *, expected_ledger_identity):
        self.connect = connect
        self.native_idle = native_idle
        self.lease = lease
        self.ledger_identity = canonical_ledger_identity(expected_ledger_identity)

    def _bound_identity(self, conn):
        return conn.execute(
            "SELECT hlb_ledger_identity FROM autonomy_maintenance WHERE singleton"
        ).fetchone()["hlb_ledger_identity"]

    def _require_bound_identity(self, conn):
        if self._bound_identity(conn) != self.ledger_identity:
            raise GatewayError("unavailable", "HLB ledger identity is unbound or changed")

    def observe(self):
        with self.connect() as conn:
            return read_fence(conn, lock="shared")

    def close(self):
        with self.connect() as conn:
            fence = read_fence(conn, lock="exclusive")
            if fence["admission_open"]:
                fence = conn.execute("""UPDATE autonomy_maintenance
                    SET admission_open=false, generation=generation+1, drained=false, hlb_ledger_identity=%s
                    WHERE singleton RETURNING admission_open,generation,drained""", (self.ledger_identity,)).fetchone()
            else:
                bound = self._bound_identity(conn)
                if bound is None:
                    # The prior schema could already be closed. Rebind only
                    # from operator-provisioned authority and require a new drain.
                    conn.execute("""UPDATE autonomy_maintenance SET drained=false, hlb_ledger_identity=%s
                        WHERE singleton""", (self.ledger_identity,))
                elif bound != self.ledger_identity:
                    raise GatewayError("unavailable", "HLB ledger identity changed during maintenance")
        # Commit PostgreSQL first. A crash or HLB outage leaves admissions
        # closed and the next invocation retries closing the same HLB epoch.
        with self.connect() as conn:
            current = read_fence(conn, lock="exclusive")
            if current["admission_open"] or current["generation"] != fence["generation"]:
                raise GatewayError("conflict", "maintenance generation changed during close")
            self._require_bound_identity(conn)
            self._lease("close", current["generation"])
        return self.observe()

    def _lease(self, operation, generation):
        evidence = self.lease(operation, generation)
        expected_closed = operation != "open"
        if (not isinstance(evidence, dict) or type(evidence.get("generation")) is not int
                or evidence["generation"] != generation or evidence.get("closed") is not expected_closed
                or type(evidence.get("idle")) is not bool):
            raise GatewayError("unavailable", "lease maintenance readback is inconsistent")
        try:
            observed = canonical_ledger_identity(evidence.get("ledger_identity"))
        except ValueError:
            raise GatewayError("unavailable", "HLB ledger readback identity invalid") from None
        if observed != self.ledger_identity:
            raise GatewayError("unavailable", "HLB ledger readback identity mismatch")
        return evidence["idle"]

    def _idle(self, conn, generation):
        self._require_bound_identity(conn)
        blockers = durable_blockers(conn)
        lease_idle = self._lease("observe", generation)
        try:
            native_idle = self.native_idle()
        except Exception as exc:
            raise GatewayError("unavailable", "native drain observation unavailable") from exc
        return not any(blockers.values()) and lease_idle and native_idle is True, blockers

    def drain(self):
        with self.connect() as conn:
            fence = read_fence(conn, lock="exclusive")
            if fence["admission_open"]:
                return {**fence, "idle": False}
            try:
                idle, blockers = self._idle(conn, fence["generation"])
            except (GatewayError, OSError, ValueError):
                idle, blockers = False, {"external_evidence": 1}
            conn.execute("UPDATE autonomy_maintenance SET drained=%s WHERE singleton", (idle,))
            return {**fence, "drained": idle, "idle": idle, "blockers": blockers}

    def assert_sealed(self):
        with self.connect() as conn:
            fence = read_fence(conn, lock="shared")
            idle = False
            if not fence["admission_open"] and fence["drained"]:
                idle, _ = self._idle(conn, fence["generation"])
            return {**fence, "idle": idle}

    def open(self, generation):
        with self.connect() as conn:
            fence = read_fence(conn, lock="exclusive")
            if fence["generation"] != generation or not fence["drained"]:
                raise GatewayError("conflict", "reopening requires the current verified drain")
            idle, _ = self._idle(conn, generation)
            if not idle:
                raise GatewayError("conflict", "reopening requires fresh idle evidence")
            # Open HLB first while PostgreSQL still excludes admissions.
            # If PostgreSQL fails afterward, close() repairs HLB at this epoch.
            if not self._lease("open", generation):
                raise GatewayError("conflict", "lease state changed before reopening")
            conn.execute("""UPDATE autonomy_maintenance SET admission_open=true,drained=false,hlb_ledger_identity=NULL
                WHERE singleton""")
        return self.observe()


def install_compatibility_guards(conn):
    """Keep the fence effective on rollback to the preceding gateway binary."""
    conn.execute(f"""
        CREATE OR REPLACE FUNCTION autonomy_check_maintenance_write()
        RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $guard$
        DECLARE gate autonomy_maintenance%ROWTYPE;
        BEGIN
            PERFORM pg_advisory_xact_lock_shared({LOCK_KEY}::bigint);
            SELECT * INTO gate FROM autonomy_maintenance WHERE singleton;
            IF current_setting('transaction_isolation') != 'read committed'
                    OR NOT FOUND OR (NOT gate.admission_open AND
                    (gate.drained OR TG_TABLE_NAME != 'autonomy_outbox'
                     OR to_jsonb(NEW)->>'kind' NOT IN ('cancel_run','disable_schedule'))) THEN
                RAISE EXCEPTION 'admission is closed for maintenance' USING ERRCODE='55000';
            END IF;
            RETURN NEW;
        END
        $guard$
    """)
    # These are fixed identifiers. Replacing the triggers in the bootstrap
    # transaction keeps both migration and repeated bootstrap atomic.
    for table, event in (
        ("autonomy_runs", "INSERT"),
        ("autonomy_schedules", "INSERT"),
        ("autonomy_native_attempt_registrations", "INSERT"),
        ("autonomy_attempts", "INSERT"),
        ("autonomy_turn_admissions", "INSERT OR UPDATE OF state"),
        ("autonomy_turn_children", "INSERT"),
        ("autonomy_outbox", "INSERT OR UPDATE OF state"),
    ):
        condition = {
            "autonomy_turn_admissions": " WHEN (NEW.state IN ('admitted','launched'))",
            "autonomy_outbox": " WHEN (NEW.state IN ('pending','dispatching'))",
        }.get(table, "")
        conn.execute(f"DROP TRIGGER IF EXISTS autonomy_maintenance_guard ON {table}")
        conn.execute(f"""CREATE TRIGGER autonomy_maintenance_guard BEFORE {event}
            ON {table} FOR EACH ROW{condition} EXECUTE FUNCTION autonomy_check_maintenance_write()""")
