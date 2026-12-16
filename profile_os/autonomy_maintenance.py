"""Private maintenance state shared by all gateway admission transactions."""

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
INSERT INTO autonomy_maintenance VALUES (true, true, 0, false)
 ON CONFLICT (singleton) DO NOTHING;
"""


def read_fence(conn, *, lock=None):
    if lock == "shared":
        conn.execute("SELECT pg_advisory_xact_lock_shared(%s)", (LOCK_KEY,))
    elif lock == "exclusive":
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
    row = conn.execute("""SELECT admission_open, generation, drained
        FROM autonomy_maintenance WHERE singleton""").fetchone()
    if row is None:
        raise GatewayError("unavailable", "maintenance state is missing")
    if isinstance(row, dict):
        return row
    return dict(zip(("admission_open", "generation", "drained"), row, strict=True))


def require_open(fence):
    if not fence["admission_open"]:
        raise GatewayError("unavailable", "admission is closed for maintenance")
