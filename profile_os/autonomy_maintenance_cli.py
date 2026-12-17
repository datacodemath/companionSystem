"""Private maintenance command. It is not registered with HTTP or MCP."""

import argparse
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
import json
import os
from pathlib import Path
import subprocess
import sys

from .autonomy_maintenance import MaintenanceController, canonical_ledger_identity, read_fence


def native_idle():
    from hatchet_sdk import Hatchet
    from hatchet_sdk.clients.rest.models.v1_task_status import V1TaskStatus

    if version("hatchet-sdk") != "1.46.0":
        raise ValueError("unqualified Hatchet SDK")
    expected = os.environ["AUTONOMY_HATCHET_TENANT_ID"]
    hatchet = Hatchet()
    if not expected or hatchet.tenant_id != expected:
        raise ValueError("Hatchet tenant identity mismatch")
    # SDK list defaults to the last day. A drain must also detect old
    # queued/running tasks. Limit one is sufficient to prove non-emptiness.
    result = hatchet.runs.list(
        since=datetime(1970, 1, 1, tzinfo=timezone.utc),
        until=datetime.now(timezone.utc) + timedelta(minutes=5),
        statuses=[V1TaskStatus.QUEUED, V1TaskStatus.RUNNING],
        include_payloads=False,
        limit=1,
    )
    return result.rows == [] and result.pagination.num_pages == 0


def lease(operation, generation, expected_identity):
    argv = json.loads(os.environ["AUTONOMY_MAINTENANCE_HLB_COMMAND"])
    if (not isinstance(argv, list) or not argv
            or any(not isinstance(value, str) or not value for value in argv)
            or not Path(argv[0]).is_absolute()):
        raise ValueError("HLB command requires a fixed absolute executable")
    try:
        result = subprocess.run(
            [*argv, "--expected-identity", expected_identity, operation, str(generation)], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=10, check=True,
        )
    except subprocess.SubprocessError:
        raise ValueError("HLB evidence unavailable") from None
    return json.loads(result.stdout)


def main(argv=None):
    import psycopg
    from psycopg.rows import dict_row

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("observe", "close", "drain", "assert_sealed", "open"))
    parser.add_argument("generation", type=int, nargs="?")
    args = parser.parse_args(argv)
    if (args.generation is None) == (args.operation == "open"):
        parser.error("only open requires a generation")

    def connect():
        connection = psycopg.connect(
            os.environ["AUTONOMY_MAINTENANCE_DB_URL"], row_factory=dict_row, connect_timeout=5,
        )
        try:
            connection.execute("SET LOCAL statement_timeout=8000")
        except Exception:
            connection.close()
            raise
        return connection

    try:
        if args.operation == "observe":
            # This operation reports PostgreSQL fence state only.
            with connect() as connection:
                result = read_fence(connection, lock="shared")
        else:
            identity = json.loads(os.environ["AUTONOMY_MAINTENANCE_HLB_IDENTITY"])
            expected_identity = canonical_ledger_identity(identity)
            controller = MaintenanceController(
                connect, native_idle,
                lambda operation, generation: lease(operation, generation, expected_identity),
                expected_ledger_identity=identity,
            )
            operation = getattr(controller, args.operation)
            result = operation(args.generation) if args.operation == "open" else operation()
    except Exception:
        # CLI output never includes credentials, native IDs or endpoint errors.
        print("Maintenance operation failed closed; verify runtime evidence.", file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
