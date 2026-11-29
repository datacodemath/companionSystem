"""Render the future production Quadlet drop-in without changing host files."""

from pathlib import Path
import sys


DROP_IN = b"""[Container]
EnvironmentFile=/etc/platform/services/companions/staging-connection.env
Volume=/etc/platform/services/companions/single-connection-overlay/mcp_server.py:/app/profile_os/mcp_server.py:ro
Volume=/etc/platform/services/companions/single-connection-overlay/staging_queue.py:/app/profile_os/staging_queue.py:ro
Volume=/var/lib/platform/companions-staging-ipc:/app/staging-ipc:ro
Volume=/etc/platform/services/companions/staging-control:/app/staging-control:ro
"""


def render(current: bytes) -> bytes:
    if current != DROP_IN:
        raise ValueError("Drop-in differs from the audited file. Reconcile host changes before cutover.")
    return b"".join(line for line in current.splitlines(keepends=True)
                    if b"/single-connection-overlay/" not in line)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(f"Usage: {Path(sys.argv[0]).name} CURRENT_DROP_IN")
    try:
        sys.stdout.buffer.write(render(Path(sys.argv[1]).read_bytes()))
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from None
