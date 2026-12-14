from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys

from autonomy_worker_runtime import LiveExecutorSettings, WorkerSettings
from codex_container_execution import ContainerRuntime
from host_lease_broker import Broker

home = Path.home()
project = 'c0403a69-5a53-4650-9d82-ccd6cdf7288a'
live = LiveExecutorSettings.load("live-executor.json", expected_broker_url="https://127.0.0.1:30889/broker/mcp")
runtime = ContainerRuntime.from_file("codex-container.json",
    home / ".local/state/autonomy-v1/executor-state", live.workspaces_root)
assert live.engineering_projects == runtime.engineering_projects == {
    project: ("datacodemath/hilo-dev-site", "main")
}
assert live.github_app_helper == runtime.github_app_helper
for role in ("agent", "coordinator"):
    unit = 'autonomy-v1-' + role
    pid = int(subprocess.check_output(['systemctl', '--user', 'show', '-p', 'MainPID', '--value', unit]))
    environment = dict(item.decode().split('=', 1) for item in Path(f'/proc/{pid}/environ').read_bytes().split(b'\0') if item)
    common = home / '.config/autonomy-v1/worker-common.env'
    for line in common.read_text().splitlines():
        if line.startswith('AUTONOMY_WORKER_PROJECT_IDS='):
            name, value = line.split('=', 1)
            environment[name] = value
    role_env = home / f"work/autonomy-v1-foundation/handoff/vps/{role}-worker.env"
    for line in role_env.read_text().splitlines():
        if line.startswith(('HATCHET_CLIENT_TOKEN=', 'AUTONOMY_HATCHET_TENANT_ID=')):
            name, value = line.split('=', 1)
            environment[name] = value
    worker = WorkerSettings.from_env(role, environment)
    assert project in worker.project_ids
state = Broker(home / ".local/state/yoga-stack/hlb").readiness()
if any(state["used"].values()):
    sys.exit("Host leases are in use. Wait for execution and cleanup before cutover.")
print("Project and branch grants match, both worker credentials validate, host leases are idle.")
