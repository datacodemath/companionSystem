#!/usr/bin/env bash
set -Eeuo pipefail
ops=/home/agent/work/autonomy-native-delegation-ops
release=/home/agent/work/autonomy-engineering-release
checkout=/home/agent/work/autonomy-native-delegation
old="$release/runtime-bd890e864484e677aed7791dc5b7a730580606d0"
base=b56967c4cd6c556d62c89ec33b81ef9e6ab4ff54
cd "$release"
pin=$(cat "$ops/verified-sha")
[[ "$pin" =~ ^[0-9a-f]{40}$ ]]
test "$(git -C "$checkout" rev-parse HEAD)" = "$pin"
test "$(git -C "$checkout" rev-parse refs/remotes/origin/work/autonomy-native-delegation)" = "$pin"
test "$(git -C "$checkout" rev-parse HEAD^)" = "$base"
test -z "$(git -C "$checkout" status --porcelain)"
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$checkout:$checkout/vendor/task-system-executor" ./venv/bin/python preflight.py
unit=codex-executor-trusted
test "$(systemctl --user show -p WorkingDirectory --value "$unit")" = "$old"
unit_dir=/home/agent/.config/systemd/user
dropin="$unit_dir/$unit.service.d/60-autonomy-engineering.conf"
backup=$(mktemp -d "$ops/cutover.XXXXXXXX")
cp -- "$dropin" "$backup/previous"
sed "s|$old|$checkout|g" "$backup/previous" > "$backup/next"
grep -Fq "$checkout" "$backup/next"
cat >> "$backup/next" <<'UNIT'
[Unit]
Requires=autonomy-v1-turn-broker.socket
After=autonomy-v1-turn-broker.socket

[Service]
Environment=AUTONOMY_PRIVATE_BROKER_SOCKET=%t/autonomy-v1/turn-broker.sock
Environment=AUTONOMY_PRIVATE_BROKER_CA_BUNDLE=/home/agent/work/autonomy-native-delegation-ops/broker-ca.pem
UNIT
umask 077
cat /etc/ssl/certs/ca-certificates.crt /home/agent/work/autonomy-v1-foundation/handoff/vps/hatchet-ca.crt > "$ops/broker-ca.pem"
install -m 0644 "$checkout"/systemd/autonomy-v1-turn-broker.{service,socket} "$unit_dir/"
systemctl --user daemon-reload
systemctl --user enable --now autonomy-v1-turn-broker.socket
sock="${XDG_RUNTIME_DIR:?}/autonomy-v1/turn-broker.sock"
test "$(stat -c %a "$sock")" = 600
code=$(curl --silent --show-error --max-time 10 --noproxy '*' --unix-socket "$sock" \
    --cacert "$ops/broker-ca.pem" --output /dev/null --write-out '%{http_code}' \
    https://autonomy-v1-hatchet:30889/broker/mcp)
test "$code" = 401
printf '%s\n' 'Private socket relays to the verified TLS peer and unauthenticated MCP is rejected.'
rollback() {
    local failure=$?
    trap - ERR
    set +e
    install -m 0600 "$backup/previous" "$dropin"
    systemctl --user daemon-reload
    systemctl --user restart "$unit"
    exit "$failure"
}
trap rollback ERR
install -m 0600 "$backup/next" "$dropin"
systemctl --user daemon-reload
systemctl --user restart "$unit"
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$checkout/deploy/yoga-stack:$checkout:$checkout/vendor/task-system-executor" \
    ./venv/bin/python - "$checkout" <<'PY'
from pathlib import Path
import subprocess
import sys
import time
from probe_executors import probe

socket = Path('/run/user/1001/autonomy-v1/codex/api.sock')
deadline = time.monotonic() + 40
while True:
    try:
        probe(socket, deadline)
        break
    except (FileNotFoundError, ConnectionRefusedError):
        if time.monotonic() >= deadline:
            raise
        time.sleep(0.5)
pid = int(subprocess.check_output(['systemctl', '--user', 'show', '-p', 'MainPID', '--value', 'codex-executor-trusted']))
assert Path(f'/proc/{pid}/cwd').resolve(strict=True) == Path(sys.argv[1])
print('Trusted executor ready on the verified revision.')
PY
trap - ERR
