#!/usr/bin/env bash
set -Eeuo pipefail
release=/home/agent/work/autonomy-engineering-release
checkout=/home/agent/work/autonomy-pinned-checkout
pin=b56967c4cd6c556d62c89ec33b81ef9e6ab4ff54
old="$release/runtime-bd890e864484e677aed7791dc5b7a730580606d0"
cd "$release"
test "$(git -C "$checkout" rev-parse HEAD)" = "$pin"
test "$(git -C "$checkout" rev-parse refs/remotes/origin/work/autonomy-pinned-checkout)" = "$pin"
test "$(git -C "$checkout" rev-parse HEAD^)" = "${old##*runtime-}"
test -z "$(git -C "$checkout" status --porcelain)"
units=(autonomy-v1-agent autonomy-v1-coordinator)
files=("$release/worker-release.env")
for unit in "${units[@]}"; do
    test "$(systemctl --user show -p WorkingDirectory --value "$unit")" = "$old"
    files+=("/home/agent/.config/systemd/user/$unit.service.d/60-autonomy-engineering.conf")
done
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$checkout:$checkout/vendor/task-system-executor" ./venv/bin/python preflight.py
backup=$(mktemp -d "$release/pinned-checkout-cutover.XXXXXXXX")
for i in "${!files[@]}"; do
    cp -- "${files[$i]}" "$backup/$i.previous"
    sed "s|$old|$checkout|g" "$backup/$i.previous" > "$backup/$i.next"
    grep -Fq "$checkout" "$backup/$i.next"
done
rollback() {
    local failure=$?
    trap - ERR
    set +e
    for i in "${!files[@]}"; do
        install -m 0600 "$backup/$i.previous" "${files[$i]}"
    done
    systemctl --user daemon-reload
    systemctl --user restart --no-block "${units[@]}"
    exit "$failure"
}
trap rollback ERR
for i in "${!files[@]}"; do
    install -m 0600 "$backup/$i.next" "${files[$i]}"
done
systemctl --user daemon-reload
systemctl --user restart "${units[@]}"
for unit in "${units[@]}"; do
    systemctl --user is-active --quiet "$unit"
    pid=$(systemctl --user show -p MainPID --value "$unit")
    test "$(readlink -f "/proc/$pid/cwd")" = "$checkout"
    printf '%s active on %s\n' "$unit" "$pin"
done
systemctl --user is-active --quiet codex-executor-trusted
trap - ERR
