#!/usr/bin/env bash
set -euo pipefail
release=/home/agent/work/autonomy-hatchet-renewal
repo=/home/agent/work/autonomy-engineering-release/branch-seed
pin=3bb3ed4110145415ff2a35692b4f5aa9bbe7505a
test "$(git -C "$repo" rev-parse origin/work/hatchet-credential-renewal)" = "$pin"
if [[ ! -d "$release/current" ]]; then
    git -C "$repo" worktree add --detach "$release/current" "$pin"
fi
test "$(git -C "$release/current" rev-parse HEAD)" = "$pin"
test -z "$(git -C "$release/current" status --porcelain)"
units=/home/agent/.config/systemd/user
files="$release/current/systemd"
install -m 0644 "$files"/autonomy-v1-hatchet-renew@.{service,timer} "$units/"
for role in agent coordinator; do
    dropin="$units/autonomy-v1-$role.service.d"
    install -d "$dropin"
    install -m 0644 "$files/autonomy-v1-worker-hatchet-drain.conf" "$dropin/70-hatchet-drain.conf"
done
systemctl --user daemon-reload
for role in gateway agent coordinator; do
    systemctl --user enable --now "autonomy-v1-hatchet-renew@$role.timer"
    systemctl --user start --no-block "autonomy-v1-hatchet-renew@$role.service"
done
systemctl --user list-timers 'autonomy-v1-hatchet-renew@*' --no-pager
