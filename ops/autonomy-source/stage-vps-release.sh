#!/usr/bin/env bash
# Assemble the source release in a new directory without activating it.
set -euo pipefail

ops_dir=$(cd "$(dirname "$0")" && pwd)
case "${1:-}" in
    --candidate) shift; exec python3 "$ops_dir/stage-candidate-release.py" stage "$@" ;;
    --verify) shift; exec python3 "$ops_dir/stage-candidate-release.py" verify "$@" ;;
esac

if [[ $# != 3 ]]; then
    echo "Usage: $0 COMPANIONS_PLATFORM_CHECKOUT TASK_SYSTEM_CHECKOUT NEW_DIRECTORY" >&2
    echo "Use --candidate --help or --verify --help for candidate releases." >&2
    exit 2
fi

gateway=172ce2015b1967a27d6ce17dca28a8063ae9cba2
task=7811bfb547d31107c18544e1ae66ffbf7e0b6191
mkdir "$3"
mkdir -p "$3/app" "$3/source/task-system"
git -C "$1" archive "$gateway" profile_os ops | tar -xf - -C "$3/app"
git -C "$2" archive "$task" | tar -xf - -C "$3/source/task-system"
(
    cd "$3/app"
    sha256sum --quiet -c "$ops_dir/vps/gateway.sha256"
)
printf 'Gateway %s\nTask-system %s\n' "$gateway" "$task"
