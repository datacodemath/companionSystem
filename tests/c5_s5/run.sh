#!/usr/bin/env bash
# Exact-pin, Unix-socket-only S5/C3/C4/C5 regression runner.
set -euo pipefail

suite=$(cd -- "$(dirname -- "$0")" && pwd)
gateway=$(cd -- "$suite/../.." && pwd)
: "${C5_PYTHON:?Python with candidate dependencies}"
: "${C5_PG_PREFIX:?PostgreSQL installation prefix}"
: "${C5_WORKER:?Patched worker checkout}"
: "${C5_EXECUTOR:?Patched trusted executor checkout}"
: "${C5_MODELS:?VPS executor source checkout}"
: "${C4_EVIDENCE:?Repository containing the pinned C4 evidence commit}"
: "${C5_EVIDENCE:?Repository containing the pinned C5 evidence commit}"
: "${C5_SCRATCH:?Existing writable scratch directory with a short absolute path}"

pin() {
    test "$(git -C "$1" rev-parse HEAD)" = "$2"
    git -C "$1" diff HEAD --quiet --
    printf '%s %s\n' "$2" "$1"
}

git -C "$gateway" merge-base --is-ancestor 30d7057da0638d79e7e2b9e4aec83d685160d714 HEAD
git -C "$gateway" diff --quiet 30d7057da0638d79e7e2b9e4aec83d685160d714 -- profile_os
pin "$C5_WORKER" a323c0239714cc5abf7b363966a3aed85a9b3a38
pin "$C5_EXECUTOR" 250feff71befe0ac3e97a3c3a04b121f71d55801
pin "$C5_MODELS" 7811bfb547d31107c18544e1ae66ffbf7e0b6191
git -C "$gateway" rev-parse HEAD

state=$(mktemp -d "$C5_SCRATCH/s5.XXXXXX")
mkdir -m 700 "$state/s" "$state/regressions"
git -C "$C4_EVIDENCE" show 455c8713cf90f7a5441ea8df04baf6b70e91a138:tests/test_c4_offline_chain_contract.py \
    > "$state/regressions/test_c4_offline_chain_contract.py"
git -C "$C5_EVIDENCE" show e76bbf3ea2289ce74d71c77c3c1228b559e184ae:tests/test_c5_integrated_offline_recovery.py \
    > "$state/regressions/test_c5_integrated_offline_recovery.py"

export TZ=UTC PGTZ=UTC PYTHONDONTWRITEBYTECODE=1
export LD_LIBRARY_PATH="$C5_PG_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export C3_WORKER_REPO="$C5_WORKER" C3_TRUSTED_EXECUTOR_REPO="$C5_EXECUTOR"
export AUTONOMY_TASK_MODELS="$C5_MODELS/io_models.py" AUTONOMY_EXECUTOR_SOURCE="$C5_MODELS"
export PYTHONPATH="$suite:$gateway/tests:$gateway:$C5_WORKER:$C5_WORKER/vendor/task-system-executor${PYTHONPATH:+:$PYTHONPATH}"
export TMPDIR="$state"
export AUTONOMY_TEST_DATABASE_URL="host=$state/s port=55438 dbname=postgres user=agent"
pg="$C5_PG_PREFIX/bin"
"$pg/initdb" -D "$state/db" -U agent -A trust --no-locale -E UTF8 > "$state/initdb.log"
"$pg/pg_ctl" -D "$state/db" -l "$state/postgres.log" \
    -o "-k $state/s -p 55438 -c listen_addresses='' -c timezone=UTC" -w start
trap '"$pg/pg_ctl" -D "$state/db" -m fast -w stop' EXIT
"$pg/postgres" --version
"$C5_PYTHON" --version
cd "$gateway"
"$C5_PYTHON" -m pytest -p split_plugin -vv -s -ra --tb=short -p no:cacheprovider --basetemp "$state/t" \
    tests/test_c5_s5_build_test_publication.py \
    tests/test_autonomy_commission.py \
    tests/test_autonomy_store.py::test_signed_commission_reuses_root_budget_launch_fence_and_subtree_cancel \
    tests/test_c3_paired_real_gateway_offline.py \
    "$state/regressions/test_c4_offline_chain_contract.py" \
    "$state/regressions/test_c5_integrated_offline_recovery.py"
