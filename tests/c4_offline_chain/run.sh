#!/usr/bin/env bash
# Run only against a fresh PostgreSQL instance listening on a private Unix socket.
set -euo pipefail

gateway=$(cd -- "$(dirname -- "$0")/../.." && pwd)
: "${C4_PYTHON:?Path to Python with the pinned gateway/worker test dependencies}"
: "${C4_PG_PREFIX:?PostgreSQL installation prefix containing bin and lib}"
: "${C4_WORKER:?Pinned worker checkout}"
: "${C4_EXECUTOR:?Pinned trusted executor checkout}"
: "${C4_VPS_SOURCE:?Pinned VPS executor source checkout}"
: "${C4_FIXTURE:?Unmodified knowledge-base fixture checkout}"
: "${C4_SCRATCH:?Existing writable directory for isolated test data}"

verify_pin() {
    local checkout=$1 expected=$2
    test "$(git -C "$checkout" rev-parse HEAD)" = "$expected"
    git -C "$checkout" diff HEAD --quiet --
    printf '%s %s\n' "$expected" "$checkout"
}

test "$(git -C "$gateway" merge-base HEAD 723be68e4a9ab51b977380569f2307eab65f7731)" = \
    723be68e4a9ab51b977380569f2307eab65f7731
verify_pin "$C4_WORKER" 573cfeab48d26ccb1207c018875f072e1e888f3f
verify_pin "$C4_EXECUTOR" 67a895f91b8e09a31be8457f5f079fe860613982
verify_pin "$C4_VPS_SOURCE" 7811bfb547d31107c18544e1ae66ffbf7e0b6191
verify_pin "$C4_FIXTURE" ae197f766d544fb1fccbc0f91dc6292dd77b509f

export TZ=UTC PGTZ=UTC PYTHONDONTWRITEBYTECODE=1
export LD_LIBRARY_PATH="$C4_PG_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export C3_WORKER_REPO="$C4_WORKER" C3_TRUSTED_EXECUTOR_REPO="$C4_EXECUTOR"
export AUTONOMY_TASK_MODELS="$C4_VPS_SOURCE/io_models.py" AUTONOMY_EXECUTOR_SOURCE="$C4_VPS_SOURCE"
export PYTHONPATH="$gateway${PYTHONPATH:+:$PYTHONPATH}"

state=$(mktemp -d "$C4_SCRATCH/c4.XXXXXX")
mkdir -m 700 "$state/s"
export TMPDIR="$state"
export AUTONOMY_TEST_DATABASE_URL="host=$state/s port=55437 dbname=postgres user=agent"
pg="$C4_PG_PREFIX/bin"
"$pg/initdb" -D "$state/db" -U agent -A trust --no-locale -E UTF8 > "$state/initdb.log"
"$pg/pg_ctl" -D "$state/db" -l "$state/postgres.log" \
    -o "-k $state/s -p 55437 -c listen_addresses='' -c timezone=UTC" -w start
trap '"$pg/pg_ctl" -D "$state/db" -m fast -w stop' EXIT
"$pg/postgres" --version
"$C4_PYTHON" --version

cd "$gateway"
"$C4_PYTHON" -m pytest -vv -s -ra -p no:cacheprovider --basetemp "$state/t" \
    tests/test_c4_offline_chain_contract.py tests/test_c3_paired_real_gateway_offline.py
cd "$C4_FIXTURE"
"$C4_PYTHON" -m unittest discover -s fixtures/autonomy-c4 -p 'test_*.py' -k TestNormalizeRouteLabel -v
baseline_log="$state/fixture-baseline.log"
status=0
"$C4_PYTHON" -m unittest discover -s fixtures/autonomy-c4 -p 'test_*.py' -v >"$baseline_log" 2>&1 || status=$?
test "$status" -eq 1
test "$(grep -c '^NotImplementedError: summarize_active_window is intentionally unimplemented' "$baseline_log")" -eq 4
grep -E '^test_|^Ran |^FAILED' "$baseline_log"
