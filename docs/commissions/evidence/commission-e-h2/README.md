# Qualification evidence (2026-12-11)

Base: dbc3da084d8d9d4c8f6c05b45864bd24d15b7d10. Source delivered on
fix/companions-mcp-h1-h2. No production changes, merges or live provider calls.
Outcome: source remediation published; integration qualification HOLD.

Python below means /home/agent/tasks-companionSystem/.venv/bin/python.
Commands ran from the repository root.

- `python -m pytest tests/test_autonomy_mcp.py tests/test_autonomy_runtime.py tests/test_mcp_clean_surface.py::test_mcp_tool_surface_contains_only_31_companion_native_tools tests/test_queue_relay.py::test_overlapping_worker_and_owner_credentials_rejected_at_startup tests/test_queue_relay.py::test_settings_from_env_parses_queue_configuration -q --tb=short`: 14 passed (targeted.txt).
- `python -m pytest tests/test_toolbox_backend_contracts.py -k 'backend_identity and create_queue_backend_app' -vv -s -o faulthandler_timeout=25`: 1 passed, 6 deselected (http-identity.txt). Exercises real asynchronous ASGI HTTP calls with no replacement TestClient wrapper.
- `PYTHONPATH=/home/agent/work/autonomy-v1-hatchet-venv/lib/python3.14/site-packages python -m pytest tests/test_autonomy_native_hatchet.py tests/test_autonomy_status.py tests/test_autonomy_native_ack_fault.py -q --tb=short`: 64 passed, 1 PostgreSQL skip, 2 SDK deprecation warnings (hatchet-sdk.txt). Uses installed Hatchet 1.46 SDK, fixture/mocked clients and real SDK construction; does not qualify a running Hatchet engine. The Hatchet venv alone lacks pytest and psycopg.
- `PYTHONPATH=<same Hatchet site-packages> python -m pytest tests/test_autonomy_store.py tests/test_autonomy_admission_snapshot.py -q --tb=short`: 2 modules skipped (postgres.txt), psycopg unavailable. AUTONOMY_TEST_DATABASE_URL absent; PostgreSQL server binaries absent; Podman blocked by read-only /run/user/1001/libpod. No usable isolated PostgreSQL environment found. No production database accessed.
- `PYTHONPATH=. python docs/commissions/evidence/commission-e-h2/store_check.py`: PASS factory timing, all seven route registrations/store operations, ownership isolation. Supplemental store evidence, not HTTP end-to-end qualification.
- `python -m pytest tests/ --collect-only -q`: 582 tests collected, no collection errors (20.96s).
- `timeout 300 python -m pytest tests/ -q --tb=short`: exit 124; partial progress `.........FF.........F..............................`; no final result. `python -m pytest tests/ -x -q --tb=short` isolated first failure: 1 failed, 9 passed, 5 skipped, 5 subtests passed. Q2 ReferenceServer cannot create its loopback socket: PermissionError errno 1 (offline-first-failure.txt).
- `python -m pytest tests/test_queue_relay.py tests/test_task_system_relay_integration.py tests/test_toolbox_backend_contracts.py -q --tb=short`: stalled in TestClient startup, interrupted (130), no pass claim. The documented TESTING.md diagnostic also timed out; stack shows main thread awaiting AnyIO portal and portal awaiting selector. No production/test-client implementation changed to bypass it. Escalation rejected because sandbox approvals are disabled.
- Both-factory new worker HTTP tests also timed out (140/160s limits), no pass claim. The standalone identity subset passed independently. All seven HTTP worker success paths and main-host HTTP identity require rerun outside this restricted environment.
- `python3 -m compileall -q` for modified/restored Python files and `git diff --check`: passed.

## Required qualification rerun

Run the full restored suites with TASK_SYSTEM_CHECKOUT and R01_TASK_SYSTEM_ROOT
pointing at an accepted Task System relay checkout (locally available candidate
f908a9edc1e097adc4e4ac61ed78c4bf61b6c02e). This enables optional control and
executor integration scenarios rather than skipping them. Use isolated temporary
queue DBs and provider stubs; never real provider calls. No candidate integration
scenario is claimed passed here. Install psycopg and the pinned Hatchet SDK in a
qualification venv, provision a disposable PostgreSQL DSN, then run all autonomy
and full offline tests. Qualify actual Hatchet engine behavior separately with
the established provider-free harness. Commission D owns cross-service routing,
credential forwarding, deployment bindings and production cutover acceptance.
