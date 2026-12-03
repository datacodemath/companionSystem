# Q4 Delivery Package (`Q4_DELIVERY_0bb610bea9df`)

> **Qualification Status: UNQUALIFIED FOR LIVE OPERATIONS.**
> This deliverable provides tested branch implementations, portable occurrence checks, a durable atomic mutation journal, a bounded Hatchet SDK 1.46.0 native-history evidence reader/validator, and a hardened Limo/workbench Q4 fixture factory. No live pilot run, VPS mutation, worker startup, or provider call was executed here. Canonical Q4 operational acceptance remains unqualified until the integrator executes the real PostgreSQL suite and the isolated pilot schedule/restart run.

## Owned Branches & Commits

- **Task-system** (`/home/agent/work/autonomy-v1-handoffs/q4/task-system`, branch `handoff/autonomy-v1-q4-fixture`):
  - Initial commit: `e0f238fba4c91d1ef8aed59607bce15cc1ee4cb9`
  - Delivered commit: `02712862dfeeb270eb81350569a19d2d2b6be40f`
- **Gateway** (`/home/agent/work/autonomy-v1-handoffs/q4/gateway`, branch `handoff/autonomy-v1-q4-fixture`):
  - Initial commit: `d7ba8f3f35d90dac511831162a3a1ca376e8840b`
  - Delivered commit: recorded as the commit adding this file (`git rev-parse HEAD` on `handoff/autonomy-v1-q4-fixture`).

## Pinned Compatibility

- Hatchet Engine: `0.120.24`
- PostgreSQL: `17.7`
- Hatchet Python SDK: `1.46.0`
- Native workflow input wrapper `{input, parents, triggers}` unwrapped strictly.
- `V1WorkflowRunDetails.task_events` is empty on Engine `0.120.24`; `q4_native_evidence.py` reads actual events via `TaskApi(api_client).v1_task_event_list(task.task_external_id, offset=0, limit=100)`.
- `autonomy_schedule_id`, `autonomy_command_id`, and reserved `hatchet__cron_scheduled_at` / `hatchet__cron_expression` / `hatchet__cron_name` are verified directly against SDK responses.

## Files Added / Modified

### Gateway (`handoff/autonomy-v1-q4-fixture`)
- `ops/autonomy-pilot/q4_schedule_checks.py` (new): Portable occurrence checker matching the canonical `schedule_occurrence_checks.py` contract (`next_once_at`, `required_observation_end`, `verify_occurrences`). Removes the hardcoded `/home/agent/work/autonomy-v1-foundation/...` path while reusing `schedule_occurrence_checks` if explicitly configured or installed.
- `ops/autonomy-pilot/q4_journal.py` (new): Durable atomic + `fsync` mutation journal (`q4.mutation_journal.v1`) persisting exact `TaskInput` template + SHA-256, request keys, pending/created schedule IDs, replay verification, disable intent, bounded retries, and errors before/after remote mutations. Refuses to disable schedules not created by the journal.
- `ops/autonomy-pilot/q4_native_evidence.py` (new): Bounded authenticated TLS Hatchet SDK 1.46.0 native-history reader/exporter, strict cryptographic-digest validator (`validate_native_evidence`), deterministic restart/misfire classifier (`skipped_no_backfill` vs `engine_delayed_fire`, rejecting unobserved/inconsistent windows and arbitrary booleans), and dry-run-by-default isolated-pilot restart planner (`build_restart_misfire_plan`) that rejects protected production/canary service names and arbitrary shell commands.
- `ops/autonomy-pilot/q4_mcp_schedule_fixture.py` (updated): Pre-mutation validation of fixture opt-in, private HTTPS + CA file, distinct operator/observer tokens, canonical `limo`/`workbench` scope, explicit model/effort route, fixed `fixture/synthetic-garden` repository, read-only capability/project probe, durable journal reconciliation for ACK loss and interrupted disable, cleanup on error that preserves the original exception, and strict `qualify()` rejecting boolean-only native stubs.
- `tests/test_q4_mcp_schedule_fixture.py` (updated): 8 unit/SDK/driver tests (using real `hatchet_sdk` 1.46.0 Pydantic models and bounded fake MCP adapters) + 1 real PostgreSQL integration test exercising `schedule_task`, `admit_scheduled_occurrence`, `disable_schedule`, and actual `build_q4_fixture_turn` through `AttemptLifecycle` + `BoundRunner` + `PostgresAutonomyService(fixture_receipts_allowed=False)`.
- `Q4-DELIVERY.md` (new): This delivery summary.

### Task-system (`handoff/autonomy-v1-q4-fixture`)
- `tests/fixtures/runtime/q4_fixture_factory.py` (updated): Enforces `AUTONOMY_Q4_FIXTURE_ONLY=1`, fresh root turn, fixed `fixture/synthetic-garden` repo/branch/commit/objective, `hydration_mode="workbench"`, and explicit `requested_route` matching `task.model`/`task.reasoning_effort`. Runs fixed harmless Python subprocess inheriting `stop_control.execution_lock_fds()`, kills/reaps on timeout/error, marks `provider_kind="fixture"` and `live_qualification=False` everywhere, computes real `input_sha256`, and validates canonical receipt via `OUTPUT_VALIDATOR`.
- `tests/fixtures/runtime/test_q4_fixture_factory.py` (updated): 4 tests exercising opt-in, scope/hydration/route rejection, full `AttemptLifecycle` + `BoundRunner` + `publish_terminal` + inherited lock FD integration, and subprocess kill/reap on timeout and lifecycle error.

## Commands Executed & Observed Results

1. Task-system Q4 factory tests:
   ```bash
   .venv/bin/python -m pytest -q \
     --rootdir=/home/agent/work/autonomy-v1-handoffs/q4/task-system \
     -o pythonpath=/home/agent/work/autonomy-v1-handoffs/q4/task-system \
     /home/agent/work/autonomy-v1-handoffs/q4/task-system/tests/fixtures/runtime/test_q4_fixture_factory.py
   ```
   - Result: **4 passed** (`0.70s`).

2. Gateway Q4 unit / SDK / driver tests:
   ```bash
   .venv/bin/python -m pytest -q tests/test_q4_mcp_schedule_fixture.py
   ```
   - Result: **8 passed, 1 skipped** (`9.53s`; the real-PG test skips when `AUTONOMY_TEST_DATABASE_URL` is unset).

3. Dry-run CLI verification:
   ```bash
   .venv/bin/python ops/autonomy-pilot/q4_mcp_schedule_fixture.py
   .venv/bin/python ops/autonomy-pilot/q4_native_evidence.py
   ```
   - Both exited `0` in read-only dry-run mode (`passed: false` / `executed: false`).

4. Gateway real-PostgreSQL wrapper check (attempted inside network-isolated sandbox):
   ```bash
   python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py \
     --q4-handoff tests/test_q4_mcp_schedule_fixture.py
   ```
   - Observed limitation: Inside this session's network-isolated sandbox, `psycopg` cannot reach host loopback `127.0.0.1:25432` (`Connection refused`). Per session policy, sandbox was preserved without requesting bypass.
   - Repair note: Root's initial outside-sandbox run hit `GatewayError("unavailable", "native root identity verifier is not configured")` at `svc.bind_root_native(run_id, native_coord_id)` because `StubNativeAdapter` lacked `verify_root_native_identity`. Added `verify_root_native_identity` to `StubNativeAdapter` in `tests/test_q4_mcp_schedule_fixture.py` without modifying core or bypassing root/receipt checks. Root should rerun the exact command above outside the sandbox to verify all 9 tests pass.

## Remaining Canonical Execution Steps (Integrator-Owned)

1. Run the real-PostgreSQL integration test outside the network-isolated sandbox:
   ```bash
   python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py \
     --q4-handoff tests/test_q4_mcp_schedule_fixture.py
   ```
   Confirm **9 passed, 0 skipped**.
2. In a **NEW isolated pilot tenant** (Engine `0.120.24`, PostgreSQL `17.7`, SDK `1.46.0`) provisioned with the `limo`/`workbench` synthetic garden project, private HTTPS CA, distinct operator/observer tokens, and the `q4_fixture_factory` worker:
   - Execute `q4_mcp_schedule_fixture.py` with `AUTONOMY_Q4_FIXTURE_ONLY=1` and a persistent `AUTONOMY_Q4_JOURNAL_FILE` to schedule the one-shot (next UTC minute + 1s) and `* * * * *` UTC cron, verify duplicate `schedule_id` reuse, observe 1 one-shot + 2 distinct cron occurrences, disable the cron, and observe a full further UTC minute + engine dispatch deadline.
   - Execute the isolated engine restart/misfire procedure planned by `q4_native_evidence.py` (stop only the isolated pilot engine across at least one full UTC minute boundary, restart, observe post-restart resumption).
   - Export digest-bound native fire history via `q4_native_evidence.py --export --output <path>` (authenticated TLS, read-only, using `TaskApi.v1_task_event_list`).
   - Run `qualify()` against the exported native evidence and archive the journal, MCP observations, and digest-bound native evidence JSON.

## Explicit Limitations

- Fake-network driver tests and fake-SDK unit tests verify harness logic, journaling, recovery, cleanup, and SDK 1.46.0 model compatibility; they do **not** constitute canonical operational Q4 acceptance.
- Real-PostgreSQL execution of `test_q4_real_postgres_schedule_and_actual_fixture_factory_lifecycle_without_bypass` was blocked by sandbox loopback network isolation (`127.0.0.1:25432 Connection refused`) and remains for the integrator to run with `run_gateway_tests.py --q4-handoff`.
- Live isolated-pilot scheduling and engine-restart misfire observation were intentionally not executed by this coding contributor.

## Integrator verification and test adapter repair — 2026-12-03 23:49 UTC

Root independently ran the real PostgreSQL wrapper outside the contributor sandbox. It exposed a missing root-verifier protocol, then the direct-service versus trusted-worker RPC principal difference, and the missing synthetic test signing key. The test now wraps the actual service only to inject a separately granted fixture-worker principal for `open_turn_capability`, matching the worker RPC; it supplies a synthetic test-only signing key. All actual service capability, admission, receipt, usage and commit checks remain enabled, with `fixture_receipts_allowed=False`.

Command: `python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py --q4-handoff tests/test_q4_mcp_schedule_fixture.py`

Root result: **9 passed**, 4 SDK deprecation warnings, 12.99 seconds. Private diagnostic `foundation/test-evidence-private/gateway-yvl_803e.log`. This proves the component PostgreSQL/lifecycle integration, not real native scheduling or operational Q4. The native schedule/restart/misfire gate remains pending.
