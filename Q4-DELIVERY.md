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
- Hatchet Lite image: `ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:81ae82598faa8bb14ce01e6fa18d26b156eff8e427dd88b4063dded28028f7fc`
- PostgreSQL image: `docker.io/library/postgres@sha256:86e0b703649d7a792bd9243ee28afc9d8f7c6b2b5638077c9d6882d4d472bbfd`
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

## Q4 Audit Remediation (Rita Findings) — 2026-12-04

All 5 audit remediation areas are implemented and tested in `gateway` (no core store/hatchet/MCP edits; `task-system` remains at `02712862dfeeb270eb81350569a19d2d2b6be40f`):

1. **Strict native evidence validation (`ops/autonomy-pilot/q4_native_evidence.py`, schema `q4.native_evidence.v2`)**:
   - `inspect_native_trigger_state()` treats ONLY an authenticated definite HTTP `404` as `deleted_404` (or `enabled=False` as `disabled`); auth (401/403), timeout, 5xx, or transport errors return `unknown_error` and fail closed.
   - `validate_native_evidence()` requires BOTH the original cron AND restart-test cron triggers to be `deleted_404` or `disabled`, matches `native_trigger_id` and `autonomy_command_id` against exact journal bindings, requires actual `workflow_name == "autonomy-schedule-entry-v1"` (no fallback), requires `status == "COMPLETED"`, requires `FINISHED` task events from `TaskApi.v1_task_event_list`, rejects duplicate `(schedule_id, nominal_at)` before dict insertion, enforces exact `1 once + 2 consecutive cron` cardinality parity, and paginates completely up to bounded caps (hitting cap while pages remain raises `RuntimeError` rather than truncating).
2. **Authoritative disable timing & timing bounds (`q4_mcp_schedule_fixture.py`, `q4_schedule_checks.py`)**:
   - `_reconcile_disable()` records `disable.requested_at` before RPC and derives `disabled_at` / `confirmed_at` ONLY AFTER server commit so a `:59.9 -> :00.2` RPC observes a FULL further UTC minute + dispatch deadline.
   - `verify_occurrences()` and `qualify()` enforce `accepted_at <= dispatched_at` and `within_dispatch_deadline` (no fire admitted/dispatched outside `nominal_at + dispatch_deadline_seconds` or `observation_end`).
3. **Trusted operator restart/misfire provenance (`q4_native_evidence.py`)**:
   - Implemented fixed read-only `probe_isolated_engine_state()` (`systemctl [--user] show` + `podman/docker inspect`, `shell=False`, strict isolated-unit allow-guard rejecting protected services) and `validate_restart_provenance()` verifying consistent `unit_scope`, distinct `InvocationID`, positive `MainPID`, `ActiveState=active`, `ActiveEnterTimestamp` bracketed against `engine_stopped_at`/`engine_started_at`, matching `correlation_id`, exact Hatchet/PostgreSQL immutable `Config.Image` references from the reviewed TLS evidence manifest, and SDK `1.46.0`. Version-looking image tags and wrong digests fail qualification.
4. **All-ACK-loss read-only reconciliation & orphan cleanup (`q4_mcp_schedule_fixture.py`, `q4_native_evidence.py`)**:
   - Added bounded read-only `reconcile_schedule_by_command_id()` hook and wired `reconciler` into `_reconcile_schedule_create()` and error cleanup. Bounded mutation retry exhaustion NEVER blocks read-only reconciliation on resume and never hits `assert last_exc is not None`. Persists `cleanup.state` (`pending`/`unknown`/`confirmed`), skips noisy repeat disable calls when the disable budget is already exhausted, disables ONLY journal-owned schedules, and always preserves the original error.
5. **Exclusive per-journal writer lock (`q4_journal.py`)**:
   - `Q4MutationJournal.create()` and `.load()` acquire a non-blocking exclusive `fcntl.flock` on `<journal>.lock` (competing writers fail closed with `JournalLockError`; locks are never bypassed or reset). `load_readonly()` refuses mutation, and immutable identity/template fields are verified before every atomic+fsynced `save()`.

### Focused Local Test Results (Post-Remediation)
- **Gateway unit/SDK/driver tests** (`.venv/bin/python -m pytest -q tests/test_q4_mcp_schedule_fixture.py`): **12 passed, 1 skipped** (`12.29s`; real-PG test skipped in network-isolated sandbox when `AUTONOMY_TEST_DATABASE_URL` is unset — NOT counted as passed).
- **Task-system Q4 factory tests** (`.venv/bin/python -m pytest -q ... test_q4_fixture_factory.py`): **4 passed** (`0.68s`).
- **Dry-run CLIs**: `q4_mcp_schedule_fixture.py` and `q4_native_evidence.py` both exited `0` in read-only dry-run mode.

### Root Operational Commands (Integrator-Owned)
1. Re-verify real PostgreSQL lifecycle suite outside the network-isolated sandbox (expect **13 passed, 0 skipped**):
   ```bash
   python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py \
     --q4-handoff tests/test_q4_mcp_schedule_fixture.py
   ```
2. On the **NEW isolated pilot** (outside any attempt sandbox), capture trusted operator restart provenance and export digest-bound native evidence:
   ```bash
   # Before stopping isolated pilot engine:
   AUTONOMY_Q4_FIXTURE_ONLY=1 .venv/bin/python ops/autonomy-pilot/q4_native_evidence.py \
     --probe-unit --correlation-id "$CORR_ID" \
     --isolated-engine-unit autonomy-v1-hatchet.service --unit-scope user \
     --engine-container "$ISOLATED_ENGINE_CONTAINER" \
     --postgres-container "$ISOLATED_PG_CONTAINER" \
     --output "$BEFORE_PROBE_JSON"

   # After restarting isolated pilot engine and disabling the restart-test cron:
   AUTONOMY_Q4_FIXTURE_ONLY=1 .venv/bin/python ops/autonomy-pilot/q4_native_evidence.py \
     --probe-unit --correlation-id "$CORR_ID" \
     --isolated-engine-unit autonomy-v1-hatchet.service --unit-scope user \
     --engine-container "$ISOLATED_ENGINE_CONTAINER" \
     --postgres-container "$ISOLATED_PG_CONTAINER" \
     --output "$AFTER_PROBE_JSON"

   # Export authenticated native fire history + task events + provenance:
   AUTONOMY_Q4_FIXTURE_ONLY=1 .venv/bin/python ops/autonomy-pilot/q4_native_evidence.py \
     --export --correlation-id "$CORR_ID" \
     --before-probe "$BEFORE_PROBE_JSON" --after-probe "$AFTER_PROBE_JSON" \
     --once-schedule-id "$ONCE_SID" --cron-schedule-id "$CRON_SID" \
     --once-native-trigger-id "$ONCE_TRIG" --cron-native-trigger-id "$CRON_TRIG" \
     --once-at "$ONCE_AT" --disabled-at "$DISABLED_AT" \
     --restart-schedule-id "$RESTART_SID" --restart-native-trigger-id "$RESTART_TRIG" \
     --engine-stopped-at "$STOPPED_AT" --engine-started-at "$STARTED_AT" \
     --post-restart-observed-until "$OBS_UNTIL" \
     --output "$NATIVE_EVIDENCE_JSON"
   ```

**Native Q4 remains UNQUALIFIED** until root executes both the real-PG suite and the isolated pilot live run.

## Q4 Native Command Binding Defect Repair — 2026-12-04

The audit found a real identifier mismatch in the earlier default lost-ACK reconciler. The MCP client request key (for example `q4-cron-<task UUID>`) is the application replay key. The core store invokes its native adapter with `idempotency_key="autonomy-schedule:<logical schedule UUID>"`; the pinned Hatchet adapter writes that value as `additional_metadata.autonomy_command_id`. Searching Hatchet metadata with the client request key could never recover a core-created schedule.

The gateway fixture now fails closed around this boundary:

- `build_default_readonly_reconciler()` is disabled unless the integrator injects a trusted read-only `command_binding_lookup` and the explicit `AUTONOMY_Q4_OPERATOR_PRINCIPAL` is configured. The normal live CLI rejects before any scheduling mutation if this hook is not injected.
- The hook is called with exact `kind`, `project_id`, `principal`, client `request_key`, `request_payload` containing the exact raw schedule payload (including the sparse `task` object, excluding the request key), and SHA-256 of that raw payload. The lookup must recompute the raw payload hash independently, validate `request_payload["task"]` with the approved `TaskInput` model, and compare `TaskInput.model_validate(raw_task).model_dump(mode="json")` to the stored canonical `task_template`; direct dict comparison is incorrect because core storage adds defaults such as empty context/actions/constraints and `time_limit_minutes=15`. It must also match project, persona, and `when_spec`. The hook must return exactly one mapping with the same `kind`, `project_id`, `principal`, `request_key`, raw payload hash, plus `logical_schedule_id` and the core `command_id` (`autonomy-schedule:<logical schedule UUID>`). Missing mapping returns no recovery; ambiguous, mismatched, or incomplete mappings fail closed.
- The returned core command ID is then used for a bounded, read-only Hatchet SDK query. The SDK response must bind the same logical schedule ID and native trigger. The verified command ID is journaled as `native_command_id` and is the ID supplied to native evidence validation; it is never substituted with the client request key.
- When the lookup is absent or invalid, the fixture retains `cleanup.state=pending/unknown`, does not retry blindly after an ACK loss, rejects qualification, and cleanup can disable only a schedule ID already owned by this journal.

The remaining integrator hookup is to provide a trusted operator-side read-only function to `run_live_fixture(reconciler=build_default_readonly_reconciler(command_binding_lookup=..., principal=...))`. It should resolve `autonomy_schedules` joined with the relevant `autonomy_outbox` record (core `schedule_task` does not use `autonomy_commands`), scoped by project, principal, and request key; verify the raw payload hash independently; canonicalize the raw task with the approved `TaskInput` model and compare it to stored `task_template`; verify persona and `when_spec`; then return the mapping shape above. No database lookup implementation or credentials are bundled in this handoff. Until that hook is available, live Q4 scheduling and qualification remain unavailable and **native Q4 remains UNQUALIFIED**.

Focused gateway result after this repair: `.venv/bin/python -m pytest -q tests/test_q4_mcp_schedule_fixture.py` — **16 passed, 1 skipped**, 4 SDK deprecation warnings. The skipped case is the real PostgreSQL integration case because this sandbox has no configured test DSN; this result does not establish native Hatchet Q4 acceptance.
