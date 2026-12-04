# Q2 driver repair delivery

Branch: `test/q2-acceptance-drivers`. Base: `d5699e70`. The component-source test results below describe that old branch base only; they are not current deployed-core findings.

## Repairs

- Missing, incomplete, duplicate, or mismatched `get_metrics` rows now raise a driver error instead of becoming zero provider starts. Dependency assertions require the exact prerequisite edge and cause, a typed dependency failure, a native failure event bound to the exact producer, zero dependent starts, and an unchanged parent continuation start count.
- Authorization assertions accept only concrete HTTP 401/403 or typed authorization errors. The driver checks status, result, and cancel behavior for both a known foreign run and an unknown ID. The spoof case needs a controller-provided live parent in the authorized project and attempts a child with a different existing task parent ID. Before/after inventories compare run IDs, states, attempts, and counts; a trusted hook must also reconcile command, outbox, task, attempt, and grant state.
- Queue checks reject duplicate ranks, overlapping queue classes, missing snapshots, and missing raw held-slot evidence. A live queue pass requires raw native start events whose event chronology agrees with both the tie policy and `dispatch_seq`.
- Cancellation captures provider-start metrics before the cancel request and samples raw process receipts throughout the cleanup window. Status flags and driver booleans cannot establish cleanup. The final receipts must cover the root and every descendant, include native/process/event IDs and timestamps, and show reaping; the same-key replay must preserve `requested_at` and return an `applied_at` no earlier than the native process reaped timestamps.
- Counts reconcile full pagination, exact IDs for every state filter (including zero-result terminal states), state totals, and an exact disjoint queue partition. `partial`, `blocked`, and `uncertain` remain terminal in this comparison.
- Fixture actions use `try/finally` release/restore paths. The live runner fsyncs an append-only action journal for controller and MCP mutations, records admitted root IDs and unknown outcomes without retry, rejects reused report/journal paths and absent deployed gateway/task-system/engine pins, rejects unknown scenario names, and cannot exit successfully with no assertions or any `not_exercised` assertion.

## Verification

- `python3 -m py_compile ops/autonomy-pilot/q2_acceptance/q2_driver.py ops/autonomy-pilot/q2_acceptance/run_q2_live.py tests/q2_acceptance/reference_server.py tests/q2_acceptance/test_q2_driver_substitute.py` — passed.
- `python3 -m unittest discover -s tests/q2_acceptance -p 'test_q2_driver_substitute.py' -v` — 13 tests passed, including injected fault cases, negative evidence checks, and action-journal redaction/unknown-outcome handling.
- `python3 -m unittest discover -s tests/q2_acceptance -p 'test_q2_real_components.py' -v` — 17 tests run: 12 passed, 5 expected failures documenting existing core projection gaps.

These are source and substitute checks. No live MCP calls, PostgreSQL, Hatchet or provider actions were run.

## Remaining live stimuli and evidence

Q2 is not operationally qualified. An authorized isolated project pair, operator/observer/foreign credentials, a known foreign run and an unknown ID are still needed. The integrator must supply a trusted controller implementing the documented mutation and observation hooks, including a live same-project turn parent, held native slot receipt, exact native dispatch/failure events, scoped command/outbox/task/attempt/grant inventory, real worker-loss heartbeat observations, and process-tree cleanup receipts for the root and every descendant. Run the driver against the exact deployed gateway and task-system commits and engine version, then preserve its report and append-only action journal and perform native readback after cleanup/restart.

No live operation, PostgreSQL/Hatchet execution, controller hook, isolated project, deployed pins, native receipts, or cleanup/restart readback was performed for this source repair. On the old source pin used by this branch, the five expected core component failures were: terminal blocked/partial/uncertain rows projected into waiting; running rows projected as waiting/unknown; queue snapshot omitted prerequisite/host-slot inputs; dependency projection hardcoded empty; heartbeat age/threshold omitted. These are old-pin test findings, not current product status. Root reports the first, second, fourth, and fifth fixed on source pin `2b1b318` (deployed through `ab7ae14`), and the remaining queue deadline/prerequisite/host-slot facts fixed in root source commit `714cb4f`, with 112 PostgreSQL tests passing. `714cb4f` is not deployed; the Q2 driver did not run against it.

## Final bounded verification

After the last full substitute-suite run, the trusted-broker spoof probe changed. A bounded rerun of syntax compilation plus the contract baseline and injected `spoof_allowed` case passed: baseline had no failures; the injected fault failed exactly `Q2.auth.spoofed_parent_denied` and `Q2.auth.no_side_effects`. The earlier complete substitute-suite snapshot was 13/13 passing; the focused latest check does not claim that all 13 were rerun after the spoof-probe change. The read-only old-base component suite was 17 tests: 12 passed and 5 expected failures. No live/native/provider operation was run.
