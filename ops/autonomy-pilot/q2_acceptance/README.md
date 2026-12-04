# Q2 acceptance-driver package

This package checks queue ordering and blocking, worker health, dependency failure, authorization, subtree cancellation, and project counts for Q2 (§§2.2–2.4). It uses the public MCP HTTP surface and has no gateway imports in the driver.

## Files

- `q2_driver.py`: MCP client, scenario orchestration, and fail-closed assertion checkers.
- `run_q2_live.py`: runner restricted to an isolated acceptance project.
- `../../../tests/q2_acceptance/reference_server.py`: clearly labeled substitute contract model with fault injection.
- `../../../tests/q2_acceptance/test_q2_driver_substitute.py`: substitute and negative checker tests.
- `../../../tests/q2_acceptance/test_q2_real_components.py`: read-only pure gateway component tests; expected failures identify core gaps and do not count as driver acceptance.

## Commands

```sh
python3 -m unittest discover -s tests/q2_acceptance -p 'test_q2_driver_substitute.py' -v
python3 -m unittest discover -s tests/q2_acceptance -p 'test_q2_real_components.py' -v
python3 tests/q2_acceptance/run_q2_substitute.py /tmp/q2-substitute.json [fault ...]
```

Live mode is for an authorized isolated fixture project only. Required inputs include the project credentials and IDs listed below, an absolute controller path, and exact deployed source pins. Live operation remains unqualified until those inputs and trusted native observations are available.

```sh
AUTONOMY_Q2_FIXTURE_ONLY=1 \
AUTONOMY_MCP_URL=... AUTONOMY_Q2_PROJECT_ID=... AUTONOMY_Q2_FOREIGN_PROJECT_ID=... \
AUTONOMY_Q2_FOREIGN_RUN_ID=... AUTONOMY_OPERATOR_TOKEN=... AUTONOMY_OBSERVER_TOKEN=... \
AUTONOMY_Q2_FOREIGN_TOKEN=... AUTONOMY_FIXTURE_REPOSITORY=... AUTONOMY_FIXTURE_BRANCH=... \
AUTONOMY_FIXTURE_SHA=... AUTONOMY_Q2_EVIDENCE_FILE=/path/q2.json \
AUTONOMY_Q2_DEPLOYED_GATEWAY_PIN=<40-char-commit> AUTONOMY_Q2_TASK_SYSTEM_PIN=<40-char-commit> \
AUTONOMY_Q2_ENGINE_PIN=<exact-version> AUTONOMY_Q2_CONTROLLER=/abs/path/controller \
python3 ops/autonomy-pilot/q2_acceptance/run_q2_live.py
```

Exit 0 requires at least one assertion and every selected assertion to pass. `not_exercised` is never a pass. Unknown scenario names are rejected.

Native mutation scenarios require an executable controller before any journal,
credential loading, or MCP mutation. Only `AUTONOMY_Q2_ONLY=counts` may omit it.
The substitute runner still permits an absent controller to test fail-closed
assertion reporting. Root submissions select the fixed objectives understood by
Task System's `q2_fixture_factory`; a generic qualification objective is not an
executable native fixture.

## Controller contract

The integrator supplies a fixed-verb executable. Mutation hooks are `hold_slot`, `release_slot`, `keep_running{run_id}`, `lose_worker`, `restore_worker`, `spawn_child{parent,depends_on}`, `fail_run{run_id}`, and `reap{run_id}`. Child spawning must use the trusted turn broker. Observation hooks are `observe_slot`, `observe_dispatch{run_ids}`, `observe_cleanup{root_run_id,descendant_run_ids}`, `live_turn_parent`, `observe_failure{run_id}`, `observe_auth_state{project_ids}`, and `probe_spawn_subtask`. The last hook makes the parent-substitution call through a real live turn context and returns only the typed outcome; it must not expose the capability. Authorization observations return scoped command, outbox, task, attempt, and grant-state inventories before and after denied calls.

The delivered controller protocol is not itself a native implementation. In
particular, the current scenario orchestration asks to admit children depending
on pending siblings; the deployed V1 gateway deliberately permits only already
successful explicit dependencies. Native integration must qualify the legal
failed-child join path and retain its cause/zero-continuation assertions. Do not
widen admission policy or synthesize pending dependencies to satisfy the
substitute scenario. The native cancellation fixture currently creates a
parent/child with an OS descendant; the substitute scenario's additional logical
grandchild also requires explicit native fixture support.

Live observations must return `source: trusted_native`. The held-slot receipt includes `held`, native task ID, event ID, and timestamp. Each dispatch event includes logical run ID, native run ID, native workflow, event ID, and timestamp. Each cleanup row includes root or descendant logical/native run IDs, process ID, reaped state, native reaped timestamp, event ID, and observation timestamp. `substitute_fixture` receipts exercise the schema but cannot pass live evidence requirements. The live runner writes a separate append-only, fsynced `.actions.jsonl` journal around controller actions and MCP mutations. It records request keys and accepted root IDs while omitting credentials/capabilities and does not retry unknown outcomes. It refuses to reuse an existing report or journal path; reconcile an interrupted fixture externally before starting with fresh paths.

## Checker requirements

- Queue ranks are unique integers; queue classes are disjoint; the eligible order follows priority descending, acceptance time ascending, then run ID. Ledger dispatch sequence and raw native start chronology must agree.
- Waiting runs expose a typed reason. Missing or unknown reasons fail.
- Dependency causes identify the exact prerequisite edge. Complete per-run attempts are required to count provider starts; missing metrics are an execution failure. The parent continuation start count must remain unchanged after prerequisite failure.
- Authorization checks require typed denials or HTTP 401/403. Generic transport errors do not count. Foreign and unknown status, result, and cancel calls must be indistinguishable; run identities, states, attempts, and counts must remain unchanged after denied calls.
- Cancellation is sampled before cleanup. All descendants must be inventoried and terminal, and raw native process-reap receipts must cover the whole subtree. The same-key replay must preserve `requested_at` and expose `applied_at` after cleanup.
- Full pagination, every state-filtered identity set, by-state counts, and queue class counts must reconcile exactly, including terminal `partial`, `blocked`, and `uncertain` states.

## Delivery status

The substitute model is driver-authored. Its passing tests establish checker behavior only and are not product evidence. No live PostgreSQL/Hatchet run, native worker-loss stimulus, trusted turn-broker hook, raw process cleanup receipt, or isolated-project authorization stimulus was performed for this repair. Q2 remains unqualified pending those live observations, exact gateway/task-system/engine pins, and post-cleanup native readback.
