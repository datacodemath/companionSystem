# Q2 acceptance-driver package (queue, health, dependency, auth, cancel, counts)

Base pins: gateway `7a1156a`, task-system `cd8f895` (untouched), knowledge-base `e3ba248`.
Branch `test/q2-acceptance-drivers` in each clone. Adds files only; no core, Q1, Q4 or service code changed.

## Contents
| Path | Role |
|---|---|
| `q2_driver.py` | stdlib black-box driver: MCP-over-HTTP client, pure assertion checkers, scenario orchestration, evidence records |
| `run_q2_live.py` | env-driven runner for an **isolated acceptance project** (never production) |
| `../../../tests/q2_acceptance/reference_server.py` | **SUBSTITUTE** contract model over real loopback HTTP; fault injection |
| `../../../tests/q2_acceptance/test_q2_driver_substitute.py` | driver passes on contract model; each of 15 injected faults fails exactly its assertions |
| `../../../tests/q2_acceptance/test_q2_real_components.py` | real `profile_os.autonomy_status` / `autonomy_mcp` code paths; `test_GAP_*` = `expectedFailure` core gaps |
| `evidence/` | recorded substitute runs |

## Assertions (each an independent pass/fail/not_exercised record)
`Q2.queue_order.snapshot`, `.dispatch`; `Q2.blocking_reason.visible`; `Q2.worker_health.stale`, `.age_and_threshold`;
`Q2.dependency.cause_visible`, `.zero_provider_starts`; `Q2.auth.anonymous_denied`, `.spoofed_parent_denied`,
`.cross_project_denied`, `.no_existence_disclosure`, `.no_side_effects`; `Q2.cancel.after_cleanup_only`, `.descendant_cleanup`;
`Q2.counts.reconcile`. `not_exercised` is never a pass.

## Commands (Python 3.11+, no third-party packages)
```sh
cd gateway
python3 -W ignore -m unittest discover -s tests/q2_acceptance -p 'test_*.py'      # 23 tests, 5 expected failures, ~25 s
python3 -W ignore tests/q2_acceptance/run_q2_substitute.py /tmp/q2.json [fault...] # evidence record
# live (isolated acceptance project only):
AUTONOMY_Q2_FIXTURE_ONLY=1 AUTONOMY_MCP_URL=... AUTONOMY_Q2_PROJECT_ID=... AUTONOMY_Q2_FOREIGN_PROJECT_ID=... \
 AUTONOMY_Q2_FOREIGN_RUN_ID=... AUTONOMY_OPERATOR_TOKEN=... AUTONOMY_OBSERVER_TOKEN=... AUTONOMY_Q2_FOREIGN_TOKEN=... \
 AUTONOMY_FIXTURE_REPOSITORY=... AUTONOMY_FIXTURE_BRANCH=... AUTONOMY_FIXTURE_SHA=... AUTONOMY_Q2_EVIDENCE_FILE=/path/q2.json \
 AUTONOMY_Q2_CONTROLLER=/abs/path/controller python3 ops/autonomy-pilot/q2_acceptance/run_q2_live.py
```

## Controller contract (fixture infrastructure, owned by the integrator)
`<exe> <verb>`; JSON args on stdin, JSON on stdout; verbs `hold_slot`, `release_slot`, `keep_running{run_id}`,
`lose_worker`, `restore_worker`, `spawn_child{parent,depends_on}` -> `{run_id}` (must act as the parent's trusted turn broker),
`fail_run{run_id}`, `reap{run_id}` (reap the run's provider process). Required because the public MCP surface deliberately
cannot hold a slot, kill a worker, fail a provider or spawn without a turn capability.

## Interpretations the integrator should confirm
1. Tie policy = priority desc, accepted_at, run_id (as in `project_queue`); dispatch order read from integer `dispatch_seq`.
2. `queue.waiting` entries must carry a typed reason from `project_queue`'s vocabulary; `"unknown"` fails.
3. Counts: `list_runs.queue.counts` total/by_state equal the full paginated listing; `eligible+waiting(+running+cancelling if reported)` equals non-terminal runs, terminal = succeeded/partial/blocked/failed/cancelled/uncertain (the store's own terminal set).
4. `cancel_run` same-key retry after cleanup must report non-null `applied_at` (spec: `applied_at|null`).
5. Heartbeat age/threshold as `heartbeat_age_seconds` / `heartbeat_threshold_seconds` on status/list items.

## Limitations
* No PostgreSQL, Hatchet, podman or network was available in the authoring sandbox: **the live mode and
  `PostgresAutonomyService` were never exercised. Q2 is NOT passed by this package; it is a ready driver.**
* The substitute is a model written by the driver author; passing it proves driver logic, not product behaviour.
* `test_GAP_*` static checks read `autonomy_store.py` source text (brittle by design; they flip loudly when fixed).
* Code-read, unexecuted (needs PG): `cancel_run` idempotent retry returns the stored ACK (`applied_at` stays null) -> expect `Q2.cancel.after_cleanup_only` to fail live.
