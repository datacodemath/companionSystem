# C5 integrated offline recovery qualification

[Commission](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7764576995) · [Attempt](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7764647086) · [Baseline checkpoint](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7764688043) · [Fixture checkpoint](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7764808910)

Gateway baseline `723be68e4a9ab51b977380569f2307eab65f7731`, worker `321036715857ec89655c603d44868df054e508ae`, trusted executor `67a895f91b8e09a31be8457f5f079fe860613982`. Hosted Codex GPT-6 with Limo workbench. Workspace Codex settings name `gpt-6.2-sol` and low effort. The hosted turn did not expose a model-variant or effort receipt.

## Evidence matrix

| Prepared scenario | Offline evidence and boundary | Remaining live check |
| --- | --- | --- |
| S1 · Client disconnect | Q2 demonstrated native lifecycle/visibility in a synthetic fixture. The fresh C5 service and separate reader recover the checkpoint and artifact from PostgreSQL without the originating service instance. | Disconnect the submitting client after root start. From an independently authenticated session, read progression, lineage, child outputs and parent decisions while execution continues. |
| S2 · Interrupted attempt | Q5 restart and checkpoint continuity are reused. The integrated store tests exercise late evidence after cancellation, unknown start/cleanup fencing, and verified cleanup reconciliation. The C5 test asserts the cancellation stop signal and retrieves the prior version, byte-for-byte, with its terminal receipt hash intact. | Interrupt and restart the exact worker after a leaf starts. Prove process cleanup or retain explicit uncertainty, then verify the prior artifact and parent continuation from a separate session. |
| S3 · Unknown external effect | The native ACK fixture starts once and discards the acknowledgement. The store tests cover a claimed root with lost ACK and a committed child dispatched before binding. Absence of binding does not prove non-dispatch. Positive evidence is required before prestart reconciliation. | Inject ACK loss after a bounded real external effect. Capture native identity and effect readback or demonstrate a fenced uncertain state without blind retry. |
| S4 · Duplicate resume | Committed native activity replay checks exact identity and unchanged ledger counts. C3's paired fixture provides a local bare Git target and verifies the publication admission cannot be consumed twice. The new C5 test also checks the completed turn replays the original receipt hash. | Redeliver one confirmed turn and compare target ref, exact operation receipt and attempt counts across the two deliveries. |
| S5 · Withheld publication permission | A signed review-only fixture reaches a launched, route-verified state and the trusted publication API denies the matching repository, branch and base. Zero publication admission rows are written. The prior tested fixture artifact remains readable. | Build and test a new candidate under the owner-approved scope, identify the unavailable publication action and verify the external target stays unchanged. Confirm the runtime supports the requested build/test versus publish split before using a live role. |
| S6 · Deadline and quota | PostgreSQL deadline expiry requests supervisor stop. The signed one-turn ceiling fences the next admission after the first turn's verified terminal receipt. Before that receipt, the same request is indeterminate. The gateway denies both launch and publication authorization for the unadmitted follow-up and the prior checkpoint, digest, bytes and terminal receipt remain unchanged. | Observe real supervisor/provider timestamps and verify no calls start beyond the deadline or configured root turn budget. Provider-account quota exhaustion is distinct from the root turn ceiling and requires its own observed denial and recovery evidence. |

Historical continuity evidence comes from the [C5 preparation record](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7750715852). Integrated scope and previous paired checks come from the [release record](https://github.com/datacodemath/task-ledger/issues/24#issuecomment-7763850348) and [C3 exact-pin regression](https://github.com/datacodemath/task-ledger/issues/35#issuecomment-7763513998). The [#40 audit](https://github.com/datacodemath/task-ledger/issues/40#issuecomment-7751763117) distinguishes proven undispatched runs from ambiguous native activity. Preserve original receipts and expose gaps in identity or malformed output during reconciliation.

The new test uses a fixture terminal result for the prior tested version and synthetic callbacks for start, route observation and completion. A fresh reader checks the version, checkpoint reference, original bytes and terminal receipt. Publication assertions concern the trusted admission boundary. No remote publish action is wired into the new test.

## Reproduce

Use the pinned component checkouts and Python 3.14.4 with pytest 9.2.0, psycopg, and the gateway's dependencies. For native adapter tests use Hatchet SDK 1.46.0 without a live engine. Initialize a disposable PostgreSQL 16.2 cluster on a private Unix socket with TCP disabled and server timezone UTC. Set `AUTONOMY_TEST_DATABASE_URL` to that cluster and `AUTONOMY_TASK_MODELS` to the integrated TaskIO source. Set `C3_WORKER_REPO` and `C3_TRUSTED_EXECUTOR_REPO` to the exact component pins above. Make the worker and its vendored executor contracts importable for native replay.

From the gateway checkout, run the focused groups below. Keep the candidate and the component checkouts separate. Stop the disposable cluster after each PostgreSQL group.

```bash
python -m pytest -vv -ra -p no:cacheprovider \
  tests/test_autonomy_native_ack_fault.py \
  tests/test_autonomy_native_hatchet.py tests/test_autonomy_status.py

python -m pytest -vv -ra -p no:cacheprovider \
  tests/test_autonomy_store.py tests/test_autonomy_budgets.py \
  tests/test_trace_artifact_publication_reproduction.py \
  tests/test_c3_paired_real_gateway_offline.py \
  -k 'test_autonomy_budgets or test_trace_artifact_publication or test_c3_signed or lost_ack or lost_root_native_ack or committed_turn_context_replays or committed_cas_loser_replay or undispatched or zero_attempt_cancelling or committed_child_dispatched_before_binding or status_read_reconciles or status_read_fences or cancelled_turn_keeps_late_receipt or cancel_racing_terminal_publish or uncertain_cancel_reconciles or check_attempt_stop'

python -m pytest -vv -ra -p no:cacheprovider tests/test_c5_integrated_offline_recovery.py
```

At the trusted executor pin, with its source and vendored contracts on the import path and the same Hatchet SDK, run the local process probe:

```bash
python -m pytest -vv -ra -p no:cacheprovider \
  tests/fixtures/runtime/test_q2_fixture_factory.py::test_cancellation_reaps_process_and_descendant_before_receipt \
  tests/fixtures/runtime/test_autonomy_worker_runtime.py::test_gateway_stop_probe_fences_a_running_provider_on_durable_cancel_or_read_failure
```

## Run results

| Group | Result | SHA-256 of local log |
| --- | --- | --- |
| Native SDK, ACK and status | 65 passed, 2 SDK deprecation warnings, 61.47 s | `0a9a3430bf064276adf45de8dbd3637e8eadd26ebabe34f96f9c6db16507091f` |
| Integrated gateway recovery, artifact RPC and paired publication | 32 passed, 110 deselected, 1 Starlette/AnyIO deprecation warning, 438.15 s | `816fd96a1bc21c908f01c9707dfd8644b60ec705ecd7d3cc9bbef29a1751cf06` |
| C5 artifact and fence cases | 3 passed, 1 Starlette/AnyIO deprecation warning, 50.65 s | `65d0387c01e35e267304324b3bbf5e82960898bd09f8734b8cc306f5e60fc17d` |
| Trusted executor process probes | 2 passed, 2.14 s | `899cb8bab9ef59891f0d816fa3968fde68672715a678f0d88b60385c549f815d` |

The first C5 run reached the prior-attempt reconciliation fence instead of the turn ceiling. The final fixture asserts that `indeterminate` response first, then persists a verified terminal receipt and asserts `budget_exhausted`.

The expanded unmodified baseline run was stopped in favor of the focused selection after 55 passes, 4 failures and 5 missing-SDK skips (326.76 s elapsed). The separate SDK run covered those adapter/status skips. The baseline log SHA-256 is `be43edc62ffa304679d3732a3cce3e4ef794d0495cfa5b073b41f481e66e9ff3`.

| Existing baseline node | Observed failure |
| --- | --- |
| `test_status_mcp_http_json_boundary_preserves_projection_and_utc`, `test_worker_can_irreversibly_restrict_prepared_turn_to_own_status_only`, `test_real_turn_bearer_gets_no_companions_resource_surface` | `create_mcp_app() got an unexpected keyword argument 'autonomy_gateway'`. The tests call the legacy app factory with an argument it does not accept. |
| `test_finish_provider_attempt_requires_pid_bound_supervisor_reap_proof[0-complete-reaped]` | PID-bound receipt and reaped attempt assertions pass. The subtree cleanup assertion returns false after the fixture manually sets the root to `cancelling`. The current verifier also requires that there be no pending, dispatching or uncertain root outbox row. The fixture leaves the submitted root outbox pending. |

These failures occurred at the pinned baseline, before running the new test. The candidate changes only evidence and tests.

## Contract gap

The signed commission role has one `engineering` permission. A successful trusted engineering task enters the executor's publication path, where publication also requires a live per-attempt admission. The current commission has no separate build/test-only engineering permission to exercise S5 exactly as prepared. The C5 test deliberately uses a signed review-only attempt to prove final admission denial alongside artifact recovery. Permission denial for a new build/test-only engineering artifact remains open. See [commission policy](../../profile_os/autonomy_commission.py), [gateway publication admission](../../profile_os/autonomy_store.py), and the [pinned trusted executor](https://github.com/datacodemath/task-system/blob/67a895f91b8e09a31be8457f5f079fe860613982/codex_container_execution.py).

## Live gates

C4 acceptance, the C3 effective-permissions audit and live qualification, and #40 operational readiness/reconciliation deployment remain live gates. If AGY is selected, qualify its exact route, permissions and transport separately. Resolve the prepared commission's placeholders against the deployed pins and isolated target, obtain bounded owner authorization, and run S1–S6 with an independent operator. Send the correlated native, gateway, provider and readback receipts to Rita for independent acceptance. Live C5 remains open.
