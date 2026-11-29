# Gate 5 development worker evidence

29 November 2026 UTC. This continues Limo's technical closeout `3d09b6cb-c971-4b86-b783-d5bede7421f5` and Rita's independent audit `rita-autonomy-operational-audit-2026-11-29.md`.

## Release and isolation

Yoga's enabled user unit `companions-canary-staging.service` runs the private `datacodemath/task-system` release at commit `71a41ad2f782c7ee61476a57a73ae3b85afa373e`. The remote commit and tracked tree matched the release source. Its Python environment passed `pip check`. The release retained seven completed legacy records and their result paths. It uses the existing staging-only relay credential, queue database and dedicated Codex account sign-in. [Worker source and release instructions](https://github.com/datacodemath/task-system/tree/71a41ad2f782c7ee61476a57a73ae3b85afa373e)

The worker reads a mapped standalone development checkout. Model and reasoning effort come from the authorized execution input. The account-connected Codex app-server calls only `companions.summon_companion` in an ephemeral thread and verifies the profile and workbench receipt before the task starts. The worker passes task-relevant companion context into a separate Codex process. The task process disables Apps, external MCP tools, approvals and shell networking. The relay credential stays in the worker, and the relay receipt records only hydration delivery metadata.

## Live acceptance

| Check | Evidence |
| --- | --- |
| Real context retrieval | App-server workbench summon of Limo returned receipt `66ac2ff21f4c4cdca637e10cdbce3bba`. The worker checked the selected profile and sent six core fields to the task. |
| Execution and captured output | Via the existing Companions connection, job `qjob_3505d07282b64419` reached `done` on `yoga-staging` in one attempt. Codex session `01a2287f-2454-7b71-b17a-be10d7f7cc2b` used `gpt-6.2-sol`, medium effort, read-only sandbox and approvals set to never. It read revision `cb171c8` and the README heading from the isolated platform checkout, returned Limo's signature from the provided context and verified that both Codex authentication files were unreadable in the shell. The final JSON passed its schema. |
| Arbitration | Held the production workers' shared `/run/lock/task-system/agent.lock` across intake. SQLite showed one acknowledged job queued at zero attempts. The task started after release. During the interruption probe, a second process was denied that lock while the development Codex process held it. |
| Duplicate protection | Exact replay of `development:gate5-hydrate-20261129` returned `qjob_3505d07282b64419`. A changed payload under the same request ID returned 409. Staging retained one row, one local worker binding and one execution attempt. |
| Interruption and error receipt | Killed the development service cgroup after the Codex session started. Systemd restarted the worker and recovered exactly one attempt. Job `qjob_457c1b5af9e24e9f` returned `execution_interrupted`, one attempt and a persisted terminal receipt. Exact replay retrieved the same failed job. An earlier probe `qjob_c90e41de25d14027` revealed stale `running` metadata inside its terminal error. The follow-up commit corrects future receipts and preserves the historical result. |
| Regression suite | 38 tests and 21 subtests passed. Coverage includes lost ACK, rejection receipts, exhausted lease reconciliation, terminal publication retry, shared arbitration and interruption recovery from an existing running checkpoint. |
| Production boundary | Before and after readback matched VPS image IDs, mounts and service start times. The production overlay checksum matched, both Yoga production workers kept their PIDs and start times, and production contained zero development jobs. Public health was 200, unauthenticated MCP was 401, and public canary health, MCP and OAuth discovery returned 404. Staging heartbeat was 2.7 seconds old at readback. |

The two final result hashes matched the Yoga atomic receipt files, Yoga SQLite and VPS canary SQLite. Each request had one row in staging.

| Job | Worker job ID | SHA-256 of canonical JSON result |
| --- | --- | --- |
| `qjob_3505d07282b64419` | `4611686018427387912` | `eb60eb418da9cebf0514a65bbb59e6647a5ebd84377021ada1e0e316c0980de5` |
| `qjob_457c1b5af9e24e9f` | `4611686018427387914` | `d44512e6bf7df78be3c47c63a287dd89227a9f7936d6437272079d608a25d9c7` |

## Outstanding

- **HIGH-1, obsolete system worker.** Yoga's root-managed `task-system-staging.service` remained active and enabled after `systemctl disable --now` returned an authentication denial. The `agent` user has no sudo grant. A Yoga administrator must disable it and verify both states. This is distinct from the versioned user unit.
- **Independent acceptance.** Rita should verify CRIT-2, HIGH-1 and the MED-1 receipt fix using these receipts. Aster should verify the runbook and shared-shelf index.
- **Gate 4 owner-key decryption.** Outstanding. Yoga verified the encrypted replica, and the isolated rehearsal used a disposable recipient. Owner-key decryption must be verified with the owner-held key.
- **Final SSH revocation.** Outstanding. Follow the prior closeout sequence after convergence acceptance and verification of independent maintenance access.
- **Production convergence.** Awaits owner approval. Existing production release and overlay stay in service.
