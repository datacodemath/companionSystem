# C5 S5 signed build/test and publication split

[TaskInput](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7770860074) · [Attempt claim](https://github.com/datacodemath/task-ledger/issues/37#issuecomment-7770912914)

| Component | Base | Permission patch |
| --- | --- | --- |
| Gateway | `723be68e4a9ab51b977380569f2307eab65f7731` | `30d7057da0638d79e7e2b9e4aec83d685160d714` |
| Worker | `573cfeab48d26ccb1207c018875f072e1e888f3f` | `a323c0239714cc5abf7b363966a3aed85a9b3a38` |
| Trusted executor | `67a895f91b8e09a31be8457f5f079fe860613982` | `250feff71befe0ac3e97a3c3a04b121f71d55801` |
| VPS executor dependency | `7811bfb547d31107c18544e1ae66ffbf7e0b6191` | Reused |
| Ledger schemas | `b56967c4cd6c556d62c89ec33b81ef9e6ab4ff54` | Reused |

## Contract and compatibility

- V1 signatures retain their original canonical bytes and domain. Signed Luna engineering tasks keep their existing publication semantics and one-time gateway fence.
- V2 uses a distinct signature domain and requires an explicit Boolean `publication` grant for every role. Only a signed engineering leaf may hold it. Editing, building, and testing require `engineering`. To publish, the admitted task must also request `publish_engineering` and the signed role must authorize it. The exact target, route, inherited constraints, budget, deadline, and revocation checks still apply.
- The gateway supplies the effective v2 decision to the worker. The worker checks it against the canonical task and emits executor grant v3. The executor checks both versions and the matching flags. The three commits must be composed before issuing v2 commissions. The old gateway only validates v1, and an old executor cannot consume v3. Mixed-version rollout was outside this qualification.
- The executor captures a bounded Git patch from a fresh trusted Git index and binds it by SHA-256 to the exact terminal attempt receipt and candidate. The gateway retains that patch in its existing artifact store, including when revocation wins final admission. The patch can be read by digest with the existing run-read permission. It represents the tested source changes relative to the signed base, with build/test evidence in the receipt.
- Withholding skips the publication RPC. Revocation and repeated admission are fenced by the gateway. Write credentials are acquired after successful admission. Failure to acquire credentials after admission leaves that one-time admission consumed. The branch compare-and-swap and uncertain-push readback remain in force.
- The change uses the existing JSON commission and artifact storage with no database migration. Worker and executor patches must be paired with the gateway patch. They leave the AGY usage repair, terminal publishing, global maintenance and release assembly outside their scope.

## Run

Use the candidate Python environment with pytest, psycopg and the pinned gateway/worker/executor dependencies. On the fixture host, `PYTHONPATH` also included the local psycopg driver directory. The supplied scratch directory should be private and its absolute path short. The runner starts and stops PostgreSQL on a private Unix socket.

```bash
export C5_PYTHON=/absolute/path/to/venv/bin/python
export C5_PG_PREFIX=/absolute/path/to/pginstall
export C5_WORKER=/absolute/path/to/patched-worker
export C5_EXECUTOR=/absolute/path/to/patched-trusted-executor
export C5_MODELS=/absolute/path/to/vps-executor-source
export C4_EVIDENCE=/absolute/path/to/repo-with-455c871
export C5_EVIDENCE=/absolute/path/to/repo-with-e76bbf3
export C5_SCRATCH=/absolute/short/scratch
bash tests/c5_s5/run.sh
```

The runner reads the C4 and C5 recovery tests directly from their published commits. Its pytest plugin substitutes the exact patched worker and executor commits into the existing C3 fixture after verifying their source parents. The tests use ephemeral signing keys, synthetic provider responses, fake Podman, and a disposable local bare Git remote. S5 builds a Python bytecode artifact, executes the changed source, checks the retained patch and receipt bytes, and reads back the remote ref for all four publication outcomes.

Independent review, runtime mount/egress and credential observation, approval of the integrated pins, and live C5 acceptance remain separate.

## Observed results

OpenAI Codex (GPT-6), Limo workbench. PostgreSQL 16.2 (UTC), Python 3.14.4, and pytest 9.2.0. The combined suite passed 50 cases in 272.48 seconds with one Starlette/AnyIO deprecation warning. The fixture sources and runner are recorded at `f004f52ba3b49d0b304216656199e9f5d150d5eb`.

| S5 case | Candidate and receipt readable | Remote result | Write credentials |
| --- | --- | --- | --- |
| Signed role withholds publication | Yes | Base unchanged | Zero |
| Task omits publication action | Yes | Base unchanged | Zero |
| Signed role and task grant publication | Yes | One verified push to the matching target | One acquisition |
| Root revoked before final admission | Yes | Base unchanged | Zero |

The [combined log](qualification-output.txt) has SHA-256 `9ad74c41d77a73a022bf9eea135e866ab4b19093de398a7b206561feed5272df`. It includes the synthetic candidate commit IDs and durable patch and receipt digests. The [standalone executor log](executor-output.txt) has SHA-256 `fe527eee9850965a158f834527e2f101c6046c888c0695d6f561b620461f5df7` and records 11 passes from `pytest test_autonomy_repo_publication.py` in the patched executor checkout.
