# C4 offline chain-of-command qualification

Task `autonomy-c4-offline-chain-contract-20261216-01`, executed in OpenAI Codex (GPT-6), Limo workbench. [TaskInput](https://github.com/datacodemath/task-ledger/issues/36#issuecomment-7764576292) · [Attempt claim](https://github.com/datacodemath/task-ledger/issues/36#issuecomment-7764644075)

| Dependency | Pin |
| --- | --- |
| Integrated gateway base | `723be68e4a9ab51b977380569f2307eab65f7731` |
| Worker and AGY adapter | `321036715857ec89655c603d44868df054e508ae` |
| Trusted executor | `67a895f91b8e09a31be8457f5f079fe860613982` |
| VPS executor dependency | `7811bfb547d31107c18544e1ae66ffbf7e0b6191` |
| VPS dependency Git tree | `d62479f32c82bc4cd240e1d02fd719f0d7575abf` |
| VPS dependency archive SHA-256 from the integrated release and verified locally | `91dc5a50503414b4707b4091278e54f378a769bc19faac95b13a4acff9c56c89` |
| Live-commission fixture baseline | `ae197f766d544fb1fccbc0f91dc6292dd77b509f` |
| Ledger TaskInput and TaskOutput schema | `b56967c4cd6c556d62c89ec33b81ef9e6ab4ff54` |

## Run

Use the pinned clean checkouts and the integrated release's Python test environment with pytest, psycopg, Hatchet SDK, and the worker and executor test dependencies. On this host the PostgreSQL 16.2 bundle required `work/c3-pg-test/driver` on `PYTHONPATH`. Use a short absolute scratch path owned by the test user. The runner starts an isolated PostgreSQL server on a Unix socket, stops it on exit, and leaves its logs in scratch.

```bash
export C4_PYTHON=/absolute/path/to/venv/bin/python
export C4_PG_PREFIX=/absolute/path/to/pginstall
export C4_WORKER=/absolute/path/to/worker
export C4_EXECUTOR=/absolute/path/to/trusted-executor
export C4_VPS_SOURCE=/absolute/path/to/vps-executor-source
export C4_FIXTURE=/absolute/path/to/knowledge-base
export C4_SCRATCH=/absolute/path/to/private-scratch
bash tests/c4_offline_chain/run.sh
```

[Integrated release evidence](https://github.com/datacodemath/task-ledger/issues/24#issuecomment-7763850348)

The synthetic signed commission uses manager Sol Medium, coordinator Sol Low, and engineer Luna Low, all within the candidate's Codex commission allowlist. It uses a fresh ephemeral Ed25519 key, a synthetic target, three logical tasks and five provider turns. The real coordinator function drives child calls and continuation. A test double supplies SDK dispatch and native identity observations. The real gateway accepts the resulting bindings and journals turns in PostgreSQL over the private worker RPC. The spawn checks enter the gateway service with a session-bound turn token. Provider event, PID, session and route observations are synthetic. Publication tests use fake Podman and a disposable local bare Git remote. ASGI transport is in-process.

## Live C4 prerequisites

- Complete C3 independent audit and separately authorized nonproduction live qualification for the exact deployed pair. Verify read/write mounts, egress and secret sentinels, root revocation, queued-child fencing, process cleanup and checkpoint recovery. [C3](https://github.com/datacodemath/task-ledger/issues/35)
- Verify worker readiness, stale run reconciliation, live provider capacity and exact runtime model and effort IDs for the intended route. [Worker readiness](https://github.com/datacodemath/task-ledger/issues/40)
- For a Neon manager, complete independent AGY review and live AGY acceptance, including observed route and shared-slot release. The candidate's signed commission allowlist admits Sol and Luna. Verify the signed authorization path for the exact intended manager route before commissioning it. Preserve the selected route if unavailable. [AGY qualification](https://github.com/datacodemath/task-ledger/issues/41)
- Resolve the unsigned draft against the isolated project, exact version, branch, pinned fixture, routes, lifetime and ceilings. Render and review the authorization page and obtain the owner's signature and authorization before dispatch.
- Collect actual child receipts, lease and process observations, already-satisfied finding, subsequent task reformulation, and Luna-attributed writes. Require all seven original fixture checks after live engineering. [Pinned C4 fixture](https://github.com/datacodemath/knowledge-base/tree/ae197f766d544fb1fccbc0f91dc6292dd77b509f/fixtures/autonomy-c4)

## Evidence boundaries

| Area | Assertion |
| --- | --- |
| Signed admission | Exact root and signature required. The same request key returns the existing logical run. |
| Delegation | Both coordinator turns yield after committing a ready child intent. Native binding before turn commit is fenced. Unauthorized role and model substitutions, branch movement, dropped inherited constraints and excess duration are denied. |
| Engineering | The signed packet grants engineering only to Luna. The worker rejects an altered commission flag. Manager and Sol have separate trusted-executor mount probes. Publication attempts through model capabilities, coordinator attempts, the wrong target and a second admission are rejected. The paired C3 regression exercises trusted publication and revocation against the local Git remote. |
| Budgets | The signed three-task ceiling rejects a fourth task. Five launched turns consume the full run budget and a sixth attempt is denied admission. The synthetic chain records one launched attempt at each observation. |
| Receipts | Exact attempt receipt bytes hash to each committed reference. Both continuations receive only the direct child's referenced successful result. Forged digests and activity IDs are fenced. Terminal replay is fenced between turn commit and terminal publication, then succeeds on matching durable evidence. Interrupted-terminal-publisher recovery is outside this regression. |

The fixture exercises orchestration and permission decisions using synthetic observations. Live engine dispatch, provider route observation, kernel mount enforcement, cross-host identity, runtime capacity and actual C4 engineering are prerequisites for live acceptance. The known AGY missing-model usage defect remains tracked separately. [AGY evidence](https://github.com/datacodemath/task-ledger/issues/41#issuecomment-7763962209)

## Observed result

PostgreSQL 16.2 (UTC), Python 3.14.4, pytest 9.2.0. All six cases passed in 105.80 seconds with one Starlette/AnyIO deprecation warning. The paired executor's isolated Podman fixture logs recorded `/workspace:rw` for engineering. The original C4 baseline reported three passes and four expected `NotImplementedError` results. The seven-test baseline is a preservation check for the original C4 commission.

[Qualification output](qualification-output.txt) SHA-256 `fe263abf6c54b37afd4aa23dd13894be9873dc2b32f1404c86be781531349c25`.
