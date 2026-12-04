# Q5 continuity qualification package

## Delivered commits

All changes are confined to the two requested Q5 handoff branches. Q5-HANDOFF.md is included in each source commit.

| Worktree | Commits | Q5 files |
|---|---|---|
| Task System | `b08125e1c65d00ade8d6cecd9116e381402d7dfe`, `0627839d5b566cd334cb5572be2e8843ac4e7974`, `5f3236313c1b086b857c6fe2e5dbe62a750f44e` | `tests/fixtures/runtime/q5_fixture_factory.py`, `tests/fixtures/runtime/test_q5_fixture_factory.py` |
| Gateway | `82f728eaecd04297ce192529bd7c66a5297a4e31`, `2980cd725248d486db79fecab718a9cf8cffec0b`, `9a6ba136a9f07ae171bbb0fb33922ffe108d9dcd`, `2fb721c512ea1f214111376f93f8a786247cd125`, `4df34b2eb4cbed455f96016dc549bfb016964926`, `485c72784eee5a095111d3b953e28e857c629a81` | `ops/autonomy-pilot/q5_continuity_fixture.py`, `tests/test_q5_continuity.py` |

The Task System fixture has a fixed seed root, a fresh architect root, a single direct child and one architect continuation. The architect reads the exact checkpoint version and prior receipt hash through its turn broker capability, publishes a bounded handoff artifact on its active attempt, and natively spawns a child with that verified artifact as its handoff. The child retrieves the exact parent artifact by scoped MCP readback and checks the prior receipt/version fields before returning. `BoundRunner` continues to own the shared execution lock and supervised process lifecycle. Receipts and usage are explicitly synthetic (`provider_kind=fixture`, `live_qualification=false`, no provider call or live quota claim).

The root1 worker turn computes and validates its exact receipt bytes/hash after its harmless child process has exited. While the route-verified attempt and turn capability remain active, it reads the project and stages a broker-capability `checkpoint_project` proposal containing that run ID, receipt hash, and exact project version read at admission. It then emits `receipt_persisted`, which closes the capability. The existing `commit_turn` transaction binds the staged candidate to that receipt hash and publishes the checkpoint version. The operator driver only verifies the committed readback; it never authors the seed checkpoint.

The Gateway MCP driver journals each submission/race intent before sending the mutation and each acknowledgement afterward. It uses atomic replacement plus file and directory `fsync`, an exclusive nonblocking `flock` writer lease, validates the journal hash chain and immutable project/profile/route scope on resume, and refuses to retry a journaled unknown disposition. It performs the root1/root2 exact-version checks, races two checkpoint writes at one expected version, and verifies both terminal receipt artifacts by scoped MCP readback and SHA-256. Its final digest includes the selected final project version fields and both receipt artifact digests/bytes. Restart and restore inputs require actual process/database identities and hashes of manager, health, archive, manifest, and readback observations; bare success booleans are rejected.

## Test evidence

Commands were run on the Q5 branches with the existing pinned environments. Gateway integration ran against the trusted wrapper's disposable local PostgreSQL schema; no skipped test is counted as a pass.

```bash
cd /home/agent/work/autonomy-v1-handoffs/q5/task-system
.venv/bin/python -m pytest -q tests/fixtures/runtime/test_q5_fixture_factory.py
# 9 passed

cd /home/agent/work/autonomy-v1-handoffs/q5/gateway
python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py --q5-handoff tests/test_q5_continuity.py
# 4 passed against disposable PostgreSQL
```

The tests cover fixture opt-in and fixed scope, explicit route/mode, direct-child constraints, exact/wrong prior receipt and version, subprocess kill/reap and inherited lock FD, canonical fixture receipt/usage, seed checkpoint proposal failures, MCP journal tamper/concurrent-writer/scope rejection, missing restart/restore evidence, stale version rejection, replay deduplication, foreign project read denial, real PostgreSQL checkpoint CAS (one success/one conflict), and a Q5 seed run through `BoundRunner` and the real service with `fixture_receipts_allowed=False`. That integration test exercises broker-scoped `get_project` and staged `checkpoint_project` through an in-process MCP shim, asserts the candidate remains unpublished before `commit_turn`, checks that a mismatched receipt cannot publish it, then verifies the committed version and exact receipt hash. It also checks terminal receipt artifact bytes by digest.

The PostgreSQL test uses a stub native identity verifier because it tests the database/service and worker seam locally. It is not Hatchet lineage evidence. The architect and child broker path is exercised with a deterministic unit seam, not a local TLS broker server. Root2 native execution, the actual concurrent MCP checkpoint race, process restart, and backup restoration remain to be run by the root operator.

## Operator sequence for the later isolated native continuity run

Use the isolated Q5 project and its approved architect persona/profile mode. Keep its explicit model/reasoning route in the project allowlist. Configure the Q5 worker release with `AUTONOMY_Q5_FIXTURE_ONLY=1` and `AUTONOMY_Q5_FIXTURE_CA_FILE` pointing at its private broker CA. This factory is deterministic and provider-free; it does not qualify a live provider route. Set the following client values in the operator's protected environment, using the existing operator and observer principals and never putting token values in shell history or the journal:

```bash
export AUTONOMY_MCP_URL='https://127.0.0.1:30889/mcp'
export AUTONOMY_Q5_CA_FILE='/protected/path/pilot-ca.pem'
export AUTONOMY_Q5_PROJECT_ID='APPROVED_ISOLATED_Q5_PROJECT_ID'
export AUTONOMY_Q5_PERSONA='APPROVED_ARCHITECT_PERSONA_ID'
export AUTONOMY_Q5_PROFILE_MODE='workbench'
export AUTONOMY_Q5_MODEL='APPROVED_MODEL'
export AUTONOMY_Q5_REASONING_EFFORT='APPROVED_EFFORT'
export AUTONOMY_Q5_ALLOWED_ROUTES='[{"model":"APPROVED_MODEL","reasoning_effort":"APPROVED_EFFORT"}]'
export AUTONOMY_Q5_OPERATOR_TOKEN='use-protected-environment-in-practice'
export AUTONOMY_Q5_OBSERVER_TOKEN='use-a-distinct-protected-token-in-practice'
export AUTONOMY_Q5_JOURNAL='/protected/path/q5-continuity-journal.json'
```

1. Verify the isolated project is active, the selected architect profile is approved for `workbench`, the explicit route is allowed, and the fixture worker is the pinned Task System Q5 release. Run the initial root once:

   ```bash
   cd /home/agent/work/autonomy-v1-handoffs/q5/gateway
   python3 ops/autonomy-pilot/q5_continuity_fixture.py root1
   ```

   It submits a fresh synthetic seed root and waits for its terminal receipt. The worker stages the receipt-bound checkpoint through the active turn capability; the ordinary turn commit publishes it. The driver rereads and verifies the exact run, receipt hash, and new project version. Preserve the journal and printed run/receipt/version.

2. Stop the isolated gateway and worker using their installed unit/process names. Record actual service-manager output and health-probe output in protected evidence files. Start both again, record new process identities and times, and confirm the gateway MCP endpoint and worker health. Save a JSON manifest referencing those observation hashes (the driver rejects Boolean-only restart claims):

   For each service, record `unit`, actual integer `before_pid` and distinct `after_pid`, UTC `stopped_at` and later `started_at`, and SHA-256 hashes for the captured service-manager output and health-probe output. Do not copy example or assumed PID values into the evidence file.

   The driver checks distinct before/after PIDs, stop-before-start timestamps, and observation hashes, then journals the manifest hash. The external observations remain the operational evidence.

3. Submit the independent architect root only after both restarts:

   ```bash
   python3 ops/autonomy-pilot/q5_continuity_fixture.py root2 --restart-evidence /protected/path/q5-restart-evidence.json
   ```

   The driver rereads root1's exact result and checkpoint version through MCP before submission. The architect fixture checks that checkpoint and receipt, assesses its open question, publishes a scoped handoff artifact, and requests one direct native child with that handoff. The child retrieves and checks the exact artifact through its turn capability. Let the native coordinator finish its child and continuation.

4. Run the final gate once without restore evidence. It requires root2 and its child to be terminal successful, checks the receipt/tree binding, and races two distinct checkpoint writes at the same expected version. Exactly one must save and one must conflict. It requires both receipt artifacts to remain in the winning checkpoint and verifies the stored bytes through their scoped run references. This first invocation intentionally exits 3 after writing the live final digest, because restore comparison is pending:

   ```bash
   python3 ops/autonomy-pilot/q5_continuity_fixture.py audit --live-digest-output /protected/path/q5-live-final.json
   ```

5. After the race, take an encrypted backup of only the isolated Autonomy database and restore it into a new isolated database name. The existing helper is a reference for these later operator actions; it was not run or changed during this contribution. Its invocation shape is:

   ```bash
   python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/backup_restore.py backup autonomy /protected/path/q5-autonomy.enc --key-file /protected/path/q5-backup.key
   python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/backup_restore.py restore autonomy /protected/path/q5-autonomy.enc --key-file /protected/path/q5-backup.key --restore-name autonomy_restore_abcdefgh
   ```

   Point a separately isolated read-only application/MCP instance at the restored database. Read back the same project fields and both receipt artifacts, verify their bytes against their SHA-256 digests, and compute the final digest using the same canonical JSON algorithm as `final_state_digest` in the driver. Create restore evidence from those independent observations:

   ```json
   {"database":"autonomy","restore_database":"autonomy_restore_abcdefgh","archive_sha256":"<64-hex-digest>","backup_manifest_sha256":"<64-hex-digest>","restore_readback_sha256":"<64-hex-digest>","live_final_digest":"<digest from q5-live-final.json>","restored_final_digest":"<digest from restored application readback>"}
   ```

6. Re-run the gate with that evidence. It rereads the current live project and receipt bytes and requires that live readback and restored readback have the same final digest:

   ```bash
   python3 ops/autonomy-pilot/q5_continuity_fixture.py audit --restore-evidence /protected/path/q5-restore-evidence.json
   ```

   The command deliberately reports `native_q5_qualified: false`: the fixture package only supplies component/continuity evidence. Root must attach real Hatchet run IDs/parent lineage, gateway and worker restart observations, database/archive/restore identities, application readback digest evidence, exact commit/pin manifest, and final scoped MCP results to the independent operational qualification record before changing Q5 from unqualified.

## Limits

This package does not deploy services, start a native Hatchet run, perform a backup, restore a database, execute a real provider, or claim operational acceptance. The generated fixture receipt is not a provider receipt. The root operator owns native process restart and restored-database verification. No core store/MCP/worker architecture was changed; the real PostgreSQL test confirms the existing service and `BoundRunner` seams, not production Hatchet or host behavior.
