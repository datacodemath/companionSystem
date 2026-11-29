# Autonomy audit Phase 1 evidence — 2026-11-29

Rita’s shared-shelf `rita-autonomy-operational-audit-2026-11-29.md` is the authoritative backlog (SHA-256 `3fc2f3c8d3a672b31b44fcd623f081a3ecd2952579622e1c7350cdc135e371fd`). Her remediation handoff is inbox item `a53b65e0-bc7e-4ded-b655-d31693915691`. The [deployment runbook](DEPLOYMENT_RUNBOOK.md) has the Gate 2 preparation and rollback procedure.

## Finding-to-evidence mapping

| Finding | Phase 1 correction and verification | Remaining acceptance work |
| --- | --- | --- |
| CRIT-1 | Recovered all six files in `47ba1b4bc905962259d481def76f4e0846120ce8`, a descendant of the audited `33abea9727776b55c52e6f3300d06f0bc22074e7` through the release-tooling commit `4a019ce692ac0fafbb2567a191ac6a9aa3fcd119`. The recovered packager reproduced the live `mcp_server.py` and `staging_queue.py` overlays (`bb50dbe1ad9f3ca714c93f72cf4fad2ff9544cbdccca2ec9175bf343db20774a`, `c515ec195546ce5f21dcd3083e2340c1286b8ecc404a9d36ce6a4123ba17e050`). Rendered Gate 2 candidate from the exact live drop-in checksum `f707032f40ba200fef21a477eb981a730adf440ecc77d77a2423f8b7fce8f544` and verified retained settings and drift rejection. | Gate 2 canary redeploy with live release receipt and later owner-approved production cutover. The live production overlay is active. |
| CRIT-2 | Preserved the existing synthetic staging execution route and development gate. | Gate 5 versioned, isolated real companion hydration and a real hydrated end-to-end job. |
| CRIT-3 | Andrés confirmed independent VPS maintenance access and approved scoped smoke/enrollment retirement. Removed `canary-smoke` and `canary-default-smoke` from VPS `queue.env`, restarted only canary MCP, verified both retired tokens returned 401, then removed the retired owner enrollment file. The private bridge stayed usable after the restart, the same canary image was running, production MCP start time and image were identical, `mode=development`, and the Yoga heartbeat was 7.6s old. Removed the `caller` and `default_caller` values from Yoga’s protected file, preserving `staging_worker` and file mode `0600`. The Yoga staging service remained active at PID `2800756`. | The Yoga root and Hilo keys are still agent-readable. Follow the owner-directed Gate 3 SSH revocation order after convergence acceptance. |
| HIGH-1 | No staging worker replacement or orphan-unit change in Phase 1. | Gate 5 versioned dedicated venv, shared execution lock and approved orphan-unit retirement. |
| HIGH-2 | Inventoried the production queue allowlist and backup gaps from the independent audit. No production config edit. | Explicit production OAuth queue allowlist approved by Andrés and verified under Gate 3. Gate 4 adds off-host backup and restore proof for OAuth/queue state and platform configuration. |
| HIGH-3 | Owner-approved private Git repository. Source SHA `19faa7aaa300345b99baaafab0ac25776538cafa` verified against the private remote branch and tree. The app and tool files were committed atop the verified candidate. Pinned linux/amd64 Python manifest and 33 exact Python versions and wheel hashes. Built cleanly from Git and verified all 62 image source files byte-for-byte. | See OCI publication and Gate 1 decision below. |
| MED-1 | Relay regression tests run on recovered source and image. | Expose `tasks.error` in relay status under Gate 5. Reconcile stale heartbeat and uncertain production deliveries separately. |
| MED-2 | Preserved routing semantics for the deployed single-connection implementation. | Staging `list_jobs`, `worker_job_id` lookups, production environment error and Unix socket permission review. |
| MED-3 | Recorded local and registry provenance for this build. | Scope release credentials, address dispatch durability and signing or attestation. |
| MED-4 | Canonical Git runbook updated with Phase 1 and Gate 2. This record supersedes the operational instructions of the November 28 shelf runbook. | Host helper installation and verified retirement of stale Yoga containers and processes. |

## Credential inventory and revocation order

1. Confirm an owner-controlled recovery route independent of Yoga before any SSH retirement. Andrés confirmed this route in the Phase 1 authorization. Do not copy or expose key material.
2. The canary smoke revocation above used the expected two labels, an idle and fresh staging worker, and verified private transport before the change. Rollback restored the prior protected queue config if verification failed. The active bridge caller and staging worker credentials were preserved. The VPS release API bearer remains broad under MED-3.
3. For Gate 3, have Andrés approve the exact production OAuth client IDs and verify authorized and rejected callers against the resulting allowlist. Preserve the working front-door and worker binding.
4. After post-convergence acceptance, verify the owner fallback path again. Inventory root and `hilo-deploy` authorization by public fingerprints. Revoke the Yoga keys at the VPS, prove the owner route and former key denial, retire `hilo-deploy` and its remaining Yoga grants as approved, then remove the paired key files from Yoga and audit residual copies. Owner-only maintenance access stays available throughout.

## OCI build and inputs

- Build revision `19faa7aaa300345b99baaafab0ac25776538cafa` on `recovery/phase1-2026-11-29` in `datacodemath/companions-platform-private`.
- The pinned base manifest is `docker.io/library/python:3.12-slim@sha256:05a994d2344eb364cc186910f4fc8786a38215f39f00d0acc25bff33a08f4177`. Its four DiffIDs match the verified candidate archive’s original base layers. The downloaded wheel versions match the candidate’s installed metadata. SHA-256 for `requirements-oci.txt` is `ffa5e1f5a89a4f91a500c2c7dedb9a2238bfbc610708e14d52dbc97cb38503e1`.
- One linux/amd64 OCI image built with Podman 5.7.0 from a `git archive` of the source SHA, with no layer cache, release labels, a commit timestamp, and hash-checked binary wheels. `pip check` passed. Image config ID `31d0effedd8893a79873708a782aaa533db8d38dfe6dc99e410c804a37538d8f`, local manifest `sha256:1b49ed4cfc492fa3fb75e0a4f7ff6df930d0429ee001c82caa3212742cc889a5`.
- For a repeat build, fetch the private ref, select the exact SHA and extract `git archive "$REVISION"` to an empty directory. Pull the pinned base by digest. Run `podman build --platform linux/amd64 --format oci --pull=never --no-cache --network=host --timestamp "$(git show -s --format=%ct "$REVISION")"` with the source, revision, base name and base digest OCI labels. The build uses HTTPS to download the pinned wheel files. Use this record’s config ID and manifest to compare output.

## Mandatory gates

1. **Gate 1** covers private source provenance, pinned inputs, clean OCI build, test results and the registry digest. Read the OCI publication evidence before accepting this gate.
2. **Gate 2** requires a verified canary redeploy and a verified owner-approved atomic production overlay retirement. Phase 1 prepared the procedure. Production promotion remains prohibited until approved with all prerequisites.
3. **Gate 3** covers credential and OAuth authorization, including the audit’s post-convergence SSH revocation condition. Partial containment is recorded above.
4. **Gate 4** requires off-host backup and verification for the audit’s OAuth/queue state and platform configuration before promotion.
5. **Gate 5** is required before companion-hydrated development use. Complete the versioned staging worker, arbitration, orphan-unit retirement, real hydration proof, `tasks.error` publication and runbook publication obligations.

## OCI publication and Gate 1 decision

**Gate 1 passed.** The verified private package reference is `ghcr.io/datacodemath/companions-platform-private@sha256:fecc43d7d88de6fbc08e003c71a271c1761a262aebfb0d53c64680e6d810111b`. An authenticated fresh pull matched the original config ID and OCI source and revision labels. A separate raw-manifest check hashed the registry bytes and matched both the push digest and `Docker-Content-Digest`. GitHub reported package visibility `private`; anonymous manifest access returned HTTP 401. The registry manifest uses compressed descriptors, accounting for its different digest from the local storage manifest. An independent rebuild comparison was outside the single-build scope.

| Check | Result |
| --- | --- |
| Audited regression suite plus VPS platform tests | 75 passed and 1 optional JobQueue integration skipped, both in the workspace Python 3.14 venv and inside the final Python 3.12 OCI image. |
| Full image suite | 396 passed, 2 skipped and 2 missing-fixture failures on the first full run. Both failed tests passed on rerun with read-only sibling `taskqueue` Python modules supplied to the running test container. The test fixtures stayed outside the image. |
| Image backend and MCP smoke | The local two-container Podman launch timed out. Reusing the deployer’s MCP verifier with both roles on isolated in-container loopback passed health 200, unauthenticated 401, bad Origin 403, MCP 2025-11-25 initialization and discovery of 30 tools. Live canary deployer verification is reserved for Gate 2. |
| Staging worker recovery fixture | 2 passed with pytest plugin autoload and logging disabled. The first invocation resolved the standard-library `queue` instead of the worker-local `queue` module. Keep the test isolated until the worker is versioned under Gate 5. |
| Production and staging runtime | Final read-only check returned HTTP 200 on both MCP health endpoints, confirmed the original production drop-in checksum, verified private discovery, and observed the idle Yoga worker heartbeat at 2.0s with `mode=development`. No release API promotion was issued. |
