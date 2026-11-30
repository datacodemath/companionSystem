# Companions VPS deployment runbook

2026-11-29 · Limo · Canonical operator guide for the image release API, rootless Podman and Quadlets. The Git location is `ops/vps/DEPLOYMENT_RUNBOOK.md` in the owner-approved private `datacodemath/companions-platform-private` repository. The introductory banners in `DEPLOY.md` and `ops/vps/ROOTLESS_PODMAN_DEPLOYMENT.md` identify those older guides as historical.

## November 30 acceptance and rollback

- **Gates 1–2.** Production and canary use the private GHCR digest `sha256:0caf8840d1206401e0b9ca6c8dd45ebe6450b715184604c0ff98cddae0f71c6b`, image ID `a03062a1a1626fd7c999964adc098fa8aa0ea20b7c09308eb93e10c07b736975` and build revision `19faa7a`. The owner accepted the atomic production cutover and reopened the release writers. Production readback matches `maint-20261130-iBvsPWLq`, and canary matches `rel-1795974400-93024ce86331`. The two production Python source binds were retired and the staging IPC, control mount and environment were retained. See Limo closeout `ed3e2a39-ab96-490f-b06e-7c50b84f99dd`.
- **Gate 3.** The single Companions OAuth connection and production queue allowlist were verified with 51 client registrations retained. SSH credential retirement remains deferred until final owner acceptance. Preserve the existing access paths and the independent Dragon recovery route through acceptance.
- **Gate 4 passed.** Rita independently verified encrypted replication to Yoga and owner-key decryption on Dragon, including `gzip -t`. The archive `companions-platform-20261129T191749395097Z.tar.gz` contained 1,599 entries and matched plaintext SHA-256 `19af974d3e850f5ae373e1f9c27deec359d40fb02e0d843023f03b93871d6e86`. The Yoga `.age` replica was read back again on November 30 at 6,860,884 bytes with SHA-256 `9cb118c13107e6fcbd174e54a772756fbb1375515e7d9119437ed9dbc0d40047`. See the create-only shelf record `rita-autonomy-acceptance-audit-2026-11-29-v2.md` (SHA-256 `67221b10bdf91fff60547cab34bd8fb425b1f0a63e6299b938725e597706b30a`). This resolves the owner decryption item in the earlier records.
- **Gate 5 live acceptance passed.** After the VPS reboot, Yoga legacy health job `89`, production Task System task `gate5-236217436748` and development relay job `qjob_fd0e3319cafc49de` each completed in one attempt. All three waited at zero attempts for 13 samples under a held lock. Each active worker then held the shared kernel flock during its execution window, with no overlap beyond recorded timestamp precision. The production and development jobs returned the expected marker and had observed Codex sessions `01a22dc6-108d-7531-a71f-781843c83f98` and `01a22dc6-3117-7182-bd8f-3e60b6628f58`. The exact development worker ID is `4611686018427387919`. The obsolete system staging service is disabled and inactive. Limo closeout `980ebbcb-fc9f-40d6-8e87-6a2436100569` records the production heartbeat fix `733ca2d` and separate production worker restart recovery. The legacy arbitration files match the validated checksums. Recording them in their original Git history still requires the original writable checkout.
- **Rollback assets.** Retain the prior production image, maintenance receipt, overlay and protected configuration under `/etc/platform/services/companions/cutover-20261130.iBvsPWLq`, and the prior canary boot configuration under `/etc/platform/services/companions-canary/boot-wiring-20261130.ZapwPt`. The historical audit, release receipts and [November 29 Gate 5 evidence](GATE_5_DEVELOPMENT_WORKER_2026-11-29.md) record the conditions observed at their respective times.

### Approved VPS reboot

The owner reconfirmed independent Dragon root SSH and approved an orderly reboot once queues were idle. The VPS booted at 18:43:28 UTC on November 30. The boot ID changed from `02736baf-d5e5-4fd7-b54b-60fc3a41ad84` to `892651de-8f19-487d-b7e4-b2c2ccc1f0a5`.

| Check | Post-boot evidence |
| --- | --- |
| Automatic startup | SSH, Caddy and `platform-release-api.service` active. Both lingering user managers regenerated their `default.target.wants` links. Both backend/MCP pairs and both deployers started within 16 seconds of boot, with new invocation IDs and the expected images. Both deployer sockets existed. |
| HTTP and MCP | All four loopback health endpoints and public `/health` returned 200. Public MCP returned 401 without auth and 403 with a forbidden Origin. Authenticated Companions read back the pre-reboot staging receipt `qjob_08e950d08f3f4577` and accepted the new Gate 5 probe. Authenticated initialize and tool discovery through the private canary socket returned 200. The public canary MCP path returned 404. |
| Release API | Public liveness, authenticated release listing and both expected release receipts returned 200. The receipts matched the production and canary deployer state. |
| Worker heartbeats and isolation | Fresh `yoga-primary` / `yoga-poller` and `yoga-staging` / `yoga-canary-staging` heartbeats were 7.25 s and 1.28 s old at first verified readback. Both were recorded after the new boot. The staging gate remained in `development` mode, and production contained zero `development:` rows. The historical canary `yoga-primary` job `qjob_2830546568cc4a90` and six production `delivery_uncertain` records remain historical queue records. |
| Container health reporting | The internal health commands had a shell quoting error despite HTTP 200. Replaced the four Quadlet commands with JSON argument arrays, then applied the same checks to the running containers with `podman update --health-cmd`. This kept container IDs and systemd invocations. All four reported `healthy`, zero failures and five successful checks in their retained health logs. Prior definitions and health logs are retained under `/etc/platform/services/companions/health-probe-20261130.VIhFWG` and `/etc/platform/services/companions-canary/health-probe-20261130.bVSAjL`. |

A separate authenticated production MCP submission, `qjob_92fc6bd055f2400b`, completed once on `yoga-primary` with observed Codex session `01a22dc7-d251-7b03-b8d9-742535318cda`. Exact replay returned the same job, receipt and attempt count. The canonical receipt hashes matched across VPS and Yoga SQLite for production (`086f4b061a3d187f3dcc5e06c8faa7dd8d4e23b005e1f3aeacba7bfcd274d294`) and development (`a5d5be49693b3d7b3619ba918c66ca9f9902ca49bb86913d4505848b84c4fe9d`).

## Single Companions connection

The owner decision in the shared-shelf file `autonomy-single-companions-connection-decision-2026-11-29.md` requires exactly one client-facing connection. The existing **Companions** connector always uses `https://rumbo.datacodemath.com/mcp`. The production MCP process owns authentication, the canonical OAuth issuer and audience, registered clients, companion hydration, and ordinary tool routing. Staging uses its own backend, MCP process, queue database, worker credential, and worker. The separate Companions Canary ChatGPT enrollment instructions are superseded.

Only the verified existing ChatGPT OAuth client, authenticated as the configured production queue owner, can select staging. All other production tools and ordinary queue requests continue through the production path. Deployment mode `production` closes staging submission, and mode `development` enables it for that client. The same `queue_task` tool accepts an explicit `environment=development` with a stable `request_id` beginning with `development:`. The prefix also selects development when ChatGPT is using an older cached schema. A disabled or unauthorized development request fails closed before reaching the production queue.

The production MCP forwards staged queue calls over a host-only Unix socket to the existing canary MCP, using a dedicated queue-owner credential bound to `yoga-staging`. Production OAuth tokens never cross that boundary. Keep the socket and mode directory mounts read-only in the production MCP container. Keep the two queue files and worker bindings separate. The single `get_task` tool can retrieve staging receipts by qualified request ID or public job ID, including after staging submission is closed. Use public job IDs across environments. `list_jobs` continues to list production jobs.

### Switch, verify, and roll back

Use the authorized VPS maintenance session and [single_companions_connection.py](platform/single_companions_connection.py) from this revision. For a fresh installation from the recovered Git checkout, run the script's `package` command on Yoga. Write its output to a file and run that payload on the VPS with `install <existing-chatgpt-oauth-client-id>`. The installer verifies the pinned production source, registered ChatGPT client, reserved prefix, and fresh staging heartbeat. It starts in `production` mode. The initial installation uses a small source overlay on the existing production MCP image and retains root-only backups in `/etc/platform/services/companions/single-connection-backup`. Production backend and image identity stay in place. When releasing a future production image that integrates these source changes, retire the two source-file overlay mounts as part of that release and retain the IPC, control mount, and protected environment configuration.

```sh
python3 single_companions_connection.py status
python3 single_companions_connection.py development
journalctl -t companions-stage-switch --since '1 hour ago'
python3 single_companions_connection.py production
```

1. Confirm public `/health`, the production OAuth challenge at `/mcp`, hydration through the existing plugin, and a recent staging worker heartbeat. `status` also probes private staging discovery from the production MCP container.
2. Open the development gate and record its journal event. From the existing Companions connection, use `queue_task` with a unique `development:` request ID and an authorized Codex model, effort and mapped development checkout. In a cached schema the prefix selects development. An explicit `environment=development` also requires the prefix. Use `get_task` with the returned public job ID. Verify the `yoga-staging` route, the workbench hydration receipt, the output and the terminal attempt count.
3. To roll back, run the `production` command. The atomic mode update needs no Caddy, service, or connector restart. Verify a new prefixed submission is denied and a prior staging receipt remains readable. Work already admitted to staging may complete. The worker remains up and production queue operations continue. Reopen after verifying worker and private-path health if development access is needed again.
4. For an overlay fault during maintenance, close admission first. Review the protected installation backups and restore the production MCP source and environment by removing its overlay drop-in through the existing user manager. Keep the public canary MCP and OAuth paths closed. Before retiring the prefix guard, stop ChatGPT development submissions and verify clients have ceased sending prefixed requests. Reapply the guard before reopening development. Use deployment rollback only for an image failure, as described below.

### Yoga staging worker

Yoga runs `companions-canary-staging.service` in the `agent` user manager with linger. The service loads a verified private Git release and its own Python environment from `~/.local/share/task-system-development/current`. Keep the persistent staging queue and its existing credential on the staging side. Use the private release instructions for installation and rollback. [Development worker contract](https://github.com/datacodemath/task-system/blob/71a41ad2f782c7ee61476a57a73ae3b85afa373e/DEVELOPMENT_WORKER.md)

```sh
loginctl show-user agent -p Linger
systemctl --user is-enabled companions-canary-staging.service
systemctl --user show companions-canary-staging.service -p FragmentPath -p MainPID -p Restart -p KillMode
git -C ~/.local/share/task-system-development/current rev-parse HEAD
journalctl --user -u companions-canary-staging.service -n 40
```

The worker uses the existing Companions connection through the dedicated account-authenticated Codex home. A single native workbench summon supplies verified task context. A separate Codex task process runs against the mapped development checkout with Apps, configured MCP tools, approval prompts and shell networking disabled. The worker pauses intake if its dedicated Codex login is unavailable. Production and development retain separate credentials, state and workspaces.

The production and development task-system workers use `/run/lock/task-system/agent.lock`. An acknowledged job waits at zero attempts while the lock is held. Restart reconciles uncertain delivery against durable local intake. In-flight attempts become terminal interruptions without automatic re-execution. Undelivered receipts are retried from stored results. Worker failures are carried in `snapshot.result.error`.

The separate root-managed `task-system-staging.service` is obsolete. A Yoga administrator must run `sudo systemctl disable --now task-system-staging.service` and verify it is disabled and inactive. The Gate 5 run received an authentication denial and the unit remained active and enabled.

See the [Gate 5 evidence record](GATE_5_DEVELOPMENT_WORKER_2026-11-29.md) for live receipts, verification, and the open gates.

### Refresh ChatGPT tools

With the development gate open, the existing registered ChatGPT OAuth client receives one `queue_task` with an optional string `environment` and the only permitted value `development`. In ChatGPT web open the existing **Companions** plugin's details, select **Manage tools → Refresh tools**, then confirm the updated argument in a fresh conversation using that same plugin. The `development:` prefix still selects staging with a cached schema and remains required on explicit development requests. OAuth consent and client credentials stay with the existing Companions connection.

## Recovered production release

| Field | Evidence |
| --- | --- |
| Source | `0a6a6130d4d45ed448173486a5ba61d1d79300ff`, tree `749495d79bc7e00b89a87a6d9cd0ca6f1545fccb`. Found in Yoga's case-sensitive `/home/agent/CompanionSystem` checkout. The lowercase `/home/agent/work/companionSystem` is a different clone. |
| Image | `ghcr.io/andresmejiaro/companions-platform@sha256:5ec7f8cb5e011d1d2f8772eca1a0300ea8dea95a1033748fbd55c151d204554b`. Config/image ID `sha256:e6221b98066f85f8bcac6edcdede6ad8218bcc6c0eee176d8402a43efe0dde8f`. Linux amd64. The Yoga storage manifest `sha256:a495caaecc731d581166b80786257e26a6c9a9d97377802b52809a4864c493cf` uses uncompressed layer descriptors and identifies the local build. |
| November 22 records | Canary promoted in `rel-1795383913-8fc7d13c9484` at 21:45:13 UTC. Production initially returned `failed_canary` in `rel-1795383957-c212a7f10fa3` and retained its prior image. Production promoted in `rel-1795384022-cc434a682354` at 21:47:02 UTC. Both success receipts record the digest and image ID above. |
| Prior production image | `sha256:a3ead1e21048bb6016e6c47825d59c2f828a933d768f9f6a6f2c5c9b2c4acf12` from the November 22 production receipt. Verify registry availability and database compatibility before considering this image for rollback. |
| November 28 state | The owner observation matched the production active tag ID to the November 22 receipt. The recovered build and historical receipts were verified on Yoga. The November 30 acceptance record above contains the superseding live release and boot evidence. |

The November 22 Yoga execution record (session `01a2052d-c4bc-7372-b0be-29777f25d79b`, build at 21:43:49 UTC, push at 21:44:07 UTC) gives the original commands. The preserved context at `/tmp/companions-release.VhMtNq8a` matches the committed Dockerfile and the 62 application files in the image. The push digest file matches both promotion receipts.

```sh
release_context=$(mktemp -d /tmp/companions-release.XXXXXXXX)
release_revision=$(git rev-parse HEAD)
release_repo=ghcr.io/andresmejiaro/companions-platform
git archive "$release_revision" Dockerfile requirements.txt profile_os life_mcp |
  tar -x -C "$release_context"
podman build --format oci --label "org.opencontainers.image.revision=$release_revision" \
  --tag "$release_repo:git-$release_revision" "$release_context"
release_digest_file=$(mktemp /tmp/companions-image-digest.XXXXXXXX)
podman push --digestfile "$release_digest_file" "$release_repo:git-$release_revision"
```

The original Dockerfile used `python:3.12-slim` and resolved dependencies at build time. The cached Python base index is `sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b` and its amd64 manifest is `sha256:05a994d2344eb364cc186910f4fc8786a38215f39f00d0acc25bff33a08f4177`. The historical command reproduces the process. A fresh run may resolve different base and dependency bytes. Use a pinned base and resolved dependencies for future full rebuilds. Record the exact context, platform, builder version, test results, Git revision and independently verified registry manifest for every build.

## Installed deployment path

- Caddy strips `/_platform/deploy` and forwards to the API on `127.0.0.1:18443`. Production backend and MCP use loopback ports 8000 and 8080. Canary backend and MCP use 18000 and 18080. The canary release verifier uses those loopback endpoints. The only public canary-prefixed route is the separately authenticated `/_canary/companions/queue/worker/*` transport for the remote Yoga worker.
- `platform-release-api.service` runs as `platform-api`, reads `/etc/platform/api/{api.env,policy.json}` and writes receipts to `/var/lib/platform/receipts`.
- `svc-companions` (UID 1004) and `svc-companions-canary` (UID 1003) each have a lingering user manager. Their root-owned Quadlets are under `/etc/containers/systemd/users/<UID>`. Each service shares one image across its backend and MCP roles. The active tag is `localhost/platform-<service>:active`.
- The per-service deployer units use policy files under `/etc/platform/services/<service>`, sockets at `/run/platform-services/<service>/deploy.sock` and release state in `/var/lib/platform/<service>/state/current-release.json`. Socket directories use mode 2750 and group `platform-api`. Managed sockets use 0660.
- The original Yoga Python files now live in `ops/vps/platform/`. The November 28 audit's installed SHA-256 fingerprints match `platform_api.py` (`2a047a2e3d07a6ceb6ea53d141820b945f556665389a5995a1a0af7e4fe1f481`) and `service_deployer.py` (`eddc85ac4857ef701552814c3949eca6ed900a43952b14de1242390e477b0c43`). The nonsecret unit, policy and Quadlet reference files in `ops/vps/platform/installed/` are derived from the cutover scripts and checked against the audit. Compare individual files with the host before provisioning.
- The Yoga deployer launchers and the installed launchers omit `NoNewPrivileges` so rootless Podman can use `newuidmap`. The containers and API unit retain their hardening. Use systemd to manage daemons. Invoking either Python daemon with `--help` can start it. Treat bootstrap and migration scripts as cutover records. The bootstrap can overwrite the API allowlist with a canary-only policy.

## Reconcile before release

Use an authorized host session only for inspection and controlled maintenance. Run from `/tmp`. Start with the target service and repeat for the other service as needed.

```sh
cd /tmp
SERVICE=companions-canary
UID_FOR_SERVICE=1003
USER_FOR_SERVICE=svc-companions-canary
systemctl is-active platform-release-api.service
as_service() {
  sudo -n -u "$USER_FOR_SERVICE" env XDG_RUNTIME_DIR="/run/user/$UID_FOR_SERVICE" \
    DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$UID_FOR_SERVICE/bus" "$@"
}
as_service systemctl --user is-active "$SERVICE-deployer.service" \
  "$SERVICE-backend.service" "$SERVICE-mcp.service"
as_service podman container inspect --format '{{.Name}} {{.Image}} {{.State.Status}}' \
  "$SERVICE-backend" "$SERVICE-mcp"
as_service podman image inspect \
  --format '{{.Id}} {{.RepoDigests}} {{index .Labels "org.opencontainers.image.revision"}}' \
  "localhost/platform-$SERVICE:active"
jq '{last_release_id,active_image,active_image_id,updated_at}' \
  "/var/lib/platform/$SERVICE/state/current-release.json"
```

For production inspection use `companions`, `1004` and `svc-companions`. Inspect each running image ID and compare both containers, active tag, state and last promoted receipt. Verify the deployer MainPID and Unix listener owner when ownership is uncertain. Confirm the prior local image and immutable registry digest are available. Include backend data, OAuth state and the queue database in the backup and rollback compatibility review. The queue database can outlive image rollback.

The public API base is `https://rumbo.datacodemath.com/_platform/deploy`.

| Endpoint | Contract |
| --- | --- |
| `GET /v1/health` | Unauthenticated liveness of the API process. |
| `GET /v1/releases` | Bearer required. Latest 25 receipt summaries. |
| `GET /v1/releases/<id>` | Bearer required. Full receipt or 404. Keep detailed diagnostics restricted. |
| `POST /v1/releases` | Bearer required. Exactly `service` and `image` in a JSON object. Allowed services are `companions-canary` and `companions`. Image must use the allowlisted GHCR repository and `@sha256:` with 64 lowercase hex digits. |

The single current bearer can read and deploy either service. Keep it in an owner-provisioned curl config with mode 0600 or the existing protected client environment file. Never put its value in commands, receipts or logs. Use plain HTTPS requests without automatic retries or redirects.

## Staging canary candidate

The active canary release from the Gate 2 verification is `rel-1795974400-93024ce86331`, image digest `sha256:0caf8840d1206401e0b9ca6c8dd45ebe6450b715184604c0ff98cddae0f71c6b` and config ID `a03062a1a1626fd7c999964adc098fa8aa0ea20b7c09308eb93e10c07b736975`. It uses the private Git revision `19faa7aaa300345b99baaafab0ac25776538cafa`. Gates 2–4 are recorded in Limo's technical closeout `3d09b6cb-c971-4b86-b783-d5bede7421f5`. The records below describe the earlier archive candidate. [Phase 1 evidence](PHASE_1_REMEDIATION_2026-11-29.md)

- Candidate application commit `33abea9727776b55c52e6f3300d06f0bc22074e7` has the exact production commit as its parent. The handoff patch SHA-256 is `069b6d8f947991e22c9cf7e4b7638f2d081ad42b18ae117e22205f3dc5be6836`. All build inputs are identical between the documented patch base `22141f48b51b6421f28445b284fffae3e9da5795` and the production parent. The port preserves the production-only documentation and tests.
- `companions-staging-canary.oci.tar` is a single linux/amd64 image assembled from the eight verified production DiffIDs and one layer with the three changed application files. It preserves the production runtime, dependency bytes, command and environment. Its local manifest is `sha256:286544ececdefdc3b14ed452b01a804267caf9d0fa5805b4711ddad4997a9d9e`. The accompanying JSON records the archive checksum and image ID. Use the digest actually returned by the registry push for release.
- The candidate was promoted to the isolated canary as `rel-1795958114-d3a2ffffb2ac` with image ID `9903047a4582770adbb7d5da21d7f065c4aa44a798bff331778f4cdc39e4b478`. Gate 2 superseded this image for the private staging relay. The production image remains `rel-1795384022-cc434a682354`.
- The exact baseline and candidate/operations commits are in the verified Git bundle under refs `recovery/production-0a6a613` and `recovery/staging-canary-2026-11-28`. Review candidate source at `33abea9` and the operational follow-up commit at the candidate branch tip.

### Historical candidate publication and verification

The steps in this paragraph describe publication of the historical canary archive. They apply only to that archive. For the next candidate, follow the Phase 1 evidence record and use its verified private GHCR digest. On the original Yoga release runner, verify the archive hash using its JSON receipt. Import with `podman pull "oci-archive:$ARCHIVE"`. Confirm linux/amd64, image ID and source/revision labels against the JSON. Run an isolated backend/MCP smoke with synthetic configuration, load both roles from that image, check health and MCP 2025-11-25, and exercise the staging/default route checks below. Tag the verified image ID as `ghcr.io/andresmejiaro/companions-platform:git-33abea9727776b55c52e6f3300d06f0bc22074e7` and use the original `podman push --digestfile` path. Treat the tag as a discovery aid. Independently pull the printed digest with approved GHCR access, verify its exact `RepoDigests` membership and source/revision label, and record the registry digest alongside the image ID, Git ref and tests. The VPS uses registry read access.

### Configure and accept canary

Keep `WantedBy=default.target` in the `[Install]` section of both installed canary Quadlets. The lingering `svc-companions-canary` user manager starts that target on boot. The Quadlet generator must create both service links under `/run/user/1003/systemd/generator/default.target.wants/`. The November 30 reboot exposed missing links even though the deployer was running and both services had been generated. After changing the Quadlets, reload the canary user manager and verify both links. With staging idle, restarting only `user@1003.service` exercises startup from the user target. Confirm loopback health on ports 18000 and 18080, private staging discovery, and a fresh staging heartbeat after startup.

Keep the isolated canary configuration. The canary MCP reads its `secrets.env`, protected queue environment file, and inline Quadlet settings. Adding an environment file requires an explicit `EnvironmentFile` attachment, user-manager daemon-reload, and restart. Preserve `MCP_QUEUE_DB_PATH=/app/oauth-state/canary-queue.sqlite3` and `MCP_QUEUE_ENVIRONMENT_ROUTES_JSON={"development":"yoga-staging"}`. Keep the private bridge caller and distinct worker bindings in protected canary configuration. Keep ChatGPT authorization and discovery at the production front door.

Append the distinct staging worker entry (`token`, `route`, `worker_id`) to `MCP_QUEUE_WORKERS_JSON` in protected configuration. The parser expects the actual token in the process environment. Resolve the owner's secret reference during provisioning and retain existing JSON entries and the legacy single-worker token, route and ID. Use canary-specific credentials and an isolated staging test worker. Confirm the canary proxy forwards the prefixed `/queue/worker/*` endpoints. Verify the existing production worker target before any later routing change. Avoid duplicate keys across sources and confirm the connector token used by the deployer's live verifier matches the effective token.

After approval of the verified digest and canary configuration, submit once from the authorized runner. `DEPLOY_CURL_CONFIG` names the protected credential file and `IMAGE` is the verified immutable GHCR reference.

```sh
BASE=https://rumbo.datacodemath.com/_platform/deploy
umask 077
RESPONSE=$(mktemp)
jq -nc --arg service companions-canary --arg image "$IMAGE" '{service:$service,image:$image}' |
  curl -sS --max-time 330 --config "$DEPLOY_CURL_CONFIG" \
    -H 'Content-Type: application/json' --data-binary @- \
    -o "$RESPONSE" -w 'HTTP %{http_code}\n' "$BASE/v1/releases"
jq '{release_id,status,verified_image_id,active_image,active_image_id}' "$RESPONSE"
```

The deployer pulls by digest, verifies `RepoDigests`, runs an isolated synthetic backend/MCP pair, then retags and restarts the managed backend and MCP. Require a `promoted` receipt and both container IDs matching the receipt. Verify loopback health, unauthenticated 401, forbidden Origin 403, MCP initialization, notification 202, and private authenticated discovery. Use the existing Companions connection for OAuth, hydration, and ChatGPT acceptance. Record the digest, configuration revision, job receipt, and verified worktree. Production image promotion requires separate owner approval after canary acceptance.

## Failure and rollback

- A `failed_pull` or `failed_canary` is a pre-promotion failure. Reconcile the current baseline before any new request. HTTP 409 indicates a release is in flight. A response with HTTP 422 can carry a useful deployer receipt.
- Live verification failure normally triggers an automatic retag to the prior local image, restarts both units, and records `rolled_back` or `rollback_failed`. Check the prior ID, running IDs and actual health. Image rollback uses the current config and persistent data.
- A timeout, HTTP 502, dropped response, `rollback_failed` or `failed_no_rollback_target` leaves the outcome uncertain. Suspend retries. Compare receipt history, state, actual running IDs and managed deployer journal. The API's socket timeout is 300 seconds and can expire before the deployer completes.
- If the managed path is healthy and compatible data is confirmed, redeploy the previously verified digest through the same POST contract with owner approval. For configuration rollback, restore the protected prior file versions and apply through systemd. A database restore or manual host recovery is a separate owner-approved action. Retain prior images and backups through the observation window.

## Owner handoff

1. Preserve the verified recovery refs and bundle with the build and release receipts. Reconcile live images and state before changing either release.
2. Operate development admission using the existing Companions connection and the switch procedure above. The November 29 acceptance job `qjob_fac10d8fc977479d` reached terminal `done` on `yoga-staging` with marker `CANARY_CHATGPT_LUNA_LOW`. During rollback the same connector could retrieve that receipt while further development submissions returned 403. Reopening the gate restored the same idempotent result.

Evidence for the November 28 operational inventory and staging handoff is on the shared shelf in `platform-deployment-audit-2026-11-28.md` and `vps-deployment-recovery-2026-11-28.md`.

## Gate 2 atomic overlay retirement

Follow Rita’s independent audit `rita-autonomy-operational-audit-2026-11-29.md` and the [Phase 1 evidence record](PHASE_1_REMEDIATION_2026-11-29.md). Gate 1, the pre-cutover requirements of Gate 3, Gate 4 and explicit owner approval are prerequisites for the production portion below. Use the Gate 5 hydrated worker for companion development acceptance. See the November 30 acceptance record above for Rita’s Gate 4 verification and the completed production cutover. Final SSH revocation remains deferred until the owner accepts convergence and verifies independent access. Production promotion requires explicit owner approval.

### Canary redeploy proof

1. Verify the private Git revision, immutable GHCR digest, and config/image ID in the Phase 1 evidence record. Confirm the canary account can pull the new package privately. The installed release API and per-service deployer must allowlist the selected package. Before any new GHCR release, coordinate owner approval of the canary-only policy and registry read access changes. Preserve the old canary image ID locally and verify its tag and existing release state for rollback. Keep production policy untouched during canary work.
2. Confirm the effective canary `live_health_url` and `live_mcp_url` are `http://127.0.0.1:18080/health` and `http://127.0.0.1:18080/mcp`. Submit the verified digest once via the canary release procedure. Record a `promoted` receipt with `live_verify.ok=true`, and verify both canary services use the expected image ID. Reconcile a timeout before retrying.
3. From production MCP, confirm authenticated discovery over the existing staging Unix socket, a fresh Yoga `yoga-staging` heartbeat and a terminal development job receipt via the single Companions address. Check exact replay and 409 on a conflicting payload. Confirm the public canary MCP and OAuth endpoints stay at 404 and no development requests resolve in the production queue. Preserve the previous canary image and receipt until acceptance.

### Production transaction for a later approved maintenance window

1. Use a single owner-controlled host session with independently verified recovery access for the entire transaction. Freeze production release writers, including the release API and the production deployer. Confirm there is no in-flight release before stopping them. Record the current digest, running image IDs, active tag, controller state and receipt IDs, prior drop-in checksum, and staging mode. Verify both old and new image IDs exist locally in the production account and confirm the new ID belongs to the approved digest. Keep the existing overlay files and protected backups through the rollback window.
2. Prepare the new drop-in from the audited original with `python3 ops/vps/platform/render_retired_overlay.py CURRENT_DROP_IN > CANDIDATE`. Stage the candidate in the same filesystem as `80-staging-queue.conf` and validate its bytes and permissions. It must preserve `staging-connection.env`, `/app/staging-ipc:ro` and `/app/staging-control:ro`. If the renderer detects drift, reconcile and re-review before proceeding. Save the original drop-in and state in a root-only backup and record a transaction guard so interrupted maintenance can be rolled back before reopening the release API.
3. Stop the production backend and MCP services together with the production user manager. Check both units are stopped. With both down, atomically rename the candidate into `80-staging-queue.conf`, retag the verified new image ID as `localhost/platform-companions:active`, and reload the production user manager. Inspect the generated MCP service to confirm it contains the retained bridge settings and neither source mount. Start backend and MCP from the new tag. An atomic rename protects the file update, and the stopped services prevent either image from booting with the other image’s drop-in.
4. Verify both running image IDs and effective container mounts. Compare both in-container Python file hashes with `git show <build-revision>:profile_os/<file> | sha256sum`. Verify MCP health, unauthenticated 401, forbidden Origin 403, MCP initialize and discovery, authenticated private staging transport, development admission and resume status, a terminal synthetic job, unchanged production queue routing, and a fresh worker heartbeat. Confirm the staging mode equals the captured value. The regular deployer’s synthetic check alone cannot detect a Quadlet overlay.
5. Before resuming release writers, record the cutover in the owner’s maintenance receipt with the previous and new image/digest, drop-in hashes, and all live checks. Reconcile `state/current-release.json` atomically with the running image and the maintenance receipt using the deployer state schema. Preserve original permissions. Obtain owner acceptance and only then restart the release writers. Retain the previously active image and original drop-in for rollback.
6. On failure, leave release writers stopped. Stop both production units, atomically restore the original drop-in and prior deployer state, retag the prior verified image ID, reload the user manager, then start both production units. Verify both prior image IDs, both overlay mounts, public MCP checks, the exact saved staging mode, private discovery and worker heartbeat before reopening release writers. Record the failure and rollback evidence. Never boot the old image with the overlay retired or the new image while either old source mount is present.
