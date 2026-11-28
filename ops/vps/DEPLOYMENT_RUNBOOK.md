# Companions VPS deployment runbook

2026-11-28 · Limo · Canonical operator guide for the image release API, rootless Podman and Quadlets. The Git location is `ops/vps/DEPLOYMENT_RUNBOOK.md` in `datacodemath/companionSystem`. The introductory banners in `DEPLOY.md` and `ops/vps/ROOTLESS_PODMAN_DEPLOYMENT.md` identify those older guides as historical.

## Recovered production release

| Field | Evidence |
| --- | --- |
| Source | `0a6a6130d4d45ed448173486a5ba61d1d79300ff`, tree `749495d79bc7e00b89a87a6d9cd0ca6f1545fccb`. Found in Yoga's case-sensitive `/home/agent/CompanionSystem` checkout. The lowercase `/home/agent/work/companionSystem` is a different clone. |
| Image | `ghcr.io/andresmejiaro/companions-platform@sha256:5ec7f8cb5e011d1d2f8772eca1a0300ea8dea95a1033748fbd55c151d204554b`. Config/image ID `sha256:e6221b98066f85f8bcac6edcdede6ad8218bcc6c0eee176d8402a43efe0dde8f`. Linux amd64. The Yoga storage manifest `sha256:a495caaecc731d581166b80786257e26a6c9a9d97377802b52809a4864c493cf` uses uncompressed layer descriptors and identifies the local build. |
| November 22 records | Canary promoted in `rel-1795383913-8fc7d13c9484` at 21:45:13 UTC. Production initially returned `failed_canary` in `rel-1795383957-c212a7f10fa3` and retained its prior image. Production promoted in `rel-1795384022-cc434a682354` at 21:47:02 UTC. Both success receipts record the digest and image ID above. |
| Prior production image | `sha256:a3ead1e21048bb6016e6c47825d59c2f828a933d768f9f6a6f2c5c9b2c4acf12` from the November 22 production receipt. Verify registry availability and database compatibility before considering this image for rollback. |
| Current running state | The November 28 owner observation matched the production active tag ID to the November 22 receipt. This session verified the build and historical receipts on Yoga. Current running backend/MCP IDs, deployer ownership, current receipts and current canary state require the read-only reconciliation below. |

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

- Caddy strips `/_platform/deploy` and forwards to the API on `127.0.0.1:18443`. Production backend and MCP use loopback ports 8000 and 8080. Canary backend and MCP use 18000 and 18080, with the MCP public base under `/_canary/companions`.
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

- Candidate application commit `33abea9727776b55c52e6f3300d06f0bc22074e7` has the exact production commit as its parent. The handoff patch SHA-256 is `069b6d8f947991e22c9cf7e4b7638f2d081ad42b18ae117e22205f3dc5be6836`. All build inputs are identical between the documented patch base `22141f48b51b6421f28445b284fffae3e9da5795` and the production parent. The port preserves the production-only documentation and tests.
- `companions-staging-canary.oci.tar` is a single linux/amd64 image assembled from the eight verified production DiffIDs and one layer with the three changed application files. It preserves the production runtime, dependency bytes, command and environment. Its local manifest is `sha256:286544ececdefdc3b14ed452b01a804267caf9d0fa5805b4711ddad4997a9d9e`. The accompanying JSON records the archive checksum and image ID. Use the digest actually returned by the registry push for release.
- Local acceptance covers 8 controller tests, 13 focused routing and telemetry tests, and a separate ASGI MCP exercise of authentication, discovery, default and explicit staging routes, and unauthorized route rejection. The stock TestClient startup stalled in this sandbox. A rootless Podman runtime smoke and live canary exercise remain owner-run gates.
- The exact baseline and candidate/operations commits are in the verified Git bundle under refs `recovery/production-0a6a613` and `recovery/staging-canary-2026-11-28`. Publish both to the private application upstream from an authorized runner. The GitHub App call on Yoga had a DNS failure. Review candidate source at `33abea9` and the operational follow-up commit at the candidate branch tip.

### Publish and verify the candidate

On the existing Yoga release runner, verify the archive hash using its JSON receipt. Import with `podman pull "oci-archive:$ARCHIVE"`. Confirm linux/amd64, image ID and source/revision labels against the JSON. Run an isolated backend/MCP smoke with synthetic configuration, load both roles from that image, check health and MCP 2025-11-25, and exercise the staging/default route checks below. Tag the verified image ID as `ghcr.io/andresmejiaro/companions-platform:git-33abea9727776b55c52e6f3300d06f0bc22074e7` and use the original `podman push --digestfile` path. Treat the tag as a discovery aid. Independently pull the printed digest with approved GHCR access, verify its exact `RepoDigests` membership and source/revision label, and record the registry digest alongside the image ID, Git ref and tests. The VPS uses registry read access.

### Configure and accept canary

The owner prepares an equivalent isolated canary configuration. The canary MCP currently reads its `secrets.env` and inline Quadlet settings. Adding a nonsecret config file requires an explicit `EnvironmentFile` attachment, followed by user-manager daemon-reload and restart when approved. Use a persistent canary-only queue DB under the existing writable MCP mount, for example `MCP_QUEUE_DB_PATH=/app/oauth-state/canary-queue.sqlite3`. Keep the effective default route and give it a canary-only worker binding. Set `MCP_QUEUE_ENVIRONMENT_ROUTES_JSON={"development":"yoga-staging"}` and enable `MCP_QUEUE_OAUTH_ALLOWED_ROUTES=yoga-staging` or `MCP_QUEUE_CONNECTOR_ALLOWED_ROUTES=yoga-staging` only for the intended auth paths. Keep the OAuth client allowlist narrow. The server advertises an environment only when its route is authorized for the caller and a worker binding exists.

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

The deployer pulls by digest, verifies `RepoDigests`, runs an isolated synthetic backend/MCP pair, then retags and restarts the managed backend and MCP. Require a `promoted` receipt and both container IDs matching the receipt. Check HTTPS health, unauthenticated 401, forbidden Origin 403, MCP initialization, notification 202 and authenticated discovery. Obtain a fresh connector tool schema and verify the `development` option appears only to authorized callers. Using approved synthetic jobs, verify the omitted environment keeps the default route, explicit development claims through the staging worker and reaches a terminal receipt, and cross-route claims are rejected. Verify OAuth with the allowed client and check the execution stays within its designated protected worktree. Save the exact digest, config revision, receipt and test outcome. Production promotion requires separate owner approval after canary acceptance.

## Failure and rollback

- A `failed_pull` or `failed_canary` is a pre-promotion failure. Reconcile the current baseline before any new request. HTTP 409 indicates a release is in flight. A response with HTTP 422 can carry a useful deployer receipt.
- Live verification failure normally triggers an automatic retag to the prior local image, restarts both units, and records `rolled_back` or `rollback_failed`. Check the prior ID, running IDs and actual health. Image rollback uses the current config and persistent data.
- A timeout, HTTP 502, dropped response, `rollback_failed` or `failed_no_rollback_target` leaves the outcome uncertain. Suspend retries. Compare receipt history, state, actual running IDs and managed deployer journal. The API's socket timeout is 300 seconds and can expire before the deployer completes.
- If the managed path is healthy and compatible data is confirmed, redeploy the previously verified digest through the same POST contract with owner approval. For configuration rollback, restore the protected prior file versions and apply through systemd. A database restore or manual host recovery is a separate owner-approved action. Retain prior images and backups through the observation window.

## Owner handoff

1. Publish both verified Git refs to the private upstream, then verify their remote SHAs and preserve the bundle off Yoga.
2. Import, smoke-test and push the OCI archive on the existing authorized builder. Verify the returned GHCR digest and retain the build receipt with Git provenance. This session had no usable Podman runtime or external DNS for GitHub, GHCR or the release API.
3. Reconcile current live IDs and receipts read-only. Apply the owner-approved canary-only configuration, promote just the verified canary digest through the existing API, and capture the functional staging and rollback evidence before considering a separately approved production change.

Evidence for the operational inventory and staging handoff is on the shared shelf in `platform-deployment-audit-2026-11-28.md` and `vps-deployment-recovery-2026-11-28.md`. No release or live credential change was made in this recovery session.
