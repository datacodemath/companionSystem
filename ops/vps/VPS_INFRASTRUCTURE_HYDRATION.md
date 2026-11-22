# VPS infrastructure hydration inventory

**Inventory date:** 2026-11-22 UTC

**Scope:** Read-only SSH inspection of `ubuntu-4gb-hel1-1` at `62.238.55.207`, local filesystem metadata, container inspection, configuration metadata, and HTTP health probes. No service, account, firewall, key, or configuration was changed. Secret values, database contents, private keys, and application files were not copied into this document.

Evidence labels: **Verified** means observed directly during this inventory; **Inference** means likely but not proved; **Missing** means not discoverable from the checked host/filesystems or not verified.

## Host and access

| Item | Observed state |
|---|---|
| OS / kernel / architecture | **Verified:** Ubuntu 26.04 LTS, kernel `7.0.0-15-generic`, x86-64. Hostname `ubuntu-4gb-hel1-1`. |
| Resources | **Verified:** 3.7 GiB RAM, no swap; one 37.9 GiB ext4 root partition, 26 GiB used / 11 GiB free (72%); no separate data disk or NFS/CIFS/SSHFS mount was found. |
| Time / uptime | **Verified:** chrony active; uptime was about 135 days at inspection. |
| Runtime packages | **Verified:** Docker CE `5:29.6.1-1~ubuntu.24.04~noble`, Podman `5.7.0+ds2-3build1`, Caddy `2.11.4`, OpenSSH server `10.2p1`, UFW `0.36.2`, cron. Docker CE package target says Ubuntu 24.04 while the host reports 26.04; compatibility is **Missing**. |
| Firewall | **Verified:** UFW enabled; inbound default deny, outbound allow, routed deny. Only inbound TCP 22, 80, 443 are allowed, IPv4 and IPv6. |
| SSH | **Verified:** SSH listens on 22; root key login allowed (`PermitRootLogin prohibit-password`); password auth disabled; public key auth enabled. Effective root policy also permits PTY, X11, TCP forwarding, agent forwarding, and arbitrary `permitopen`; root access is not restricted to a deployment command. `/root/.ssh` is `0700`, `authorized_keys` is `0600`. No `/home/luna/.ssh/authorized_keys` was found. The existing root SSH credential was not modified. |
| Users and groups | **Verified:** custom accounts include `platform-api` UID 994, `hilo-deploy` 995, `caddy` 999, `forum-agent` 1000, `companions-agent` 1001, `andres-dev` 1002, `svc-companions-canary` 1003, `svc-companions` 1004, and `luna` 1005. Docker group GID 983; `platform-api` group GID 980. `luna` has no sudo rights. Service accounts for rootless Companions have `/usr/sbin/nologin`. |
| Rootless UID/GID maps | **Verified:** identical subordinate UID/GID ranges: `forum-agent:100000:65536`, `companions-agent:165536:65536`, `andres-dev:231072:65536`, `svc-companions-canary:296608:65536`, `svc-companions:362144:65536`, `luna:427680:65536`. Lingering is enabled for Companions UIDs 1003/1004 and `luna` 1005. |
| Root key | **Verified:** root SSH access succeeded through the existing key-only path; this inspection did not change it. No private key or authorized-key contents are reproduced here. |

## Host systemd services and scheduled work

**Verified running system services:** `caddy.service`, `docker.service`, `containerd.service`, `ssh.service`, `cron.service`, `platform-release-api.service` (runs as `platform-api`), `companions-agent-workflow.service` (runs as `companions-agent`), `code-server@andres-dev.service`, chrony, networkd/resolved, rsyslog, unattended-upgrades, and system services. Docker and Caddy are enabled.

**Verified Companions user units:** `/etc/systemd/user/companions-deployer.service` and `/etc/systemd/user/companions-canary-deployer.service` launch the root-owned service deployer under the service identities. Quadlet source files are root-owned mode `0644` in `/etc/containers/systemd/users/1004/` (production) and `/etc/containers/systemd/users/1003/` (canary). Backend units precede MCP units; each has its own network and mounted state.

**Verified timers/cron:** `/root` crontab runs `/root/backup-profile-os.sh` daily at 03:00 UTC. Systemd timers include the Companion work dispatcher and outbox pollers (minute / 30-second cadence), retry dispatcher (minute), Vera daily calendar wake (07:30 Europe/Madrid), weekly Faro (Thursday 17:00), Vertice (Friday 06:00), feeder instances (Friday 05:00), Lumenis and Red Vertice (Friday 06:45), plus OS maintenance and `dpkg-db-backup`. Exact unit definitions are under `/etc/systemd/system/companions-agent-*.{service,timer}`. There is no verified off-host backup timer.

## Workloads

### Rootless Podman: Companions

Both environments run the same backend and MCP services as separate UIDs, networks, state paths, and loopback ports. Units use `Restart=on-failure`, read-only container root filesystems, dropped capabilities, no-new-privileges, memory/CPU/PID limits, and persistent binds. Quadlet sources:

- Production: `/etc/containers/systemd/users/1004/companions-backend.container`, `companions-mcp.container`; owner `root:root`, mode `0644`.
- Canary: `/etc/containers/systemd/users/1003/companions-canary-backend.container`, `companions-canary-mcp.container`; owner `root:root`, mode `0644`.
- Production state: `/var/lib/platform/companions/data` (26 MiB), `oauth-state` (496 KiB), `state` (8 KiB); owner `svc-companions`, mode `0700`. Identity file: `/etc/platform/services/companions/identity.md`.
- Canary state: `/var/lib/platform/companions-canary/data` (360 KiB), `oauth-state` (48 KiB), `state` (8 KiB); owner `svc-companions-canary`, mode `0700`. Identity file: `/etc/platform/services/companions-canary/identity.md`.
- Production local image `localhost/platform-companions:active`: remote digest `ghcr.io/andresmejiaro/companions-platform@sha256:a3ead1e21048bb6016e6c47825d59c2f828a933d768f9f6a6f2c5c9b2c4acf12`, image ID `sha256:48b5130dab6e9042da029c267848a0feb1db1e9867b432a2a0755b1629b7a5c5`.
- Canary local image `localhost/platform-companions-canary:active`: remote digest `ghcr.io/andresmejiaro/companions-platform@sha256:c03e2e70433f840d98af2e80e65e9e13fa353f4f99655e5e151d572d49024d47`, image ID `sha256:adc35cc26c71a283b036a50b4001d02cebd8411f24f5e2b467421e13d3113a20`.
- Production backend/MCP publish to `127.0.0.1:8000` / `127.0.0.1:8080`; canary to `127.0.0.1:18000` / `127.0.0.1:18080`. Backend and MCP share their respective service network. OAuth state is mounted only into MCP; data only into backend.

### Docker workloads

All active Docker container mounts, image IDs/digests, restart policies, and networks were read from `docker inspect`. Named Docker volumes live under `/var/lib/docker/volumes/`; no named volume has a verified off-host copy.

| Workload | Current image / status | Persistence and ports | Definition / notes |
|---|---|---|---|
| Life MCP | `profile-os-life-mcp@sha256:de56f8f8bfc3c83979b7468ca4b0c5a4bc741195361553739c78180f3c03f61e`; running, healthy | Volume `profile-os_life-mcp-data` (108 KiB); `127.0.0.1:8091`; network `profile-os_default`; restart `unless-stopped` | `/opt/profile-os/docker-compose.yml`; current image has no source revision label. |
| Vesper MCP | `vesper-mcp-vesper-mcp@sha256:348b329f8d17273df7c56606def852f2b8c8fe9682e7ed6f4915a558cd076d96`; running, healthy | Volume `vesper-mcp_vesper-data` (12 KiB); `127.0.0.1:8090`; network `vesper-mcp_default`; `unless-stopped` | `/opt/vesper-mcp/docker-compose.yml`; `.env` mode `0600`. |
| Forum web | `companions-forum-forum@sha256:80996f878b0dc45741dddd0b7a196961f90c28dbebe3978a8802117ae648dfea`; running, healthy | `forum-state` 8 KiB, `forum-assets` 5.2 MiB, `forum-storage` 13 MiB; `127.0.0.1:8093`; network `companions-forum_default`; `unless-stopped` | `/opt/companions-forum/docker-compose.yml`. |
| Forum gateway | `companions-forum-gateway@sha256:3150cb7d2b8746262d6e7fa147c2399669e6c756fba891486c583283736ad5d3`; running, healthy | Host networking; bind `/opt/companions-forum/secrets` read-only and `/opt/companions-forum/run` read/write; Caddy upstream port 8092; `unless-stopped` | Same Compose file. |
| Forum MariaDB | `mariadb:11.4`, digest `sha256:67873d30a17f6a9c331f06363b2fa15f38abca415529966d67c84f87f82439fe`; running, healthy | Volume `companions-forum_forum-database` (185 MiB); 3306 internal only; `companions-forum_default`; `unless-stopped` | Same Compose file; no database backup was found. |
| Jarvis | `jarvis-connector:photos-status-ssh-20261022`, digest/image ID `sha256:1731eed4c528e49873d346276692b7bd33a07e402342dedbefa6d086087da6b2`; running | `jarvis-state` 2 MiB, `jarvis-codex` 128 MiB, `/srv/jarvis/projects` 15 MiB; `/etc/jarvis/ssh` read-only; network `jarvis_default`; no published port; `unless-stopped` | `/opt/jarvis/releases/container-20261022-photos-status-ssh/compose.yaml`; release record `/opt/jarvis/releases/container-20261022-photos-status-ssh/DEPLOYMENT.json`. |
| Export browser | `jlesage/firefox@sha256:302aa068dcfa46a2d248771c998f67377383554df8940252caef42b99c13eb65`; running | `/root/remote-browser-session/config` 146 MiB; `/root/private-exports/browser-downloads` 1.5 GiB; `127.0.0.1:5800`, 5900 not published; bridge network; restart `no` | No Compose definition/authoritative source was found in the inspected paths. |
| Legacy Profile OS backend/MCP | Exited 19 hours before inspection | Volumes `profile-os_profile-os-data` 47 MiB and `profile-os_profile-os-mcp-oauth-state` 172 KiB remain | `/opt/profile-os/docker-compose.yml`; old backend image `profile-os-backend:closeout-search-20261114`, MCP `profile-os-mcp:agy-get-20261121`; not currently serving. |

Other definitions/networks include `/opt/companions-agents/job-ingest/docker-compose.yml` and `jobops_default`; no corresponding running container was observed. Networks also include Docker `bridge`, `host`, `none`, `profile-os_default`, `vesper-mcp_default`, `companions-forum_default`, `jarvis_default`.

## HTTP routing and TLS

**Verified:** Caddy runs as `caddy.service`; active config `/etc/caddy/Caddyfile` (root-owned mode `0644`). TCP 80/443 are the public ingress. Caddy manages ACME certificates in `/var/lib/caddy/.local/share/caddy/`, with per-domain certificate directories for `rumbo.datacodemath.com`, `life.datacodemath.com`, `vesper.datacodemath.com`, and a `vertice.datacodemath.com` directory (no Vertice site block currently appears in the active Caddyfile).

- `rumbo.datacodemath.com`: `/code/*` auth proxy to code-server (8000/8443); `/workflow/*` to `127.0.0.1:8787`; `/forum/*` to `127.0.0.1:8092`; `/_platform/deploy/*` to `127.0.0.1:18443`; `/_canary/companions/*` to `127.0.0.1:18080`; MCP, OAuth, queue worker, approvals, health and related routes to `127.0.0.1:8080`; default to backend `127.0.0.1:8000`.
- `vesper.datacodemath.com` → `127.0.0.1:8090`.
- `life.datacodemath.com` → `127.0.0.1:8091`.
- **Missing:** DNS provider settings, registrar ownership, ACME account recovery details, and confirmation that domain configuration is independently backed up.

## Deployment engine and authorization boundaries

- **Verified:** `/usr/local/libexec/platform/service_deployer.py`, root-owned mode `0755`, 27,366 bytes; only copy found in inspected `/opt`, `/srv`, and `/usr/local` paths. No tracked source repository or source commit was found. The Python helper accepts a bounded JSON release request through a service-private Unix socket and validates service, release ID, allowlisted GHCR repository, and immutable SHA-256 digest.
- Production policy `/etc/platform/services/companions/policy.json`; canary policy `/etc/platform/services/companions-canary/policy.json`, both root-owned `0644`. Each selects its own socket, state file, service tag, user units, health/MCP URLs, and registry auth file. Socket paths are `/run/platform-services/companions/deploy.sock` and `/run/platform-services/companions-canary/deploy.sock`; sockets are mode `0660`, service-account owned, group `platform-api`; parent directories are mode `2750`.
- **Verified from source:** helper pulls and verifies the exact approved digest, runs a synthetic disposable backend/MCP stack and protocol/security checks, tags the verified image, restarts only the selected service's rootless Quadlet units, verifies live health and MCP behavior, and restores the prior image/tag and restarts the units if live verification fails. It returns a structured receipt. It is a release engine, not a remote SSH interface; no direct inspect or operator-requested rollback socket action was found.
- `platform-release-api.service` is active as `platform-api` and reads `/etc/platform/api/api.env` mode `0640`; `/etc/platform/api/api.env` contains the API token variable (value intentionally omitted). `/etc/platform/api/policy.json` allowlists `companions` and `companions-canary` to separate sockets. The API provides unauthenticated `GET /v1/health`, bearer-authenticated `GET /v1/releases`, `GET /v1/releases/{release_id}`, and bearer-authenticated `POST /v1/releases`; auth uses constant-time bearer-token comparison. POST accepts only service and digest-pinned image fields. Caddy exposes it under `/_platform/deploy/*`. `/var/lib/platform/receipts` has 13 observed JSON receipts (directory `0750`, files `0640`, owner `platform-api`).
- **Security boundary:** holders of the API token can request release of either allowlisted service; no separate human production-promotion approval is enforced by the API. Root SSH remains a general key-authenticated account with forwarding and PTY enabled. This inventory found no restricted deployment SSH identity.
- **Missing:** independent tests of the release helper against current images, direct rollback execution, and a restricted SSH gateway for agents. No deployment identity is installed as part of this inventory.

## Secrets and sensitive configuration locations

Only paths, modes, owners, and environment-variable names are recorded; no values were read into this report.

| Location | Consumer / use | Recovery status |
|---|---|---|
| `/etc/platform/services/companions/secrets.env` (0640 root:svc-companions) and `config.env` (0644) | Production backend/MCP. Secret names include backend/bridge bearer credentials, MCP connector tokens, OAuth signing key, and queue worker token. | No external source/secret manager was identified. Restore from a separately secured source or rotate. |
| `/etc/platform/services/companions-canary/secrets.env` (0640 root:svc-companions-canary) | Canary backend/MCP; separate bearer, connector, OAuth, and closeout signing credentials. | No external copy verified; canary credentials may be reissued. |
| `registry-auth.json` in each `/etc/platform/services/{companions,companions-canary}/` (0640, service group) | Per-service deployer pulls the allowlisted GHCR image. | Regenerate from authorized registry identity; no external copy verified. |
| `/etc/platform/api/api.env` (0640 root:platform-api) | Platform release API; includes `PLATFORM_DEPLOY_TOKEN` and bind/policy/receipt settings. | No external copy verified; rotate/regenerate API token. |
| `/opt/companions-agents/.env.agent` (0600 companions-agent) | Workflow, dispatcher, companion timers; contains integration credentials. | External recovery source not found. |
| `/opt/companions-forum/.env` (0600 root), `.env.agent` (0600 forum-agent), `/opt/companions-forum/secrets/forum_totp_secret` (0600 root) | Forum stack, gateway, and Forum agent automation. | External recovery source not found; TOTP secret can be rotated, but user re-enrollment may be needed. |
| `/opt/vesper-mcp/.env` and `.env.pre-opencode-oauth` (0600 root) | Vesper MCP credentials/config. | External source not found; reauthorize/reissue Vesper/Spotify credentials as needed. |
| `/etc/jarvis/bot.env` (0600 root) and `/etc/jarvis/ssh` (0700) | Jarvis Telegram integration and read-only SSH mount; actual key values not inspected. | External source not found; rotate bot token and recreate narrowly scoped SSH credential. |
| `/var/lib/docker/volumes/jarvis-codex/_data` | Jarvis Codex/auth state is persisted in this volume; contents not inspected. | No backup found; provider-auth re-login may be possible. |
| `/root/remote-browser-session/config` and `/root/private-exports/browser-downloads` | Browser session/configuration and exported files. These contain private application data. | No backup found. |
| `/var/lib/caddy/.local/share/caddy` | Caddy ACME account/certificate state and private TLS keys. | No off-host copy found; certificates can normally be reissued after DNS is restored, subject to ACME limits. |

## Source and unpublished state

| Workload | Repository evidence | Deployed revision certainty |
|---|---|---|
| Companions/Life code | `/opt/profile-os`, branch `main`, HEAD `2d1b2b7433c922261da3b1023262b4ac2294009f`, origin `https://github.com/andresmejiaro/companionSystem.git`. | **Missing:** active image labels have blank source/revision; image digest is known, source commit is not. The inspected origin differs by owner from `datacodemath/companionSystem`; equivalence/mirroring is unverified. Checkout has 22 untracked status entries, including local release snapshots and `.env` backups; do not blindly commit or copy them. |
| Rootless deployment helper/API | `/usr/local/libexec/platform/service_deployer.py`, `platform_api.py`; no matching source copy found in inspected trees. | **Missing:** no repository, branch, or commit; host-local code is a single point of loss. |
| Job ingest | `/opt/companions-agents/job-ingest`, branch `main`, HEAD `7c25bb1ef0f935a9c19b6cf04ae7511e2b0821a4`, origin `https://github.com/DaKheera47/job-ops.git`. | No active container observed; one untracked `cli/` directory exists in the checkout; deployed service commit not applicable/unknown. |
| Forum | `/opt/companions-forum` has an empty `.git` directory; Git did not recognize it as a worktree and no usable origin/commit was retrieved. | **Missing:** determine authoritative source and restore repository metadata. |
| Vesper, Jarvis, browser, Caddy config/Quadlets | Deployment files/images exist at paths above; no valid matching Git checkout or OCI source/revision metadata was found for these live deployments. | **Missing:** repository and source revision are not established. |

## Persistent datasets and backup evidence

“Integrity checked” here means `gzip -t` passed. It does **not** mean the backup is complete, application-consistent, off-host, or restorable. No restore was performed. No off-host backup copy or mounted backup target was verified.

Backup discovery/integrity checks were performed on 2026-11-22. “No backup found” means no matching backup was located in the inspected VPS paths; it does not rule out an uninspected provider snapshot or external vault.

| Dataset | Backup observed | Off-host / restore status |
|---|---|---|
| Production Companions data `/var/lib/platform/companions/data` | **Verified:** `/root/backup-profile-os.sh` takes a read-only SQLite online backup of `profile_os.db` and copies `profiles/` and `shared_files/` to `/root/backups/profile-os-data-<timestamp>.tar.gz`; newest is `profile-os-data-20261122-030001.tar.gz`, gzip integrity passed. | Same VPS/root filesystem only; no off-host copy or restore test. Latest archive is 6.19 MB vs 11.68 MB on Nov 21 (compressed), a large drop requiring content/completeness review. |
| Production Companions OAuth state and release state | No matching backup found. | No off-host copy or restore test. OAuth state may require reauthorization; release state can be reconstructed only if image digests/policy remain available. |
| Canary data/OAuth/release state | No matching backup found. | Likely disposable, but this is an inference; no off-host copy or restore test. |
| Life volume `profile-os_life-mcp-data` | No matching backup found; Profile OS backup script targets `/var/lib/platform/companions/data`, not this volume. | No off-host copy or restore test. |
| Legacy Profile OS Docker data/OAuth volumes | Same-host archives exist for Companions data, but they do not establish coverage of Docker volume `profile-os_profile-os-data` or `profile-os_profile-os-mcp-oauth-state`. | Coverage unverified; no restore test. |
| Vesper volume `vesper-mcp_vesper-data` | None found. | No off-host copy or restore test. |
| Forum MariaDB volume (185 MiB), forum state/assets/storage | No full SQL/volume backup found. `/opt/companions-forum-backups/thread-envelope-20260905T180434Z.tar.gz` passes gzip integrity but is not established as a database backup. | No off-host copy or restore test. Forum user posts and uploaded files are at risk. |
| Jarvis state and Codex volumes; `/srv/jarvis/projects` | None found. | No off-host copy or restore test. Includes potentially irreplaceable sessions, state, credentials, and project work. |
| Browser configuration/downloads | None found. | No off-host copy or restore test; downloaded exports are at risk. |
| Companion agent `/opt/companions-agents/run` (155 MiB) | One local Faro backup at `/var/backups/companions-agents/20260909-faro-weekly/` contains a SQLite file, JSON, and code; it is not a full `run/` backup. | No off-host copy or restore test; durable queue/work state may be lost. |
| User homes and rootless image stores | `/home/companions-agent` 528 MiB, `/home/forum-agent` 705 MiB, `/home/andres-dev` 13 MiB, `/home/hilo-deploy` 32 KiB, `/home/luna` 204 KiB. Rootless stores `/home/svc-companions/.local/share/containers/storage` 774 MiB and `/home/svc-companions-canary/.local/share/containers/storage` 1.2 GiB, each mode `0700` and owned by its service UID. | No full home backup found. Rootless images may be repulled by digest if GHCR and credentials remain available, but user/auth state is not covered. No off-host copy or restore test. |
| Caddy ACME material, app secrets, registry auth, SSH credentials | No backup procedure/source found. | Credentials require separately controlled recovery or rotation; no restore test. |
| Local archives under `/root/backups`, `/opt/companions-forum-backups`, `/var/backups/companions-agents`; `/var/lib/platform/receipts` | Several archives exist; all tarballs selected by the inventory check tested with `gzip -t` successfully. Thirteen API release receipts are present. | All observed copies are on the VPS root filesystem. No off-host copy or restore test. |

**Recovery-readiness conclusion:** software and service definitions are only partially reproducible. **Disaster recovery is not ready.** No verified off-host backup exists for any persistent dataset. A provider-level snapshot/backup could exist outside the inspected host, but its existence, freshness, and restoreability are **Missing** and must not be assumed.
