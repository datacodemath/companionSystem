# VPS disaster recovery procedure

**Status: NOT READY for disaster recovery.** This is a rebuild runbook based on the read-only inventory in [`VPS_INFRASTRUCTURE_HYDRATION.md`](VPS_INFRASTRUCTURE_HYDRATION.md). It has not been executed on a fresh host. Do not claim data recovery until off-host backups have been independently located, integrity-checked, and restored in a rehearsal.

## 0. Before a rebuild

1. Confirm provider console access, reserved/public IP behavior, DNS ownership, and any provider snapshots. These were not verified during inventory.
2. Obtain verified off-host copies of all required data in the inventory backup table. Current `/root/backups` and `/opt/*backups` are on the VPS disk and do not survive its loss.
3. Retrieve service credentials from an external secret manager or reissue them. No external secret manager was identified. Never restore by copying a VPS private key into source control.
4. Preserve the existing root SSH private credential on Yoga; restore only its public key to `/root/.ssh/authorized_keys`. Do not enable password SSH.
5. Recover source for `service_deployer.py`, `platform_api.py`, Forum, Vesper, Jarvis, browser, Caddy configuration, and rootless Quadlets. Some have no verified source repository/revision.

## 1. Provision the host

1. Install a supported Ubuntu LTS image; current host is Ubuntu 26.04 LTS on x86-64 with Docker CE, Podman, Caddy, OpenSSH, UFW, and cron. Resolve the observed Docker CE package/Ubuntu-version mismatch before production use. Size storage for current datasets (at least the observed 26 GiB used, including 1.5 GiB browser downloads, plus image/build/backup headroom); current VPS has 38 GiB total and 72% used.
2. Configure hostname, chrony/timezone, network, unattended security updates, and provider console recovery.
3. Install Docker/Compose, Podman/Quadlet, Caddy, OpenSSH, UFW, Python/runtime dependencies, and application-specific packages from trusted repositories. Pin/review versions; exact package dependency lockfiles for all images are not available.
4. Recreate service accounts and groups with compatible IDs and shells: `platform-api` 994, `hilo-deploy` 995, `forum-agent` 1000, `companions-agent` 1001, `andres-dev` 1002, `svc-companions-canary` 1003, `svc-companions` 1004, `luna` 1005, plus `caddy` and service system accounts. Recreate the subordinate UID/GID ranges documented in the inventory and enable lingering for rootless service UIDs. Review, do not blindly duplicate, memberships and home-directory permissions.
5. Recreate `/etc/subuid` and `/etc/subgid` entries as listed in the inventory. Validate rootless Podman storage for each UID before restoring images/data.
6. Install and validate OpenSSH key-only access. Current effective policy allows root public-key access and permits forwarding/PTY; keep the existing root credential and do not change access until a separate restricted-deploy plan is reviewed.
7. Enable UFW with inbound deny/outbound allow and only TCP 22/80/443 inbound. Verify firewall rules from provider console before closing bootstrap access.

## 2. Restore secrets and application data before starting workloads

1. Restore credentials from the independently managed secret source, or regenerate them. Required categories and consumers are in the hydration inventory. Recreate files with their observed owners/modes (typically 0600 or 0640); do not put values into Git or deployment logs.
2. Restore persistent datasets while services are stopped. Preserve numeric ownership and modes. A copy of an archive on the new server is not enough: compare its expected dataset and test the application-specific restore.
3. **Companions production:** restore `/var/lib/platform/companions/data`, OAuth state if continuity is required, release state, and identity/config/secrets. The latest same-host archive covers SQLite plus `profiles/` and `shared_files/`, but the 2026-11-22 archive is notably smaller than the prior day; review it before relying on it. OAuth is not included by the observed backup script.
4. **Companions canary:** restore its separate data/OAuth state only if needed; do not merge it with production.
5. **Life:** restore Docker volume `profile-os_life-mcp-data` separately from Companions data.
6. **Vesper:** restore `vesper-mcp_vesper-data` and reauthorize credentials if required.
7. **Forum:** restore MariaDB database volume and separately restore Forum state, storage/uploads, assets, and secrets. The discovered `thread-envelope` tarball has not been proven to contain the database.
8. **Jarvis:** restore `jarvis-state`, `jarvis-codex`, `/srv/jarvis/projects`, and the narrowly scoped `/etc/jarvis/ssh` key material or regenerate equivalent access.
9. **Browser:** restore `/root/remote-browser-session/config` and `/root/private-exports/browser-downloads` only from an authorized secure backup; otherwise browser sessions and downloaded exports are lost.
10. **Companion agents:** restore `/opt/companions-agents/run` and its durable work state; the single Faro backup is not a complete backup.

If a dataset has no verified external backup, do not invent a restore source. Record it as unrecoverable from current evidence and notify data owners.

## 3. Restore definitions and start in dependency order

1. Restore Caddy configuration at `/etc/caddy/Caddyfile`; restore or regenerate Caddy ACME state under `/var/lib/caddy/.local/share/caddy`. Point DNS for `rumbo.datacodemath.com`, `life.datacodemath.com`, and `vesper.datacodemath.com` at the rebuilt public IP, then verify TLS issuance. Current routes and loopback ports are recorded in the hydration inventory.
2. Restore Docker Compose/deployment definitions: `/opt/profile-os/docker-compose.yml`, `/opt/vesper-mcp/docker-compose.yml`, `/opt/companions-forum/docker-compose.yml`, and the Jarvis release Compose file. Recreate local-only image tags by retrieving/verifying the recorded image digests or building from verified source. Browser lacks a located Compose definition.
3. Restore root-owned Companions policies, secrets/config, registry auth, Quadlets under `/etc/containers/systemd/users/{1004,1003}/`, service deployer, platform API, and systemd units only from verified source/config backup. The deployer/API code was not found in Git during inspection; without another copy it cannot be faithfully reconstructed from this document.
4. Start Docker and wait for its networks. Start Forum MariaDB first, then Forum application and gateway. Start Vesper and Life after their data volumes and environment files are present.
5. Enable lingering and start the Companions rootless user managers. Start each environment's network and backend, then MCP. Keep production and canary users, networks, ports, data and credentials separate. Do not point either environment at the other one's volumes.
6. Start `platform-release-api.service` and `companions-agent-workflow.service`; restore their files and env first. Restore/enable scheduled agent services/timers only after verifying their credentials and durable state.
7. Start Caddy after loopback upstreams are available (it may start earlier, but public routes will fail until upstreams respond). Restore `code-server@andres-dev.service` and browser/Jarvis only after their persistence and credentials are restored.

## 4. Verification checklist

Run read-only checks after each stage and record output in the recovery event log:

- Host: `hostnamectl`, `lsblk`, `df -hT`, `free -h`, `sshd -T`, `ufw status verbose`, `getent passwd`, `getent group`, `/etc/subuid`, `/etc/subgid`.
- Docker: `docker ps -a`, `docker inspect` for image digest, health, restart policy, ports, mounts and networks; verify no unexpected host-published database ports.
- Podman: run `podman ps` and `podman inspect` as UID 1004 and UID 1003; confirm separate active images, networks, rootless ownership, loopback ports, mounts and health.
- Local endpoints: production `http://127.0.0.1:8000/health` and `:8080/health`; canary `:18000/health` and `:18080/health`; Life `:8091`; Vesper `:8090`; Forum gateway/forum `:8092`/`:8093`. Confirm external TLS routes via Caddy after DNS is correct.
- Databases: perform application-level read-only smoke checks and compare expected record/file counts from a secured recovery manifest; do not dump private content into logs.
- Backups: verify off-host object identity, timestamps and checksums, then perform a test restore into an isolated environment. A successful `gzip -t` alone is not a restore test.
- Agents: verify workflow service, API health, ledger/outbox state, timer definitions and next activations. Do not enable automated jobs until credentials and idempotency are confirmed.
- Deployment: verify release helper source checksum against its authoritative repository, policy boundaries, socket permissions and rollback in an isolated canary before allowing production promotion.

## 5. Known failure modes and unresolved work

- **Companions health status:** all four rootless containers reported `unhealthy`; their health logs showed `/bin/sh: 1: Syntax error: Unterminated quoted string`. Meanwhile direct backend/MCP health probes for production (ports 8000/8080) and canary (18000/18080) returned HTTP 200, and user systemd units were active. **Inference:** the Quadlet `HealthCmd=` quoting is malformed for the generated shell healthcheck, producing a false unhealthy signal. The exact Podman-generated command should be inspected and corrected in a separately authorized maintenance change; this read-only inventory did not change it. Do not treat the health status as proof the application endpoints are down, and do not treat HTTP 200 alone as full MCP or data integrity verification.
- **Backup loss:** observed backup archives are stored on the same VPS root filesystem; provider snapshots are unknown. Host destruction may destroy both live data and these backups.
- **Source loss:** the two custom Platform Python helpers have no located repository copy; some active images have no source/revision labels; Forum `.git` is not a valid worktree; several service repositories are unknown.
- **Unpublished state:** `/opt/profile-os` has 22 untracked entries, including `.env` backups and local release directories. These are not a safe rebuild source and must not be bulk-copied or committed. Exact identity/content should be reviewed securely if they are needed.
- **No restore rehearsal:** none of the persistent datasets has a verified tested restore, and no verified off-host backup was found. Until that changes, data durability is unproven and the system is not disaster-recovery ready.

## Data-loss statement

If the VPS and its disk were destroyed today, and no provider snapshot or external copies exist, the contents of the Companions production/canary data and OAuth directories, Life and Vesper volumes, Forum MariaDB and uploaded files, Jarvis state/Codex/project data, browser session/download directories, and Companion agent run/work state would be lost. The latest Companions database/data archive and older application archives are on that same disk. Only source code found on GitHub may be recloned, and even those repos do not cover all deployed custom code/configuration or prove which revision is running. This is a conditional loss assessment because provider snapshots and external backups were not accessible for verification; do not treat their possible existence as recovery evidence.
