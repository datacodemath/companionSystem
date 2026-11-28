# Deploy runbook: rumbo.datacodemath.com

> **Historical Compose record.** Use the [VPS deployment runbook](ops/vps/DEPLOYMENT_RUNBOOK.md)
> for the current rootless Podman and Quadlet deployment. The commands below describe
> the pre-cutover Docker Compose deployment.

## Current pinned release — 2026-11-21

Backend: `profile-os-backend:closeout-search-20261114`; MCP:
`profile-os-mcp:agy-get-20261121`. Both verified healthy. Antigravity recovery
confirmed by Andrés from Yoga. This supersedes the historical image pins below.

From `/opt/profile-os`:

```sh
docker compose -f docker-compose.yml -f releases/closeout-search-20261114/compose.json -f releases/agy-get-20261121/compose.json up -d --no-build --no-deps mcp
```

For MCP rollback, replace the final override with
`releases/agy-get-20261121/compose.rollback.json`. Backend remains unchanged.
The release's `commands.json` preserves exact commands. See the
[repair and source recovery receipt](ops/agy/2026-11-21-standalone-get/RECEIPT.md).
The repository now contains the current owning backend and MCP source modules,
verified against the running containers. No data or identity files were copied.

Gemini registration correction, 2026-10-17: the client registers six callbacks
across the exact hosts `oauth-redirect.googleusercontent.com`,
`oauth-redirect-sandbox.googleusercontent.com`, and
`oauth-redirect-test.googleusercontent.com`, with `/r/` and `/a/` variants.
The original production-host-only change rejected the full registration.
Reproduced the six-URI shape against the live server: 400 invalid_redirect_uri;
after adding the two exact additional hosts, 201 and all six PKCE authorization
forms returned 200. Unlisted subdomains and non-HTTPS Google callbacks remain
rejected. No wildcard, consent bypass, or client-secret authentication change.
Original captured-request evidence from another server:
https://github.com/BerriAI/litellm/issues/46640 . Our actual rejected request
bodies were not logged; our test reproduced that public request shape.
Rollback environment snapshot and result receipt:
`/opt/profile-os/releases/gemini-oauth-20261017-six-callbacks/`.
Only MCP configuration/restart changed; its code image was retained.
Andrés confirmed Gemini reached our login page after clearing the old manual
client fields and retrying. Final user consent/token exchange remains user-side.

2026-10-17 Gemini web OAuth: with Andrés's explicit approval, appended exact
callback host `oauth-redirect.googleusercontent.com` to
`MCP_OAUTH_ALLOWED_REDIRECT_HOSTS` and exact origin `https://gemini.google.com`
to `MCP_ALLOWED_ORIGINS` in the server environment, preserving prior entries.
Recreated only MCP using its existing image. Verified the supplied callback is
allowed, an untrusted host remains rejected, public Gemini CORS preflight is
204 and HTTPS health is 200. Server receipt/rollback environment copy:
`/opt/profile-os/releases/gemini-oauth-20261017/` (backup contains secrets;
keep it on-server). Gemini's completed OAuth login remains user-side.

Single-user Profile OS deployment on a Hetzner VPS, deployed 2026-07-09.

2026-10-17: Tamagochi backend is running as a pinned image overlay with runtime
disabled. Use the release-specific restart/rollback commands in
[the deployment receipt](ops/tamagochi/2026-10-17-deployment.md). The generic
rebuild command below would use the older server source and omit this overlay.

## Topology

- VPS: `62.238.55.207` (Hetzner CX22, Ubuntu 26.04), SSH key-only, `root`
- Domain: `rumbo.datacodemath.com` → A record → VPS IP
- Caddy (host-installed) terminates TLS on 443 and reverse-proxies to the
  `mcp` container on `127.0.0.1:8080`. The `backend` container
  (`127.0.0.1:8000`) is **not** exposed publicly — reach it only via SSH
  tunnel.
- Code lives at `/opt/profile-os` on the VPS, a plain `git clone` of
  `git@github.com:andresmejiaro/companionSystem.git` (public repo, cloned
  over HTTPS so no deploy key is needed).
- Data persists in the Docker named volume `profile-os_profile-os-data`.

## One-time setup (already done)

- `ufw`: only 22/80/443 open; `unattended-upgrades` enabled
- SSH: password auth disabled, key-only (`/etc/ssh/sshd_config.d/99-hardening.conf`)
- Docker Engine + compose plugin installed from Docker's `noble` apt repo
  (Ubuntu 26.04 is too new for Docker's own repo; pinned to 24.04's)
- Caddy installed from the official apt repo; `/etc/caddy/Caddyfile`:
  ```
  rumbo.datacodemath.com {
  	reverse_proxy 127.0.0.1:8080
  }
  ```
- `/opt/profile-os/.env` holds three generated secrets
  (`PROFILE_OS_MCP_BACKEND_BEARER`, `MCP_CONNECTOR_TOKEN`,
  `MCP_OAUTH_SIGNING_KEY` — each `secrets.token_urlsafe(48)`), plus
  `MCP_PUBLIC_BASE_URL=https://rumbo.datacodemath.com` and origin/redirect
  allowlists widened to include `claude.ai` and `chatgpt.com`/`openai.com`.
  **This file is never committed.**
- Backend port mapping is `127.0.0.1:8000:8000` / mcp `127.0.0.1:8080:8080`
  in `docker-compose.yml` via `.env`'s `PROFILE_OS_BACKEND_PORT` /
  `PROFILE_OS_MCP_PORT` — loopback only, no public admin surface.
- Admin credential bootstrapped once via
  `docker compose exec backend python -m profile_os.bootstrap_admin`.
  The plaintext secret was shown once and is not stored anywhere recoverable
  — if lost, bootstrap a new admin credential (it's idempotent per
  principal, adds a new credential to the same principal).
- Nightly backup cron installed (see below).

## Deploying an update

```bash
ssh root@62.238.55.207
cd /opt/profile-os
git pull
docker compose up -d --build
docker compose ps                       # both should show "healthy"
curl -s https://rumbo.datacodemath.com/health
```

`_migrate()` in `profile_os/access.py` runs idempotent `ALTER TABLE`s on
every backend start, so schema changes ship with normal deploys — no
separate migration step.

## Day-to-day operations

- Check status: `docker compose ps`
- Tail logs: `docker compose logs -f mcp` (or `backend`)
- Open the private `/demo` console (never exposed publicly):
  ```bash
  ssh -L 8000:127.0.0.1:8000 root@62.238.55.207
  # then open http://localhost:8000/demo in a local browser
  ```
- Mint an agent-enrollment invite (local CLI, never HTTP):
  ```bash
  docker compose exec backend python -m profile_os.mint_invite --data-dir /app/data
  ```

## Backups

- `/root/backup-profile-os.sh` tars the `profile-os-data` volume to
  `/root/backups/profile-os-data-<timestamp>.tar.gz`, pruning anything
  older than 14 days. Runs nightly at 03:00 via root's crontab.
- Pull a copy down: `scp root@62.238.55.207:/root/backups/profile-os-data-*.tar.gz .`
- Restore into a scratch directory to verify a backup:
  ```bash
  mkdir -p /tmp/restore-check && cd /tmp/restore-check
  tar xzf /root/backups/profile-os-data-<timestamp>.tar.gz
  ls   # expect profile_os.db and profiles/
  ```

## Secrets — where each one lives and what it's for

| Secret | Used by | Never goes into |
|---|---|---|
| `PROFILE_OS_MCP_BACKEND_BEARER` | `mcp` container → `backend` container, internal only | Connector setup screens or other public clients |
| `MCP_CONNECTOR_TOKEN` | Fallback bearer auth if a connector UI can't do OAuth | Prefer OAuth; only paste this if forced |
| `MCP_OAUTH_SIGNING_KEY` | Signs OAuth tokens the mcp service issues | Never leaves the server |
| `MCP_CLOSEOUT_SIGNING_KEY` | Optional separate signer for 30-minute closeout codes; defaults to the OAuth key | Never leaves the server |
| Admin bootstrap secret | `/demo` console + admin API, via SSH tunnel only | Public internet and connector clients |

All five live only in `/opt/profile-os/.env` on the VPS (`chmod 600`) and
were generated with `secrets.token_urlsafe(48)`.

The compose setup also persists signed closeout-code replay state in its MCP
OAuth-state volume. Non-compose deployments must set
`MCP_CLOSEOUT_CODE_STATE_FILE` to persistent storage; otherwise a restart can
forget which still-valid (30-minute) code was consumed.

## Connecting a remote MCP client (Claude.ai / ChatGPT)

Server URL: `https://rumbo.datacodemath.com/mcp`. Full walkthrough in
[MCP_CONNECTOR.md](MCP_CONNECTOR.md). Prefer OAuth; fall back to
`MCP_CONNECTOR_TOKEN` bearer auth only if a connector's UI won't complete
OAuth. Both require a desktop/web settings UI — not available in the
Claude or ChatGPT mobile apps as of this deploy.

## Known limits (accepted for a single-user deploy)

- No CI/CD, no monitoring/alerting, no rate limiting beyond `/enroll`'s
  naive 5/min-per-IP cap, no Postgres migration (SQLite on a volume is
  right-sized for one user).
- Nonce replay-protection cache for signed-request auth is in-memory,
  reset on container restart — acceptable for a single-process server.

## Current pinned release — 2026-10-28

Use `/opt/profile-os/releases/siro-id-20261028/compose.json`: backend
`profile-os-backend:siro-id-20261028`, MCP
`profile-os-mcp:gemini-protocol-20261028-2`. This supersedes the older QoL
image pins while preserving their behavior. Siro's canonical ID is `siro`;
`vertice` remains a compatibility alias. See
[the migration evidence and recovery notes](ops/siro/2026-10-28-id-migration.md).
