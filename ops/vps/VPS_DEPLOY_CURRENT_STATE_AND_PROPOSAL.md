# VPS deployment access: current state and proposed change

Inspection date: 2026-11-22. This is a read-only inventory and design record;
no VPS service, account, SSH configuration, credential, or deployment was
changed during inspection.

## Observed state

- VPS host `ubuntu-4gb-hel1-1`, Ubuntu 26.04. Root SSH key authentication
  succeeded using the existing bootstrap key. The key remains mode `0600`,
  419 bytes, and its SHA-256 content hash matches the pre-inspection snapshot.
- `luna` exists as UID 1005, has a login shell, has no sudo rights, and is not
  a member of either Companions service account. Do not add it to those service
  groups: service environment and registry files are group-readable by them.
- Production Companions runs rootless as UID 1004; canary runs rootless as UID
  1003. Their root-owned Quadlet sources are in
  `/etc/containers/systemd/users/{1004,1003}/`. Production data and identity
  mounts are `/var/lib/platform/companions/data` and
  `/etc/platform/services/companions/identity.md`; canary uses separate
  `/var/lib/platform/companions-canary/data` and canary identity paths. MCP
  OAuth state is separately mounted per environment. Published backend/MCP
  ports are loopback-only (production 8000/8080; canary 18000/18080).
- Rootless `companions-deployer.service` and
  `companions-canary-deployer.service` run
  `/usr/local/libexec/platform/service_deployer.py` under the corresponding
  service users. The helper is root-owned, mode 0755. Its root-owned policies
  allow only `ghcr.io/andresmejiaro/companions-platform` pinned to a SHA-256
  digest and identify separate Unix sockets:
  `/run/platform-services/companions/deploy.sock` and
  `/run/platform-services/companions-canary/deploy.sock`.
- The existing deployer validates service, repository, digest, and request
  fields; pulls and verifies the image; exercises a disposable synthetic
  backend/MCP stack; restarts only that service's Quadlet units; verifies live
  health and MCP authentication/origin behavior; and automatically restores
  the previous image on failed live verification. It does not expose an
  operation for arbitrary shell, Podman, Docker, or systemd commands.
- Other observed Docker-managed services include Life, Vesper, Forum, Jarvis,
  and the export browser. Their deployment is not included in the proposed
  first allowlist. Docker daemon control is explicitly excluded.
- The Companions containers were reported `unhealthy` by rootless `podman ps`
  during inspection, although their corresponding user-systemd units were
  active. Direct read-only HTTP checks of production backend/MCP health at
  `127.0.0.1:8000/health` and `127.0.0.1:8080/health`, and canary health at
  `127.0.0.1:18000/health` and `127.0.0.1:18080/health`, each returned HTTP
  200. Docker-managed Life, Vesper, and Forum containers were reported healthy.
  No service was restarted or modified. Resolve the Podman health-status
  discrepancy and record the pre-deploy baseline before attempting a release.
- The current execution host is named `companions`. Its SSH configuration has
  no Yoga host entry and `yoga` does not resolve from this environment. The
  installed Codex and AGY homes visible here therefore cannot be asserted to
  be Yoga's homes.

## Proposed change (not installed)

1. On Yoga, create one dedicated Ed25519 deployment key, separate from the
   root key, and one shared `vps-deploy` skill implementation. Expose that same
   implementation through Codex and AGY's user skill directories using
   symlinks; keep skill files free of credentials.
2. On the VPS, add a locked, non-sudo `vps-deploy` SSH identity with only the
   dedicated public key. Restrict that key with `restrict` and a forced
   command. The forced command must reject SSH command strings, PTY, forwarding,
   malformed/oversized JSON, unknown fields, unknown operations, and services
   outside the explicit allowlist.
3. Have a small root-owned gateway validate `inspect` and `release` requests,
   then broker only a bounded JSON request to the existing service-specific
   Unix socket. If root is needed to reach the socket, grant the SSH identity
   only a fixed gateway entry point; do not grant general sudo or group access
   to service secrets. Preserve the rootless deployer's digest pinning,
   synthetic validation, health checks, and automatic rollback.
4. Initially expose inspection and canary release only. Add production
   promotion only with a skill-level explicit human authorization step; never
   include database mutation or migration operations. Keep Docker-managed
   services out of scope until separately inspected and given service-specific
   policies.
5. Verify the new key and gateway from Yoga without root SSH: inspect,
   rejected unauthorized service/operation, shell denial, and a harmless
   isolated canary release with health and rollback evidence. Confirm
   production remains healthy and the existing root key's bytes remain
   unchanged. Do not deploy the Companions relay during these checks.

## Gate before installation

Yoga is not reachable or discoverable as `yoga` from this execution
environment, so the dedicated key cannot be installed on Yoga and Codex/AGY
skill discovery cannot be verified here. Production Companions also has a
pre-existing unhealthy container status. Resolve the Yoga access path and
diagnose production health before changing VPS state. The proposed change
above is a record of intended scope, not evidence of installation or a claim
that non-root deployment works.
