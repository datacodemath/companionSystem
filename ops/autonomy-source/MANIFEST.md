# Autonomy V1 production source manifest

Inventory taken on 2026-12-14 from Yoga systemd and the VPS gateway release, rootless Podman and installed file hashes. The consolidation branch records the deployed composition without changing any service or advancing a production branch.

| Host and component | Private GitHub repository | Branch containing the revision | Full commit SHA |
| --- | --- | --- | --- |
| Yoga agent and coordinator | datacodemath/task-system | work/autonomy-pinned-checkout | `b56967c4cd6c556d62c89ec33b81ef9e6ab4ff54` |
| Yoga trusted Codex executor and private broker socket | datacodemath/task-system | work/autonomy-native-delegation | `d6a4d3e0e5c72545039594460df25e1ffe78fc6d` |
| Yoga Hatchet credential renewal | datacodemath/task-system | work/hatchet-credential-renewal | `3bb3ed4110145415ff2a35692b4f5aa9bbe7505a` |
| Yoga metadata bridge | datacodemath/task-system | codex/autonomy-v1-executor | `b6122b312c3cc9bdc3bdc6dd985850b2a600d2f9` |
| Yoga host lease broker and VPS bundled executor source and Hatchet REST TLS front | datacodemath/task-system | fix/native-attempt-numbering | `7811bfb547d31107c18544e1ae66ffbf7e0b6191` |
| VPS gateway release receipt | datacodemath/companions-platform-private | fix/autonomy-failed-child | `feba7631a7c64b04c43c7349c033049debbcfae1` |
| VPS gateway OAuth source overlay | datacodemath/companions-platform-private | fix/native-attempt-numbering | `f1bd81099661a519d5d93f387d70a24fa7c29138` |
| VPS assembled gateway source including the overlay | datacodemath/companions-platform-private | release/autonomy-v1-source-20261214 | `172ce2015b1967a27d6ce17dca28a8063ae9cba2` |
| VPS Hatchet/Postgres foundation and Yoga tunnel/metadata unit definitions | datacodemath/companions-platform-private | work/autonomy-v1-hatchet-foundation | `4fb09325033f3287e0bb2ffe3c6f206bf49e375c` |

The previous VPS gateway activation was `02e12d8107768287b7a6847bc681e899f6c86ada` on `fix/autonomy-cancel-before-route`. Its successor inherited a local OAuth overlay from that release directory. The consolidated gateway applies only the identical deployed `profile_os/autonomy_runtime.py` blob to the failed-child revision. Its SHA-256 is `91bd4c32b0adf6fb5de96226e26e69c278fe5b7741162c9b734835832053947b`. The branch leaves the production receipt and prior rollback reference intact. `vps/gateway.sha256` records all 144 deployed gateway files under `profile_os` and `ops`. All 229 VPS bundled task-system files matched the pinned GitHub commit by SHA-256.

The installed VPS backup helper matches the earlier blob at `8443e79b2a5c1b184be2b539720998b2e9bb42ed`. The exact installed copy is included in `vps/backup_restore.py`. The other inspected VPS maintenance scripts, TLS front and gateway, Hatchet and PostgreSQL units match the branches listed above. The inspected Yoga service checkouts were clean. Active unit overrides and the GitHub App adapter existed outside those Git worktrees. This directory captures their source plus the pinned worker, executor, credential-renewal and gateway cutover scripts in `cutover/`. Those scripts preserve the historical preconditions and host paths for audit. Use the clean staging command below to reconstruct the current gateway source.

## Reconstruct the source

Authenticate to the two private repositories, clone each to a fresh directory, and fetch the branch refs in the table. Use detached checkouts at the full SHA for each role even when branch tips differ. In the platform repository, check out `release/autonomy-v1-source-20261214` for this bundle.

```sh
companions-platform-private/ops/autonomy-source/stage-vps-release.sh \
  companions-platform-private task-system ./vps-release
```

The staging command verifies the live gateway file hashes and writes the pinned VPS executor tree. The staged `app/ops/autonomy-pilot/requirements.lock` pins the gateway dependencies on Python 3.14.4. Use `yoga/requirements.lock` for the Yoga worker and executor on Python 3.14.4, and install the vendored `task-system-executor` from the pinned task-system tree. The Yoga role paths in `yoga/units/` are installed references. Map them to detached checkouts, isolated virtual environments and provisioned files on the destination. Install the socket and proxy unit from the trusted executor pin and the renewal units and drain drop-in from the renewal pin. Reuse the metadata and SSH tunnel units and database bootstrap tooling from the foundation pin. Use the source and build definitions beside the task-system executor and its vendored boundary code.

## External provisioning inputs

- Linux x86-64 hosts with Python 3.14.4, systemd user managers, rootless Podman and delegated cgroup v2. Create the VPS service identity, private rootless network and separate PostgreSQL databases and roles from the foundation runbook. Images observed on the VPS are Hatchet Lite `ghcr.io/hatchet-dev/hatchet/hatchet-lite@sha256:81ae82598faa8bb14ce01e6fa18d26b156eff8e427dd88b4063dded28028f7fc` and PostgreSQL `docker.io/library/postgres@sha256:86e0b703649d7a792bd9243ee28afc9d8f7c6b2b5638077c9d6882d4d472bbfd`.
- Yoga needs the full Codex standalone distribution `0.174.0-x86_64-unknown-linux-musl`, including its sidecars and resources. The trusted executor used local image config ID `sha256:d497f3e5689c500c07dd6c13dee73cd21ed4da604e09ecd99059843c09ab8cd6`. Provision the corresponding Python base as described by task-system's pinned executor Containerfile. The image config ID is distinct from the registry manifest digest.
- Provision private TLS certificates and a CA for Hatchet and gateway endpoints, the SSH transport account, its key and pinned known-host entry, OAuth client registration and any ingress routing. Use the gateway env template from the gateway checkout and the worker templates here. Replace the deployed tenant, account, endpoint and filesystem identifiers when configuring a separate installation.
- Provision separate Hatchet issuer, worker and gateway identities, authorized routes and projects, database credentials, metadata bridge credentials, Codex provider login, and the repository-scoped GitHub App installation and signer. The App helper source is included in `github-app/`. Keep its key in the provisioned private path or set `GITHUB_APP_PRIVATE_KEY`.
- Project repository grants and task target revisions are admission inputs. The Yoga worker configuration can target `datacodemath/task-system` and `datacodemath/hilo-dev-site` (Yoga baseline `main` at `0c7ec87fa5472610d7389f22c4002c41b47d614a`); these workspaces are fetched at admitted revisions. Provider state, signing material, databases, receipts, backups and other existing runtime records require independent provisioning or an authorized restore.

The VPS operator ingress is an installed Caddy route. `vps/autonomy.Caddyfile.example` captures the public path matcher and peer verification settings. The adjacent env templates supply the operator OAuth, PostgreSQL and metadata client key names. Hatchet's generated `server.yaml` and `database.yaml` contain signing keys and seed credentials. Generate them with the pinned Hatchet release during provisioning and apply the foundation's database, message queue and TLS settings. Preserve those private files through the separate recovery process if restoring the existing tenant.

The source inventory observed the Yoga coordinator in systemd's deactivating state with its Hatchet drain override installed. The manifest records the configured coordinator revision and does not establish current coordinator health.
