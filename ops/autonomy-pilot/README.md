# Isolated Autonomy V1 gateway package

This package prepares the private gateway for loopback HTTPS `127.0.0.1:30889`. It does not configure DNS, Caddy, public firewall rules, a provider login, or a production database. The operator MCP, turn broker MCP, and worker RPC are mounted on one FastAPI app and share one `PostgresAutonomyService`; the schedule admission worker is a separate one-slot, provider-free Hatchet process.

## Release inputs

Build a versioned release directory from the private platform repository at the reviewed gateway commit. Include `profile_os/`, this directory, the pinned Task System source checkout selected by the release record, and its `vendor/task-system-executor/` tree. Configure `AUTONOMY_EXECUTOR_SOURCE` to the Task System root. Record both repository full SHAs and the `requirements.lock` digest in the release manifest. Install into a dedicated Python 3.14 virtual environment from this exact lock, then run `pip check` and the repository's focused PostgreSQL, MCP, and Hatchet contract tests.

The gateway API uses Hatchet HTTPS at `https://127.0.0.1:28889`; Hatchet gRPC uses TLS at `127.0.0.1:27077`. The Yoga metadata closeout route is HTTPS at `127.0.0.1:30990`. These endpoints are reachable through dedicated private tunnels. Gateway TLS leaf files, private CA roots, database role credentials, Hatchet credentials, operator tokens, and the closeout token are mounted/provisioned separately; none belongs in this repository. Do not mount a CA private key or provider account home.

## Provisioning order

1. Prepare a new isolated PostgreSQL database and `autonomy_app` role. Mount the owner URL only in a one-shot bootstrap environment with restrictive permissions; run `python -m profile_os.autonomy_pilot bootstrap-schema`, then remove the owner URL from the host environment. Start long-running processes with the app role only.
2. Use the existing Companions Projects workflow against the new isolated registry to create, approve, and activate one exclusive AT-TRACE project. Seed its approved objective and exact membership grants. Read back the active project ID before seeding Autonomy's project row. Do not write to the production project registry or OAuth store.
3. Generate distinct operator and observer principals and tokens in the isolated auth registry. The operator gets submit/spawn/read/metrics/checkpoint/schedule/cancel. The observer gets read/metrics only. Generate a separate Yoga worker principal/token, limited to its one worker binding, the pilot environment/project, and its explicit RPC operations. Use the manifest as a checklist; never paste tokens into source control.
4. Populate a protected `gateway.env` from the example. Confirm the role map is admin-seeded from the approved public profile catalog: Trace conversation; Rook and Noctámbulo conversation when approved scene leads; Cobre, Rita, and Faro editor; every other approved real profile actor. Do not include system notifier or tool probe profiles. Role mode is trusted project policy, never a TaskInput field.
5. Run `python -m profile_os.autonomy_pilot seed-project` once with the dedicated app DB role, isolated profile registry path, actual public catalog snapshot and distinct new operator/observer principals. This uses canonical `Projects.propose_create`, `approve_create`, membership joins, and a schema-checked active objective record before seeding the Postgres project. Read the resulting project ID from the command's JSON output and add that ID to the protected `gateway.env` and worker grant. The 21 public catalog profiles are identity anchors only with empty prompt files; actual prompt hydration always comes from the live authorized Companions MCP.
6. Install the gateway with `/var/lib/autonomy-v1/secrets/gateway-app.env` plus the separate protected Yoga metadata EnvironmentFile at `/var/lib/autonomy-v1/secrets/yoga-metadata-client.env`. Install the provider-free native schedule admission process with `/var/lib/autonomy-v1/secrets/schedule-worker.env`; it receives only the app database URL and Hatchet transport credentials. Start `autonomy-v1-schedule-entry.service` and `autonomy-v1-gateway.service`. Verify both are healthy, the CA-signed CA:false server leaf has `serverAuth` and an IP SAN for `127.0.0.1`, TLS chain/hostname checks pass, and the listener is loopback-only. Confirm one `tools/list` page includes `submit_task`, `spawn_subtask`, `get_run_status`, `list_runs`, `get_result`, `schedule_task`, and `get_metrics`. After a provider-free fixture worker is installed, populate the separate workstation `smoke.env` and run `python ops/autonomy-pilot/smoke_no_provider.py`: it submits once, closes the submitting transport, polls through the read-only observer, and checks for a durable terminal output and receipt digest. This smoke is not AT-TRACE evidence.
7. Keep admission disabled for live provider execution until independent Rita review, native Hatchet qualification, private worker containment, DB restore, stage isolation, and AT-TRACE preflight are complete. No historical task output qualifies the new route.

## Q1 native trigger ACK fault

For a separately authorized Q1 run, set `AUTONOMY_PILOT_NATIVE_ACK_FAULT_FILE` only in the private gateway environment. Leave it unset for normal operation. Use an absolute path to a fresh gateway-owned `0600` JSON file inside an existing gateway-owned `0700` directory with no symlink components. The file has exactly four fields, `schema_version` set to `1`, `project_id` and `task_id` set to the canonical orchestration fixture project and the preallocated Q1 node A UUIDs, and `expires_at` set to a UTC timestamp ending in `Z` within the next 15 minutes. Keep unrelated pilot admission quiescent for the fixture window.

The gateway checks the active pilot project’s original canonical seed and the admitted Q1 root task before using the fault. The adapter starts the native root, syncs the private `<stem>.used.json` proof with the opaque native run ID, and raises at the trigger ACK boundary. An unused expired config stops injecting the fault. For a used config, keep the proof and config together, including after expiry. Retain the proof as qualification evidence and verify the actual native identity and logical binding through the normal recovery path. Remove the environment setting when the fixture window ends.

Use exactly one isolated gateway process for this fixture. The hook serializes matching calls within that process. If the gateway exits after the engine accepts the start and before the proof is durable, use the normal ambiguous-start reconciliation and preserve the original outbox record.

## Rollback

Stop both gateway units, retain the database and receipts for review, switch `/opt/autonomy/current` to the last reviewed release, and restart only after the release's app-role schema compatibility check. If data migration is the cause, restore the isolated database into a new isolated database name and validate artifact/receipt hashes before switching. Never roll back by pointing this service at a production database or reusing rotated credentials.

## Files

- `requirements.lock`: exact tested Python package versions, including Hatchet SDK 1.46.0.
- `gateway.env.example`: secret key names and non-secret endpoint defaults only.
- `bootstrap-owner.env.example`: separate one-shot migration credential slot.
- `operator-auth-seed.example.json`: role/grant manifest without credential values.
- `smoke.env.example` and `smoke_no_provider.py`: two-principal disconnect/readback fixture setup and client.
- `schedule-worker.env.example`: minimum credentials for provider-free native schedule admission.
- `autonomy-v1-gateway.service` and `autonomy-v1-schedule-entry.service`: dedicated service templates.
- `companions-public-catalog-20261202.json`: public profile identity catalog only; actual prompt hydration remains live through the authorized Companions MCP.
