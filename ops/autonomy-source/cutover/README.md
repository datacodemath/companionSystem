# Coordinated cutover

The three gateway, worker and executor entry points now run the same transaction.
They require `--manifest FILE --controller PATH --state-dir DIRECTORY`. The
historical single-host positional invocations are replaced by this interface.
Run one invocation from the coordination host. Use the same operator-owned
0700 state directory for every invocation and hold the deployment system's
exclusive maintenance window across both hosts. The file lock serializes
invocations sharing that directory.

The manifest is supplied from independently verified release evidence. It
contains these fields.

- `gateway_link` is the installed symlink. The existing target must resolve
  to the previous gateway checkout.
- `previous` and `candidate` each contain `gateway`, `worker`, `executor`
  and `vps_dependency` records with an absolute checkout `path`, full commit
  `pin` and exact `ref` under `refs/remotes/`. Use clean staged checkouts,
  including no ignored files. Provision and verify the remote-tracking refs
  separately before the maintenance window. The transaction performs no fetch.
- `files` contains `worker_env`, `agent_dropin`, `coordinator_dropin`,
  `executor_dropin`, `broker_service`, `broker_socket` and `broker_ca`.
  Each entry has an absolute installed `path`, `previous_sha256` (JSON null
  for verified absence), absolute `candidate_path`, and `candidate_sha256`.
  Installed paths must be accessible to the coordinator with canonical
  parent directories. The coordinator preserves prior mode and ownership.
  New env/drop-ins and CA default to 0600, new broker units to 0644.
- `broker_socket` gives the candidate's absolute `path`, numeric `uid`,
  `gid` and `mode` (384 for 0600).

The controller is an independently provisioned trusted executable. It receives
one operation as argv and a JSON payload on stdin, and returns JSON on stdout.
Commands must be synchronous and idempotent and complete within 60 seconds.
Successful actions return JSON true. Controller diagnostics may contain sensitive
data and are omitted from transaction output.

| Operation | Payload and result |
| --- | --- |
| `observe` | Returns `admission_open`, `units` and `broker_socket`. Entries for gateway, agent, coordinator, executor, broker_socket and broker_service contain boolean `active` and `enabled`. Inspect the actual socket path, owner, group and mode, or return null for verified absence. Reject unstable or unsupported service states. |
| `admission` | Boolean. Fence all entry points, or restore the original admission state. The fence must survive gateway restarts and coordinator loss. |
| `drain` | Null. Confirm fenced admission, empty dispatch and in-flight work, and no outstanding host or execution leases. |
| `active`, `enabled` | Object with `unit` and boolean `value`. Idempotently set the requested state. Enabling must not start a unit. Stopping the socket must wait for the listener to be removed. |
| `reload` | Null. Reload unit definitions on affected hosts. |
| `probe` | Map from the four role names to verified checkout paths. Verify actual gateway/worker/executor runtime paths and health, explicit VPS executor dependency, and broker service/socket wiring and peer identity where active. Verify inactive roles' configured paths and socket absence where applicable. Probe must preserve observed service and admission state. |

The transaction takes a private snapshot before fencing, drains before stopping
consumers, stops the socket before its service, and starts the gateway and
socket before the dependent executors and workers. A failed operation, including
an ambiguous acknowledgement, enters rollback. The original gate is restored
only after file, service, socket and runtime readback. An uncertain restore
keeps the gate fenced when the controller can confirm it, and leaves
`unresolved` in the state directory. A process loss also leaves that marker.
Inspect `unresolved/snapshot.json` and the protected file copies, confirm the
fence and reconcile both hosts before clearing the marker. Completed attempts
retain their private snapshots for operator-controlled retention.

## Real controller and scoped transport (`controller.py`, `transport.py`)

`controller.py` implements the coordinated controller protocol above using `transport.py` (`ScopedHostTransport`).
Invoke it via `AUTONOMY_CUTOVER_CONTROLLER_CONFIG=/abs/path/controller-config.json` (or `--config PATH`) and pass `controller.py` as `--controller` to `vps-gateway.py`, `yoga-workers.sh`, or `yoga-executor.sh`.

Key safety invariants enforced by `controller.py` and `transport.py`:
- **No generic remote shell**: every local or SSH invocation is an allowlisted argv list (`BatchMode=yes`, `StrictHostKeyChecking=yes`, explicit `UserKnownHostsFile`, `IdentitiesOnly=yes`, `ForwardAgent=no`, `ForwardX11=no`, `PermitLocalCommand=no`, `-T -n`).
- **Host identity verification**: both `vps` and `yoga` host identities are verified against `expected_host_id` before any readback or mutation.
- **Stale manifest protection**: `manifest_path` SHA-256 is verified against `manifest_sha256` on every operation; stale or tampered manifests fail closed.
- **Strict systemd state handling**: only `ActiveState` in `{active, inactive}` and `UnitFileState` in `{enabled, disabled}` are accepted; unstable (`activating`, `deactivating`, `failed`, `reloading`) or unsupported (`static`, `masked`, `indirect`, etc.) states fail closed. Enabling never passes `--now`. Stopping `broker_socket` waits until the filesystem socket is verified absent.
- **TLS peer identity**: gateway `/health` and broker TLS probes require a pinned `ca_file` and verify the peer certificate against `expected_peer_hostname`.

### Recorded product seam: gateway admission/drain API

As of base commit `723be68e4a9ab51b977380569f2307eab65f7731`, `profile_os/autonomy_runtime.py` exposes only `/health`, `/mcp`, and `/mcp/autonomy`; it does **not** implement a global maintenance admission-fence or drain HTTP endpoint.
`controller.py` does not invent an unsupported gateway API. Instead:
- Durable admission fencing is persisted atomically (`0600`, `fsync` + directory `fsync`) in `admission_fence_file`, surviving gateway restarts and coordinator loss.
- `drain` requires `admission_open == False` and runs every configured allowlisted `drain_probes` command (each must exit `0` and emit `{"idle": true}` — e.g., Host Lease Broker readiness and dispatch-idle checks).
- A separate product-scope repair is required before live cutover to wire the gateway/worker ingress paths to honor the durable admission fence (or expose an authenticated gateway maintenance-fence/drain API) and to bind live drain probes to PostgreSQL/Hatchet dispatch state and Host Lease Broker leases.

### Isolated operator rehearsal

Run both the coordinator fault-injection suite and the real-controller qualification suite from the repository root:

```bash
python3 -m unittest discover -s tests -p test_coordinated_cutover.py -v
python3 -m unittest discover -s tests -p test_cutover_controller_qualification.py -v
```

### Remaining live gates before any live cutover approval

1. Product admission-fence/drain seam: wire gateway/worker ingress to enforce the durable fence and bind live drain probes to real PostgreSQL/Hatchet in-flight runs and Host Lease Broker leases.
2. Live host qualification: verify actual SSH keys, `known_hosts`, `vps`/`yoga` host identities, real systemd unit files/drop-ins, and real TLS CA/peer certificates on the target hosts under an explicit maintenance window.
3. Database migration/restore gate and verified release-manifest pin assembly (handled outside the cutover transaction).

## Runtime maintenance adapter

This controller requires a fixed absolute `maintenance_command` argv prefix in
its protected configuration. Point it at the private gateway maintenance CLI
from the paired product branch. It replaces `admission_fence_file` and
`drain_probes`. The command returns a boolean admission state, integer
generation and boolean seal read from PostgreSQL. Drain and service mutation
also require fresh runtime idle evidence. A failed drain leaves the unresolved
snapshot and admission closed until the operator reconciles the blockers.

Reopening checks the verified release and requests the exact sealed generation.
The private command rechecks durable, native and lease evidence before it opens.
Keep the controller command and credentials under the controller owner's
authority. The legacy file-led controller cannot operate this runtime fence.
