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

The offline qualification uses a synthetic controller. A live controller,
host filesystem transport, systemd enablement variants, TLS and application
admission/drain probes require independent implementation and qualification
before integration. The transaction does not assemble releases or run database
migrations. Stage and verify those prerequisites before authorizing a cutover.

Run the isolated tests from the repository root with
`python3 -m unittest discover -s tests -p test_coordinated_cutover.py -v`.
