# Own-status broker scope and release pins

Worker capabilities can now be irreversibly narrowed to `own_status` while
their attempt is prepared and before provider start. The MCP broker permits
only `get_run_status` for the authenticated run while that scope is active.
Reissuing the same turn capability preserves the narrower scope. Existing
turn capabilities default to `turn` and keep their current behavior.

The authenticated worker RPC `get_release_pins(run_id)` reads only the
installed release's `release.json`, derived from the resolved gateway module
path. It returns validated 40-character gateway and task commits, and fails
closed if the manifest is missing or malformed. The returned pins contain no
credentials or configurable paths.

Deployment must explicitly grant the existing agent worker binding both
`restrict_turn_capability` and `get_release_pins` in
`AUTONOMY_WORKER_GRANTS_JSON`. Source allowlisting does not change persisted
worker grants. The task agent should perform the pin check after qualification
and before provider start, and apply the restriction before any provider call
when fixed read-only diagnostic mode is enabled.

Focused local verification:

```bash
python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py \
  --snapshot-handoff tests/test_autonomy_store.py tests/test_autonomy_worker_http.py \
  -k 'worker_can_irreversibly_restrict or new_broker_scope_defaults or release_pin or real_turn_broker_role_gates_project_reads_checkpoint_and_child_spawn'
```

This delivery is source and test evidence only; it does not change grants,
deploy a release, or claim provider qualification.
