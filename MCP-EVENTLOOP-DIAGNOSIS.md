# Isolated autonomy MCP event-loop diagnosis

## Finding

The deployed gateway source at base `87cf7f72b836074859c0d48d65f6b4c6db0410ef`
handled non-staging MCP POSTs by calling `_handle_rpc` directly inside the async
route (`profile_os/mcp_server.py`, `mcp_endpoint`). In autonomy-only and
autonomy-broker-only mode, that reaches synchronous `AutonomyMCPGateway.call`
and the synchronous autonomy service. `get_run_status` performs database and
native-session inspection synchronously (`profile_os/autonomy_mcp.py` and
`profile_os/autonomy_store.py`). While it waits, the ASGI event loop cannot
service another request, including the worker stop probe. The broker-only
fallback also authenticated turn tokens through synchronous service I/O in the
async route.

The existing staging branch already uses Starlette `run_in_threadpool`, and
the worker HTTP service uses the same pattern for synchronous service methods.
The fix follows that established path for isolated autonomy routes and the
broker token lookup. Ordinary Companions and staging dispatch behavior are
unchanged. No stop timeout or stop-fence behavior changed.

## Evidence and limits

The preserved synthetic Q2 attempt04 artifacts record a native failure and an
`ExecutionStopped` raised by the runtime stop-control check while it waited for
the authorization probe fixture. The root's readback reports the auth root
started at 10:10:02Z, the session observation and `started.json` around
10:10:08Z, and the probe request only around 10:10:10–11Z. The attempt ended
uncertain with `native_failure_cleanup_unknown`. These events are consistent
with an unresponsive stop-probe request during synchronous MCP work, but the
preserved fixture logs do not include request-level server timing, so they do
not by themselves prove the historical event loop was blocked at that exact
moment.

The synthetic regression holds the actual `AutonomyMCPGateway` service's
`get_run_status` call and checks that `/health` is served before releasing it.
Against the exact base handler, both autonomy-only and broker-only cases fail
with the health request timing out. With the offload change, both pass. A
separate synthetic test holds broker token authentication and confirms health
remains responsive. Tests use FastAPI's standard `TestClient`; no provider,
worker, gateway service, credentials, or permit is used.

## Validation

Baseline red command:

```text
PYTHONPATH=. AUTONOMY_TASK_MODELS=/home/agent/work/task-system-autonomy-executor/io_models.py PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/agent/work/autonomy-v1-foundation/metrics-venv/bin/python -m pytest -q --confcutdir=tests tests/test_autonomy_mcp_eventloop.py -k isolated_autonomy_rpc
```

Result on the exact base handler: `2 failed`; both failed because the health
request timed out while synthetic `get_run_status` was held.

Green command:

```text
PYTHONPATH=. AUTONOMY_TASK_MODELS=/home/agent/work/task-system-autonomy-executor/io_models.py PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /home/agent/work/autonomy-v1-foundation/metrics-venv/bin/python -m pytest -q --confcutdir=tests tests/test_autonomy_mcp_eventloop.py
```

Result after the change: `3 passed`. `git diff --check` also passed. The test
environment emitted one Starlette/httpx deprecation warning.
