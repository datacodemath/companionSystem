# Commission E backend contract

Supersedes deployment ambiguity in dbc3da0; follows Rita targeted re-audit
266b8a4b-2e72-4584-bf95-39e7004cbe1d (2026-12-11).

## Ownership and deployment

VPS QueueRelayStore is the authoritative queue backend and persists queue
ownership, leases, bindings, snapshots and controls. AutonomyMCPGateway is the
authoritative autonomy backend. VPS Toolbox routes to those services; Yoga
Toolbox handles local executor operations. Commission D owns Toolbox registries,
routing, bindings, ports and deployment units. No Task System business-logic
bridge or independent Yoga queue backend is part of this contract.

The existing companion app already mounts /mcp/queue and all worker routes.
That is the preferred integration target for the existing VPS queue deployment,
including best-effort terminal companion-memory synchronization. The dedicated
create_queue_backend_app factory offers the same queue and worker protocol plus
/health, without companion MCP/OAuth registration endpoints or companion memory
synchronization. It is an alternative hosting option for the SAME authoritative
queue store, not permission to start a second state owner. A dedicated deployment
must reuse the authorized persistent queue DB and credentials, preserve worker
routing, and decide explicitly how companion memory synchronization is retained.
Do not switch the existing deployment merely to use this factory. The factory
honors queue_lease_seconds, queue_stale_seconds, queue_clock and injected stores.
It is an ASGI factory, with no chosen port or service unit in Commission E.

Autonomy is already hosted by create_isolated_gateway_app. Its /mcp/autonomy
operator HTTP endpoint calls AutonomyMCPGateway.call; /broker/mcp authenticates
persisted turn-capability tokens and supplies turn/run/session context. Do not
route broker-only operations through the operator HTTP contract. H1 remains
unchanged and the companion-native MCP catalogue remains 31 tools.

## Wire and security contract

POST /mcp/queue and POST /mcp/autonomy take a flat JSON object:
`{"tool":"list_jobs","limit":10}` or
`{"tool":"list_runs","project_id":"authorized-project"}`.
Success is the backend's JSON value, without an MCP envelope. Queue errors use
HTTP 400/401/403/404/409 and JSON error details; authentication may return the
existing plain error form. Toolbox must preserve backend HTTP failures.

Forward the original caller's Authorization Bearer value unchanged to the
matching backend. A shared backend service token cannot represent multiple
callers. Bind static queue tokens to an explicit owner and allowed routes;
OAuth issuer/audience/signing settings must agree with the backend verifier.
D must preserve the issuer's accepted audience rather than minting identity
from request arguments or arbitrary forwarded headers. Connector tokens that
resolve to `connector` intentionally identify only that single configured
principal; never use one as a universal proxy identity.

Queue ownership comes solely from the verified caller's principal_id. The
payload's companion/requester/executor fields are attribution labels, not proof
of identity and never authorization. Environment selection must be one of the
caller's granted routes with a configured worker. Queue controls additionally
require operator ownership and an enabled control route. Cross-owner reads are
404; worker tokens are forbidden on owner endpoints and owner tokens are
forbidden on worker endpoints. No X-Principal-Id or X-Requester header grants
access.

POST /queue/worker/{control,claim,ack,status,heartbeat,uncertain,reconcile}
uses the existing v1 JSON protocol. Credentials bind worker ID and queue route;
payloads cannot choose either. Both hosts install the same worker handler,
including origin checks, request/response limits, per-worker rate limits with
reserved control capacity, threadpool execution and lease/conflict semantics.

## Coordination

Commission D acknowledged this topology in its active coordination thread
01a2658e-8b94-7e30-a5ff-e7e18d6f8bfe: removing its bridge/tunnel, forwarding
original Authorization on VPS, keeping Yoga UDS-only, and leaving broker calls
direct to E. E does not edit D branches. Runtime integration and deployment
qualification remain separate from this source contract.
