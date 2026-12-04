# Q5 independent tested-branch handoff

Codex owns core integration; contributor owns Q5-specific harness, fixture, tests and delivery notes only. Canonical spec Q5 is authoritative. Gateway base79f6beca48c7ff6318a17dd7139b3266bfe9dd0d; Task base5224654208bf902cdbf361199f9b4ac877add3aa. Both branches handoff/autonomy-v1-q5-continuity. Do not edit core store/hatchet/MCP files, other worktrees, host/deploy/services or private credentials. No live task/provider/model/SSH execution. Local real PostgreSQL tests use existing trusted wrapper; never open local-pg.env or print DSNs.

Actual Q5 gate: root1 saves objective/checkpoint and exits; restart gateway+worker; independent newly submitted architect root2 retrieves exact prior version/receipt, assesses open question and spawns child from result; race expected_version writes, preserve both candidate artifacts, deny rejected member, backup/restore identical final digest. Component/unit/substitute evidence is distinct from canonical native acceptance. Existing Q4 strongest PG test demonstrates actual BoundRunner/AttemptLifecycle and trusted service worker principal injection without fixture_receipts_allowed bypass.

Qualified pins engine0.120.24, PG17.7, SDK1.46. No new infrastructure/controller or architecture changes. Root executes final native service/backup qualification. Deliver code+tests+exact commits+Q5-DELIVERY.md, not advice. No final operational pass claim from fixtures alone.

Root PG wrapper: python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py --q5-handoff EXPLICIT_TEST_FILES. It selects fixed sibling sources and supplies isolated disposable schema credentials internally. Task unit tests use .venv/bin/python -m pytest. Keep .venv symlinks untracked/excluded.
