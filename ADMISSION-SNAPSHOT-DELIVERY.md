# Admission snapshot pagination repair

`list_runs` now carries a PostgreSQL `pg_snapshot` in its signed continuation
cursor. Each run stores its immutable admission transaction ID in `xid8`.
Pages include runs visible in the captured snapshot and at or before the
database clock cutoff. Rows are fetched again on each page, so state and other
mutable projections remain current; queue counts are also freshly reconciled.

Schema bootstrap adds `autonomy_runs.admission_xid`, takes a table lock, and
backfills existing rows before making the column non-null with a
`pg_current_xact_id()` default. This is an idempotent native PostgreSQL
migration. Cursor payload version 2 intentionally rejects prior cursors; a
cursor signing key rotation has the same fail-closed effect. V2 signatures
also use a distinct HMAC domain, so older timestamp-only readers reject new
cursors rather than silently dropping the membership boundary on rollback.
A cursor can
continue only while its signing key is retained and the PostgreSQL snapshot
text remains valid for the server version. The snapshot is a visibility
boundary, not a long-lived transaction or a historical copy of row state.

Focused local PostgreSQL acceptance command:

```bash
python3 /home/agent/work/autonomy-v1-foundation/repo/ops/autonomy-v1/run_gateway_tests.py \
  --snapshot-handoff tests/test_autonomy_admission_snapshot.py
```

After this code lands in the canonical gateway, rerun the documented Q2 native
acceptance on that exact source and record its evidence. This change has not
been deployed and does not claim native acceptance.
