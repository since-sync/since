# since_changes: build log

One entry per step: what was built, the tests that gate it, and the beta testers' findings and fixes.

## Step 1: the table, setup, the store, check-config

**Built**
- `internal/changes`: the names of what Since owns (`since.since_changes`, the `~since` bookkeeping rows and their documented JSON shapes), the `Store` and `WriteTx` contracts the feeder and pull are written against, and `SetupSQL`, the one place the Postgres DDL is written.
- `since setup -config F [-role R]`: prints the schema, table, four indexes, autovacuum settings, grants, seed rows and an explicit-list publication, idempotently, in one transaction. It never connects.
- Config section `changes`: `retentionDays` 90, `batchRows` 5000, `transactionSeconds` 30, `leaseSeconds` 15, `leaseRenewSeconds` 5, `retryAfterSeconds` 2, `localJournal` (path or `false`). Validated and in `schema.json`; only the lease values are used so far.
- `internal/connector/postgres/store.go`: the Postgres store. Every write transaction opens with the lease fence (`UPDATE ... WHERE owner = $1 AND expires > clock_timestamp()`), the position counter moves inside that transaction, Commit re-checks the lease, and all time is the database's. Each Acquire records a generation whose start is the counter plus one; `Vouch` answers `purged` or `restored`.
- check-config: the table, columns, indexes and grants are verified and block with a message naming `since setup`; the publication is checked against the configured tables (`FOR ALL TABLES`, extra tables and `since_changes` in it are warnings with the fix printed); references from one scope to rows of another are counted and reported as a warning.

**Tests that gate it**
- Setup SQL golden file and idempotence against a throwaway database.
- Store: handover after the writer is cut off (positions contiguous, the late commit fails with `ErrLeaseLost`), a stalled writer, an idle writer, one generation per acquisition, `Vouch` at and around the horizon and after the counter is set back, non-owner renew and begin, `applied_through` never moving back, no gap after a rollback, `ErrNotSetUp` for every method.
- check-config: each missing or wrong piece, each publication case, cross-scope counting and its skips.
- The e2e fixture now has the `since` schema and an explicit `since_pub`.

**Decisions during the build**
- The table check blocks from step 1 (serve depends on the table from step 3).
- Publication findings are warnings in step 1; `FOR ALL TABLES` becomes an error when the feeder lands (step 3).
- `Acquire` does not wait behind a running write transaction (1 s lock timeout, then `ok=false`); `Renew` and `Release` do wait.
- A write transaction sets `idle_in_transaction_session_timeout` to the lease length, so a hung writer with a live connection cannot block takeover.
- `Set` refuses the rows the store manages (`lease`, `position`, `applied_through`, generations).
- `Vouch` treats a position past its own generation's recorded range as `restored` (the stricter reading of design section 7).
- A write transaction holds the lease row for its whole duration, so a batch must finish within the lease (15 s) even though the transaction budget is 30 s; `Renew` from another connection waits behind it. Step 3 resolves this: either the feeder sizes batches to the lease, or `WriteTx` gains an in-transaction extend. For the panel.
- Test fixture: `hr.badges` has its own publication `since_hr_pub`, since one publication can list one schema's tables in `SetupSQL`. The e2e harness now puts its random slot inside an existing `feed` object; before, a config with its own `feed` key ran on the default slot name, which exists on the shared test server at an old position (a pre-existing harness bug, exposed here).

**For beta testers**: other databases on the shared server need `since setup` applied before `check-config` passes there.
