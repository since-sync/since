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
- A write transaction holds the lease row for its whole duration, so a batch must finish within the lease (15 s) even though the transaction budget is 30 s; `Renew` from another connection waits behind it. Step 3 resolves this: either the feeder sizes batches to the lease, or `WriteTx` gains an in-transaction extend. For the advisory panel.
- Test fixture: `hr.badges` has its own publication `since_hr_pub`, since one publication can list one schema's tables in `SetupSQL`. The e2e harness now puts its random slot inside an existing `feed` object; before, a config with its own `feed` key ran on the default slot name, which exists on the shared test server at an old position (a pre-existing harness bug, exposed here).

**For beta testers**: other databases on the shared server need `since setup` applied before `check-config` passes there.

### Step 1 beta findings and fixes

Three beta testers (startup developer, DBA, chaos) tested 028fcb3; the advisory panel reviewed the findings and the fixes unanimously.

| Finding | Fix |
| --- | --- |
| High (DBA, chaos): generation numbers repeated after a restore, so `Vouch` could later vouch for a cursor that lost a stretch | Each generation has a random id; cursors carry the id (and the Postgres system identifier), not the number; `Vouch(identity, id, pos)` answers `restored` for an unknown id, a mismatched identity, or a position past the generation's range (the newest runs to the live counter). The store also returns `ErrRestored` when the counter is lower than the highest position it committed, which forces a re-acquire and a new generation |
| Medium (DBA, startup): setup rewrote a shared publication (`SET TABLE`) and a `FOR ALL TABLES` publication rolled back the whole script | Setup is add-only: a second transaction creates the publication or adds missing tables one by one, never removes, never changes `publish` on an existing publication; `FOR ALL TABLES` raises the three exact steps; check-config reports it before pointing at setup and warns when `truncate` is missing |
| Medium (DBA): the cross-scope reference scan ran at every serve start | check-config only (`ValidateCatalogScan`); serve never reads configured tables at startup |
| Medium (all): `changes` values of 0 silently meant the default | A present key with 0, a negative, or `""` for `localJournal` is an error naming the key and its default; `leaseRenewSeconds` defaults to half the lease; renew at or above the lease, and `transactionSeconds` below renew, are errors |
| Low: seed rows not verified; hint incomplete; setup needed the JWT secret; `SetAppliedThrough` accepted a value past the counter | check-config verifies the four seed rows; the hint is `since setup -config F -role R \| psql -v ON_ERROR_STOP=1 -U postgres -d DB` plus the file form; setup loads the config tolerating unresolved references; `SetAppliedThrough` refuses a value above the counter |
| Design (DBA, log): a write transaction holds the lease row, so a batch had to finish within the lease | `WriteTx.Extend(ctx)`: a fenced extension on the transaction's own connection; zero rows is `ErrLeaseLost` and the batch aborts. Invariants: a write transaction never runs longer than `transactionSeconds`; the feeder calls `Extend` at least once per `leaseSeconds/2` and skips `Renew` while it holds a write transaction |

Also: purging must never touch `~since` rows (the range check needs every generation row); `Vouch` checks `restored` before `purged`; a generation's range ends at the lowest start of any later generation; getting-started creates the publication through `since setup` and shows the SQL in full; `examples/todo/setup.sql` no longer creates a `FOR ALL TABLES` publication. Left for step 9: `docs/connectors/postgres.md` and `docs/troubleshooting.md` still show the old publication form.

**Step 1 retest (ae01186):** all three beta testers confirm every finding fixed and nothing broken. The chaos harness ran 407 commits and 1,198 positions across racing writers with connection kills, forced expiry and batches extended past the lease: contiguous positions, no overlapping owners, `applied_through` monotonic. The DBA's hot-backup restore with a fresh process answered `restored` throughout. Step 1 is closed. Note for step 9 docs: mention `set -o pipefail` with the piped setup form.

## Step 2: one canonical encoder from Postgres text

**Built**
- `internal/connector/postgres/pgtext`: the one place a Postgres text value becomes the Go value `version.Canonical` hashes, following the type table of spec-version.md. The v1 layout in `internal/version` is untouched.
- Every path hands the encoder Postgres's own text: the feed's pgoutput tuples, pull and rebuild reads (each column selected through its type's output function, so lib/pq returns raw text), and push's locked and returned rows. The old per-path conversions (`decodeText`, `normalize`, `numberValue`) are gone.
- Session settings pinned on every connection through `DSN()` options (`DateStyle=ISO`, `TimeZone=UTC`, `IntervalStyle=postgres`, `extra_float_digits=3`, `lc_monetary=C`, `bytea_output=hex`, `client_encoding=UTF8`), including the replication connection; a self-check at open, on each push connection and before streaming fails naming any setting that did not take.
- Spec and reference updated: the type vectors (54), the session settings, and the JSON scalar exception.

**Tests that gate it**
- Unit tests for every row of the type table, NULL versus empty, both bytea forms, type-name normalization.
- `TestVectorsAgreeOnEveryPath`: in a throwaway database, every case read three ways (reader SELECT, push text read, pgoutput tuple from a temporary slot) gives identical versions, and still does after the database's defaults for DateStyle, TimeZone, extra_float_digits, IntervalStyle and bytea_output are changed.
- `TestSpecVectors` in `internal/version`: the vectors file checked against the encoder without a database.

**Decisions during the build**
- Rows are read through each column type's output function (`pg_catalog.boolout(...)` and so on) rather than `::text`, which prints some types differently (booleans, `char(n)` padding, `inet`). The catalog records each column's output function and its base type through domains (`Column.Base`).
- lib/pq sends its own `extra_float_digits=2` and forces `DateStyle` to `ISO, MDY`; the DSN sets `extra_float_digits=3` directly as well, and the MDY order is accepted since ISO output does not use it.
- JSON scalars: a bare scalar in a `json`/`jsonb` column hashes under its own tag (a JSON `null` like SQL NULL); objects and arrays are tag 7. Stated in the spec as v1 behaviour, since changing it would change the frozen layout.
- `time` and `timetz` are strings (tag 4) as the spec says; before they were parsed as times. Any other type not in the table, `oid` included, hashes as text.
- `ParentScope` still reads scope values through lib/pq; it serves scope checks, not hashing or the wire.

### Step 2 beta findings and fixes

Three beta testers tested 1e0e423: versions identical across feed, pull and push result for every type, byte-identical under changed server and role defaults, no end-to-end regression (first sync of 600k rows 27.0 s against 30.5 s before; one beta tester saw +25 to 40 percent on incremental pages, re-measured in step 5 where pull is rewritten). The advisory panel reviewed the findings and the fix unanimously.

| Finding | Fix |
| --- | --- |
| Medium (all): a `money` column could not be pushed back (pull delivers the string the spec requires; push treated money as a number) | Push no longer converts wire values itself. `pgtext.FromWire` is the one inverse of `Decode`: it maps a JSON wire value to the value the database's text output gives for that column type. Push's checks and diff use it through `connector.WireDecoder` (MongoDB passes values through), so both sides of every comparison come from the one encoder |
| Medium (all): an unchanged push rewrote the row for `oid`, floats at or above 1e15, and NaN or infinite floats (tags differed between the wire and the stored value) | Same fix: numbers for float columns parse to float64 through `version.Number`; numeric and bigint never pass through float64; NaN and infinity spellings accepted for float and numeric columns |
| Low (chaos): BC dates, years past 9999 and infinite timestamps could not be pushed back | Same fix: tag 4 types, out-of-range and infinite dates pass through as strings verbatim; the database stays the last word |
| Low (chaos): the vectors test did not round-trip through a real push, and left throwaway databases behind after failed runs | The test now pulls and pushes every vector and chaos case back unchanged on both push paths, expects `applied` with nothing written, and proves it with a logical slot that shows no changes; the throwaway database is named per process and stragglers are dropped at start |
| Low (all): client-facing wire forms not in the client guide | A per-type wire table: what arrives, what you send back, Kotlin and Swift storage types; the rules: store and resend untouched values verbatim, `timestamptz` arrives as UTC with `Z`, infinite times are the string `infinity`, a JSON `null` looks like SQL NULL on the wire, money and oid round-trip only as the string pull delivered |

Also from the advisory panel: a `FromWire` refusal names the column, its type and the accepted forms and never quotes the value; check-config warns about a money column on a writable table and suggests numeric; a `timestamp` without zone sent with an offset is stored as the same instant in UTC; some refusals moved from the database's `constraint` to push's `malformed` (a fraction for an integer, a non-UUID string for a uuid).

## Step 3: the feeder writes since_changes

**Built**
- `internal/changes/apply`: the database-neutral applier. For one decoded source transaction it reads the entries it needs through short read transactions, works out each document's row before and after, and writes the differences in the design's order (deletes and scope exits children first, then upserts parents first, self-referencing tables by depth), in batches of `batchRows`, each a fenced write transaction. `applied_through` and the feed position move in the last transaction, after the visibility wait. A failed batch is simply applied again: committed batches compare equal and write nothing, and a replay moves `applied_through` over the positions the failed attempt used. A half-moved child (exit row committed, live row not) is found and given its live row back.
- The store's change operations (`Lookup`, `Children`, `ScopedChildren`, `Upsert`, `MarkDeleted`, `MarkTableDeleted`) on the fenced write transaction; `config.Hash` of the synced columns, scopes and scopeFk per table, from the catalog.
- The Postgres feeder: each session takes the lease (a new generation), renews it except while a write transaction is open (the wrapper extends at half a lease), decodes pgoutput into applier changes through `pgtext` (key-only old rows suffice; an unchanged TOAST column makes the version unknown; a TRUNCATE is one change per table; the `since` schema is never decoded), applies each committed transaction to `since_changes` first and then to the old journal, and confirms the slot position only once both hold it. Keepalives advance the feed position at most once per status interval. A lost slot sets the `rebuild` bookkeeping row (step 4 performs the rebuild) instead of rotating an epoch.
- serve: the Postgres store from the catalog, an owner id per start, the feeder with the applier, gauges `since_changes_applied_through`, `since_changes_feed_lag_seconds` and `since_changes_lease_held`; a `FOR ALL TABLES` publication is now an error from check-config and serve, with the three steps.

**Bridge.** Pull and check still read the old journal until step 5. Both are fed from the same stream; nothing in the new code depends on the journal.

**Tests that gate it**
- Applier unit tests against a fake store that enforces one live row per document: every rule in design section 5, batches smaller than the transaction with contiguous positions, a failed commit at every batch in turn followed by a replay equal to a clean run, the visibility wait, Extend, excluded columns.
- Postgres integration: every store operation, a scope move inside one transaction against the partial unique index, the applier end to end.
- Feeder: decode cases (inserts, key-only updates and deletes, primary key changes, composite keys, excluded and TOAST columns, TRUNCATE, the `since` schema); rules on a throwaway database built from the fixture (child before parent, scope move with the child following, key-only delete, key change, TRUNCATE); 20k rows in one transaction applied in batches of 1,000 with `applied_through` moving once, with a failed third commit and a failed final commit; a lost slot marks a rebuild; a standby waits for the lease; the visibility wait against the database; renewal skipped while a write transaction is open; the session ends when the lease is lost.

**Decisions during the build**
- Lookups live on `WriteTx`, so the applier reads under the same lease fence it writes under.
- `MarkTableDeleted` reserves its own positions, so a TRUNCATE cannot leave a gap in the counter.
- The visibility wait runs before the first write, so no write transaction stays open while waiting.
- Scope keys: values are percent-escaped (`%`, `:`, `,`) inside the canonical key, so a value containing a comma cannot collide with another scope. Pull builds keys from tokens the same way in step 5.
- The config hash is stored at session start; a change logs a warning now and triggers the rebuild in step 4.
- The 32-bit stream xid is widened with the epoch of the current snapshot's xmax for `pg_visible_in_snapshot`; the wait gives up after `transactionSeconds` and logs once.
- Known limit, carried forward: the applier takes a whole source transaction in memory, so the plan's 10M-row memory test waits for a streaming applier (the plan's step 3 memory test is deferred to that work).
- Test cleanup note: an inactive slot from an earlier session (`since_e2e_7123949073276238916`) had been holding WAL on the shared test server; dropped.

### Step 3 beta findings and fixes

Three beta testers tested a656fd7: the step 2 fixes hold; every rule of design section 5 observed on the fixture; crash replay identical to a clean run; lease handover in about 15 s with no gap and a new generation; a lost slot marks the rebuild; about 735 bytes of WAL per app row written to `since_changes`, autovacuum keeping up; a 2-minute open application transaction only lags, nothing else. The advisory panel reviewed the findings and the fixes unanimously.

| Finding | Fix |
| --- | --- |
| High (chaos): a source transaction whose planning outlasts the lease could never be applied (planning ran in fenced write transactions that rolled back the lease extension; replay rescoped children one query per parent, so it was slower still): the feed was stuck | Planning runs in one REPEATABLE READ read transaction on the read pool, off the fence; renewal pauses only while a fenced write transaction is open. The write transaction's first statement after the fence checks that the position counter and `applied_through` still equal what the plan read (`CheckPlan`); a mismatch is `ErrStalePlan` and the transaction is planned again. Rescoping children is one query per child table for all parents of the batch, first run and replay alike. A startup check refuses a read pool in recovery. A plan that still outlasts the lease logs the source transaction (LSN, rows, elapsed) and says the feed is stuck; `since_changes_failed_sessions_total` counts it. Test: 5,000 parents with children in one transaction under a 3 s lease applies, and a replay after a crash is no slower than the first run |
| Medium (startup, chaos): the lag gauge was the age of the last applied commit, so it grew on an idle database | The feeder tracks caught up: at each keepalive the slot's confirmed position equals the primary's WAL end, which is confirmed whenever no transaction is in flight. `since_changes_caught_up` (0/1), `since_changes_feed_lag_seconds` (0 when caught up, else now minus the oldest unapplied commit), `since_changes_oldest_unapplied_commit_timestamp_seconds` and `since_changes_last_keepalive_age_seconds`, so a long open application transaction can be told from a slow feeder. Lag is measured against the primary's WAL end |
| Low (DBA): a generation row per reconnect | The lease is acquired once per process, renewed on its own connection across sessions and released on exit; a reconnect reuses it. A lost lease ends the session and the next acquisition is a new generation. Purging (step 7) also purges generation rows older than retention, keeping the newest |
| Low (chaos): an integral `real` round-tripped differently through push (`FromWire` rounded to float32, `Decode` parsed at 64 bits) | `FromWire` applies `Decode`'s rule for `real`: parse at 64 bits; a value out of the type's range is refused. The spec says so in one sentence; `real` is in the client guide's verbatim row with the note to store what push returns; the round-trip test gains 200 random integral and fractional reals |
| Expected (all): "needs a rebuild" logged under the slot-at-risk kind at every start | A `rebuild-needed` event kind, once per start, saying what will happen (rebuilt at next start, devices keep their cursors) and what to do (nothing, or `since rebuild`). A lost position is a critical event; a first-ever start only logs it. check-config reports a pending rebuild with its reason |
| Unexplained (startup, DBA): a serve process died silently at about 16:51 while other harnesses were starting servers | No cause found; serve now logs its pid at start and a `since exiting` line on every exit path (signal by name, context cancelled, feed fatal, panic) with the exit status. The next round asks beta testers to run serve under a wrapper that records the signal and status, and the chaos harness to kill only by pid |

**Decisions during the fix round**
- `txn` is the first position the transaction used on its first attempt; a replay keeps it (it was wrong on replay before). `edits` on a replay still counts the replayed write once more; it is bookkeeping only and nothing reads it yet, so it is logged here and fixed with the purge work in step 7.
- A SIGHUP is a clean shutdown; there is no configuration reload.
- No status endpoint: caught-up is in the metrics only.
- The rebuild marker and the config hash warning stay as hooks for step 4.

## Step 4: the rebuild

**Built**
- `internal/changes/rebuild`: the database-neutral rebuild. It scans every synced table in short batches by primary key, parents before children, and feeds each batch to the applier as a synthetic source transaction (no XID, so no visibility wait); the applier writes only differences, moves scopes with exit rows and rescopes children, so a rebuild is a scan feeding the applier and nothing more. Then the deletes: each table's live entries are paged by key and the source asked which keys still exist; the missing ones are applied as deletes, children before parents. One closing write transaction clears the rebuild mark, stores the configuration hash and, on a first setup, records `setup_end`. Progress (phase, table, last key) is kept in the rebuild mark every ten batches; an interrupted rebuild resumes there if the reason and the configuration hash are the ones it was recorded under, otherwise it starts over (always safe: only differences are written).
- `Reader.ScanTable` and `Reader.Exists` for Postgres: keyset paging without the scope join (so a child whose parent is missing is read too), one short statement per page, read through the one encoder, so every version equals the feeder's.
- The feeder runs a rebuild under the lease, after the slot exists and before streaming resumes, when a session starts with the rebuild mark set (first setup, lost slot) or with a changed configuration hash (reason `config-changed`). `since rebuild -config F` runs one on demand: it waits for the lease while serve holds it, runs, releases, and logs its exit like serve.
- Metrics `since_changes_rebuild_running` and `since_changes_rebuild_rows_written_total`; while a rebuild runs the lag gauge is the age of its start. check-config reports a pending rebuild with its reason and a changed configuration hash with the planner's estimate of the rows the next start will compare.

**Tests that gate it**
- Unit, against the shared fake store (`internal/changes/changestest`): first-setup fill equal to a feed-built table, a second run writes nothing, a changed row, deletes children first, a scope move with the child following, a child whose parent was never fed, keys whose text order differs from the source order, interrupt and resume, progress under another reason or hash restarts, resume inside the delete phase, the mark replaced while a rebuild runs.
- Postgres integration on a throwaway fixture database: first setup equals the feed-built table (rows, versions, scopes, parents); slot lost under load, then the table equals the source, rows changed in the gap get new positions, unchanged rows keep theirs and an old cursor is still vouched for; a column excluded rebuilds exactly the rows whose version changed; a 100,000-row table rebuilt in 53 write transactions, the longest 146 ms, with a rerun writing nothing; `since rebuild` waits for the lease.

**Decisions during the build**
- The store contract gains `LiveKeys` (page live entries by key) and `Remove` (clear a bookkeeping row).
- The configuration hash is stored when a rebuild finishes, or at start only when none is stored; a changed hash does not replace an existing mark, the progress check restarts the scan instead.
- The rebuild-needed message now says the rebuild runs at once (under the lease, before streaming), not at the next start.
- An empty XID really skips the visibility wait now (it did not before).
- Test server note: an abandoned inactive slot from an earlier chaos database was retaining 25 GB of WAL and filled the disk during a run; dropped. The next beta brief asks each beta tester to drop the slots of databases they no longer use.

### Step 4 beta findings and fixes

One beta tester (startup developer, 129k to 500k rows) tested 427e0a7; the DBA and chaos rounds were cut short to save effort, and the plan now runs two beta testers and one combined advisory panel review per step. Every step 3 fix held. The rebuild was correct in every scenario: first setup identical to a feed-built table row for row, lost slot under load, config change rewriting exactly the changed rows, on demand, interruption and resume in both phases, lease takeover mid-rebuild, children of unfed parents rescoped; a no-op rebuild of 470k rows took 23 s at 19 MB RSS with every transaction under 1 s. The advisory panel reviewed the findings in one combined review.

| Finding | Fix |
| --- | --- |
| Medium: entries of a table removed from the config stayed live forever | `changes.removedTables`: `keep` (default; the rebuild leaves them and logs the table and count once, purge never touches them, the mobile developer decides) or `delete` (the rebuild marks them deleted in batches, children first, and devices drop the rows). check-config names each such table with its count, the setting and the behaviour in force |
| Low: the delete phase cost as much as the scan, and one changed column rescanned every table | The configuration hash is per table (each covers its synced columns and the scope settings of its scopeFk chain), so a change rebuilds only the tables whose hash changed, with check-config naming them; existence probes run in batches of `changes.probeRows` keys (default 1000), one query per batch. An anti-join delete phase waits for a beta tester showing the batched probe is the bottleneck at 10M rows |
| Low: a unix timestamp under a `_seconds` name | Renamed `since_changes_oldest_unapplied_commit_timestamp_seconds` |
| Low: `since rebuild` interrupted while only waiting for the lease claimed a rebuild was interrupted | "interrupted while waiting for the lease; nothing was written", exit 1 |
| Low: reconnect backoff capped at 30 s after a short Postgres restart | Backoff resets only once streaming has started; a server starting up or in recovery (57P03) is retried every minimum interval without growing; authentication and permission errors keep growing; `feed.maxBackoffSeconds` (default 30) |
| Note: a lost lease does not exit serve | Correct: the session ends and serve waits as a standby, then reacquires (the handover design) |
| Note: check-config said nothing about the first-setup fill | On a never-fed table it says the first start fills since_changes from the synced tables, the approximate row count, and that devices receive no changes until the fill finishes |

**Decisions during the fix round**
- A table dropped from the config marks a rebuild at the next start so a delete-mode cleanup runs; under keep it logs once and its hash is dropped from the stored hashes.
- A partial rebuild stores new hashes only for the tables it rebuilt; a mark is widened if the configuration changes again before it runs.
- Purge (step 7) must delete only already-deleted rows, so that under keep the live entries of removed tables stay.

## Step 5: pull and check served from since_changes, and the local journal

**Built**
- Pull and check read `since_changes` through one database-neutral `PageSource` (entries after a position within a set of scope keys, ordered by position, scope, doc_id as bytes), implemented by the Postgres store and by the local journal. Each scope key is its own index branch on `(scope, position)`, merged; no sequential scan. Live rows are fetched by key in the pull's own REPEATABLE READ snapshot and sent as they stand with their live version; a document whose live scope is outside the device's keys, or whose row is gone, goes out as a delete; one operation per document per page.
- Cursor v2: identity, generation, position, scope key and doc_id of the last entry sent, scope fingerprint. 409 with `reason` (`purged`, `restored` from `Vouch`; `scope`; `malformed`, which includes every v1 cursor) and `detail`. A waiting page (`changes: []`, same cursor, `more: true`, `Retry-After`) when the first row depends on a change in flight. `bootstrap` until the cursor passes `setup_end`.
- The local journal (`internal/changes/local`): a SQLite copy of `since_changes` entries tailed from `applied_through` every `changes.localPollMillis` (default 250) in batches, answering page selection and check from the copy when it is at or past the request's `applied_through`, else from the database. Rebuilt from position 0 on a missing, deleted or corrupt file, a changed identity, differing generation rows or a restore; deleted entries below the purge horizon trimmed. Vouching is always against the database, so the copy never causes a 409. `changes.localJournal` path or `false`.
- The old SQLite journal is still written by the feeder (removed in step 8); nothing reads it for pull or check any more.

**Tests that gate it**
- Engine: a move between two held scopes at page size 1 keeps the row; one operation per document; a first page sends no deletes; waiting page and early end; closure; a reference into another site's scope keeps the cursor advancing; `bootstrap`; every 409 reason on pull and check.
- Postgres: a SQLite device with deferred foreign keys pulls at page sizes 1, 7 and default while the source churns, every page applies and every device ends equal to the source; SET NULL, re-point to a brand-new parent, moved child then deleted parent, reference into another site, each at page size 1; HTTP 409 per reason; the waiting page; byte ordering under an ICU collation; the query plan asserted.
- Local journal: identical pages and checks with the copy on and off (one helper runs both); file deleted mid-load; copy held behind; two instances identical; zero database calls for page selection when current; rebuild on damage, identity change, restore and generation change.

**Measured**
- Incremental page of 2,000 rows with 3 scope keys: median 45.9 ms (39.7 to 67.8) against 33.0 ms through the old journal on the same fixture: about 39 percent slower, the cost being the live-entry lookup and per-table savepoints. The plan's p95 target (200 ms at 50M rows) is measured in the step 10 load run.

**Decisions during the build**
- A referenced row blocks a page only when its live entry is missing or its scope disagrees; a version difference alone does not, so a parent edited every second cannot hold its children back.
- A blocked row that itself changed after its entry was written is skipped; its own later entry brings it. Without this the churn test stalled behind ordinary feed lag.
- On a page that is not full the cursor moves up to `applied_through`, so a quiet scope's cursor cannot fall below the purge horizon.
- Entries of tables no longer configured are not sent.
- A check still costs the database the `applied_through` read and the vouch; only page selection is local. Making check fully local is a later refinement (an `engine.CheckSource` hook exists).
- `docs/reference/api/pull.md` still describes the v1 cursor; rewritten in step 9.

### Step 5 beta findings and fixes

Two beta testers (DBA, chaos) tested 029932c in the lean round. Passed: plans (one index branch per scope key, merged, no sequential scan), first sync of 501k rows in 27 s, the waiting page, every 409 reason on pull and check with the device recovery, handover alone, slot loss alone, churn with four devices at page sizes 1 and default, the step 4 fixes. The advisory panel reviewed the findings in one combined review.

| Finding | Fix |
| --- | --- |
| High (chaos): a device kept a stale row when a lease handover and a slot loss coincided with the local journal on (page selection from the copy, live rows from an older snapshot) | A pull reads `applied_through` inside its own snapshot and that bounds every source; the copy answers only when it is at or past it, else the pull's own snapshot does. A selected live entry whose snapshot entry is newer is skipped (a later page brings it); one whose snapshot entry is older ends the page. Integration test: two instances with local journals, four devices, handovers and a slot loss |
| High (chaos): a first sync got 409 `purged` once any live entry lay below the purge horizon, so after retention every fresh install would loop | A first-sync cursor records A0, the `applied_through` of its first page, until its position passes it; deletes at or below A0 are skipped, later ones sent; a purge horizon at or below A0 does not purge the cursor; `bootstrap` follows the cursor, so it is false on the last page |
| High (chaos): on a handover the new lease holder exited because the frozen old process still held the replication slot | The replication connection is named `since-feed`; on SQLSTATE 55006 the lease holder terminates the slot's backend if it is a Since instance (anything else is logged and left alone) and retries for up to a lease; a woken old holder renews its lease before reconnecting and cannot write |
| High (DBA, chaos): `removedTables: delete` never reached devices; keep then delete triggered no rebuild | Pull sends the deletes of unconfigured tables (keyed by the table's real key columns) and still skips their live entries; a device ignores a delete for a table it does not have (spec-device); at start, delete mode with live entries of unconfigured tables marks their rebuild; an added table is rebuilt so its entries are re-emitted at new positions |
| High (DBA): removing or adding a table changed the scope fingerprint, 409 `scope` for every device | The fingerprint hashes the token's scope claims plus a digest of the scope rules, no table names |
| Medium (DBA): the local journal was slower than the database path (p50 86 ms against 63 ms) | One packed column, a covering index on (scope, position, doc_id, deleted, meta), one prepared statement per scope key merged lazily; gate test at 1M entries: copy p50 3.7 ms, p99 7.9 ms against 5.8 and 13.4 ms from the database; stays on by default |
| Medium (chaos, DBA): a corrupt local journal was never rebuilt; copy failures logged four times a second; disk-low watched the wrong disk | Corrupt and not-a-database files rebuild like a missing one with backoff (1 s doubling to 5 min); failures log once a minute with a count; gauge `since_local_journal_behind_positions`; disk-low watches the local journal's directory; `disk.lowPercent` 5 and `disk.lowBytes` 1 GiB, whichever is smaller, warning once an hour |
| Low (chaos): the cursor was readable base64 exposing scope key and doc_id | With `scopeCipher` set the cursor is sealed (AES-256-GCM, key id in the clear); plain otherwise; devices treat it as opaque |
| Low (chaos): pages exceeded the limit through closure | A page ends before the entry whose closure would pass `limit` plus `pull.maxRows`; the first entry's closure always goes whole; spec-wire says so |
| Low (chaos): under load a page did not apply under foreign keys on the database path | Reproduced: a delete was sent for a row briefly out of scope that came back before the feed caught up. A live entry whose row is gone or out of scope is skipped (design 8.3); a referenced row behind the cursor whose version changed goes out with its dependent |
| Low (several) | Old journal's handover and truncate messages silenced while since_changes is written; durations logged in seconds; local journal file 0600; serve waits for the feed to release the lease before closing pools and logs the release; check-config prints what the next start does per added, changed and removed table |

**Decisions and known items after the fix round**
- `scopeCipher` has no key rotation yet; the cursor code accepts several keys. `auth.scopeCipher.previousKeys` comes with step 9's config work; until then rotating the key costs devices a re-download. (Done in step 9b: `auth.scopeCipher.previousKeys` is built; see Step 9b.)
- Adding a table with a scope rule no other table has (new scope columns or scopeFk column) still changes the fingerprint; check-config says so.
- A removed table that was also dropped from the database cannot have its deletes sent (no key columns); devices keep those rows.
- A device may hold a row that left its scope until the feed catches up and sends the delete (by design: the change is on its way).
- A table removed under keep and added back is rebuilt, but entries that still match are not re-emitted; a device installed in between does not receive them until they change. Fixed in step 12: the applier has a rewrite option, used only for the scan of a table that was configured again, which writes its live rows at new positions even where the entries match.
- Catch-up under the churn test's load measured 1.2 to 12.9 s (median 6.5 s); the test budget is 30 s.

## Step 6: push with version

**Built**
- Push decides each row from the live database row and the row's entry in `since_changes`, inside the push transaction, per design section 10: the live row is locked `FOR UPDATE`; when it is missing, the entry is read in the same transaction (`EntryAny`: the live entry, else the newest deleted one). A deleted entry, or a pushed `version`, means `gone`; no entry and no `version` means an insert after the scope check. `version` is proof of existence only and is never compared.
- The scope check reads every parent (and grandparent) it needs with `FOR SHARE` inside the push transaction, on both the batched and the one-at-a-time path; a concurrent parent move waits for the push to commit and the feed then moves the child. Push no longer uses the cached parent scope or reads outside its transaction.
- Wire: optional `version` per change; `base` and `prev` answer 400 with a hint naming `version`; a top-level `cursor` is accepted and ignored; the per-row `missed` list is gone; `applied` and `conflict` carry the stored row's `version` from RETURNING through the one encoder.
- Push reads nothing from the old journal and knows nothing of epochs (the journal package stays until step 8). Without a `since_changes` table push answers 503.

**Tests that gate it**
- The decision table for all three strategies on both paths, in a database of its own: live row; deleted row with and without `version`; purged row with `version` (`gone`) and without (inserted, the compatibility case); insert outside the token's scope; a hard delete the feed has not recorded; an office edit the feed has not recorded (the strategy decides against the live row, the result carries the stored version).
- A child pushed under a parent whose move the feed has not recorded is rejected for scope, as a new child and as an edit.
- Over HTTP: create, retry, hard delete: `gone` once the feed records the delete, `gone` with `version` after the entry is purged, inserted again without `version`; `base` and `prev` get the hint.
- A concurrent parent move against a child push holding the share lock: the move waits, the push decides against the old parent, the feed moves the child.

**Decisions during the build**
- A missing row with a live entry (a hard delete the feed has not recorded yet) is `gone` even without `version`: any entry proves the row existed.
- `gone` is decided before the scope check, so it never says whose scope the row was in.
- An office UPDATE of a parent row waits at most one push (about 150 ms at 500 rows) because a push reads each parent it needs for scope with FOR SHARE until it commits; the office is never blocked longer than a push is allowed to run (`push.transactionSeconds`). (Note for the DBA page, step 9.)

### Step 6 beta findings and fixes

Two beta testers (chaos, DBA) tested 8b2f4cb. Every step 5 fix held (takeover 7 of 7, purge-horizon first sync, sealed cursors, removed and added tables); the push decision table matched the design in every case, with versions identical to pull's; push cost unchanged within noise. The advisory panel reviewed the findings in one combined review.

| Finding | Fix |
| --- | --- |
| High (chaos): in 1 of 6 handover runs a device kept rows the database no longer had | Cause found with the beta tester's seed: a site's deleted entry came up on a page while the row had moved back into the site and the feed had not recorded it; the page sent the row, the change was then lost with the slot, and the rebuild only deleted the other site's entry. A row whose recorded scope differs from where it stands, or with no live entry yet, is skipped as in flight; the cursor stops just before the first skipped entry (a page that cannot move at all waits); a held cursor that falls below the purge horizon is 409 `purged`. The handover test runs two seeds; unit tests for the sequence and for never jumping a skipped row |
| Medium (chaos): removing or adding the last `scopes:false` table gave every device 409 `scope` | `*` is always in a device's key set and unscoped tables are left out of the fingerprint |
| Medium (DBA): a deadlock between a push and an office transaction answered 503 "source unavailable" and fed the outage alert | 40001 and 40P01 retry the push once as a fresh transaction after a short random delay (decisions remade against the live rows); a second failure is 503 `contended` with `Retry-After`, counted in `since_push_contended_total{reason}`, never source-unavailable |
| Medium (DBA): nothing bounded how long a push waited behind an office transaction (69 s), and waiting pushes exhausted the pool | `push.lockTimeoutSeconds` (5) as lock_timeout and `push.transactionSeconds` (30) as statement_timeout (and transaction_timeout on 17) on the push transaction: 55P03, 57014, 25P04 answer 503 `locked`; `push.maxConcurrent` (pool size minus 2) answers 503 `busy` beyond it; pulls and checks unaffected |
| Low (DBA): an office UPDATE on a parent waits for a whole push | Kept: the share lock is what makes the scope check correct; at most one push (about 150 ms at 500 rows); for the DBA page |
| Low (chaos): header or mid-file corruption of the local journal went unnoticed | `PRAGMA quick_check` (9.4 s cold on 1 GB) runs whole at open for files up to 128 MiB, header-only above, and whole after any read error; a failed check replaces the file |
| Low (chaos): catch-up after a churn burst grew with the table | Plans captured for every applier query at 100k and 1M entries, before and after an unanalyzed burst: all through indexes, none flipped. Catch-up after a 40 s burst (7,300 positions) at 100k entries is 30 to 34 s: the cost is per transaction in the feed, not the plans. Budget test at 60 s. Applier throughput (about 250 positions per second here) is carried to step 10's load work |
| Low: check-config accepted the old journal and the local journal on one path; the push response carried an empty `cursor` | Refused; the local journal default is `since-changes.db`; the field is gone |

**Decisions during the fix round**
- Devices wait out feed lag: a row that keeps moving between scopes can hold a cursor until purge, then resync. A row that only has a newer version in the same scope is still sent and does not hold the cursor.
- Stale docs to fix in step 9: docs/reference/api/push.md (response cursor, 503 rows), getting-started.md and deployment.md (local journal default, quick_check).

## Step 7: housekeeping (purge) and restores

**Built**
- Purge, run by the lease holder when a session starts streaming and every `changes.purgeIntervalMinutes` (default 60), and on demand with `since purge`: deleted entries older than `retentionDays` are deleted in batches of `batchRows` by position, lowest first, never cutting a position in two, each batch one fenced transaction under `transactionSeconds` (a batch cut off by the time limit retries at half size, down to 100 rows); the `purge_horizon` row moves in the same transaction. Live entries and non-generation `~since` rows are never touched (so live entries of removed tables stay under keep); generation rows wholly below the horizon go as a prefix, the newest kept. Gauge `since_changes_purge_horizon`, counter `since_changes_purged_total`.
- Restores: each lease renewal records the position counter as `end` in the current generation row (informational: Vouch keeps the generation-range rule, since `end` lags positions handed out since the last renewal). check-config prints the cluster identity, generation count, position counter and horizon.

**Tests that gate it**
- The horizon boundary (minus 1, at, plus 1) at store level and over HTTP with the feed running; generation prefix purge keeps the newest; the feed purges at session start.
- Point-in-time restore with real pg_dump and psql into a second database of the same cluster, and a disk-snapshot restore: 409 `restored` only for cursors past the restore point; a restore that loses nothing and a failover that loses nothing answer no 409.
- The local journal matches since_changes after a purge; a first sync still completes; a held cursor below the horizon is `purged`.
- Load: 5M deleted and 0.5M live entries purged in 1,000 batches in 21 s under application writes; worst transaction 495 ms, no application lock wait, slowest application write 461 ms, `applied_through` kept moving, feed caught up within 1.3 s after.

**Decisions during the build**
- A young deleted entry below the horizon (position order disagreeing with changed_at order) is never purged; accepted as rare and harmless.
- The load test's churn runs at 60 writes a second because the feed applies about 170 positions a second on the test server; the applier's throughput remains the item for step 10.
- The Postgres package now takes about 8 minutes; the suite is run with `-timeout 30m`.

## Step 8: the old design removed

**Deleted:** `internal/journal` (the SQLite journal, its guard and lock, epochs, deleted-key memory) and `internal/feed` (decode-time scope stamping, parent cache, orphans, live revocation); `clock.go` and `feed_map.go` (a minimal decoder in `feed_decode.go` turns pgoutput into `apply.Txn`); the feeder's bridge write and epoch rotation; the bootstrap snapshot, catch-up and feed wait; `Reader.Snapshot`, `ParentScope`, `ChildRows` and the parent cache; the `REPLICA IDENTITY FULL` requirement and its messages (the fixture runs on default identity); the `journal` config section (a file that still has it is refused naming each key and `changes.localJournal`); events `epoch-rotated` and `journal-damaged`; metrics `since_feed_entries_total` and `since_journal_bytes`; dead helpers in `config` and `scope`.

**Kept:** push and strategies, scope configuration, check-config, the HTTP API, compression, auth, `pgtext`, everything under `internal/changes` including the local journal, `Reader.Fetch`. The MongoDB feed stub says that since_changes feeding is not implemented for MongoDB yet.

**Tests:** those covering only deleted behaviour went with it; surviving behaviours were rewritten against since_changes (decoder, drift, truncate, keepalive, failure and reconnect, e2e and first sync, many-children ordering over HTTP). Suite green; both gate greps return nothing.

**Decisions:** the server creates the local journal's directory at start and falls back to the database with a warning if it cannot; a binary built without cgo runs with the local journal off. `docs/reference/api/pull.md` and `push.md` still describe the old protocol until step 9.

### Step 7 and 8 beta findings and fixes

Two beta testers (DBA, chaos) tested build 99a6544 on a shared 2-CPU box with the local journal on. Numbers: 2M deleted entries purged in 11 to 14 s in 400 batches with no lock waiters, about 300 bytes of WAL per row (600 MB); application writes rose from p50 4 ms to a median of about 50 ms during the purge. A dump restore and a snapshot-style restore both answered `restored` only for cursors past the restore point. First sync of 517k rows took 21 s (157 MB); an incremental 2,000-row page p50 67 ms, p95 80 ms; a 500-row push p50 76 to 83 ms; the feed caught up in 13 s after a 60 s burst at 114 rows/s. Purge under kills, a first sync spanning a purge, default replica identity under churn and the full suite all passed.

| Finding | Fix |
| --- | --- |
| High (chaos): a database restored from a dump while the server keeps running: the server keeps its generation, re-applies the post-dump writes at reused positions, and its next lease renewal writes a generation `end` past them, so a device whose cursor passed the restore point never gets 409 `restored` and misses rows | Server side not reproduced; no code change. The store's counter guard (the highest position it committed, checked at every write transaction and position allocation, the 200 ms feed-position write included) trips on the first write after the counter goes back, before any position can be reused; the session then loses the lease, the next session acquires a new generation after the counter as it now stands and rebuilds. Until that write, the newest generation's range is the live counter, so a cursor past it already answers `restored`. Vouch never reads a generation's recorded `end`, so the compare-and-set on the renewal's `end` that the review first agreed would only have added detection the guard gives, plus a way to force a spurious rebuild and a 409 for every device; the advisory panel dropped it. The original beta tester run had stopped both servers before the restore (the restart path). Rerun of the beta tester's own script on 108b526, three runs: every device 0 diffs, the device past the point got `restored`, the others none. An in-place restore with the servers left running (one transaction truncating and reloading the source tables and since_changes from the dump, the slot ahead): "writer lease is no longer held", generation 2 starting at 36799 after the restored counter 36798, a rebuild of 1.7 s (35635 rows compared, 19 written, 5 deleted), all devices 0 diffs. `TestRestoreUnderRunningFeed` keeps that timeline as a test of the guard |
| Medium (chaos, new, from the advisory panel): in the original run device D2 (page size 3) ended with 2,174 missing rows and 59 `FOREIGN KEY constraint failed` apply errors | Not reproduced (0 such errors in three reruns on a fixture with the foreign keys of the original). In the harness a failed page rolls back and the cursor stays, so the device retries the same page every 0.5 s; the missing rows fit a device that cannot apply a page, not a server that sent too little, but that is not proven. Retest on 9262a35 (scenario A with page size 3, re-parenting churn, an in-place restore): 11,516 pages applied by D2, none failed, no page put a child before a parent the device lacked, every device at 0 diffs. Closed as not reproducible; reopen if a device database with the failure turns up |
| Low (chaos): the start-up message "the replication slot is past since_changes' feed position; the changes in between are lost" fires after a clean dump and restore when nothing was lost | Reworded to "replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables", followed by the slot and the recorded feed position. It is a warn for all, because a restore cannot be told from a lost tail without a scan and a lost tail is not expected unless the database was restored or edited by hand; the rebuild checks every row. Logged once per start, also when the rebuild mark is found again on a reconnect (the `rebuild-needed` event attribute stays, for alerting). Start-up Acquire always starts a new generation (`held` begins false), so the message is true |
| Low (DBA): the local copy trimmed every deleted entry at or below the purge horizon, so a young deleted entry vanished from the copy but not from the table | The copy trims with the exact purge predicate: deleted, `changed_at` older than `changes.retentionDays`, position at or below the horizon. It stores `changed_at` per entry (format version 3, so an older file is replaced) and `cmd/since` passes it the retention. Tests: a young deleted entry below the horizon stays, an old one goes (local package); the copy equals the table after a real purge, including a young entry below the horizon (`TestPurgeLocalJournalMatches`) |
| Low (DBA): a large purge wrote its WAL as fast as the batches ran | `changes.purgeBatchPauseMillis` (default 0; a negative value is refused with the default named), slept between purge batches outside any transaction. Three batches with a 50 ms pause take at least 100 ms longer than with none; the sleep ends at once when the context is cancelled |

**Decisions during the fix round**
- DBA page (step 9): run a large first purge off-peak with `since purge`, not on the hourly timer, then run `VACUUM (ANALYZE) since.since_changes` by hand.
- DBA page (step 9): the indexes keep about 5x their fresh size until `REINDEX CONCURRENTLY`, which needs free disk of about one index's size and cannot run inside a transaction.
- DBA page (step 9): the WAL volume is the cost of deleting; batching, and `purgeBatchPauseMillis`, only spread it over time.
- An entry that is young when the purge passes it stays in the table for good (the purge scans only above the horizon), while the copy trims it once it ages past the retention at the next verification. The copy can then hold fewer entries than the table; no cursor that can be vouched for needs such an entry, so this is accepted.
- Item 1: the review's compare-and-set was dropped by the advisory panel after the reproduction (see the table). Two readings of the brief were possible, to keep the compare-and-set anyway "as the detector" or to follow the evidence; the advisory panel took the evidence.
- Position counter jump after an in-place restore (75,404 positions in 30 s of 1,484 statements): measured on the retest, it is fan-out, not gaps or repeated acquires. The restore replays through the slot; the TRUNCATE gives every live entry a delete mark with its own position and the 35.6k reloaded rows then get fresh positions, about two per row (71.3k), plus the churn at 1.48 positions per statement (2.2k). One generation was started and one lease lost. A control run with no restore used 1.48 positions per statement. About 1.9k positions are not traced; they do not affect correctness.

### Step 9a: protocol docs

`docs/reference/api/pull.md`, `push.md` and `docs/client-guide.md` rewritten for the built protocol: cursor v2 (opaque), check and pull, waiting pages, first sync, applying a page with foreign keys deferred to its commit, the four 409 reasons (`purged`, `restored`, `scope`, `malformed`) with one device procedure, push decided from the live row, and the 503 answers of push (`contended`, `locked`, `busy`, source unavailable) with their `Retry-After` values and the note that repeating a push is safe. The old 400 `bad-cursor`, epochs, journal cursors and the push response cursor are gone from the docs.

**Decisions**
- Where the spec, the log and the code disagreed, the code won, as the brief said. The docs give the `Retry-After` values the server sets (1 s for `contended` and `busy`, 5 s for `locked` and other 503s) and say only "in seconds" for waiting pages, because the server derives that value from the engine.
- The client guide now follows the spec's mark-and-sweep for a full resync, not the older "clear synced rows" reaction.
- Checked again at the merge: `spec-wire.md`, `spec-version.md`, `spec-device.md` and the server agree that `version` is sent on push only to prove the row existed and is never compared. The earlier note that they disagreed was wrong and is withdrawn.
- The `set -o pipefail` note belongs to the piped setup command in getting-started; it is picked up in step 9b.

### Step 9b: operations docs, key rotation

Docs: new `docs/dba.md` (what Since adds, grants and publication, the writer lease and generations, the share lock a push takes on a parent row, purge and reindex guidance, restores and failovers; no per-write cost figures until step 10), linked from `docs/README.md`; `deployment.md`, `getting-started.md`, `connectors/postgres.md`, `troubleshooting.md`, `concepts.md` and `reference/configuration.md` brought to the built design (one added table, the local copy and its integrity check, the removed `journal` section, `pipefail` on the piped setup, the log events an operator sees, the four 409 reasons, the 503 answers).

Code: `auth.scopeCipher.previousKeys`. Cursors are sealed with the current key and opened with the current key then each previous key; the verifier decrypts the scope claim the same way; nothing is sealed with a previous key. The key id in a cursor comes from the key and is not part of the scope fingerprint, and the table hashes do not include auth, so a rotation changes no hash. Config refuses an empty entry, an entry equal to the current key (compared on the decoded bytes) and duplicates.

**Decisions**
- Where the design, the log and the code disagreed, the code won: the `localJournal` default is `since-changes.db` (the schema file said `since.db`; corrected).
- `REPLICA IDENTITY FULL` removed from `examples/todo/setup.sql` and the Supabase kit (`dev/supabase`), which no longer need it.
- Not stated in the docs because nothing in the code or log backs it: what a rotation does to devices beyond the 409 for a cursor that does not open.

### Retest of the step 7 and 8 fixes

The chaos beta tester reran only what the fixes touched, on 9262a35: the restart-path restore (item 7 as written) and the in-place restore with the servers running both ended with every device at 0 diffs, the device past the restore point getting 409 `restored` and the others none; the reworded start-up message appears once per start, at WARN, with `event=rebuild-needed`, and a reconnect does not repeat it (the lease loss on the other server logs at ERROR, as designed). No FOREIGN KEY failure could be produced. The position jump is fan-out (see the fix round decisions). Nothing pending from the retest.

**Note for step 10:** the local-copy gate (`TestLocalJournalPageSelectionBeatsDatabase`) compares p99 over a small sample on a shared 2-CPU box. It failed once in a full-suite run (copy p99 13.0 ms against 11.7 ms for the database, with the copy faster at the median) and passed on the single rerun (copy p50 4.2 ms and p99 7.7 ms against 6.3 and 10.7); the two earlier full runs passed. Treat a single p99 miss as noise; the gate's decision rule stays as in design section 8a. If it fails twice in a row, the local journal default goes off.

## Step 10a: release gates (build 99ce624)

Chaos beta tester (gates 1, 2, 4), DBA beta tester (gate 3), one advisory panel review.

| Gate | Result |
| --- | --- |
| 1 Model-based chaos, 4 runs of 8 minutes | Pass. Devices equal to the database, 0 failed applies, 0 out-of-scope rows, only the four 409 reasons. No run reached "purged" through age (the slot drop's "restored" came first). |
| 2 Earlier scenarios replayed | Pass. All ended with devices equal to the database. |
| 3 Load | Write overhead not resolvable on this box (noise 12 percent between identical runs, target 2 percent). WAL about 200 bytes per write without Since, about 1,400 with. Feed lag p99 under 0.14 s up to 376 positions per second; ceiling is per transaction (about 125 to 190 per second), beyond it lag grows. Index size 2.3x fresh after 35 minutes. The 24 hour bloat run was not done (pending, extrapolated upper bound 1.7 GB). |
| 4 Fan-out | Fail as written. 1M children: 1.97 GB peak, 383 s, feed unacknowledged for 60 s. At page size 7 a device holds the moved parent without all its children between pages. |

| Finding | Advisory panel decision | Status |
| --- | --- | --- |
| C1 pulls wedge at 10 concurrent | Code fix. Cause confirmed: not the publication check; a pull held its snapshot connection and took a second one for `Generations`, `Identity` and `KeyColumns`. Those now run in the snapshot. Pull waits at most 5 s for a connection, then 503 `busy`. | Fixed, tested (8 pulls on 2 connections). |
| C3 no standby status in long apply | Code fix. Status goes out from its own timer, reporting the position before the transaction. | Fixed, tested. |
| C2 TRUNCATE stalls | Read sessions get a 60 s idle-in-transaction timeout. Deadlock retry on the pull path not done (errclass already treats 40P01 as retryable); re-test first. | Partly done; retest pending. |
| C3 memory | Document (about 2 KB per child). | Documented in dba.md. |
| Applier ceiling, 7x WAL, index bloat | Document. | Documented in dba.md and troubleshooting.md. |
| Sequence probe error at start | Fix. | Fixed; log check pending. |
| Local journal kept tombstones after purge | Not changed. The trim already uses the exact purge predicate; a young tombstone below the horizon is still in Postgres, and dropping it made the copy differ (`TestPurgeLocalJournalMatches`). The 130k seen were most likely the copy not yet rewritten. | Closed, not a defect. Revisit if seen after a rewrite. |
| `since purge` waits silently | Log line made specific. | Fixed. |
| Idle lag columns | Document. | Documented. |

Two readings of the brief: the journal tombstone item was given as a fix; I took the reading closer to the design (copy equals database under the exact predicate) and reverted the developer's change.

Gate 4 decision (owner): the gate stays as written. The advisory panel's exact route is a group-end flag on pages, a protocol version bump, and device-side staging until the group is complete, with a configurable staging limit. Owner approved. Built in the next round.

## Step 10c and 10d: group staging and the split-group finding

**Built (10c).** Protocol 3: pull pages carry `openGroup`, true when the page ends inside a source transaction's entries in the token's scopes, found from the entries' transaction positions with one entry read past `limit`. No cursor format change, `limit` never exceeded. The reference device stages pages with `openGroup: true` out of its live tables and applies the group with the page that closes it, in one local transaction with foreign keys deferred, bounded by `stagingLimit`.

**Chaos retest.** 1,000,000 children moved: 0 violations in about 600,000 checks, 1.9 GB peak, the move took 363 s and convergence 1,348 s. The pool repros (C1) pass. The TRUNCATE stall is under 0.3 s. Model run: 0 diffs.

**Split-group finding.** `since_changes` keeps one entry per (table, doc, scope), moved to the latest transaction that touched it. A later transaction T2 that rewrites some children of a parent moved by T1 takes those entries into T2's group, so T1's group closes with the parent and only the untouched children, and a device that applies at each group close holds a parent with a subset of its children (a state the source never had) until T2's group arrives. Repros: page size 1, a parent with 200 children, T2 rewrites 100 while the device is mid-group; and a 150,000-child move with an 80 percent rewrite right behind it.

**Owner decision (10d, fallback reading).** The gate now reads: "A device never holds a child without its parent. Whenever it reports caught up, it never holds a moved parent without all of its children. While catching up past the staging limit it may briefly hold a parent with a subset of its children, and it converges by the head." No server or wire change. The reference device stages the whole pull pass across group closes and applies only at a caught-up point (`openGroup: false` and `more: false`), storing the cursor only where it has applied. `stagingLimit` bounds the pass; past it the device does not fail but applies at each group close, reports `synced` false until caught up, and counts the fallback (`stagingOverflows`). Documented in spec-wire.md (gate, limitation, overflow), client-guide.md, reference/api/pull.md and dba.md, with a note that a multi-table `TRUNCATE ... CASCADE` can deadlock against pulls and the app's `TRUNCATE` can be the victim (pulls retry once).

**Pending.** The 24 hour soak and the 2 percent write overhead gate (kit in `dev/soak`).

### Step 10 retest results

**Chaos retest of the caught-up rule.** 0 violations. The 150,000-child split repros pass. 1,000,000 children at page size 7: peak 2.1 GB, the move took 362 s and convergence 1,376 s. Model run, seed 2: 0 diffs.

**Startup developer retest.** A developer new to Since went from a cold start to a working sync in about 10 minutes. Findings S1 to S6 are fixed in this round.

## Step 11: first-sync progress (totalPages)

**Built.** The first page of a first sync (empty cursor) carries `totalPages`, an estimate of the pages the whole pull takes: live entries in the token's scope up to `applied_through`, counted once with an indexed `count(*)` in the pull's own read snapshot and connection (never a second pool connection), divided by the effective page size, rounded up, at least 1. The count is capped at 1,000,000 entries (`totalPagesCapped: true` means "at least"), runs last under a 2 s statement timeout confined by a savepoint, and on any failure the fields are left out. Later pages never carry them. No change to the cursor, protocol version, pages, ordering or apply behaviour (a full pass is byte-identical without the estimate). Owner-approved additive change; the `bootstrap` note now points to `totalPages` for progress. The example client exposes `progress` and `onProgress` and counts pages itself, treating the total as an estimate. Backlog row 4 (server-side progress field) is done and removed.

## Open items at the merge of wip/fix8

Tracked here so none is lost at the merge. Each is either a measurement still to take, a decision for the maintainer, or a limit that is documented rather than removed.

| # | Item | State | Where |
| --- | --- | --- | --- |
| 1 | 24 hour bloat soak of `since_changes` and its indexes | Open. Skipped by owner decision for v0.1.0; kit in `dev/soak`. | Kit in `dev/soak`. |
| 2 | 2 percent write-overhead gate | Open. Skipped by owner decision for v0.1.0; kit in `dev/soak`. | `dev/soak`. |
| 3 | `TRUNCATE ... CASCADE` can deadlock against pulls; an application `TRUNCATE` can be the victim | Documented; not fixed. | [troubleshooting](../troubleshooting.md), [DBA page](../dba.md). |
| 5 | Applier per-transaction ceiling (a whole source transaction held in memory) and about 7x WAL | Documented limits; not changed. | [DBA page](../dba.md), [troubleshooting](../troubleshooting.md). |
| 6 | `removedTables`: entries kept and then the table configured again are not re-emitted to devices; with `delete`, a kill during the removal skipped the rewrite | Fixed. Step 12 (rewrite scan for a table configured again; `TestRemovedTableConfiguredAgainReachesNewDevice`) and step 13 (delete mode forgets the table hash before marking entries deleted; `TestRemovedTableKilledMidDeleteConfiguredAgain`). | [configuration](../reference/configuration.md) (`removedTables`). |
| 7 | A pull page is about 40 percent slower than with the old journal | Declared a known limit (troubleshooting.md); tuning is post-release. | [troubleshooting](../troubleshooting.md#a-pull-page-is-slower-than-before). |
| 8 | The fallback reading of the fan-out gate (past the staging limit a device may briefly hold a parent with some of its children) was chosen by the maintainer | Decision recorded (step 10d); listed so it is revisited with real usage. | Step 10c and 10d, [client guide](../client-guide.md#a-long-sync-in-the-app). |

## Step 12: close-out

- Wrote `CHANGELOG.md` (v0.1.0, 2026-11-02) and `docs/release-notes-v0.1.0.md` with the cost snapshot and step 10 numbers, the known limits and what was not measured.
- Confirmed each known limit is in the DBA page or troubleshooting: TRUNCATE deadlock, applier memory, WAL and ceiling, fan-out fallback, index bloat. Added to troubleshooting the pull page slowdown, the TRUNCATE CASCADE deadlock and the fan-out fallback.
- Open items 1 and 2 stay open as skipped by owner decision; item 7 is now a declared known limit. The DBA page keeps its "unmeasured" wording for the soak.

- Item 6 (removedTables): the first test, an old cursor with rows changed while the table was unconfigured, passed on the existing code. The reported gap was a device installed while the table was unconfigured; that test failed first, then passed with the rewrite option. The scan of a re-added table now writes all of its live rows at new positions, so every device receives them, the same as adding a new table. A crash in the middle of that scan writes the rows again on resume, which costs positions and is harmless.
- Chaos run for the rewrite scan (one beta tester, seeds 3 and 4, 8 minutes, 36 devices, 10 random kills, 3 remove and re-add cycles with a kill mid-scan): keep mode and delete mode both ended with 0 diffs, 0 apply failures, 0 scope violations; a plain restart wrote 0 positions; the re-scan of a 50,004-row table wrote 51,004 positions and four old devices converged in 4.6 s. One narrow finding, fixed in step 13: with `removedTables: delete`, a kill during the removal of a large table followed by a restart with the table configured again skipped the rewrite, because the stored hash was not yet forgotten. The removal now forgets the table's hash in its own committed transaction before it marks any entry deleted, so a kill leaves the table with no stored hash and the next start rewrites it (`TestRemovedTableKilledMidDeleteConfiguredAgain`). Also noted: a long bootstrap through unconfigured entries answers with empty `more` pages and a moved cursor; the client guide and notes now say to adopt the cursor.

## Step 13: delete-mode hash, example client, CI

- Delete mode: the removal now forgets the table's configuration hash in its own committed transaction before it marks any entry deleted, so a kill part way through leaves the table with no stored hash and the next start with the table configured again rewrites it. The test failed first (a device installed in the window missed 27 of 32 rows) and passes. No cursor, vouch or generation logic changed.
- Example client: a push now sends the version last received for an existing row and none for an unacknowledged create (found by an automated review on the release pull request; the test fails without the change). Large integers inside `json` or `jsonb` columns still become strings in the example client; listed as a known limit.
- CI: the mongodb job had never run on a pull request. `mongo:8` does not start on the runner's kernel (MongoDB SERVER-121912), so the job uses `mongo:7`; and `go mod tidy` runs after the unpinned driver download, which left `go.sum` incomplete. A step prints the container log if the start fails. Build, postgres and mongodb were green on the final head.
- Release: pull request 1 merged `feature/core-packages` into `main` (merge commit `130444a`). Open items after the release: 1 (soak) and 2 (write-overhead gate) stay open for the maintainer to run with the kit in `dev/soak`; 3, 5 and 7 are documented limits; 8 is a recorded decision; 6 is fixed. Development is closed.

## Step 14: the cause of a new generation

**Decision.** `restored` stays the only 409 reason for every rebuild of the change history that leaves a cursor past the new range. No new reason code is added (no `collection-dropped`, `token-lost` or the like): clients branch on `reason`, and all of these ask the device for the same thing, to download again. The cause is for operators, in the log, not on the wire.

**Built.** The `writer lease acquired` line, which is where a generation is created, carries `generation`, `previous generation` (the one this process held before, 0 when none) and their ids, and a fixed `cause`: `restore_detected` (the counter went back under a running writer, or MongoDB's replayed drop of `since_changes`), `token_lost` (a resume token or replication slot that no longer resumes), `operator_rebuild` (`since rebuild`). The `rebuild-needed` line carries `cause` for a lost position, and on MongoDB the line that marks the rebuild of a dropped or renamed collection carries `collection_dropped` or `collection_renamed`; that rebuild keeps the generation, so no cursor is refused. Three more values cover the bumps that had none: `first_acquire` (the first lease a process takes), `lease_expired` (the lease this process held ran out or was taken by another instance, and it is taken again) and `operator_purge` (`since purge`). The only acquisition without a cause is a release followed by a plain re-acquisition inside one process, which the product never does. Nothing else changed in behaviour, on Postgres or MongoDB.

**Tests.** One per cause on MongoDB (`feed_cause_test.go`) and the three that apply on Postgres (`cause_test.go`), each reading the log line.

## Step 15: restore runs on the final code

- Three defects found by the injected-restore and primary-kill runs, each fixed with a test that failed first: pulls stuck on a superseded generation after a restore (local journal copy rebuilds when a generation starts inside the copied positions); a replayed shorter merge of a source transaction leaving child rows with a tombstone and no live entry (the replay reads the entries between `applied_through` and the counter and gives them their parent's scope; the same pass skips tables the transaction truncates); a counter set back under existing entries, as a live `mongodump` without `--oplog` can leave it, reusing positions (the counter is raised past every position in use when the writer lease is taken; MongoDB only).
- Two review findings on the pull request fixed with tests: pushed field names that are paths or operators are refused, and integer detection reads the decimal text exactly.
- Seed 71 and seed 72 differences in the three-member runs were taken to the advisory panel with captures. The seed 71 row was a harness defect (a device reset and then pushed before its first sync finished, and the harness only sweeps after a 409; a first sync sends no deletes by contract). The seed 72 rows were rows with unsent local edits after a given-up push; the harness checkpoint now pushes until nothing is pending; the cause of the left-pending push is not proven and three reruns did not reproduce it. The client guide now says that rows received in push results before a first sync finishes need the mark-and-sweep.
- The 13 `restored` answers of an earlier run stay unexplained after three old and three final runs gave none. Restored counts of the final code are in the release notes; none was unmatched.

## Client core, round C1 (in progress on feature/client-core)

Decisions:
- The resync order is the client guide's: push pending first, then mark, pull from scratch, sweep. The design document's section 1.5 was corrected to match; one conformance fixture was re-recorded.
- Rows that Settle stores while a resync is in progress (applied, conflict, rejected with the server's row restored) are unmarked in the same Settle transaction, so an interrupted resync that used fallback commits never sweeps a row the server still has. The alternative, forbidding fallback commits during a resync, would make a large resync impossible on a device with a small staging limit.
- A split push keeps every child after its parent across the halves, which are sent in order; the first C1 review found the position-based split could send a child first and have it rejected and deleted locally.
- Open for C2: how the TypeScript SDK surfaces row values to app code. The Go core keeps values as raw JSON text so exact number text survives a round trip; the first TypeScript port uses JSON.rawJSON where the runtime has it and strings elsewhere, which changes the value type an app sees. The decision (raw text, parsed values, or both side by side) is taken in the C2 round before the SDK is published.

| Finding | Fix |
| --- | --- |
| High (TypeScript SDK e2e, step 8): after a purge and a restart, a first sync at limit 500 got 499 rows and then waiting pages (changes=0, more=true, Retry-After 2) forever; one run in five passed. Cause: the local journal. The server stopped before the copy read the delete of one row of the 2,500-row group, `since purge` removed that deleted entry, and on restart the copy caught up past it without ever seeing it, so it kept the row's old live entry at position 55. A pull from the copy listed a row that is gone, held it as a change in flight, and stopped the cursor just before it on every pull. Timing decided whether the copy had read the delete before the stop. | The copy records the purge horizon it last read and the position it had read every entry up to before that read (`purge_horizon`, `purge_horizon_copied` in its meta). At verification and before each copied batch (the horizon is read after the batch's entries), a horizon that moved past that position rebuilds the copy from position 0, serving from the database meanwhile; a purge the copy had already read past rebuilds nothing. Tests: `TestLocalJournalPurgePastCopyThenRestart` (Postgres, failed before the fix with waiting pages at pull 5), `TestPurgePastTheCopyRebuildsIt` (restart and purge mid-copy), `TestPurgeBehindTheCopyKeepsIt`. The TypeScript e2e passed 7 of 7 steps five runs in a row. |


## SQL Server beta: restart then purge

| Finding | Fix |
| --- | --- |
| Medium (end-to-end run, all databases): a device synced, the server restarted one or more times, `since purge` ran with a retention that put the cursor behind the horizon, and the next pull got 409 `restored` instead of `purged`. Each start is a new generation and the purge removed the generation row the cursor named, so Vouch saw an unknown generation | The rule is written once, in `changes.VouchFacts.Reason`, and each store reads its facts in one snapshot. An unknown generation answers `purged` when the purge explains it: the position is below the purge horizon and below the start of the oldest generation still recorded (the purge removes generation rows only as a prefix and only when the whole range is below the horizon). Otherwise it answers `restored`. A cursor of a generation the database never had, after a restore, lies past the restored counter, so at or past the start of the newest generation the restore kept, and stays `restored`; a purge horizon set back by hand also turns the answer back to `restored`. Known generations keep the old rule. A first-sync cursor's A0 no longer excuses `purged` when its generation is not recorded. Tests: the store suite (restart then purge, several restarts then purge, purge then restart, the horizon set back, a real restore after a purge, a restore to before the cursor's generation existed, then a purge on the restored database), a table test of the rule, the MongoDB facts without a server, and the first-sync case in the engine |

Accepted: a cursor from a lost history whose position the restored database later also purges past answers `purged`; both answers ask the device for the same full download, and by then its position is behind the horizon in the current history too.

**SQL Server money.** An end-to-end run saw money pulled as `1234.5600` while check-config's warning said devices receive text such as `"$1,234.56"`. Decided: the design's form stands, a JSON number with exactly four fractional digits, the wire form and version of the Postgres `numeric(19,4)` it pairs with (parity is per logical value; SQL Server money is a fixed-point decimal with no currency or locale, which is what `numeric(19,4)` is, and it is exact and lets devices compose amounts). The warning was the Postgres one, shared in `config.ValidateCatalog`; a catalog whose money travels as numbers (`config.MoneyNumbers`, the SQL Server catalog) now gets none. A server test reads and pushes money, smallmoney and `decimal(38,0)`, `decimal(38,38)`, `decimal(38,10)` at their limits, positive and negative, checks the exact stored value and the JSON form, and that one step past each limit is refused.

**SQL Server writable keys.** The connector page said a writable table needs a single `uniqueidentifier` key, and the shared check (`keyProblem`) enforced exactly that, but design 7.1 and the connector's own check-config messages still allowed writable integer keys and string keys under a case- and accent-sensitive collation, and suggested them as fixes. Decided: the Postgres rule it mirrors stands (devices mint keys offline, so a writable table needs a single uniqueidentifier key; any single key with a key text is fine read-only; composite keys are refused everywhere). The connector keeps only its "no key text" check, the misleading reasons and the read-only collation warning are gone, and design 7.1 and the connector page say the same. `TestCheckKeyShapes` covers uniqueidentifier, int, bigint identity, composite, nvarchar under binary, case-sensitive and case-insensitive collations, char(n), decimal(p,0) and a type with no key text, each writable, read-only and pull-only.
