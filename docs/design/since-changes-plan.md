# since_changes: implementation plan (Postgres)

Builds design draft 4. MongoDB and SQL Server follow as their own plans once Postgres passes every gate below. Each step ends with its tests green and a commit; nothing moves on with a red test.

**Beta gate after every step.** When a step's own tests are green and committed, the beta testers (the DBA and the chaos beta tester; the startup developer through step 4) test that step's build against their own databases. Their findings go to the advisory panel (one combined review from step 4's fix round on), which weighs each one and the proposed fix against the design; agreed fixes are made and retested before the next step starts. Each step's beta findings and fixes are recorded in [the log](since-changes-log.md).

## Defaults (all configuration)

| Setting | Default |
| --- | --- |
| Page size | 2,000 rows (`pull.maxRows`, as today) |
| Deleted-row retention | 90 days |
| Feed batch size | 5,000 rows per Since transaction |
| Longest Since transaction | 30 seconds |
| Writer lease | 15 seconds, renewed every 5 |
| Feed lag target | 5 seconds at p99 |
| Empty page `Retry-After` | 2 seconds |
| Local journal | On, `since.db` |

## Step 0. Specs first (no code)

1. **Version encoding spec**, frozen and versioned: per-type canonical form for every Postgres type Since syncs (numeric scale, -0, NaN, floats, timestamps and zones, dates, jsonb key order, json, arrays, bytea, enums, NULL versus empty), the algorithm, and the `h:<32 hex>` output. Test vectors: one per type, including values that differ only in session settings (`DateStyle`, `TimeZone`, `extra_float_digits`).
2. **Wire spec**: the cursor (generation, position, scope fingerprint, tiebreak), 409 reasons, the empty page with `Retry-After`, `version` on push, the push result table.
3. **Device contract** (the client guide rewrite): version per row, push then pull, pending edits never overwritten, deferred foreign keys, local removal of a deleted row's dependents, `Retry-After`, the 409 mark-and-sweep.

Gate: you approve the three specs.

## Step 1. The table and the bookkeeping

- `since setup`: prints the SQL for the `since` schema, the table and indexes, autovacuum settings, the role's grants, and the publication with an explicit table list. Idempotent; never applies anything itself.
- check-config: verifies the table, indexes, grants and publication against the config; reports references from a table to rows another scope owns; prints the `ALTER PUBLICATION` statement when synced tables change.
- Store layer: bookkeeping rows, the writer lease (fenced `UPDATE ... WHERE owner = me`), generation ranges, `applied_through`, the position counter.

Tests: lease handover with two instances and the leader killed mid-write (no duplicate or skipped position); generation recorded on every lease acquisition.

## Step 2. The encoder

One canonical encoder in its own package, used by feed, pull, push and rebuild.

Tests: every test vector from step 0; feed-decoded text and pull-read values hash identically for every type, under differing session settings.

## Step 3. The feeder

- pgoutput into the two-pass apply of design section 5: scope from Since's own table, positions in prefix-safe order (deletes children first, upserts parents first, self-referencing tables by depth), rescoping of children, primary-key change as delete plus insert, TRUNCATE in batches, TOAST unchanged as unknown version.
- Batches of 5,000 rows per transaction; `applied_through` after the last batch; visibility wait (`pg_visible_in_snapshot`); slot position confirmed only after commit.

Tests:
- Per-rule unit tests for each bullet above.
- Crash at every step (after the source commit, mid-batch, before confirming): no duplicate or missing position, `applied_through` never goes back.
- Synchronous standby paused: a row inserted meanwhile still reaches a device.
- A 10M-row UPDATE: Since memory bounded, no transaction over 30 seconds, devices converge.

## Step 4. Rebuild

Slot first, batched READ COMMITTED scan, compare by key lookup, deletes last children first, replay from the slot.

Tests:
- Slot dropped under load, and slot invalidated by a long transaction plus a small `max_slot_wal_keep_size`: no 409, devices receive exactly the rows that changed.
- Rebuild with no source changes sends 0 rows.
- Text keys where text order differs from source order (`'10'` and `'9'`): no live row marked deleted.

## Step 5. Pull

Per-scope-key query merged by position, position order on the wire, no split of rows sharing a position, first sync skipping deleted rows, live version and live scope, closure with the in-flight rule, the empty page with `Retry-After`, 409 reasons, `bootstrap` reporting.

Tests:
- Every page applies in SQLite with foreign keys deferred, at page sizes 1, 7 and the default.
- A move between two scopes the device holds, with page size 1: the device keeps the row.
- The SET NULL case, the re-point to a brand-new parent, the moved child then deleted parent case: pages apply.
- A reference into another site's scope: the cursor keeps advancing.
- A row updated every second: delivered within the lag target.
- Pull p95 under 200 ms per page with 3 scope keys and 50M rows in `since_changes`.

## Step 5a. Local journal

SQLite copy of `since_changes` per instance, filled by tailing `applied_through`; serves `check` and pull's page selection; falls back to `since_changes` when behind, missing or corrupt; copies generations and the purge horizon.

Tests:
- Local journal deleted mid-load: pulls continue from `since_changes`, the copy rebuilds, no 409, no missed or extra row.
- A copy held behind on purpose: pulls with newer cursors are served correctly from `since_changes`.
- Two instances with independent copies: identical pages for the same cursor.
- Check served locally: no query on the customer database per check (measured).
- Results identical with the local journal on and off, across the step 10 chaos run.

## Step 6. Push

The result table of design section 10, the live-row scope check with `FOR SHARE`, `version` returned.

Tests:
- Every strategy against: a live row, a deleted row, a purged row with and without `version`, a back-office edit the feed has not recorded yet.
- A child pushed under a parent whose move the feed has not recorded: rejected for scope.
- A retried create after a lost response, then a hard delete, then a retry: `gone`.

## Step 7. Housekeeping and restores

Batched purge by position with the horizon; generation checks.

Tests:
- Purge boundary at horizon minus 1, horizon, horizon plus 1.
- 5M deleted rows purged under load: no app lock wait over 1 second.
- Point-in-time restore and disk-snapshot restore: 409 `restored` for every cursor past the restore point, none for earlier ones.
- A failover that loses nothing: no 409.

## Step 8. Remove the old design

Delete the SQLite journal (`internal/journal`), the decode-time mapper's scope stamping, parent cache, orphans and live revocation (`internal/feed`), the bootstrap snapshot, catch-up and feed wait (`internal/engine/pull.go`, `connector/postgres/clock.go`), the newest-entry hold-back, epochs, deleted-key memory, and the `REPLICA IDENTITY FULL` requirement. Existing cursors answer 409 once.

Tests: the whole suite green with nothing of the old path left.

## Step 9. Docs

Concepts (the "no extra tables" promise changes), getting started, the client guide (from step 0), pull and push references, configuration, deployment with a DBA page (grants, publication, autovacuum, measured WAL cost per write, what a long transaction does), troubleshooting, the migration note.

## Step 10. Release gates

Every one must pass before Postgres is called done:

1. **Model-based chaos run.** The chaos beta tester's harness rebuilt for the new design: random inserts, updates, deletes, key changes, scope and parent moves, TRUNCATE, large TOAST rows, 50 devices syncing at random with random page sizes, Since killed at random, the slot dropped, a long open transaction. Pass, over every seed:
   - every device equals its scope query, key and version;
   - no row outside the token's scope is ever delivered;
   - every page applies with foreign keys deferred;
   - zero 409s other than the four reasons.
2. **The beta testers' earlier scenarios**, replayed: all end with each device equal to the database.
3. **Load.** pgbench on synced tables with and without Since: app p99 write latency changes by under 2%, extra WAL per write measured and published, feed lag p99 under 5 seconds at the target rate, `since_changes` bloat bounded after 24 hours.
4. **Fan-out.** A parent with 1M children moved while devices pull at page size 7: pages apply, memory bounded, no device ever holds the moved parent without all its children.
5. **Beta retest.** The startup developer, the DBA and the chaos beta tester rerun against the build.

## Decided

- Minimum Postgres version 14; 17 recommended.
- Built on the branch `feature/since-changes`, cut from `feature/core-packages`.
