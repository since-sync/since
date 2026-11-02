# For the database administrator

What Since adds to your database, what it needs, and what it costs to run. Everything here is something you can see in the database or the logs.

## What Since adds

Exactly one table, `since.since_changes`, in a schema called `since`. Since owns everything in it. Nothing is added to your tables or your documents: no triggers, no columns, no changes to your application's transactions, and no `REPLICA IDENTITY FULL` (the default identity is enough, because a delete needs only the key).

The table holds one row per synced document, updated in place, plus a few bookkeeping rows (`source_table = '~since'`): the feed position, the position counter, the point up to which changes are visible to devices, the purge horizon, the generations, the writer lease and a hash of the sync configuration. Those rows cannot be rebuilt from your tables. Do not edit or delete them by hand, and include the table in your backups like any other.

`since setup` prints the SQL that creates it. It never connects; you read the SQL and apply it:

```sh
set -o pipefail
since setup -config since.json -role since | psql -v ON_ERROR_STOP=1 -U postgres -d mydb
```

`set -o pipefail` matters: without it, a failure in `since setup` (an unreadable config, say) leaves `psql` reading an empty or partial script and the pipeline reports the exit status of `psql` alone. Or write the SQL to a file and read it first: `since setup -config since.json -role since > since-setup.sql`.

The script only adds, and it is safe to run again. It runs as two transactions: the schema block, then the publication block.

## Grants and the publication

The setup script grants the role Since connects as:

```sql
GRANT USAGE ON SCHEMA since TO since;
GRANT SELECT, INSERT, UPDATE, DELETE ON since.since_changes TO since;
```

The rest is yours, and `since check-config` reports each missing piece with the statement that fixes it: the `REPLICATION` attribute on the role (on RDS and Aurora, `GRANT rds_replication`), `USAGE` on the schema of your tables and `SELECT` on every synced column, and `INSERT` and `UPDATE` on the tables devices write to.

The publication lists your synced tables explicitly and publishes `insert, update, delete, truncate`. It never includes `since.since_changes`. The script creates it if it does not exist. If it exists, the script only adds the configured tables that are missing; it never removes a table, never changes the `publish` option and never drops anything. A publication created `FOR ALL TABLES` is refused with three steps (stop Since, `DROP PUBLICATION`, run the script again), because it would publish the change table to itself.

The script also sets autovacuum on the change table to vacuum early and without throttling (`autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.02`, `autovacuum_vacuum_cost_delay = 0`). Every change updates an indexed column, so rows are rewritten often and updates are not heap-only.

Adding a table to the publication takes a brief `ShareUpdateExclusive` lock on that table. It blocks DDL and `VACUUM` on it for a moment and never blocks your application's reads or writes.

## The writer lease and generations

Any number of Since instances can serve devices. One at a time reads the change feed and writes `since_changes`: the one holding the writer lease, a bookkeeping row it renews every `changes.leaseRenewSeconds` (5) and that lapses after `changes.leaseSeconds` (15) without a renewal. Every write the feeder makes updates that row in the same transaction, so a stale instance cannot write after it lost the lease. The others log `waiting for the writer lease, which another instance (such as a running serve) holds` and take over when it lapses.

A log line `the writer lease was lost; the feed stops writing and acquires it again` means this instance's renewal failed or another instance took over. The instance stays up, serves devices, and tries to acquire the lease again. In a rolling update the new process waits for the old one to release it.

Each time an instance acquires the lease it starts a new **generation** and records the position at which it starts (`writer lease acquired` logs the generation). Generations are how Since recognizes a restore: a device cursor carries the generation it was issued under, and Since answers `409 restored` for a cursor whose generation it does not know or whose position lies beyond what that generation recorded. A normal handover between instances, or a failover that loses nothing, keeps every generation and gives no 409. Do not copy `since_changes` between databases or edit its bookkeeping rows.

## The share lock a push takes

A push checks a new row's scope against its parent row (a `scopeFk` child) by reading the parent with `FOR SHARE` inside the push transaction. Two consequences:

- A push that touches a child waits behind an office transaction that holds the parent row locked (an `UPDATE` of that parent not yet committed). It waits up to `push.lockTimeoutSeconds` (default 5), then is rolled back and answered `503` with `detail: locked`; the device retries.
- An office `UPDATE` of that parent waits for a push in progress. That is the length of one push transaction: about 150 ms at 500 rows.

The share lock is what makes the scope check correct, so it is not configurable. `push.transactionSeconds` (30) bounds the whole transaction, and `push.maxConcurrent` bounds how many pushes run at once (`connections.write` minus 2). A deadlock or serialization failure between a push and an office transaction is retried once; a second failure is `503` with `detail: contended`. None of these is a `source-unavailable` alert, and pulls are unaffected.

## Purge

Deleted entries older than `changes.retentionDays` (default 90) are purged. The instance holding the lease does it when its feed starts and every `changes.purgeIntervalMinutes` (60), in batches of `changes.batchRows` (5,000) by position, each batch one short transaction. A device that has been offline past the purge horizon gets `409 purged` and downloads again. Live entries and the bookkeeping rows are never purged.

`changes.purgeBatchPauseMillis` (default 0) sleeps between batches, outside any transaction.

**Run a large first purge off-peak.** The first purge of a table that has accumulated deletes can be millions of rows. Do not leave it to the hourly timer: choose a quiet hour and run `since purge -config since.json`, which takes the writer lease (waiting while a running server holds it), purges, and releases it.

**The cost of deleting is WAL.** Expect about 300 bytes of WAL per deleted row (2 million rows wrote about 600 MB). Batching and the pause only spread it over time; they do not reduce it. Size the disk and any replicas or archive for it, and watch `since_feed_slot_retained_bytes` if you purge a lot at once.

**Afterwards, vacuum by hand.** Purging leaves dead rows that autovacuum reclaims slowly:

```sql
VACUUM (ANALYZE) since.since_changes;
```

**Indexes stay large.** Deleting rows does not shrink an index. Expect the indexes to keep about five times their fresh size until you rebuild them:

```sql
REINDEX TABLE CONCURRENTLY since.since_changes;
```

It needs free disk of about one index's size while it runs (it builds the new index beside the old one), and it cannot run inside a transaction block, so send it as its own statement (`psql -c`, not inside `BEGIN`). Do it off-peak; it is optional and only reclaims disk.

## Restores and failover

- **Dump or snapshot restore.** If you restore the database (a `pg_dump` and reload, a point-in-time restore, or a disk snapshot) to a point earlier than devices have synced, a device whose cursor is past the restore point gets `409 restored` and downloads again. Devices at or before the restore point see no 409. Since notices the restore at its next start or its next write: the log says `replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables`, and `since_changes` is rebuilt from your tables before the feed resumes.
- **Restoring while Since is running** is handled: the first write after the position counter goes back loses the lease, and the next session starts a new generation and rebuilds. Stopping Since first is still the cleaner order.
- **Failover that loses nothing** (a promoted standby that had every change) keeps the generations and gives no 409. With Postgres 17 failover slots keep the replication slot across the failover; otherwise the slot is missing on the new primary, Since logs `rebuild-needed`, and rebuilds from your tables. Devices keep their cursors through a rebuild, and receive only the rows that changed. The minimum Postgres version is 14; 17 is recommended.
- **A failover that loses writes** looks like a restore to any device that had seen the lost positions.

## What to watch

| Where | What |
| --- | --- |
| `since_feed_slot_retained_bytes` | WAL the replication slot holds back. Set `max_slot_wal_keep_size` so a long outage cannot fill the disk. |
| `since_changes_purge_horizon`, `since_changes_purged_total` | Purge progress. |
| `since_local_journal_behind_positions` | How far this instance's local copy lags the table. |
| Log events `rebuild-needed`, `feed disconnected; reconnecting` | See [Troubleshooting](troubleshooting.md#in-the-server-log). |
| `pg_stat_activity` | Since's sessions: the feed's walsender, short write transactions, and push transactions. |

## Throughput ceiling

The feed applier handles about 125 to 190 source transactions per second, which is about 150 to 450 positions per second, measured on a 4-core test box. Beyond that, feed lag grows without limit. A backlog drains at about 500 positions per second, and the replication slot retains WAL the whole time, so a long backlog also costs disk.

Alert on `since_changes_feed_lag_seconds` and on `since_feed_slot_retained_bytes`. Do not alert on the lag columns of `pg_stat_replication`: they read 5 to 10 seconds when the system is idle, because Since acknowledges WAL on a cadence rather than after every transaction.

## WAL amplification

A write produces about 200 bytes of WAL without Since and about 1,400 bytes with it, so about 1.2 KB extra per write. The extra is the change row, its four indexes and the bookkeeping rows. Size the disk, replicas and WAL archive for the larger figure. Purge adds to it; see [Purge](#purge).

## Index bloat

The `since_changes` indexes grow under churn. After 35 minutes at 100 transactions per second with a purge every minute, on a mixed workload, the indexes were 2.3 times the size of a fresh build and still growing about 0.93 MB per minute. Autovacuum keeps dead tuples flat, but it does not give index pages back. A 24-hour soak has not been run, so treat long-term growth as unmeasured.

Check the sizes:

```sql
SELECT c.relname, pg_size_pretty(pg_relation_size(c.oid)) AS size
FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid
WHERE i.indrelid = 'since_changes'::regclass;
```

Add the sizes up. Then build a copy of the indexes in a scratch database (or compare with a freshly restored one) to learn the fresh size. When the total is more than twice the fresh size, rebuild each index without blocking writes:

```sql
REINDEX INDEX CONCURRENTLY <index name>;
```

Do it off-peak: the rebuild needs free disk about the size of the index and writes WAL.

## Memory for a large fan-out

The applier holds a whole source transaction in memory, about 2 KB per affected child row. Moving a parent that has 1,000,000 children to another scope needs about 2 GB and takes about 6 minutes. Size memory for your largest parent move, or split the move into smaller transactions (move the children in batches, then the parent). Bounded streaming is planned for a later release.

## TRUNCATE

An application `TRUNCATE` on a synced table waits for in-flight pulls to finish, and new pulls queue behind it until it completes. Avoid `TRUNCATE` on synced tables during peak pull traffic.

A `TRUNCATE` of several synced tables in one statement (or with `CASCADE`) takes their locks one by one and can deadlock against a pull reading the same tables. Postgres then aborts one side, and it can be the application's `TRUNCATE` (SQLSTATE `40P01`); a pull that loses is retried once. Truncate one table per statement, retry the `TRUNCATE` on `40P01`, or run it while devices are not pulling.

## Known limits

- The applier holds a whole source transaction in memory (about 2 KB per affected child row).
- The applier ceiling is about 125 to 190 source transactions per second (about 150 to 450 positions per second) on a 4-core box.
- Entries for a table that is removed under `removedTables: keep` and later added back are not re-emitted; devices do not receive them again.
- A pull page is about 40 percent slower than it was with the old journal. The local copy offsets this.
- Paging is not atomic on the wire, and `since_changes` keeps one entry per row, so a later transaction that rewrites some children of a moved parent takes them out of the parent's group. A protocol 3 client therefore stages a whole pull pass and applies it only when caught up (the last page, `more: false`): whenever it reports caught up it holds every moved parent with all of its children, and never a child without its parent. Staging is bounded per pass (default 5,000,000 changes, about 2 KB of disk per change, so a device entering a large scope stages its whole first sync); past the limit the client applies at each group close, may briefly hold a parent with some of its children, and converges by the head. See [the client guide](client-guide.md#groups).
