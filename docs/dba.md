# For the database administrator

What Since adds to your database, what it needs, and what it costs to run. Everything here is something you can see in the database or the logs. The page is written for PostgreSQL; the [MongoDB](#mongodb) and SQL Server sections at the end say what differs.

## What Since adds

Exactly one table, `since.since_changes`, in a schema called `since`. Since owns everything in it. It is fed from the database's own change stream, so every committed change to a synced table reaches devices, whoever or whatever made it: your application, a batch job, an import, a trigger, or a DBA fixing a row by hand. There is no way to change a synced row without devices in its scope receiving it. Nothing is added to your tables or your documents: no triggers, no columns, no changes to your application's transactions, and no `REPLICA IDENTITY FULL` (the default identity is enough, because a delete needs only the key).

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

Each time an instance acquires the lease it starts a new **generation** and records the position at which it starts (`writer lease acquired` logs the generation). Generations are how Since recognizes a restore: a device cursor carries the generation it was issued under, and Since answers `409 restored` for a cursor whose position lies beyond what its generation recorded, or whose generation it does not know. The purge removes old generation records too; a cursor of a removed generation lies below the purge horizon, so it gets `409 purged`, not `restored`, however many restarts came between. A normal handover between instances, or a failover that loses nothing, keeps every generation and gives no 409. Do not copy `since_changes` between databases or edit its bookkeeping rows.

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

## A replication slot left behind

Since keeps WAL for its replication slot until it has read it. If a Since server is retired, or stopped for a long time, its slot stays and Postgres keeps every WAL file after it until the disk is full and the database stops. Look for slots that are not active:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
FROM pg_replication_slots;
```

Drop one that no server will use again with `SELECT pg_drop_replication_slot('NAME')`. To cap the damage, set `max_slot_wal_keep_size` (Postgres 13 and later; for example `ALTER SYSTEM SET max_slot_wal_keep_size = '50GB'; SELECT pg_reload_conf();`), sized for the longest outage you accept. When a slot passes the cap, Postgres invalidates it. Since notices at its next start, drops the slot, creates a new one and rebuilds `since_changes` from your tables; devices keep their cursors and receive only what changed. `since check-config` warns when the setting is -1 (unlimited): the trade-off is that a cap protects the disk, and an outage longer than the cap costs a rebuild.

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
- A table removed from `tables` and later added back is rewritten at new positions, under `removedTables: keep` and `delete` alike, so every device receives its rows again (see [the configuration reference](reference/configuration.md)). Since forgets the table's stored configuration hash at the first start that finds it removed, so this holds even when that start is stopped before its rebuild ends. One case is not covered: an instance that does not configure the table but never holds the writer lease (a standby during a rolling configuration change) serves devices without the table and changes nothing in `since_changes`. A device installed through it, past the table's entries, does not receive the table's rows when every instance configures it again. Change the configuration of all instances together, or let the lease holder start with the new configuration first.
- A pull page is about 40 percent slower than it was with the old journal. The local copy offsets this.
- Paging is not atomic on the wire, and `since_changes` keeps one entry per row, so a later transaction that rewrites some children of a moved parent takes them out of the parent's group. A protocol 3 client therefore stages a whole pull pass and applies it only when caught up (the last page, `more: false`): whenever it reports caught up it holds every moved parent with all of its children, and never a child without its parent. Staging is bounded per pass (default 5,000,000 changes, about 2 KB of disk per change, so a device entering a large scope stages its whole first sync); past the limit the client applies at each group close, may briefly hold a parent with some of its children, and converges by the head. See [the client guide](client-guide.md#how-a-pass-is-applied).


## MongoDB

The sections above are written for PostgreSQL. On MongoDB the same ideas hold (one change table, a writer lease, generations, purge, restores), with these differences. The connector page, [MongoDB](connectors/mongodb.md), has the full list of what is and is not supported.

### What Since adds

- **`since_changes`**, a collection in your application database (the database named in the connection), created with the simple (binary) collation and no validator, with five indexes: `since_changes_pk`, `since_changes_live_idx`, `since_changes_scope_position_idx`, `since_changes_position_idx` and `since_changes_parent_idx`. It holds one document per synced document, plus five bookkeeping documents (`source_table: '~since'`): `lease`, `position`, `applied_through`, `purge_horizon` and `identity`. The feed position, a resume token, is stored with `applied_through`. Do not edit or delete these by hand, and include the collection in your backups. A dump and restore of the application database carries it along, as `pg_dump` carries the `since` schema.
- **`since_locks`**, 4,096 small documents (`_id` 0 to 4095 and a counter) that pushes use to serialize scope checks (see below). The set is fixed and never grows.
- **One role**, `since_sync`, when you give `-role` to `since setup`.

Nothing is added to your collections or documents. The change stream watches the whole database, but it drops every event on Since's two collections on the server, so Since's own writes never come back to it.

`since setup` prints a mongosh script and never connects:

```sh
since setup -config since.json -role since > since-setup.js
mongosh "$ADMIN_URI" --file since-setup.js
```

It only adds, is safe to run again, and prints the same bytes for the same inputs. The role functions need `userAdmin` on the database, so you apply it. The privileges are listed on the [connector page](connectors/mongodb.md#the-role-and-its-privileges). Two are optional: `clusterMonitor` lets `check-config` read the server settings, and `inprog` with `killAnySession` shortens a takeover.

### The write cost

Every synced write becomes one more write to `since_changes`, committed with `w: majority`. Since roughly doubles the oplog volume of synced writes, and the oplog window shrinks with it. Keep `oplogMinRetentionHours: 24`, or size the oplog for 24 hours of the new volume. An outage longer than the window costs a rebuild of `since_changes` from your collections (devices keep their cursors and receive only what changed). `check-config` reports the window in hours when the role can read it.

The feed reads each change's documents in a snapshot at the change's commit time. That works while the commit time is inside `minSnapshotHistoryWindowInSeconds` (default 300 seconds). Past it, the feed reads the current state instead: changes coalesce, the intermediate versions of a document are dropped and devices receive only its current state, and `since_feed_image_lag_seconds`, `since_feed_snapshot_window_seconds` and `since_feed_late_images_total` show it. Alert on `since_feed_image_lag_seconds` passing 80 percent of the window (the `snapshot-window` event fires there too). To raise the window on every member, run `db.adminCommand({setParameter: 1, minSnapshotHistoryWindowInSeconds: 1800})`. It costs WiredTiger cache and disk for the extra history, so size it to the longest feed lag you expect.

### The writer lease and takeover

The lease works as above: one instance feeds, the others serve devices and take over when the lease lapses (`changes.leaseSeconds`, 15). The difference is a writer that dies in the middle of a transaction. MongoDB ends such a transaction only after `transactionLifetimeLimitSeconds` (60 by default), and the lease document is held until then. Takeover can therefore take up to about 75 seconds instead of about 15. Pulls and pushes are unaffected meanwhile. A clean shutdown releases the lease at once.

Since asks for no change to that cluster-wide setting. Give the role `inprog` and `killAnySession` and a standby ends the dead writer's session with `killSessions` instead. It matches only sessions whose application name is `since-feed <database>`, never any other session.

`check-config` refuses `changes.transactionSeconds` or `push.transactionSeconds` at or above `transactionLifetimeLimitSeconds` when it can read the setting.

### Pushes

A push is one multi-document transaction with `w: majority`. There are no row locks to wait on: a concurrent write to the same document makes one transaction fail with a write conflict, which Since retries once and then answers `503` with `detail: contended`. A transaction that waited past the server's lock limit, or ran past `push.transactionSeconds`, is `503` with `detail: locked`. `push.lockTimeoutSeconds` does nothing on MongoDB.

**A dropped or renamed collection.** A push never creates a collection, and never answers `gone` for a document of one that is missing: an insert, an edit or a version check against a synced collection that was dropped or renamed away fails the push with `503` and an error naming the collection, since a collection created by an insert would lack its validator and indexes, and a device told `gone` drops a row no pull brings back once the collection is renamed back. Rename it back or create it again as it was; devices send the push again. The check runs outside the push's transaction, so a drop or rename in the moment between the check and the write is not caught.

**There is no share lock on parents.** The section "The share lock a push takes" above does not apply: an office update of a parent never waits for a push. Instead, pushes serialize on the `since_locks` documents, so two Since pushes cannot race on a parent. The protection against write skew covers only Since pushes: against your application's own transactions the guarantee is weaker, and the connector page states exactly what happens when an application deletes or moves a parent in the same few milliseconds as a push touches its children. `check-config` counts `scopeFk` children whose parent is missing and warns.

### Purge

Deleted entries older than `changes.retentionDays` are purged by the lease holder, in batches of `changes.batchRows`, each batch one short transaction, as above. There is no VACUUM: WiredTiger reuses freed space, and `compact` returns it to the operating system if you need that. Purge writes one oplog entry per purged document, which is the MongoDB form of the WAL cost.

### Restores and failover

| Scenario | Result for devices |
| --- | --- |
| `mongorestore --drop` of the database while Since runs | Drop events of synced collections start a rebuild. The restored, older `since_changes` trips the position guard and a new generation starts. The stream, resumed from the restored feed position, replays the restore's own drop of `since_changes`; with `since_changes` there again, that is taken as a restore too (new generation, rebuild of every collection), not as a missing setup. Cursors past the restore point get `409 restored`. Others see nothing |
| A restore with Since stopped | The stored resume token is older. It resumes if it is still in the oplog (replaying the restore's drops as above), otherwise Since rebuilds. Same result |
| A file system snapshot or point-in-time restore of the replica set | The oplog is new, so the stored token no longer resumes. Taken as a restore: new generation, rebuild. Same result |
| The database restored into another replica set | The replica set name in the identity differs: every cursor gets `409 restored` |
| A restore of `since_changes` from a `mongodump` taken while Since was writing, without `--oplog` | Handled. Such a dump reads document by document, so it can hold entries and an `applied_through` above its position counter. Since moves the counter past the highest of them when it next takes the writer lease (at once when the restore is under a running writer, else at start), logs it, and starts the new generation above them, so no position is handed out twice. Cursors past the restored entries get `409 restored` |
| A failover that loses nothing | The stream resumes from the stored token on the new primary. Generations are unchanged. No 409 |

Writes that were not majority-committed and were rolled back on the old primary were never in the stream or in `since_changes`.

A primary-secondary-arbiter set with a secondary down cannot acknowledge majority writes. The feed and pushes stop (change streams stop too). This is documented and not worked around.

**Replays.** The feed merges consecutive source transactions into one write transaction, written in batches. When one fails between batches, the replay may merge fewer, so it reads the entries the failed attempt wrote and gives every `scopeFk` child it left with only a deleted entry a live row under its parent's current scope. That read comes in pages of `batchRows`, but what it collects is not bounded by them: it is at most the entries of one interrupted write transaction. Children of a collection the transaction emptied stay deleted.

### What to watch

| Where | What |
| --- | --- |
| `since_feed_image_lag_seconds`, `since_feed_snapshot_window_seconds`, `since_feed_late_images_total`, event `snapshot-window` | How close the feed is to the snapshot history window |
| `since_changes_feed_lag_seconds`, `since_changes_purge_horizon` | Feed lag and purge progress, as on Postgres |
| Log events `rebuild-needed`, `feed disconnected; reconnecting` | See [Troubleshooting](troubleshooting.md#in-the-server-log) |
| `db.currentOp()` | The feed's write transactions run in sessions named `since-feed <database>` |
| The oplog window (`rs.printReplicationInfo()`) | Keep it at 24 hours or more |

## SQL Server

The same ideas hold on SQL Server (one change table, a writer lease, generations, purge, restores), with these differences. The connector page, [SQL Server](connectors/sqlserver.md), has the full list of what is and is not supported.

### What Since adds

- **Database settings.** `ALLOW_SNAPSHOT_ISOLATION ON`, and Change Tracking on the database (retention 2 days, auto cleanup on) and on each synced table. Nothing else in your tables changes.
- **A `since` schema** with `since_changes`, its indexes and a few bookkeeping tables, and the `since_sync` role.
- **Reads.** A poll every second (`feed.pollSeconds`) reads the Change Tracking version. When nothing changed that is all it does.

### Questions you will be asked

- **What does `ALLOW_SNAPSHOT_ISOLATION` cost?** 14 bytes per row version and old row versions kept in `tempdb`. Size `tempdb` for it. Since's own snapshots last seconds.
- **Is `ENABLE CHANGE_TRACKING` safe on a live table?** It takes a schema-modify lock on the table. Run it in a maintenance window.
- **What breaks the feed?** A primary key change, or a nightly `TRUNCATE` and reload, costs a rebuild of that table each time.
- **Do you need server-level rights?** No. `ALTER ANY CONNECTION` and `VIEW SERVER STATE` are optional. Without them, the hung-writer alert carries the `KILL` line for you to run.
- **What retention?** The script sets 2 days. Raise it to 7 days to survive a long weekend (the server being down longer than the retention forces a rebuild). An outage longer than retention costs a rebuild, never a device re-download.

### Pushes

A push runs in one READ COMMITTED transaction, locks the rows it writes with `UPDLOCK, HOLDLOCK` and holds parents with a share lock until commit, as on Postgres. It runs at `DEADLOCK_PRIORITY LOW`, so a deadlock with your application ends the push, which is retried once. A write refused by your constraints or triggers undoes only itself.

### What to watch

`since_feed_poll_seconds` and `since_feed_poll_rows` show the poll. `since_feed_split_polls_total` rises after an outage or a very large change. `since_feed_postponed_rows` stays at zero unless a row changes faster than the poll can read it. See [Deployment](deployment.md) for the full list.
