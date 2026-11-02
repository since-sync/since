# PostgreSQL connector

Logical replication with the `pgoutput` plugin. The slot's position (an LSN) is the feed position. Since records it in `since.since_changes` in the same transaction as the changes it follows, and confirms it to Postgres only after that transaction commits. For what Since adds to the database, see [For the database administrator](../dba.md).

## What the database needs

`wal_level = logical`; a role with `REPLICATION`, `USAGE` on the schema and `SELECT` on every synced column (a column-level grant that leaves out only `exclude`d columns is enough); and a publication that lists every synced table and publishes inserts, updates, deletes and truncates. `since setup` creates the `since` schema, `since.since_changes`, the grants on it and the publication; see [`since setup`](../reference/configuration.md#since-setup). The publication must not be `FOR ALL TABLES`, which would publish `since.since_changes` too. The default replica identity is enough: a delete needs only the key. `since check-config` reports each missing piece with the statement that fixes it.

For writable tables it also checks what every create needs: `INSERT` on the primary key, the scope columns, the `scopeFk` column and every `NOT NULL` column without a default; `USAGE` on the sequence behind a `serial` column; and a database and role that are not read-only (`default_transaction_read_only`, or a standby). Without these, every device create would be refused at runtime.

**Row-level security.** Since reads and writes as its own role, so policies apply to it. A policy that hides rows from Since's role hides them from every device; one that refuses a written row, or an UPDATE policy that hides a row Since can still read, comes back to the device as `rejected`, reason `scope`, never `gone`. Give Since's role the policies its devices should see through, or `BYPASSRLS` if scope columns are the only access rule. `check-config` refuses a table with row-level security on and no policy letting Since's role read it.

**Timeouts.** `statement_timeout`, `lock_timeout` and `idle_in_transaction_session_timeout` on Since's role are fine. A push that hits one fails as a whole with `503` and is retried by the device; a bootstrap page that hits one is retried from its cursor. Keep `statement_timeout` above the slowest bootstrap page (a few seconds for 2,000 rows on an indexed scope).

**Errors from triggers.** An error a trigger or function raises is about the change, whatever SQLSTATE it chose: the change comes back `rejected`, reason `constraint`, with the message, and the rest of the push applies. Only the codes that are transient wherever they arise (`40001`, `40P01`, `55P03`, `57014`, connection, shutdown, resource and internal errors) fail the push as a whole. Logs carry the SQLSTATE, the constraint and the function, never the message, which may quote the row.

**Types.** Arrays travel as the database's array literal text (`{a,"b c"}`). `NaN` and the infinities, in `numeric` or floating-point columns, and `money`, travel as strings; push takes them back in the same form. A `timestamp with time zone` carries the offset the database renders; a `timestamp` without one is read as UTC and marked `Z`.

**Generated columns** are never synced: Postgres leaves them out of the WAL before version 18. Devices that need the value compute it, or read a plain column your database keeps up to date.

**Audit triggers** that read `since.sub` and `since.device` should also check `current_user` is Since's role: any session can set those settings, and only Since's are worth recording as a device's.

## The slot

Since creates the slot named in `feed.slot` on first start and resumes from the position recorded in `since.since_changes` on every later start. Postgres keeps WAL from the slot's confirmed position until Since confirms it, and Since confirms only what it has committed to `since_changes`. A stopped server therefore holds WAL; drop the slot if a server is decommissioned.

Watch `since_feed_slot_retained_bytes`: it grows while the feed is down or behind. Set `max_slot_wal_keep_size` on the database so a long outage cannot fill its disk. Use a slot and publication name of your own per database; `check-config` refuses a slot of the configured name that belongs to another database.

**A long open transaction.** Logical decoding delivers a transaction when it commits. A transaction that stays open for hours does not hold the feed back for other transactions, but the slot cannot confirm past its start, so Postgres retains WAL from there until it commits, and `since_feed_slot_retained_bytes` climbs. The rows it changed are not in `since_changes` until it commits: devices do not see them and do not skip them. Rows that are mid-flight in a change a device is waiting on hold that device's cursor: it gets an empty page with `more: true` and `Retry-After` until the change lands, then continues. If a transaction stays open long enough that Postgres invalidates the slot (`max_slot_wal_keep_size`), see below.

**What happens to the slot when something is wrong.** In each case Since rebuilds `since_changes` from your tables before the feed resumes: it compares every synced row with its entry and writes only the differences, in short transactions. Devices keep their cursors and receive only the rows that changed.

| Situation | What Since does |
| --- | --- |
| First start, no slot | Creates the slot, then fills `since_changes` from the synced tables before the feed resumes. Devices receive no changes until the fill finishes. |
| Slot present, at or behind the recorded position | Resumes at the recorded position. |
| Slot ahead of the recorded position | Logs `replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables`, starts a new generation and rebuilds. Typical after a restore of the database. |
| Slot missing (dropped, or a failover to a server without it) | Recreates it and rebuilds. |
| Slot invalidated (`wal_status = lost`, for exceeding `max_slot_wal_keep_size`) | Logs `dropped invalidated replication slot`, recreates it and rebuilds. Reports `slot-at-risk` before that, if the slot was close. |
| Slot held by another session | If the holder is an earlier Since walsender and this instance holds the writer lease, ends it. If it is not Since's, waits and never ends it. |

The rebuild is logged as `since_changes needs a rebuild: it is rebuilt now, before the feed resumes, and devices keep their cursors` (event `rebuild-needed`, with `why`), then `since_changes rebuild started`, progress lines, and `since_changes rebuild finished`. Nothing needs doing; if it is interrupted, the next start (or `since rebuild`) finishes it.

## What the feed writes

For each committed source transaction, in commit order, Since writes the changed rows to `since.since_changes`: the document's version, its scope (from its own columns, or through its parent for a `scopeFk` child), whether it is deleted, and a position. A row whose scope column is NULL, or whose jsonb path has no key, is in no scope. A change that moves a row between scopes marks the old scope's entry deleted and writes a live entry under the new scope. When a parent's scope changes, its children are rescoped in the same pass. A deleted parent leaves its children in no scope. A primary-key change is a delete of the old key and an insert of the new one. `TRUNCATE` of a synced table marks all its entries deleted, in batches.

Large transactions are applied in batches of `changes.batchRows`; devices do not see a source transaction until its last batch has committed. The entry's version is computed from the WAL row with the same canonical form the reader uses. When Postgres leaves an unchanged TOAST value out of the WAL, the version is recorded as unknown and pulls send the live version.

## Failure behavior

Connection loss reconnects with backoff from one second up to `feed.maxBackoffSeconds` (30) while HTTP keeps serving from `since_changes`. The log line is `feed disconnected; reconnecting` with the error and the delay; `since_feed_up` is 0 meanwhile. The backoff resets once streaming has started again. A server that is starting up or in recovery is retried every second without growing the delay. A session that fails before making progress, including one that starts streaming and fails on the same transaction every time (a revoked grant, say), does not reset the delay, and after two minutes without progress `feed-down` fires.

Losing the writer lease does not stop the process: the log says `the writer lease was lost; the feed stops writing and acquires it again`, the instance serves devices as a standby, and takes the lease again when it is free. A database in recovery (a standby) is refused as the feed's source: Since feeds from the primary.

A slot that cannot be created or a publication that is missing stops the server at startup, and is retried with backoff if it happens later.

## Restores and failovers

A restore of the database to an earlier point (dump and reload, point-in-time recovery, disk snapshot) answers `409` with `detail` `restored` to every device whose cursor is past the restore point, and only to those; the device pushes its pending changes and downloads again. Since rebuilds `since_changes` from the restored tables. A failover that loses nothing gives no 409. See [For the database administrator](../dba.md#restores-and-failover).
