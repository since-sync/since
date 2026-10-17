# PostgreSQL connector

Logical replication with the `pgoutput` plugin. The slot's position (an LSN) is the feed position and is stored in the journal with the entries it follows.

## What the database needs

`wal_level = logical`; a role with `REPLICATION`, `USAGE` on the schema and `SELECT` on every synced column (a column-level grant that leaves out only `exclude`d columns is enough); a publication that includes every synced table and publishes inserts, updates, deletes and truncates (`CREATE PUBLICATION since_pub FOR ALL TABLES` is the simplest); and `REPLICA IDENTITY FULL` on every synced table. `since check-config` reports each missing piece with the statement that fixes it.

For writable tables it also checks what every create needs: `INSERT` on the primary key, the scope columns, the `scopeFk` column and every `NOT NULL` column without a default; `USAGE` on the sequence behind a `serial` column; and a database and role that are not read-only (`default_transaction_read_only`, or a standby). Without these, every device create would be refused at runtime.

**Row-level security.** Since reads and writes as its own role, so policies apply to it. A policy that hides rows from Since's role hides them from every device; one that refuses a written row, or an UPDATE policy that hides a row Since can still read, comes back to the device as `rejected`, reason `scope`, never `gone`. Give Since's role the policies its devices should see through, or `BYPASSRLS` if scope columns are the only access rule. `check-config` refuses a table with row-level security on and no policy letting Since's role read it.

**Timeouts.** `statement_timeout`, `lock_timeout` and `idle_in_transaction_session_timeout` on Since's role are fine. A push that hits one fails as a whole with `503` and is retried by the device; a bootstrap page that hits one is retried from its cursor. Keep `statement_timeout` above the slowest bootstrap page (a few seconds for 2,000 rows on an indexed scope).

**Errors from triggers.** An error a trigger or function raises is about the change, whatever SQLSTATE it chose: the change comes back `rejected`, reason `constraint`, with the message, and the rest of the push applies. Only the codes that are transient wherever they arise (`40001`, `40P01`, `55P03`, `57014`, connection, shutdown, resource and internal errors) fail the push as a whole. Logs carry the SQLSTATE, the constraint and the function, never the message, which may quote the row.

**Types.** Arrays travel as the database's array literal text (`{a,"b c"}`). `NaN` and the infinities, in `numeric` or floating-point columns, and `money`, travel as strings; push takes them back in the same form. A `timestamp with time zone` carries the offset the database renders; a `timestamp` without one is read as UTC and marked `Z`.

**Generated columns** are never synced: Postgres leaves them out of the WAL before version 18. Devices that need the value compute it, or read a plain column your database keeps up to date.

**Audit triggers** that read `since.sub` and `since.device` should also check `current_user` is Since's role: any session can set those settings, and only Since's are worth recording as a device's.

REPLICA IDENTITY FULL makes Postgres write the whole old row to the WAL on update and delete. Since needs it for two things: stamping a delete with the row's scope (the row is gone, so nothing else knows its tenant), and noticing a row that moved between scopes. The cost is WAL volume proportional to the width of updated and deleted rows.

## The slot

Since creates the slot named in `feed.slot` on first start and resumes from the journal's persisted LSN on every later start. Postgres keeps WAL from the slot's confirmed position until Since acknowledges it, and Since acknowledges only what the journal has committed. A stopped server therefore holds WAL; drop the slot if a server is decommissioned.

Watch `since_feed_slot_retained_bytes`: it grows while the feed is down or behind. Set `max_slot_wal_keep_size` on the database so a long outage cannot fill its disk. If Postgres invalidates the slot for exceeding it, Since reports `slot-at-risk`, and on its next connection drops the slot, recreates it and rotates the epoch: devices download their scope again, and nothing on the database is at risk. Use a slot and publication name of your own per database; `check-config` refuses a slot of the configured name that belongs to another database.

On start, six situations are handled:

| Journal position | Slot | Behavior |
| --- | --- | --- |
| none | missing | First run: create the slot, start there. |
| present | present, at or behind the journal | Resume at the persisted LSN. |
| present | present, ahead of the journal | The persisted position is behind the slot's confirmed position (WAL for the gap is gone): rotate the epoch, start at the slot's position. Clients bootstrap. |
| none | present | The journal is new: rotate the epoch, start at the slot's position. Clients bootstrap. |
| present | missing | The slot was dropped and WAL is gone: rotate the epoch, recreate the slot. Clients bootstrap. |
| present | invalidated (`wal_status = lost`) | Postgres removed the slot's WAL: drop it, then as for a missing slot. |

## What becomes a journal entry

Inserts and updates on a configured table in the configured schema; deletes, stamped from the old row. A row whose scope column is NULL, or whose jsonb path has no key, produces no entry. An update that changes a row's scope writes a delete under the old scope and an update under the new one. A `scopeFk` child is stamped through its parent: the parent's scope as the stream last carried it, so a parent and child written in one transaction are stamped together, or, for a parent the stream has not carried since the server started, read from the database and cached briefly. A parent that is not found is looked up once more after a short pause, for a transaction Postgres has decoded but not yet made visible.

Access revocation: when a parent's scope changes, the feed reads the parent's `scopeFk` children (`SELECT ... WHERE <fk> = <parent key>`, a thousand rows at a time in key order, so a parent with tens of thousands of children never sits in memory whole) and writes, in the same journal transaction as the parent, a delete under the old scope and an upsert under the new one for each. When a parent is deleted, any children still in the database are deleted under its scope. Children deleted by `ON DELETE CASCADE` arrive after their parent's delete, when the parent can no longer be read; the feed remembers the scope of every parent deleted in the transaction and stamps those deletes with it. If the children query fails, the transaction is not journaled and is retried, like a failed parent lookup.

The entry's version is computed from the WAL row with the same canonical form the reader uses. When Postgres leaves an unchanged TOAST value out of the WAL, the row is fetched once instead.

`TRUNCATE` of a configured table rotates the journal epoch: every client bootstraps.

## Failure behavior

Connection loss reconnects with backoff from one to thirty seconds while HTTP keeps serving from the journal. The backoff resets to one second once a session has made progress (journaled a transaction or advanced its position) before failing again, so a brief outage after a healthy run reconnects quickly. A session that fails before making progress, including one that starts streaming and fails on the same transaction every time (a revoked grant, say), does not reset the delay, and after two minutes without progress `feed-down` fires. A journal write failure stops the server. A slot that cannot be created or a publication that is missing stops the server at startup and is retried with backoff if it happens later.
