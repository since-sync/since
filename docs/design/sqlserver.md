# SQL Server sync: design (draft)

Status: proposed for milestone 5 of the [roadmap](../../design/roadmap.md); nothing here is built. It gives Microsoft SQL Server what the Postgres implementation of [since_changes](since-changes.md) and the [MongoDB design](mongodb.md) give: the same sync semantics, with the limits below. The [wire protocol](spec-wire.md), the [device contract](spec-device.md) and the [version encoding](spec-version.md) do not change.

Since stays a transport: it validates no data and runs no business rules. Every decision below is about moving rows correctly, never about judging them.

## 0. Summary of decisions

**Change Tracking, not CDC.** [since_changes](since-changes.md) section 14 left SQL Server open with a lean towards change data capture (CDC). This design reverses that and uses Change Tracking, for these reasons:

- Change Tracking is in every edition, Express included, and in every Azure SQL Database tier. CDC needs the job scheduler service that runs its capture and cleanup jobs, which Express does not have, and on Azure SQL Database it is limited to the larger tiers.
- Turning Change Tracking on needs `ALTER DATABASE` once and `ALTER` on each table. Turning CDC on for a database needs a server administrator (`sysadmin`).
- CDC copies whole row images (before and after) into change tables in the same database, which roughly doubles the log and storage of synced writes. Since needs keys only, which is all Change Tracking keeps.
- Change Tracking is visible at commit; CDC lags behind its capture job's log scan (seconds by default).

What Change Tracking costs, stated plainly:

- **It is on the application's write path.** The server writes a small keys-only row into an internal side table inside the application's own transaction, for every tracked row it changes. This breaks the letter of the goal "nothing on the application's write path" in [since_changes](since-changes.md) section 2. It is accepted because it is a server feature, not a trigger: no code of Since runs in the application's transaction and no column is added to any table. The cost per write is measured and published (section 11).
- **Net changes only.** Change Tracking reports, per row, that it changed since a version, and the last version that changed it; never the states in between. Since reads the row as it stands at the poll. So intermediate states are folded together and source transactions cannot be separated exactly (section 4.3). Devices still receive a real committed state of the database after every poll.

CDC stays a possible later source: a second feed reading `cdc.fn_cdc_get_all_changes_*` by LSN would give exact transactions and images, on the same store, the same setup of `since_changes` and the same pull and push. It is not in this release (13.2); the capture side stays a separate interface so a CDC source can be added later for a customer who already runs CDC.

| Topic | Postgres (v0.1.0) | SQL Server (this design) |
| --- | --- | --- |
| Change table | `since.since_changes` in the app database | Same name, schema and columns, in T-SQL types (2.2) |
| Position counter | `{"n"}` in the `position` row, moved under the lease row lock | Same row, moved by one `UPDATE ... OUTPUT` in the fenced transaction |
| Lease fence | `UPDATE ... WHERE owner AND expires > clock_timestamp()` | Same `UPDATE` with `SYSUTCDATETIME()`; the exclusive row lock is held to commit; a second `Acquire` waits at most one second (`SET LOCK_TIMEOUT 1000`) |
| Feed | Logical slot, pgoutput | Polling of `CHANGETABLE(CHANGES ...)` every `feed.pollSeconds`, rows joined in one snapshot transaction |
| Feed position | LSN | Change Tracking version (`bigint`) in `feed_position` |
| Row images | pgoutput tuple | Rows as they stand at the poll's snapshot (net changes, coalesced) |
| Grouping | One source transaction | One poll; the shared `SYS_CHANGE_VERSION` orders rows but is not trusted as a boundary (4.3) |
| Feed lost | Slot lost or behind | Retention passed (`CHANGE_TRACKING_MIN_VALID_VERSION` above the recorded version), per table; the version going backwards is a restore signal (4.8) |
| Pull snapshot | REPEATABLE READ | `SNAPSHOT` isolation transaction (`ALLOW_SNAPSHOT_ISOLATION ON` required) |
| Push | One transaction, savepoints, `FOR UPDATE`, `FOR SHARE` | One `READ COMMITTED` transaction, `SAVE TRANSACTION` per write, `UPDLOCK, HOLDLOCK` on written rows, `HOLDLOCK` on parents; deadlock 1205 retried once |
| 503 classes | SQLSTATE codes | SQL Server error numbers mapped onto the same SQLSTATE vocabulary (8.5) |
| Setup | `since setup` prints SQL | Prints a T-SQL script; the `ALTER DATABASE` lines need a database owner once |

## 1. Not supported in this release

| Not supported | Why | What the operator sees |
| --- | --- | --- |
| A synced table without a primary key | Change Tracking cannot be enabled on it; a unique index is not accepted. | check-config error naming the table (13.2) |
| SQL Server before 2016 | `OPENJSON`, `JSON_VALUE` and `JSON_MODIFY` on bookkeeping rows arrive in 2016; 2014 and older are out of support. | check-config error naming the version (13.2) |
| Database compatibility level below 130 | `OPENJSON` and `JSON_VALUE` on bookkeeping rows need 130. | check-config error with the `ALTER DATABASE ... SET COMPATIBILITY_LEVEL` line |
| Columns of type `sql_variant`, `geometry`, `geography`, `hierarchyid` or a CLR type | No single canonical value; the driver returns their internal bytes. | check-config error naming the column, with the `exclude` hint |
| Writable tables whose key is not a single `uniqueidentifier` (an integer, `IDENTITY`, string, `char`/`nchar` or decimal key, whatever the collation) | Devices create rows offline and must mint the key themselves, the Postgres rule (7.1). | check-config error naming the column; read-only is allowed |
| Key text longer than 1,000 bytes, scope text longer than 500 bytes | Index key size limit of 1,700 bytes (2.3). | The feed raises a critical event naming the table and stops before the poll, as MongoDB does for an unsupported `_id` |
| Readable secondaries of an availability group as the source | Pulls are served from the primary ([since_changes](since-changes.md) section 3); Change Tracking functions run on the primary. | check-config error when `ApplicationIntent=ReadOnly` is in the URL |
| Temporal history tables, memory-optimized tables, external and graph tables | No Change Tracking on them. | check-config error naming the table |
| CDC as the change source | Section 0. | Not offered |

## 2. since_changes on SQL Server

### 2.1 Where it lives

Schema `since`, table `since_changes`, in the application database, exactly as on Postgres: a backup and restore of the database carries it, and the restore rules of 9.2 depend on that. Change Tracking is never enabled on it, so Since's own writes cannot enter the feed; check-config errors if it is.

### 2.2 The table

```sql
CREATE TABLE since.since_changes (
  row_id       bigint IDENTITY(1,1) NOT NULL,
  source_table varbinary(128)  NOT NULL,   -- UTF-8 bytes
  doc_id       varbinary(1000) NOT NULL,   -- UTF-8 bytes of the canonical key text
  scope        varbinary(500)  NOT NULL,   -- UTF-8 bytes of the canonical scope key
  version      char(34)      NULL,          -- h:<32 hex>; never NULL on SQL Server (4.4)
  edits        int           NULL,
  position     bigint        NULL,
  txn          bigint        NULL,
  changed_at   datetime2(6)  NULL,          -- UTC
  parent       varbinary(1000) NULL,       -- UTF-8 bytes
  deleted      bit           NOT NULL CONSTRAINT since_changes_deleted_df DEFAULT 0,
  data         nvarchar(max) NULL,          -- bookkeeping JSON on '~since' rows
  CONSTRAINT since_changes_row PRIMARY KEY CLUSTERED (row_id)
);
ALTER TABLE since.since_changes SET (LOCK_ESCALATION = DISABLE);
```

- **Byte order.** `doc_id`, `scope`, `parent` and `source_table` are `varbinary` holding the UTF-8 bytes of the text. SQL Server compares `varbinary` byte by byte, so `ORDER BY` and `>` give exactly the order `changes.ComparePositions` and the local journal use, on every version from 2016, with no collation involved. `nvarchar` with a `BIN2` collation would compare UTF-16 code units, which puts characters above U+FFFF before U+E000 to U+FFFF; the UTF-8 collations that avoid it arrive only in 2019. The spike (package 0) asserts the order on a vector of tricky strings.
- **Written and read as text in Go, bytes in the database.** The store converts at its edge: Go strings are sent as `[]byte` parameters (`[]byte(s)`, already UTF-8) and scanned back with `string(b)`; nothing above the store sees bytes. Comparisons in queries (`doc_id > @d`, `scope IN (...)`) take `varbinary` parameters, never strings, so no implicit conversion turns a seek into a scan. Equality is exact except for one SQL Server rule found in the first real run: `varbinary` comparison ignores trailing zero bytes, so `0x61` equals `0x6100`. A key or scope text ending in U+0000 would therefore collide with the same text without it. Since treats any key, scope or table name that contains U+0000 as malformed: a push with one is refused (the connector reports it as malformed; through the API it shows as a rejected row), and a source row with one stops the feed with a critical event until the row is fixed, the same handling as a key over the length limit. No case folding, no trailing-space rule otherwise, unlike `varchar` comparisons (7.1).
- **Lengths are bytes.** 1,000 bytes of key text, 500 of scope text, 128 of table name; a non-ASCII character takes two to four of them. Text longer than that is refused as in section 1. For a DBA reading the table by hand, `CAST(doc_id AS varchar(1000))` shows ASCII keys; the connector page gives a small view, `since.since_changes_text`, that decodes the columns for display (it is not used by Since).
- **Clustered on `row_id`.** The Postgres primary key `(source_table, doc_id, scope)` can be up to 1,628 bytes, above the 900-byte limit of a clustered key, so it becomes a unique nonclustered index (2.3) and the table is clustered on a narrow identity column that every secondary index carries.
- **Lock escalation off.** Purge and `MarkTableDeleted` touch up to `changes.batchRows` rows (default 5,000), which is where SQL Server escalates to a table lock; that would block pushes reading entries on a database without RCSI.
- **Bookkeeping rows** keep the doc ids and JSON shapes of `internal/changes`. `data` is JSON text; times are RFC 3339 UTC strings, compared in T-SQL as `CONVERT(datetime2, JSON_VALUE(data, '$.expires'), 127)`. `feed_position` is `{"version": <bigint>, "from": <bigint>}`: the end of the last applied poll and its start (4.2). A seeded `identity` row holds `{"id": <32 hex>}` (3.4).

### 2.3 Indexes

| Name | Keys | Options | Why |
| --- | --- | --- | --- |
| `since_changes_pk` | `source_table, doc_id, scope` | unique | The Postgres primary key |
| `since_changes_live_idx` | `source_table, doc_id` | unique, `WHERE deleted = 0` | One live entry per document |
| `since_changes_scope_position_idx` | `scope, position, doc_id` | `INCLUDE (deleted)` | Page selection; covered first-sync count (9.4) |
| `since_changes_position_idx` | `position, scope, doc_id` | | Local journal tailing; purge by position |
| `since_changes_parent_idx` | `source_table, parent` | `WHERE parent IS NOT NULL` | Children of a batch of parents |

Filtered indexes need `ANSI_NULLS`, `QUOTED_IDENTIFIER` and the other ANSI options on in every session that writes the table. The driver's login sets them; Since asserts them on each new connection and check-config reports a database default that differs.

### 2.4 Positions

- `NextPositions(n)`: `UPDATE since.since_changes SET data = JSON_MODIFY(data, '$.n', CAST(JSON_VALUE(data, '$.n') AS bigint) + @n) OUTPUT CAST(JSON_VALUE(inserted.data, '$.n') AS bigint) WHERE source_table = '~since' AND doc_id = 'position' AND scope = ''`, inside the fenced transaction; first is the result minus n plus one. An aborted transaction leaves no gap.
- Monotonic across instances: only the lease holder writes, and the fence holds the lease row's exclusive lock to commit (3.2), so two writers can never both reach the counter.
- `MarkTableDeleted`, `SetAppliedThrough` and `Set` keep the Postgres rules and tests unchanged.

### 2.5 The counter regression guard

Unchanged: the store keeps the highest position it has seen committed (reset on Acquire); `Begin` reads the counter right after the fence and `NextPositions` checks it; a counter below the guard is `ErrRestored`, the session ends, the next Acquire starts a new generation after the counter as it now stands. On SQL Server the usual cause is `RESTORE DATABASE ... WITH REPLACE` while Since runs (the restore kills Since's sessions; the first write after reconnecting trips the guard) or an availability group failover that lost its asynchronous tail.

## 3. The writer lease and generations

### 3.1 Time

The fence is decided by identity (owner and generation). The server clock, `SYSUTCDATETIME()`, is used only for expiry; no client clock is compared with anything.

### 3.2 The fence

Write transactions run at `READ COMMITTED` (with or without RCSI; the `UPDATE` reads the current row under an update lock either way). The first statement:

```sql
UPDATE since.since_changes
   SET data = JSON_MODIFY(data, '$.expires',
              CONVERT(varchar(33), DATEADD(millisecond, @ttl, SYSUTCDATETIME()), 127))
 WHERE source_table = '~since' AND doc_id = 'lease' AND scope = ''
   AND JSON_VALUE(data, '$.owner') = @owner
   AND CAST(JSON_VALUE(data, '$.generation') AS bigint) = @gen
   AND CONVERT(datetime2, JSON_VALUE(data, '$.expires'), 127) > SYSUTCDATETIME();
```

`@@ROWCOUNT = 0` is `ErrLeaseLost` (or `ErrNotSetUp` when the row is missing). The exclusive lock on the lease row is held until the transaction ends: the Postgres row lock under its own name. `Extend` repeats it; `Commit` runs it once more and then `COMMIT`; `CheckPlan` reads `position` and `applied_through` in the transaction. A lost connection during `COMMIT` is an unknown outcome: the batch is reported failed and the applier replays it, which writes nothing for what did commit; the guard is raised only on a known commit.

### 3.3 Acquire, Renew, Release

- `Acquire`: one transaction under `SET LOCK_TIMEOUT 1000`: the free-or-mine update (owner, expiry, next generation), a read of `position`, the insert of the generation row with a random 64-bit id. Error 1222 (lock timeout) means a write transaction holds the row, so its owner holds the lease: `ok = false`, as Postgres's one-second `lock_timeout`.
- `Renew`: fenced extension plus the generation's `end`; the feed core already skips it while the feeder holds a write transaction.
- `Release`: sets the expiry to now when owner holds the lease.
- The lease uses its own connection, so a renewal never queues behind pulls.

### 3.4 Generations, identity and Vouch

Generation rows, their purge and `Vouch` are the Postgres rules unchanged. `Identity` is the `identity` row's random id, generated by `NEWID()` when the setup script runs (the printed script stays byte-identical). No server name is used: in an availability group each replica has its own `@@SERVERNAME`, and a failover must not answer 409. A restore is caught by the generation ranges, the counter guard and the version check of 4.8. A copy of the database restored next to the original keeps the same identity; two deployments must not share devices, which the connector page says.

### 3.5 A writer that dies inside a transaction

SQL Server has no idle-in-transaction timeout. Three cases:

- **Process killed, host up**: the socket closes, the server rolls back at once and frees the lease row.
- **Host gone**: the server notices through TCP keepalive (the server's `KEEPALIVE` default is 30 s plus retries) and rolls back.
- **Process hung, connection up**: the transaction stays open and the lease row stays locked; a standby cannot acquire. The feeder's own transactions carry a context deadline of `changes.transactionSeconds`, so a slow writer cancels itself; only a frozen process stays.

Optional shortening, as on MongoDB: every Since connection sets `app name` to `since-feed <database>` or `since-serve`. When the login also holds `VIEW SERVER STATE` and `ALTER ANY CONNECTION` (optional, 10.3), a standby that finds the lease expired but gets 1222 on it looks in `sys.dm_exec_sessions` for a `since-feed <database>` session with an open transaction, sleeping longer than the lease, and runs `KILL` on it; never on any other session. Without those rights it raises a critical event once, naming the session id and the `KILL` line for the DBA.

This takeover is optional, as on MongoDB, and the store conformance suite does not depend on it: its `IdleWriterFreesTheLease` case has the harness end the idle transaction by hand (`Database.KillIdle`, which on a server that never ends idle transactions kills it as an operator would), so the suite passes with or without the rights. The optional path has its own tests, with and without the rights (11.1).

## 4. The change feed

### 4.1 Session outline

The feed runs on `internal/changes/feedcore` as MongoDB does: `Side` holds the lease for the process, `Starter.Start` makes the start-of-session decisions, housekeeping and the gauges are shared. The SQL Server part supplies `StreamStart`, the recorded position reader (`{"version"}`), the `LostReason` wording and the polls that become `apply.Txn` values.

`StreamStart(recorded, found)`: none recorded gives the current version and `lost = false`; a recorded version that any configured table can no longer serve (4.8) gives the current version and `lost = true`; else the recorded version.

### 4.2 The poll

Every `feed.pollSeconds` (default 1,000, 13.2), on the feed's read connection:

1. `@to = CHANGE_TRACKING_CURRENT_VERSION()`, in its own statement, before the snapshot starts. Equal to the last poll's `@to`: idle (4.6), once one statement has read every table's minimum valid version and found none moved (13.3). Below it: restore signal (4.8).
2. `@from` is the previous poll's start, not its end: each poll reads one poll of overlap (below).
3. `BEGIN TRAN` at `SNAPSHOT` isolation. The snapshot starts at the first read, after `@to` was taken.
4. For each configured table: `CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(@t))` above `@from`, or NULL, is lost history for that table (4.8). The check sits inside the snapshot, as Microsoft's documented pattern requires, so cleanup cannot race it.
5. For each configured table, in pages of `changes.batchRows` by key:

```sql
SELECT ct.SYS_CHANGE_VERSION, ct.SYS_CHANGE_OPERATION, ct.<key columns>, t.<synced columns>
  FROM CHANGETABLE(CHANGES dbo.orders, @from) AS ct
  LEFT JOIN dbo.orders AS t ON t.id = ct.id
 WHERE ct.SYS_CHANGE_VERSION <= @to AND ct.id > @after
 ORDER BY ct.id;
```

6. A row present in the join is an upsert with the row as the snapshot sees it, whatever the operation letter says (an `I` or `U` folded with later changes, or a `D` followed by a new insert). A row absent is a delete. Since never trusts the letter alone.
7. `COMMIT` the read, apply (4.3) with `changed_at` set to the time `@to` was read (`SYSUTCDATETIME()` in the same statement as step 1), record `@to` and `@from` with `applied_through` in the poll's last write transaction.

**One poll of overlap.** A commit whose version is at or below `@to` but which is not yet visible when the snapshot starts would be skipped if the next poll began at `@to`. So the next poll begins at this poll's start: everything since `@from` is read again. A row read twice writes nothing the second time, because its hash, scope and parent match its entry. The overlap, not a test, is what guarantees that a commit that becomes visible late is never skipped, provided it becomes visible within one poll interval; the package 0 test measures that this holds by a wide margin. The cost is that each poll re-reads the previous poll's changed keys, which is small next to the rows themselves.

The roadmap's "on-demand polling" is part of the interval decision: a check or pull on the feeding instance that finds the last poll older than `feed.pollSeconds / 4` may wake the poller at once.

### 4.3 Grouping: what `SYS_CHANGE_VERSION` gives

Every row changed by one transaction carries the same `SYS_CHANGE_VERSION`, the commit version of that transaction, so the rows of a poll fall into runs of equal version in commit order. But a row changed in version 5 and again in version 9 is reported once, at 9. So a run of version 5 is the transaction of version 5 minus every row a later transaction touched again. Applying the runs as separate source transactions would expose states that never existed: after run 5, a pull would see row x of transaction 5 but not row y of the same transaction, whose entry moves only with run 9.

**Decision: the poll is the unit.** One poll is one `apply.Txn`, of any size, applied in batches of `changes.batchRows` with `applied_through` moved once after the last batch, as Postgres applies a large transaction. A pull sees the database either as of the previous poll or as of `@to`, both real committed states. The version runs are used for:

- position order: within each tier of the design's order (deletes children first, then upserts parents first by depth), rows are taken in version order, then by key, so positions follow commit order where it is known;
- `txn` spans the poll (its first position), so a page boundary inside a poll reports `openGroup`, which is true;
- a consistency assertion in tests: rows of one test transaction share one version.

The cost for devices is the one MongoDB's merged groups have: `openGroup` is reported more often under steady writes, and intermediate states inside a poll interval are never sent.

### 4.4 Rows at the poll's snapshot, and long polls

Rows come from the same snapshot as the change list, filtered to `SYS_CHANGE_VERSION <= @to`. A row changed after `@to` and visible in the snapshot carries a version above `@to` and is left to the next poll, so every row read is in its state as of `@to`: the poll applies the database as it stood at `@to` (or a later poll's re-read of it, through the overlap). Nothing is ever unknown: every entry has a version.

The snapshot holds row versions in `tempdb` for as long as the poll reads. A normal poll reads milliseconds of changes. After an outage it may read millions of rows. Bound: `feed.pollSnapshotSeconds` (new, default 60). A poll still reading at that point commits its snapshot and reads the remaining pages each in a fresh short snapshot, keeping `@to` as the poll's end. In this fallback only, a row may be read in a state newer than `@to`, and the next poll reports it again and writes nothing or the newer state. That is the MongoDB fallback of its section 4.4 and is correct for the same reason (each entry comes from a state at least as new as its change; the next poll covers everything after `@to`). What may differ is transient: a child read in a state whose new parent has no entry yet gets scope `''` until the next poll. Gauges `since_feed_poll_seconds` and `since_feed_poll_rows`, counter `since_feed_split_polls_total`, and an event `poll-split` (WARN, once per episode). A row postponed by ten polls in a row (it changes again between every poll's `@to` and its snapshot) is delivered the same way, in its newer state (12.1).

### 4.5 Commit visibility

No wait: every pull's snapshot starts after Since's own commit returned, so the applier's `WaitVisible` is nil. On the source side, a transaction at or below `@to` that is not yet visible to the poll's snapshot is caught by the next poll's overlap (4.2). Package 0 measures how late such a commit can become visible, to confirm one poll interval covers it; the design does not depend on it never happening.

### 4.6 Feed position, idle polls and progress

- `@to` and `@from` are written in the same transaction that moves `applied_through`. On restart the feed polls from the recorded `@from`, keeping the overlap; a poll replayed after a crash writes nothing where it committed.
- An idle poll records nothing. Change Tracking versions are database-wide, so writes to unsynced tables move `@to` too; when they do and no synced row changed, the new version is recorded at most once per `feed.statusSeconds`, so retention is measured from a recent point (4.8).
- `since_changes_caught_up` is 1 after a poll that found no synced change; the lag gauge is now minus the start of the oldest unapplied poll.
- Transient errors (network, failover, Azure's 40613, 40197, 40501, 49918) end the session and the feed core reconnects with its backoff; failover errors retry at the minimum interval without growing.

### 4.7 Events that are not row changes

| Event | Postgres analogue | SQL Server behaviour |
| --- | --- | --- |
| `TRUNCATE TABLE` on a synced table | TRUNCATE | Change Tracking raises the table's minimum valid version; seen at the next poll, or at the next start when Since was stopped, as lost history for that table only: a partial rebuild of it (4.8, 13.3) |
| Change Tracking disabled on a table, or the table dropped | dropping the table | Minimum valid version NULL: critical event, the session ends; check-config names it; once enabled again, the table is rebuilt |
| Change Tracking disabled on the database | dropping the slot | Every table lost: full rebuild once it is back; until then the session ends with the setup line |
| Partition `SWITCH`, `ALTER TABLE` adding a column | DDL | Ignored while running; a column change alters the table's configuration hash, so the next start rebuilds that table, as on Postgres |
| `since.since_changes` dropped | dropping `since` | `ErrNotSetUp` |

### 4.8 Lost history: retention expiry and the version going backwards

- **Retention passed** (`CHANGE_TRACKING_MIN_VALID_VERSION` above the recorded version, for some tables; or risen since the feed last saw it and now equal to the recorded version, which is a `TRUNCATE` or Change Tracking turned off and on, 13.3). Change Tracking has discarded changes the feed has not read. Since marks a partial rebuild of those tables, plus every table whose `scopeFk` parent is among them (a child's scope comes from its parent's entry, which the rebuild may change), with `@to` as `from`, logs `event=rebuild-needed` with the table names, and rebuilds (section 5). It is not a restore signal: the generation stays, cursors stay valid, and the rebuild writes only what differs. When every table is lost at once it is the whole-database rebuild of the feed core's `lost` path.
- **Version backwards** (`CHANGE_TRACKING_CURRENT_VERSION()` below the version the feed last read or recorded). The database went back: a restore or a failover that lost a tail. Restore signal: the session ends with `CauseRestoreDetected`, releases and acquires the lease (new generation after the counter as it now stands), and `StreamStart` decides again from the restored `feed_position`. Because `since_changes` was restored with the same data and the same Change Tracking state, the restored position usually still resumes: no rebuild is needed, only the new generation. If it does not resume (restored from a backup older than retention), it is the retention case above.
- The counter guard (2.5) catches the same restore from the store side, at the first write; whichever trips first wins and both lead to the same path.

## 5. Rebuild

The neutral `internal/changes/rebuild` package is used as is. SQL Server supplies:

1. **Position first.** `@t0 = CHANGE_TRACKING_CURRENT_VERSION()` is stored as the mark's `from` and the new feed position.
2. **Scan.** `ScanTable`: `SELECT TOP (@n) ... WHERE <key> > @after ORDER BY <key>` (composite keys as a row comparison written out), each page in its own short `SNAPSHOT` transaction so the scan never blocks or is blocked by application writers. Key order is SQL Server's order for the key type (for `uniqueidentifier` it is not the text order); the rebuild never compares it with `doc_id` order.
3. **Deletes.** `LiveKeys` pages live entries; `Exists` probes `changes.probeRows` keys per query with a table-valued parameter.
4. **Resume** from `@t0`. The overlap writes nothing for equal rows.

A rebuild that outlasts Change Tracking retention loses `@t0` and starts again; check-config warns when retention is below a day, and the rebuild logs its expected duration from the table sizes.

## 6. Pull

### 6.1 Snapshot isolation choices

| Setting | What it does | Since needs |
| --- | --- | --- |
| `ALLOW_SNAPSHOT_ISOLATION ON` | Lets a transaction ask for `SNAPSHOT`: every statement sees the database as of its first read | **Required.** Pull reads `since_changes` and the live rows in one snapshot (the Postgres REPEATABLE READ); the feed's poll reads the change list and rows in one |
| `READ_COMMITTED_SNAPSHOT ON` (RCSI) | Makes plain `READ COMMITTED` read versions per statement instead of taking share locks | **Not required, not changed.** It changes the behaviour of every application query, so it is the DBA's choice. Since's write paths take explicit locks where it matters (3.2, 8.2) and work either way; check-config reports which is on |

`Store.BeginRead` opens a transaction with `sql.LevelSnapshot`. All reads of a pull (bookkeeping, `Page`, `HasChanges`, generations, `CountLive`, and `Fetch` through `changes.WithReadTx`) see one point in time. A snapshot takes no locks, so pulls never wait for the feed or pushes. Error 3961 (a table altered since the snapshot began) is answered as a waiting page; error 3952 (snapshot isolation not allowed) is a setup error naming the `ALTER DATABASE` line. Each read waits at most five seconds for a pool connection, then `connector.ErrBusy`.

### 6.2 Page selection, live rows and scope

Page selection is the Postgres query on `since_changes_scope_position_idx` with `TOP (@limit)` and the `(position, doc_id)` tiebreak, merged by (position, scope, doc_id) in the application. `Fetch(table, keys)` passes the keys as a table-valued parameter (or a JSON array through `OPENJSON` for composite keys) joined to the table, in batches of 500. The `scopeFk` parent join is done by the engine. A key text that cannot convert to the key's type is absent.

## 7. Keys, values and versions

### 7.1 Keys

| Key column type | Key text | Writable table allowed |
| --- | --- | --- |
| `tinyint`, `smallint`, `int`, `bigint` (not `IDENTITY`) | decimal | read-only only |
| `IDENTITY` integer | decimal | read-only only |
| `uniqueidentifier` | lowercase hyphenated, in the textual byte order (the driver's `mssql.UniqueIdentifier` undoes SQL Server's mixed-endian storage) | yes |
| `varchar`, `nvarchar` | as stored | read-only only, under any collation |
| `char`, `nchar` | as stored, padding included (never trimmed, so a row has one key text; a lookup by the text without its padding still finds the row, which comes back under the padded text) | read-only only |
| `decimal(p,0)`, `numeric(p,0)` | decimal | read-only only |
| anything else | | check-config error |

**The writable rule (decided 2026-12-15).** A writable table needs a single `uniqueidentifier` key, the Postgres rule unchanged (the shared check, `keyProblem` in `internal/config/catalog.go`): devices create rows offline and must mint the key without asking the server, and only a UUID can be minted on any device without a collision. Every other key type with a key text is read-only only; check-config refuses `writable: true` naming the column and type, and suggests no other key type. A composite key is refused for every table, read-only included, as on Postgres. An earlier draft of this table allowed writable integer keys and string keys under a case- and accent-sensitive collation; the shared rule never did, and the connector's own messages no longer suggest them.

Composite keys, were the configuration to allow them, join the parts with `connector.KeySep`. The same function renders a `scopeFk` column's value as the parent's key text. In `since_changes` the key text is stored as its UTF-8 bytes (`varbinary`, 2.2), so two key texts that differ only in case or trailing spaces are two entries there, whatever the application table's collation says; a writable table's `uniqueidentifier` key has one text per row, so it never produces such a pair.

**Collation and case.** Most databases use a case-insensitive collation (`SQL_Latin1_General_CP1_CI_AS` is the installer default). There, `abc` and `ABC` are one row to SQL Server but two key texts to a device. Key text is always the stored value, so pulls are consistent; a push could create a second local row on the device under another case, one more reason a string key is read-only only. SQL Server also ignores trailing spaces in `=` for every collation: push refuses a string key ending in a space as `malformed` (a guard; no writable table has a string key). Scope text is the stored value, compared exactly; a token claim of `A` does not match a stored `a`, which the connector page states.

### 7.2 Values for the version

The version is `version.Of` over the synced columns. Each SQL Server value is first reduced to the Go value the encoder already takes, chosen so that the same logical row has the same version as on Postgres:

| SQL Server type | Go value given to `version` | Postgres type with the same version |
| --- | --- | --- |
| NULL | nil | NULL |
| `bit` | bool | boolean |
| `tinyint`, `smallint`, `int`, `bigint` | int64 | smallint, integer, bigint |
| `decimal`, `numeric` | exact decimal text as stored, scale digits included (`1.50` for `decimal(5,2)`), as `json.Number`, never through float64 | numeric of the same scale |
| `money`, `smallmoney` | exact decimal text with four fractional digits | numeric(19,4), numeric(10,4) |
| `real`, `float` | float64 (`version.Number`) | real, double precision |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `xml` | string (UTF-8; non-UTF-8 code pages converted by the driver) | text |
| `uniqueidentifier` | lowercase hyphenated string | uuid |
| `binary`, `varbinary`, `image` | []byte | bytea |
| `date` | as the Postgres connector gives `date` | date |
| `time(n)` | as the Postgres connector gives `time` | time |
| `datetime2(n)`, `datetime`, `smalldatetime` | as the Postgres connector gives `timestamp` (no zone) | timestamp |
| `datetimeoffset(n)` | time.Time in UTC: the instant, the offset dropped | timestamptz |
| `json` (SQL Server 2025) | map[string]any / []any | jsonb |
| `rowversion` (`timestamp`) | excluded automatically: never hashed, never sent | none |
| computed columns | their value, as above; read-only to push | the same type |

- **Precision.** `datetime2(7)` and `time(7)` hold 100 ns; Postgres holds 1 µs. Parity holds for values with whole microseconds; the seventh digit, when present, is kept in the version and the wire form, and has no Postgres pair. `datetime` rounds to 1/300 s; its value is hashed as the driver returns it.
- **`datetimeoffset`.** The instant is synced, the offset is not: two values at the same instant with different offsets have the same version and the same wire form (RFC 3339 with `Z`), as Postgres's timestamptz. A device that edits the column writes it back at offset `+00:00`.
- **`rowversion`.** It changes on every write and cannot be written by push, so it is left out of the synced columns without configuration; check-config lists it as excluded.
- **Parity vectors.** `internal/connector/sqlserver/testdata/sql_vectors.json` holds one value per row above with its expected version, and the test asserts by name that each paired case equals the Postgres vector in `internal/version/testdata/vectors.json` (`int 42`, `decimal 1.50`, `-0.000123`, `money 12.3400`, `float -0`, `0.1`, `1e15`, uuid, `varbinary 0x00de5c`, `héllo`, empty string versus NULL, a whole-microsecond `datetime2`, a `datetimeoffset` at `+05:30`, a 2025 `json` object). The frozen v1 layout does not change.

### 7.3 Wire forms and values from the wire

Pull sends the client guide's Postgres forms where a pair exists: decimals and money as JSON numbers with every digit (money and smallmoney with exactly four fractional digits, `1234.5600`, the form of the Postgres `numeric(19,4)` they pair with; never the currency text of a Postgres `money`, which SQL Server has no form for, so check-config gives SQL Server money columns no money warning), floats as JSON numbers, `uniqueidentifier` as a string, binary as standard base64, dates and times as their RFC 3339 forms. The client guide gains a SQL Server column.

From the wire every column has a declared type in the catalog, so the connector implements `connector.WireDecoder` only (no stored-type rule, unlike MongoDB). Each value is sent as a parameter and converted by the server with `CAST(@p AS <declared type>)`, so decimals and `bigint` never pass through float64. A conversion error (245, 8114, 241) is `malformed`, naming the column and type, never quoting the value. **Text in code page columns (decided after the review, 2026-12-15).** Every string is sent as the driver's default `nvarchar`. The first version sent strings for `char` and `varchar` columns as `mssql.VarChar`, which the driver sends as raw UTF-8 bytes and the server reads in the column's code page: "café" was stored as "cafÃ©", the existence probe of a rebuild missed accented keys and marked live rows deleted, and key paging skipped or repeated rows. Now the server converts: one helper (`sqlval.KeyExpr`) writes every key comparison of every statement on the application's tables (push's reads and writes, Fetch, the poll's change list, the rebuild scan, the existence probe, the resume predicates of both walks) as `CAST(@p COLLATE <column collation> AS <column type and length>)`, so the conversion uses the column's own code page, the comparison seeks the key's index, and `key > @last` compares in the same collation as the `ORDER BY` that pages by it. A value written goes through `sqlval.ValueExpr` (`CAST(@p COLLATE <collation> AS varchar(max))`, so the column still refuses a value too long).

A character the code page cannot hold is never stored changed. SQL Server would silently store it as `?` or as a look-alike ("ā" as "a" in Windows-1252). Each write checks, in the same batch and before it changes anything, that `CAST(CAST(@p COLLATE c AS varchar(max)) AS nvarchar(max)) = @p` under `Latin1_General_BIN2`; when it does not hold, the write raises error 50601 and that change is refused as `22P02` naming the column, while the push's other changes go on. A key comparison applies the same round trip inside `KeyExpr` and gives NULL when it fails, so such a key names no row rather than the row of its look-alike. Reads need nothing: the driver decodes `char`, `varchar` and `text` by the column's collation, which the tests confirm for Latin1, Cyrillic, Japanese and `_UTF8` collations. Unicode columns (`nchar`, `nvarchar`) take the parameter as it is, in the column's collation.

## 8. Push

### 8.1 Transactions

A push is one transaction at `READ COMMITTED` with `SET LOCK_TIMEOUT` from `push.lockTimeoutSeconds`, `SET XACT_ABORT OFF`, `SET DEADLOCK_PRIORITY LOW` (a push is the victim of any deadlock with the application, since it is retried and the application's transaction may not be), and a context deadline of `push.transactionSeconds`.

### 8.2 Batch writer

| Batch method | SQL Server |
| --- | --- |
| `Lock(table, keys)` | `SELECT ... FROM t WITH (UPDLOCK, HOLDLOCK, ROWLOCK) WHERE <key> IN (...) ORDER BY <key>`, keys sorted. `UPDLOCK` holds an update lock on each row found to commit; `HOLDLOCK` (serializable) also locks the key range of each key not found, so a concurrent insert of that key waits. The `FOR UPDATE` of Postgres, plus protection of missing keys |
| `Share(table, keys)` | `WITH (HOLDLOCK, ROWLOCK)`: shared locks held to commit. A real share lock: an application transaction that moves or deletes the parent waits for the push, as on Postgres |
| `Entries(table, keys)` | Read of `since_changes` in the transaction: the live entry, else the newest deleted |
| `Apply(writes)` | Each write after `SAVE TRANSACTION w<i>`. Insert and update write into the table, then read the stored row back by key in the transaction (no `OUTPUT` straight to the client, which fails on tables with triggers). A refused statement rolls back to its savepoint and is reported in its result; the others stand. If `XACT_STATE()` is -1 after an error (a dooming error: a deadlock, some conversion and trigger errors), the transaction cannot continue: `Apply` returns `*connector.WriteAbortedError` and the engine's MongoDB path (rerun without it, then one transaction per change) handles it unchanged |
| `Commit` | `COMMIT`; a lost connection during it is the "outcome unknown" unavailable answer, safe to repeat |

A write that affects no row (an `INSTEAD OF` trigger that skips it, or a row-level security filter predicate that hides it) is `connector.SkippedError`.

### 8.3 Scope enforcement and `gone`

Engine code, unchanged. Because `Share` takes real shared locks to commit, the Postgres guarantee holds in full, against Since pushes and against application transactions alike; no lock rows are needed (unlike MongoDB's section 8.3).

### 8.4 Deadlocks

Locks are taken in key order within a table and in the engine's table order, so two pushes do not deadlock each other; a push and an application transaction can. Error 1205 is mapped to `40P01` and retried once by the engine, as Postgres's deadlock is; a second one answers 503 `contended`.

### 8.5 Errors and the 503 classes

| SQL Server error | SQLState given | Engine answer |
| --- | --- | --- |
| 1205 deadlock victim | `40P01` | retried once, then 503 `contended` |
| 3960 snapshot update conflict (not expected: push never writes under `SNAPSHOT`) | `40001` | retried once, then 503 `contended` |
| 1222 lock request timeout | `55P03` | 503 `locked` |
| context deadline of `push.transactionSeconds` (attention sent, transaction rolled back) | `57014` | 503 `locked` |
| network errors, 40613, 40197, 40501, 49918, 976, 983, 3906 (read-only or unavailable database) | none | source unavailable (`ErrUnavailable`) |
| 2627, 2601 unique | `23505` | `ConstraintError{Constraint: <name>}`; key values redacted for logs |
| 547 foreign key or check (told apart by the constraint's type in `sys.objects`) | `23503`, `23514` | `ConstraintError` |
| 515 NULL into NOT NULL | `23502` | `ConstraintError` |
| 2628, 8152 string truncated; 245, 8114, 241 conversion | `22001`, `22P02` | `ConstraintError` (`malformed` where the engine says so) |
| 229, 230 permission denied (column-level `DENY UPDATE` works, so read-only columns can be made by grants, as on Postgres) | `42501` | `PermissionError` |
| 271, 2113 computed column, 8102 identity column written | `42501` | `PermissionError` |
| 33504 row-level security block predicate | `42501` with policy marker | `PolicyError` |
| a trigger's `THROW` with a user error number | `P0001` | `ConstraintError{Constraint: "trigger"}` |

The mapping is pinned by `testdata/errors.json`: each a `mssql.Error` (number, state, class, message) with its expected SQLState and connector error.

## 9. Housekeeping and operations

### 9.1 Purge

`PurgeBatch` in one fenced write transaction: `DELETE TOP (@n)` of the lowest-positioned entries with `deleted = 1`, `changed_at` older than retention, position above the horizon, cut so no position is split; move `purge_horizon`. A context deadline of `transactionSeconds` gives `ErrBatchTooSlow` and the pass halves the batch, as on Postgres. Deleted rows become ghost records cleaned by the server's background task; the transaction log carries one record per row, and the DBA page says so. `PurgeGenerations` and `since purge` are shared code.

### 9.2 Restores

| Scenario | Mechanism | Result for devices |
| --- | --- | --- |
| `RESTORE DATABASE ... WITH REPLACE` while Since runs | Since's sessions are killed by the restore; on reconnect the version is below the feed's (4.8) and the counter below the guard (2.5); new generation; the restored `feed_position` resumes | cursors past the restore point: 409 `restored`; others: nothing |
| Restore with Since stopped | the restored `feed_position` resumes if within retention, else a rebuild of the tables lost; generation ids restored with the data | same |
| Point-in-time restore to a new database (Azure SQL Database, Managed Instance) | the configuration names the new database; same as above | same |
| Availability group failover, synchronous commit | Change Tracking and `since_changes` are in the database and replicated together; the feed resumes from its version on the new primary | no 409 |
| Failover that lost an asynchronous tail | both lost the same tail; version backwards or counter guard: new generation | cursors past the loss: 409 `restored` |

The Postgres restore tests are repeated with `BACKUP`/`RESTORE` in the container.

### 9.3 Local journal, totalPages, configuration hash

The store implements `local.Origin` on `since_changes_position_idx`; the journal is unchanged. `CountLive` is `SELECT COUNT_BIG(*) FROM (SELECT TOP (@cap + 1) 1 AS x FROM since.since_changes WHERE scope IN (...) AND deleted = 0 AND position <= @upTo) AS c` in the pull's snapshot, bounded to two seconds; a timeout leaves the fields out. `config.Hash` per table includes the column types from the catalog; the start-of-session logic of the feed core is shared, so removed tables and configuration changes behave as on Postgres. `KeyColumns` come from the primary key.

## 10. Configuration, setup and check-config

### 10.1 Configuration surface

| Key | SQL Server |
| --- | --- |
| `SYNC_DB_TYPE=sqlserver`, `sqlserver://` URLs, `azuresql://` for Microsoft Entra ID logins | the database comes from the `database` parameter |
| `schema` | the schema of the synced tables, default `dbo` |
| `feed.publication`, `feed.slot` | ignored; check-config warns |
| `feed.pollSeconds` (new) | default 1,000, 100 to 60,000; operators may raise it to 2,000 to 5,000. When nothing changed, a poll is one `CHANGE_TRACKING_CURRENT_VERSION()` read; the change query runs only when the version moved (13.2) |
| `feed.pollSnapshotSeconds` (new) | default 60: how long a poll's snapshot may stay open before it splits (4.4) |
| `feed.statusSeconds`, `feed.maxBackoffSeconds`, every `changes.*` key | same meaning and defaults |
| `push.lockTimeoutSeconds`, `push.transactionSeconds`, `push.maxConcurrent` | same meaning; `SET LOCK_TIMEOUT` takes the first |

### 10.2 `since setup` for SQL Server

Prints T-SQL, never connects, idempotent (every statement guarded by `IF NOT EXISTS` on the catalog views), add-only, byte-identical for the same inputs. Applied as `since setup -config F -role R > since-setup.sql && sqlcmd -S server -d app -i since-setup.sql`. In order:

1. **Once per database, needs `ALTER DATABASE` (a database owner):** `ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;` and `ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);`. The first waits for open transactions to finish before it takes effect; the script says so.
2. **Per synced table, needs `ALTER` on it:** `ALTER TABLE dbo.t ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);`. Column tracking is off: Since reads whole rows and would only pay for it.
3. **Since's own objects:** `CREATE SCHEMA since`, the table and indexes of 2.2 and 2.3, the seed rows (`lease`, `position`, `applied_through`, `purge_horizon`, `identity` with `NEWID()`).
4. **With `-role R`:** `CREATE ROLE since_sync`, the grants of 10.3, `ALTER ROLE since_sync ADD MEMBER [R]`.

Steps 1 and 2 are the only ones that change anything outside the `since` schema, and the only ones that need more than Since's own rights. A DBA who prefers can run them by hand; check-config verifies the result.

### 10.3 Privileges (the `since_sync` role)

| Grant | On | Why |
| --- | --- | --- |
| `SELECT`, `VIEW CHANGE TRACKING`, `VIEW DEFINITION` | each synced table | pull and rebuild reads, `CHANGETABLE`, the catalog (columns, keys, foreign keys, indexes) |
| `INSERT`, `UPDATE` | each writable table | push (no `DELETE`: push never deletes) |
| `SELECT`, `INSERT`, `UPDATE`, `DELETE` | `SCHEMA::since` | entries and bookkeeping; `DELETE` for purge |
| optional: `VIEW DATABASE STATE` | database | version store and log figures for check-config |
| optional: `VIEW SERVER STATE`, `ALTER ANY CONNECTION` | server | ending a hung writer's session (3.5) |

No `ALTER DATABASE`, no `db_owner`, no `sysadmin`. check-config names each missing grant with its `GRANT` line.

### 10.4 What check-config validates

Errors: SQL Server below 2016 (`SERVERPROPERTY('ProductMajorVersion')` below 13); compatibility level below 130; `ALLOW_SNAPSHOT_ISOLATION` off; Change Tracking off on the database or on a configured table; Change Tracking on `since.since_changes`; a configured table without a primary key, or of an unsupported kind (section 1); an unsupported column type not excluded; a writable table whose key is not allowed (7.1); `since_changes` missing, a wrong index, a column of `since_changes` of the wrong type (for example `doc_id` not `varbinary`), a missing seed row (each with the setup command); missing grants; `ApplicationIntent=ReadOnly`; **retention against the poll gap**: `CHANGE_RETENTION` shorter than 10 times `feed.pollSeconds` or shorter than one hour is an error.
Warnings and reports: retention below one day (an outage or a rebuild longer than it costs a rebuild); `AUTO_CLEANUP` off (the side tables grow without end); RCSI on or off and what it means; `rowversion` columns excluded; computed columns read-only; read-only tables with case-insensitive key collations; the edition, and on Express the database size against the 10 GB cap with `since_changes`'s share; ignored keys; pending rebuilds and configuration changes per table; the changes state line.

### 10.5 Editions and services

| | Notes |
| --- | --- |
| **Enterprise, Standard, Developer** | Everything in this design. |
| **Express** | Change Tracking and snapshot isolation work; cleanup is a server task, not a scheduled job. Limits that matter: 10 GB per database, `since_changes` included; 1 socket or 4 cores and about 1.4 GB of buffer pool, so the poll and purge figures are measured on Express separately. Tested in CI with the same container (`MSSQL_PID=Express`). |
| **Azure SQL Database** | Change Tracking on every tier. Snapshot isolation and RCSI are both on by default. `ALTER DATABASE CURRENT` works; there is no server-level role, so the optional `KILL` path needs the permission Azure documents for it, and `VIEW SERVER STATE` becomes `VIEW DATABASE STATE`. Transient errors (40613, 40197, 40501, 49918) are part of normal life and are mapped to unavailable. **Serverless tier: the poll every second keeps the database from auto-pausing**, which costs money; the connector page says so and suggests a longer interval or a provisioned tier. Logins by Microsoft Entra ID through the driver's `azuread` package. |
| **Azure SQL Managed Instance** | Behaves as Enterprise for this design; server-level permissions exist, so the optional `KILL` path is as on SQL Server. Point-in-time restore creates a new database (9.2). |
| **Amazon RDS for SQL Server** | Change Tracking is supported; the master login is not `sysadmin` but holds `ALTER DATABASE` on its databases, which is all setup needs. Not tested in CI. |

### 10.6 What your DBA will ask

- **What does `ALLOW_SNAPSHOT_ISOLATION` cost?** 14 bytes per row version and old row versions kept in `tempdb`; size `tempdb` for it. Since's own snapshots last seconds.
- **Is `ENABLE CHANGE_TRACKING` safe on a live table?** It takes a schema-modify lock on the table; run it in a maintenance window.
- **What breaks the feed?** A primary key change, or a nightly `TRUNCATE`-and-reload, costs a rebuild of that table each time. List such jobs before go-live.
- **Do you need server-level rights?** No. `ALTER ANY CONNECTION` and `VIEW SERVER STATE` are optional; without them, the hung-writer alert carries the `KILL` line for you to run.
- **What retention?** Raise `CHANGE_RETENTION` to 7 days if Since can be down over a long weekend; an outage longer than retention costs a rebuild, never a device re-download.

### 10.7 The driver

`github.com/microsoft/go-mssqldb`, pure Go, through `database/sql`, pinned in `go.mod` at v1.9.3 (the newest release that builds with Go 1.24; v1.10 and later require Go 1.25). What this design uses: `sql.LevelSnapshot` and `sql.LevelReadCommitted` in `BeginTx`; cancellation by TDS attention (a context deadline rolls the transaction back on the server); `mssql.UniqueIdentifier` for key text; decimals and money returned as exact text; `mssql.VarChar` for `varchar` parameters (7.3); table-valued parameters for key batches; `mssql.Error` with its number for 8.5; TDS 8 strict encryption for SQL Server 2022 and later, and `encrypt=true` by default. No cgo, so the static binary stays.

## 11. Test strategy

### 11.1 Layers

| Layer | Needs | Content |
| --- | --- | --- |
| Unit | nothing | SQL vectors and their parity with `vectors.json`; key text and its inverse for each key type, composite keys, `uniqueidentifier` byte order; `FromWire` per type; poll ordering (tiers, then version, then key) from recorded poll results; the error vectors of 8.5; the feed core against `changestest` |
| Spike | `SINCE_TEST_MSSQL` | Package 0: the server behaviours this design relies on, each a test that stays in the suite |
| Store conformance | `SINCE_TEST_MSSQL` | `storetest.Run` with a SQL Server harness: `CutOff` is `KILL` of the writer's session; `KillIdle` is `KILL` too (the server never ends an idle transaction by itself); `Stall` is `WAITFOR DELAY` inside the transaction; `SetCounter`, `Doc`, `SetDoc`, `RemoveDocs`, `Backup` are plain T-SQL on an admin connection. Extra: the optional `KILL` takeover with and without the rights |
| Feed | `SINCE_TEST_MSSQL` | Every rule of design section 5 on a fixture database with `scopeFk` children: child before parent, scope move, delete, a 20,000-row transaction applied in batches with `applied_through` moving once, a row changed twice between polls (one entry, newer state), insert then delete between polls (nothing), delete then reinsert (upsert); 1,000 writers' transactions against a 10 ms poll with every device equal to the source (no change missed: the overlap of 4.2); retention expiry forced with `CHANGE_RETENTION = 1 MINUTES` and `sys.sp_flush_CT_internal_table_on_demand` (partial rebuild of that table only); `TRUNCATE`; Change Tracking disabled and enabled on a table; a long poll forced past `feed.pollSnapshotSeconds` (split, gauges, event); writes to `since_changes` never in the feed |
| Fault injection | `SINCE_TEST_MSSQL` | Writer session killed mid-transaction (no position handed out twice, positions contiguous); a hung writer (lease kept until `KILL`); deadlock created by two sessions locking in opposite order (1205 retried once); a lock held by an application transaction (1222 to 503 `locked`); database set `OFFLINE` and back (unavailable, then resume); `ALTER DATABASE ... SET SINGLE_USER WITH ROLLBACK IMMEDIATE` during a push and a feed write |
| Pull and push | `SINCE_TEST_MSSQL` | The connector-neutral HTTP harness: SQLite devices at page sizes 1, 7 and default under churn, every device equal to the source; each 409 reason; waiting page; totalPages and its timeout; the push decision table for three strategies on both paths; a unique and a foreign key refusal inside a batch (savepoint: others applied); a dooming error (rerun path); a parent moved by an application transaction while a push holds its share lock (the move waits); every vector pulled and pushed back unchanged writes nothing and makes no Change Tracking entry; RCSI on and off |
| Restore | `SINCE_TEST_MSSQL` | 9.2 with `BACKUP DATABASE` and `RESTORE ... WITH REPLACE`, Since running and stopped |
| Load | `SINCE_TEST_MSSQL` | The application write cost of Change Tracking (latency and log bytes per write with it on and off), published; counter throughput; a poll of 1M changed rows; purge of 2M deleted entries with application writes running; query plans of page selection, `Lookup`, `Children`, purge and the count asserted to seek the indexes of 2.3; the same on Express |
| Chaos | container | The chaos model run, handovers with a killed writer, retention expiry under load, both `removedTables` modes with a kill in the middle |

Every package starts with its failing test, committed first and shown failing for the expected reason.

### 11.2 Getting a SQL Server

- **CI:** `mcr.microsoft.com/mssql/server:2022-latest` with `ACCEPT_EULA=Y`, `MSSQL_PID=Developer` (free for development and test) as the gating job; `2017-latest` as a second gating job, the oldest version with a Linux image; `2019-latest` as a third; `2025-latest` non-blocking until green; the Express variant of the 2022 image for the edition tests and load figures. SQL Server 2016, the minimum, has no Linux image and so no CI job: it is a tested-by-customer version, run by hand on Windows before a release that claims it, and the connector page says so. Nothing in this design uses a feature newer than 2016. The job waits for `SELECT 1` to answer, then the test helper creates a database per test. `SINCE_TEST_MSSQL=sqlserver://sa:<password>@localhost:1433`.
- **Docker locally:** the same image. It is built for x86-64; on Apple silicon it runs under the container runtime's x86 emulation, slower but correct.
- **Without Docker:** an installed Developer edition on Windows, or the Linux packages on a supported distribution. The test helper needs only the URL; it creates and drops its own databases and turns on Change Tracking and snapshot isolation itself.
- **Azure SQL Database:** a manual job before each release against a small provisioned database (transient errors, defaults, permissions), not on every commit.

## 12. Work breakdown

Seven packages. Packages 0, 3, 4 and 5 are correctness-sensitive: they touch the server behaviours the feed relies on, the lease fence, the counter, the poll's consistency or the push decision, where a mistake loses or resurrects rows silently.

### Package 0: Spike on server behaviour (correctness-sensitive; needs 1's container)

- Tests, kept in the suite: how late, under concurrent writers, a commit at or below a `CHANGE_TRACKING_CURRENT_VERSION()` read can become visible to a snapshot started afterwards, against the poll interval (the overlap of 4.2 is the guarantee; this confirms its margin); one transaction's rows share one version; `TRUNCATE` raises the minimum valid version; cleanup never removes versions above the minimum valid version seen in the same snapshot; `varbinary` order of the UTF-8 bytes equals Go byte order on the vector set, on 2017, 2019 and 2022.
- Gate: packages 3 and 4 do not start until it is green. A failed assumption changes this document first.

### Package 1: CI and local SQL Server (no dependency)

- CI jobs of 11.2, the `mssqltest` helper, `dev/sqlserver/local.sh`. Lands first so every later package runs on it.

### Package 2: Value codec, parity vectors and error mapping (needs 1 for the vectors only)

- `internal/connector/sqlserver/sqlval`: `KeyText`, `ParseKey`, `Row`, `ToWire`, `FromWire`, `ScopeText`; `testdata/sql_vectors.json` and the parity test; `testdata/errors.json` and `classify(err) error`.
- Failing test first: the parity test against the Postgres vectors. Gates packages 4 and 5.

### Package 3: Change store and setup (correctness-sensitive; needs 0, 1)

- `store.go`: `changes.Store`, `ReadTx` (snapshot), `WriteTx` (fence, counter, guard), `PageSource`, `EntryCounter`, `Purger`, `local.Origin`, `KeyColumnSource`, `ChangesState`; the optional `KILL` takeover.
- `changes.SQLServerSetupScript(...)` and `since setup` picking it; golden file and idempotence on a throwaway database.
- Failing test first: `storetest.Run` against SQL Server.

### Package 4: Polling feed and rebuild scanner (correctness-sensitive; needs 0, 2, 3)

- `feed.go`: `StreamStart`, the poll (4.2), ordering and the poll as one `apply.Txn` (4.3), the split fallback and its gauges (4.4), position recording (4.6), the event table (4.7), retention and backwards version (4.8), rebuild's position and `ScanTable`/`Exists` (5); the runner methods `cmd/since` asserts.
- Failing test first: poll ordering from recorded results (unit), then the feed rules on the fixture database.

### Package 5: Pull reads and push writes (correctness-sensitive; needs 2, 3)

- `Fetch` in the pull's snapshot; `Begin`/`Tx` and `BeginBatch`/`Batch` with savepoints and the doomed-transaction path (8.2); the error wrapper over `classify` (8.5).
- Failing test first: the push decision table, a refusal inside a batch, and a parent move racing a push.

### Package 6: check-config, serve, docs (needs 3, 4, 5)

- check-config (10.4), the catalog for SQL Server, serve accepting it, the configuration keys in `schema.json` and the reference; `docs/connectors/sqlserver.md`, a DBA section (what Since adds, the write cost of Change Tracking, setup and grants, snapshot isolation, retention, the hung-writer case, purge and the log, restores, Express and Azure notes), the client guide's SQL Server column.
- Failing test first: a check-config test per error of 10.4 against the fake source.

### 12.1 Implementer notes

- Write `expires` and every bookkeeping time with an explicit `Z`. `CONVERT(..., 127)` omits it, and the shared bookkeeping JSON is parsed as RFC 3339, which needs a zone.
- Set the session settings (`SET LOCK_TIMEOUT`, `DEADLOCK_PRIORITY`, `XACT_ABORT`, the ANSI options) on every use of a connection, never once per connection: pooled connections keep the last user's values.
- A row updated more often than the gap between reading `@to` and the snapshot's first read always carries a version above `@to` and can be postponed poll after poll. Test it with a tight update loop, and count postponed rows in a metric (`since_feed_postponed_rows`) so starvation shows. Decided after the review (2026-12-15): the feed counts, per row, the polls in a row that postponed it; the tenth (`HotRowPolls`) delivers it in the state its snapshot reads, newer than `@to`, as the split fallback of 4.4 does, logs `event=hot-rows` at WARN (tables and a count, never the key) and adds to `since_feed_hot_rows_total`. The next poll reads it again and settles it. A row updated faster than a poll can read it is so at most ten poll intervals stale. The count holds only the last poll's postponed rows.
- Rebuild pages follow SQL Server's key order, which for `uniqueidentifier` is not text order. Never compare page order with `doc_id` order.

### 12.2 Interfaces between packages

| From | To | Interface |
| --- | --- | --- |
| 0 | 3, 4 | confirmed server behaviours, or a revised design |
| 1 | all | `mssqltest.Start`, `SINCE_TEST_MSSQL` |
| 2 | 4, 5 | `sqlval.KeyText`, `ParseKey`, `Row`, `ToWire`, `FromWire`, `ScopeText`, `classify` |
| 3 | 4, 5 | `sqlserver.Store`, its read transaction through `changes.ReadTxFrom` for `Fetch` |
| 4, 5 | 6 | `connector.Connector` complete; the runner methods for `cmd/since` |

## 13. Decisions

### 13.1 Taken in this design

1. **Change Tracking, not CDC** (section 0), accepting a keys-only server write inside the application's transaction and net-change coalescing.
2. **One poll of overlap**: each poll reads from the previous poll's start, so a late-visible commit is never skipped (4.2).
3. **The poll is the unit of visibility** (4.3). Version runs order positions but are not trusted as transaction boundaries; `txn` spans the poll.
4. **Long polls split** after `feed.pollSnapshotSeconds` into fresh short snapshots, with a gauge and an event (4.4), rather than holding `tempdb` versions without bound.
5. **Retention expiry is per table and not a restore**; a version going backwards is (4.8).
6. **Snapshot isolation required, RCSI left to the DBA** (6.1).
7. **Push uses real locks**: `UPDLOCK, HOLDLOCK` on written rows, `HOLDLOCK` on parents, savepoints per write, `DEADLOCK_PRIORITY LOW`, 1205 retried once as `40P01` (8).
8. **`varbinary` holding UTF-8** for `doc_id`, `scope`, `parent` and `source_table`, clustered on `row_id`, lock escalation off (2.2).
9. **Identity is a random seeded id**, no server name (3.4).
10. **A hung writer is ended only with optional rights**; without them, a critical event with the `KILL` line (3.5).
11. **`datetimeoffset` syncs the instant**, not the offset; `rowversion` is excluded automatically (7.2).
12. **A writable table needs a single `uniqueidentifier` key**, the Postgres rule; string keys of any collation are read-only only (7.1, decided 2026-12-15).

### 13.2 Decided by the maintainer (2026-12-13)

1. **Poll interval: 1,000 ms by default**, a setting the operator may raise to 2 to 5 seconds. When nothing changed a poll is one `CHANGE_TRACKING_CURRENT_VERSION()` read and one read of the tables' minimum valid versions (13.3); the change query runs only when either moved. The documentation says so where the setting is described, because it is the first question a DBA asks.
2. **`changed_at` is the time the poll read `@to`.** Nothing that matters depends on a commit time: conflicts are decided by the row's own timestamp column, as on Postgres; the change table's time serves purge retention and operator display, and a value late by at most one poll is fine for both. The commit-time option is dropped.
3. **No CDC in this release.** The capture side stays a separate interface so a CDC source can be added for a customer who already runs CDC; the documentation names it as a later option, not a gap.
4. **Minimum SQL Server version: 2016.** `doc_id` and `scope` are stored as `varbinary` holding UTF-8 (byte order equals the canonical order), so no dependence on the 2019 UTF-8 collations. The first real environment is on-premises with rights to enable Change Tracking.
5. **A table without a primary key is refused by check-config**, with a message naming the table. The read-only comparison alternative is not built.

### 13.3 Found in the first run against SQL Server 2022 (2026-12-13)

- **Trailing zero bytes.** `varbinary` equality ignores trailing `0x00`, so texts that differ only by a trailing U+0000 are one key to SQL Server. Decided: U+0000 anywhere in a key, scope or table name is malformed (2.2). The trailing-space refusal for writable `varchar` keys (7.1) is still to be built; both land in the same check.
- **TRUNCATE.** Change Tracking does not record a truncate as deletes; it moves the table's minimum valid version to the current version and leaves the current version where it was. On a quiet database that lands exactly on the feed's start, where the plain rule (lost only when past the start) misses it. The first version caught this only for a truncate while Since ran, and only at the next tracked commit. The note here said a truncate while Since was stopped "is not seen until the version moves again"; the review found that wrong: it was never seen, and the truncated rows stayed live on every device for good. Decided after the review (2026-12-15): `feed_position` records each table's last-seen minimum valid version with the position (`{"version", "from", "minValid": {table: version}}`; a position written by the first format, without `minValid`, still reads). At start and on every poll, a table whose minimum valid version rose since it was last seen and now passes or equals the position the feed resumes from lost history: that table and its `scopeFk` children are rebuilt (4.8). An idle poll, whose current version did not move, still reads every table's minimum valid version in one statement before it counts as idle, so a truncate on a quiet database is rebuilt at the next poll. Change Tracking turned off and on for a table while Since is stopped is caught the same way. A first start records the versions with its position; a start from a first-format position takes a minimum valid version equal to the resume point as lost, which costs at most one rebuild of that table once.
- **Lease on a busy server.** `Extend` could queue behind a standby's `Acquire` on the same row and let the lease lapse. The writer now takes the row's index lock as well; 3.2 is unchanged in behaviour.
- **Permissions probe.** SQL Server has no column-level INSERT, so `HAS_PERMS_BY_NAME` per column answers NULL for it; INSERT is checked on the table, UPDATE per column.
- **Shared code.** The purge loop in `feedcore` spun when no purge interval was set and kept `Run` from returning on cancel. This affected Postgres and MongoDB too and is fixed for all three.

