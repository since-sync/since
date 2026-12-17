# SQL Server connector

Since follows your database through SQL Server's own Change Tracking. It polls the tracking tables, groups what changed, and writes each change into `since_changes` in a `since` schema of your application database, in the same transaction as the position it follows. It is built for SQL Server 2016 or later, Azure SQL Database and Azure SQL Managed Instance; it is tested on SQL Server 2022 and 2019, and the others are expected to work and not yet tested. It needs no CDC, no Enterprise edition and no agent job. For what Since adds to the database, see [For the database administrator](../dba.md#sql-server).

This connector is experimental.

## What Change Tracking is

Change Tracking is a built-in feature that remembers, for each row of a table you switch it on for, that the row changed and at which version. It does not keep the old or the new values. Since asks it "what changed after version N", then reads the current rows by key. A row that changed three times between two polls is one entry with its newest state, which is all a device needs.

It adds a small cost to each write to a tracked table (one extra row in an internal table, in the same transaction). It does not read your transaction log.

## What it needs

- **SQL Server 2016 or later**, database compatibility level 130 or later.
- **`ALLOW_SNAPSHOT_ISOLATION ON`** for the database. Since reads each poll and each pull page in a short snapshot so it never blocks your application and is never blocked by it. It keeps old row versions in `tempdb` while a snapshot is open, so size `tempdb` for it. Since's own snapshots last seconds.
- **Change Tracking on the database and on every table in `tables`**, with a retention long enough (see [Retention](#retention)).
- **A primary key on every table.** A writable table needs a single `uniqueidentifier` key, because devices create rows offline and must create the key themselves. Integer (`IDENTITY` or not), `varchar`, `nvarchar` (under any collation, binary included), `char`, `nchar` and `decimal(p,0)` keys are allowed on read-only tables only. A composite key is refused on every table.
- **A connection to the primary.** `ApplicationIntent=ReadOnly` is refused, because a readable secondary cannot give Since a consistent poll.
- **A login and database user for Since** with the rights below. `since setup` prints them.

`since check-config` reports each missing piece, and for each one it prints the answer to what your DBA will ask (see [What your DBA will ask](#what-your-dba-will-ask)).

## Setting up

`since setup` prints T-SQL. It never connects. An administrator reads it and applies it:

```sh
since setup -config since.json -role since > since-setup.sql
sqlcmd -b -S "$SERVER" -d app -i since-setup.sql
```

The script turns on snapshot isolation and Change Tracking on the database, turns Change Tracking on for each table in `tables`, creates the `since` schema with `since_changes`, its indexes and the bookkeeping rows, creates the `since_sync` role, and adds the user named by `-role` to it. It only adds, it is safe to run again, and the same inputs give the same bytes. Nothing is added to your tables.

Create the login and the database user first (`CREATE LOGIN since WITH PASSWORD = '...'; CREATE USER since FOR LOGIN since;`). The connection never comes from the config file: use `SYNC_DB_TYPE=sqlserver` with the other `SYNC_DB_*` variables, or a `sqlserver://` (or `mssql://`) URL in `DATABASE_URL`. The database name is the `database` query parameter of the URL, or `SYNC_DB_NAME`. Encryption is on by default; see Connecting below for a server with a self-signed certificate.

### Connecting

The connection is encrypted by default, and Since checks the server's certificate. A stock SQL Server presents a self-signed certificate, so the first connection fails with `x509: certificate ... not valid for any names` (or `signed by unknown authority`). The error message itself names these fixes:

- **Trust the server's authority (production).** Put the certificate authority's file in the query of `DATABASE_URL`: `sqlserver://since:PASSWORD@db.example.com:1433?database=app&certificate=/etc/since/ca.pem`. If the certificate names another host than the one you connect to, add `hostNameInCertificate=NAME`. Install a certificate from your own authority on the server, or export the self-signed one, and point `certificate` at it.
- **Turn verification off (labs only).** `TrustServerCertificate=true` in the query of `DATABASE_URL` keeps the connection encrypted but accepts any certificate, so anyone between Since and the server could pass for it. `SYNC_DB_TLS=false` (or `encrypt=disable` in the URL) turns encryption off altogether and sends the password and the data in the clear. Use either only on a lab or a laptop, never in production.

Every other query parameter of the URL (`ApplicationIntent` and so on) goes to the driver as written. `ApplicationIntent=ReadOnly` is refused by `check-config`, because Since writes.

### The role

| Resource | Rights | Why |
| --- | --- | --- |
| Each synced table | `SELECT`, `VIEW CHANGE TRACKING`, `VIEW DEFINITION` | Read rows and the change feed, and check keys and columns. |
| Each writable table | `INSERT`, `UPDATE` | Apply pushes. Since never needs `DELETE` on your tables. |
| The `since` schema | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | Its own tables. |

Optional: `VIEW DATABASE STATE`, and at server level `VIEW SERVER STATE` with `ALTER ANY CONNECTION`. Without the server rights, nothing breaks. If a writer hangs inside a transaction that holds the lease, Since logs the `KILL` line for you to run. Set `feed.killHungWriter: true` and give the two server rights if you want Since to run it.

## The idle poll

Since asks Change Tracking for news once a second by default (`feed.pollSeconds`). When nothing changed, a poll is one small read of the current version and one of each table's minimum valid version (that is how a `TRUNCATE`, which moves no version, is seen), so an idle database does almost no work. That is the price of a feed that needs no log reader.

Two cases where you may want it slower:

- **Azure SQL Database serverless.** A poll every second keeps the database awake, so it never auto-pauses. Set `feed.pollSeconds` to 2 to 5 if the saving matters more than a change reaching devices a few seconds later, or use a provisioned tier.
- **A very busy server with many databases.** Raise it for the databases that do not need fast sync.

`feed.pollSnapshotSeconds` (default 60) bounds how long one poll keeps its snapshot open. After a long outage the first poll can read a lot. It then reads the rest in short fresh snapshots, so `tempdb` does not hold row versions for minutes.

## Retention

Change Tracking forgets entries older than `CHANGE_RETENTION` (the setup script sets 2 days; Since being down longer than the retention forces a rebuild). If Since is down for longer than that, it cannot know what changed. It then rebuilds the affected tables from the current rows. Devices do not download everything again: the rebuild writes only what differs. Raise retention to 7 days (`ALTER DATABASE CURRENT SET CHANGE_TRACKING (CHANGE_RETENTION = 7 DAYS)`) if Since may be down over a long weekend. `check-config` fails below one hour and warns below one day, or when `AUTO_CLEANUP` is off (the tracking tables then grow without limit).

## Configuration

| Key | Default | Meaning |
| --- | --- | --- |
| `feed.pollSeconds` | `1` | Seconds between polls (1 to 60). |
| `feed.pollSnapshotSeconds` | `60` | How long one poll may keep its snapshot open (1 to 3600). |
| `feed.killHungWriter` | `false` | Let a standby end the session of a hung writer. Needs the optional server rights. |
| `push.lockTimeoutSeconds` | `5` | How long a push waits for a row an application transaction holds, then the device gets a 503 `locked` and retries. |
| `push.transactionSeconds` | | The deadline for every statement of a push. |

`feed.publication`, `feed.slot` and `feed.maxAwaitMillis` mean nothing on SQL Server. `check-config` warns when they are set. The [configuration reference](../reference/configuration.md) has every key.

## Purge and rebuild

`since purge` and `since rebuild` work on SQL Server as on the other databases. Both take the writer lease, so while a running `serve` holds it they wait until that serve stops, and every write they make is fenced like the feed's own. `since purge` runs one pass: it removes deleted entries older than `changes.retentionDays` and moves the purge horizon; a device whose cursor is below the horizon gets `409` with reason `purged` and syncs again from the start, ending with exactly the rows of its scope. `since rebuild` compares every synced row with its entry and writes only what differs (or finishes a pending rebuild of some tables, when one is marked); it records the Change Tracking version it started at, so the feed reads every change made during the rebuild when `serve` resumes. `serve` also purges on its own timer and rebuilds by itself when it needs to.

## What your DBA will ask

- **What does `ALLOW_SNAPSHOT_ISOLATION` cost?** 14 bytes per row version and old row versions kept in `tempdb`. Size `tempdb` for it. Since's own snapshots last seconds.
- **Is `ENABLE CHANGE_TRACKING` safe on a live table?** It takes a schema-modify lock on the table. Run it in a maintenance window.
- **What breaks the feed?** A primary key change, or a nightly `TRUNCATE` and reload, costs a rebuild of that table each time, whether Since is running or stopped when it happens. List such jobs before go-live.
- **Do you need server-level rights?** No. `ALTER ANY CONNECTION` and `VIEW SERVER STATE` are optional. Without them, the hung-writer alert carries the `KILL` line for you to run.
- **What retention?** Raise `CHANGE_RETENTION` to 7 days if Since can be down over a long weekend. An outage longer than retention costs a rebuild, never a device re-download.

## Pushes

A push is one transaction at READ COMMITTED. Each write runs behind a savepoint, so a refused write (a unique or foreign key violation, a failing trigger) undoes only itself and the rest of the batch goes on. A rule that dooms the transaction (an error that cannot be recovered from inside it) rolls everything back and Since reruns the writes one at a time. A deadlock (error 1205) is retried once. Since lowers its own deadlock priority, so your application wins. A row an application transaction holds for longer than `push.lockTimeoutSeconds` gives a 503 `locked`.

A push locks the row it writes with `UPDLOCK, HOLDLOCK`, which also locks the gap where a missing key would go, so two devices creating the same key cannot both succeed. A parent row a child refers to is held with a share lock until the push commits, so an application transaction cannot move the parent underneath it.

## Text in `char`, `varchar` and `text` columns

These columns keep text in the code page of their collation: Windows-1252 for `SQL_Latin1_General_CP1_CI_AS` and the other Latin1 collations, Windows-1251 for `Cyrillic_General_CI_AS`, Shift JIS for `Japanese_CI_AS`, and UTF-8 for a collation whose name ends in `_UTF8` (SQL Server 2019 and later). Since sends every pushed text as Unicode and SQL Server converts it with the column's own collation, so accented and other non-ASCII letters are stored as written, and keys with such letters are found by pushes, pulls and the feed. Reading works for every code page.

A character the column's code page cannot hold, such as a Cyrillic letter or an emoji in a Windows-1252 column, would be stored by SQL Server as `?` or as a similar letter ("ā" as "a") without an error. Since refuses such a change instead: that row of the push is refused, naming the column (the same answer as a value that does not convert), and the other rows go on. To store any text, use `nvarchar` or a `_UTF8` collation.

## `char(n)` and `nchar(n)` keys

SQL Server pads a `char(n)` or `nchar(n)` value with spaces to its full length, and its `=` ignores trailing spaces. Since uses the stored value, padding included, as the key: a `char(6)` key `ab` reaches devices as `"ab    "`, and rows, the feed and rebuilds all use that same text, so every row has exactly one key. Since does not trim it, because `ab` and `ab    ` would then be two texts for one row.

A table with such a key can be synced read-only only, like every table whose key is not a single `uniqueidentifier`. `since check-config` refuses `writable: true` for it, naming the key column. To make the table writable, give it a `uniqueidentifier` primary key; a `varchar` or `nvarchar` key does not help, whatever its collation.

## The uuid key order caveat

SQL Server sorts `uniqueidentifier` by its own byte order, which is not the order of the text. A rebuild reads a table in pages in SQL Server's order, and Since never compares that order with the order of `doc_id` strings. Do not write code, on the client or in a report, that expects pages of a rebuild to arrive sorted by key text.

## What is supported

- Tables with a primary key. A read-only table may have any single-column key Since can show as text. A writable table needs a single `uniqueidentifier` key.
- `bit`, the integer types, `decimal`, `numeric`, `money`, `float`, `real`, the date and time types, `char`, `varchar`, `nchar`, `nvarchar`, `binary`, `varbinary` and `uniqueidentifier`. Decimals and money travel as JSON numbers with every digit and the column's scale: `decimal(5,2)` as `1.50`, `money` and `smallmoney` always with four fractional digits (`1234.5600`, `-0.5000`), the form of a `numeric(19,4)` on Postgres. Devices may compose amounts for a writable money column like any decimal; there is no currency text such as `"$1,234.56"`, which is a Postgres `money` form only.
- `rowversion` and computed columns are read, never written.
- Triggers on your tables run as usual. A trigger that raises an error refuses that write only.
- Azure SQL Database and Managed Instance (a `sqlserver://` URL), and Express (mind its 10 GB size cap: `since_changes` counts toward it).

## What is not supported

- SQL Server 2014 and earlier.
- A readable secondary or `ApplicationIntent=ReadOnly`.
- `azuresql://` URLs. Use `sqlserver://` with the Azure server name.
- `xml`, `sql_variant`, `hierarchyid`, `geography` and `geometry` columns in a synced table.
- Tables without a primary key, and composite keys.
- Memory-optimized tables, which cannot have Change Tracking.
- SQL Server 2016 itself has no Linux image, so it has no automatic test job. It is not tested yet. The CI workflow has a job for 2022 and a non-blocking job for 2019.
