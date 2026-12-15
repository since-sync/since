# Troubleshooting

Problems by where they show up: `check-config`, server startup, the server log, and the responses devices get. Messages are quoted as Since prints them, so you can search this page for the line in front of you.

## `check-config` and startup

`since serve` runs the same checks as `since check-config` and refuses to start if any fail. Every problem is reported at once with the path of the field that caused it, and database problems come with the statement that fixes them.

### Database connection

| Message | Fix |
| --- | --- |
| `database connection is not configured` | Set `SYNC_DB_TYPE`, `SYNC_DB_HOST`, `SYNC_DB_NAME`, `SYNC_DB_USER`, `SYNC_DB_PASSWORD`, or `DATABASE_URL`. The connection never comes from the config file. |
| `database connection is incomplete: missing ...` | Set the variable named. |
| `pq: SSL is not enabled on the server` | A local database without TLS: set `SYNC_DB_TLS=false`. Keep TLS on everywhere else. |
| `database: SQLSTATE 28P01: password authentication failed for user ...` (the password is wrong) | The server was reached but refused the login. Check `SYNC_DB_USER` and `SYNC_DB_PASSWORD` (or the user and password in `DATABASE_URL`), including quoting and trailing spaces or newlines in a secret file. To set the password: `ALTER ROLE since PASSWORD '...';`. Test the same login with `psql`. |
| `database: SQLSTATE 3D000: database ... does not exist` (the database is missing) | The server is fine but has no database of that name. Check `SYNC_DB_NAME` for a typo, and that it is the right server. Create it with `createdb NAME` if it is new, then apply `since setup`. |
| `database: dial tcp HOST:PORT: connect: connection refused` or a timeout (the host cannot be reached) | Nothing answered at that host and port. Check `SYNC_DB_HOST` and `SYNC_DB_PORT` (default 5432), that Postgres is running and listens on that address (`listen_addresses`), and that a firewall, security group or `pg_hba.conf` lets the Since host in. Test with `psql -h HOST -p PORT`. |
| `database: cannot reach MongoDB at HOST: ...` or a server selection timeout | Nothing answered at that host and port, or a replica set member name in the URL cannot be resolved from the Since host. Check `SYNC_DB_HOST` and `SYNC_DB_PORT` (default 27017), `SYNC_DB_TLS`, and the firewall. For a replica set the host must be reachable by the member names the set reports. |
| `database: ... Authentication failed` | The user, password or `authSource` is wrong. Since logs in against the `admin` database; check `SYNC_DB_USER` and `SYNC_DB_PASSWORD` and that the user exists there. |

### Tables and keys

| Message | Fix |
| --- | --- |
| `table does not exist in the configured schema` | Check the name, and the schema: top-level `schema` in the file, else `SYNC_DB_SCHEMA`, else `public`. On MongoDB the message is `collection does not exist in the database "NAME"`: check the collection name and `SYNC_DB_NAME`. |
| `primary key "id" is integer; Since requires a single-column UUID primary key on every table devices write` | Devices mint keys offline, so keys must be UUIDs where they create rows. If devices only read the table, set `writable: false` and keep the key. Otherwise see [Migrating to UUID keys](#migrating-to-uuid-keys). |
| `primary key is composite (...)` | Add a single `uuid` key column and make the old key a unique constraint. |
| `table has no primary key; Since requires a single-column UUID primary key on every table devices write` | Add one: `ALTER TABLE t ADD COLUMN id uuid PRIMARY KEY DEFAULT gen_random_uuid();` (existing rows get an id as the column is added). If devices only read the table, set `writable: false` instead; a key is still needed. |
| `exclude: column "..." does not exist; a misspelled exclusion would leak the column` | Fix the spelling. An exclusion that names nothing would let the real column sync. |
| `declare scope columns (scopes) or a one-hop foreign key to a scoped table (scopeFk), or set defaults.scopes` | Every table needs a way to know whose rows are whose. |
| `scopeFk.<col>: column has no foreign-key constraint` | Declare the foreign key in the database, or point `scopeFk` at a table that does. |
| `the database role cannot write to this table; grant INSERT, UPDATE or set writable: false` | Only in `pull-push` mode, only for writable tables. On MongoDB the fix names the `insert` and `update` privileges and prints the `grantPrivilegesToRole` call. |
| `conflictResolution.timestamp: required: latest is the default strategy` | In `pull-push` mode a writable table uses `latest` unless it says otherwise, and `latest` compares a timestamp column. Name it (`"timestamp": "updated_at"`, in the table or in `defaults`), or set `"client"` or `"create-only"`. See [Conflict resolution](reference/configuration.md#conflict-resolution). |
| `conflictResolution.strategy: "server" was replaced` | The `server` strategy was removed. Use `latest` (the later timestamp wins), `client`, or `create-only` (devices never change existing rows). |
| `conflictResolution.columns: per-column rules were removed` | The table's strategy decides the whole row. Delete the setting. |
| `conflictResolution.timestamp: column "..." is ...; the edit time must be a date or time column` | The timestamp must be a date or time column, or a key in a json column. Number columns are not accepted. |

### Change feed (Postgres)

| Message | Fix |
| --- | --- |
| `wal_level is "replica"; set wal_level = logical in postgresql.conf and restart the server` | Managed services: `rds.logical_replication = 1` (RDS, Aurora), `cloudsql.logical_decoding = on` (Cloud SQL), logical replication in Neon's project settings. All need a restart. |
| `role "since" cannot open a replication connection` | `ALTER ROLE since REPLICATION;`. On RDS and Aurora: `GRANT rds_replication TO since;`. |
| `publication "since_pub" does not exist` | Run `since setup`; it creates the publication over your synced tables. |
| `publication "since_pub" does not include ...` | Run `since setup` again (it adds the missing tables), or `ALTER PUBLICATION since_pub ADD TABLE ...;` |
| `publication ... is FOR ALL TABLES` | It would publish `since.since_changes` too. Stop Since, `DROP PUBLICATION`, and run `since setup` again. The replication slot is not affected. |
| `since.since_changes` or its bookkeeping rows are missing, or the role lacks a grant on it | Run `since setup -role NAME` and apply the output as a database administrator. |
| `publication ... must publish insert, update, delete and truncate` | Without truncate, a `TRUNCATE` never reaches devices and they keep rows the table no longer has. Run the `ALTER PUBLICATION` statement in the message. |
| `replication slot ... belongs to database ...` | Another database on the same server already has a slot of that name, often a second environment using the defaults. Set `feed.slot` (and `feed.publication`) to names of their own. |
| `the database role cannot use schema ...` / `cannot read this table` | Since's role lacks `USAGE` on the schema or `SELECT` on the table; every pull of it would fail. Run the `GRANT` statement in the message. |
| `publication ... filters rows of ...` / `does not publish every column of ...` | Since needs every row and column of a synced table. Remove the `WHERE` clause or column list. Use `exclude` to keep columns off devices. |
| `partitioned table(s) ... are not supported by the feed yet` | Configure the partitions as tables, or wait for partitioned-table support. |

### Change feed (MongoDB)

| Message | Fix |
| --- | --- |
| `change streams need a replica set; start mongod with --replSet rs0 and run rs.initiate() (a single node is enough)` | A standalone `mongod` has no change streams or transactions. Start it with `--replSet` and run `rs.initiate()` once. See [Getting a local mongod](connectors/mongodb.md#getting-a-local-mongod). |
| `this is a mongos router: sharded clusters are not supported` | Connect to a replica set. Sharded clusters are not supported. |
| `MongoDB 6.0.14 is older than 7.0, the oldest version Since supports` | Upgrade to MongoDB 7.0 or later. |
| `the server is Amazon DocumentDB, which is not supported` (or Azure Cosmos DB for MongoDB) | They differ from MongoDB in snapshot reads, transactions and change streams. Use MongoDB 7.0 or later. |
| `featureCompatibilityVersion is 6.0; Since needs 7.0 or later` | After every member runs 7.0, run `db.adminCommand({setFeatureCompatibilityVersion: "7.0", confirm: true})`. |
| `user "since" lacks changeStream, find, ... on database "app"` | Apply the `since setup` script with `-role`, or run the `grantPrivilegesToRole` call in the message. |
| `collection since_changes does not exist; run `since setup` and apply the script it prints with mongosh` (also `since_locks`) | Run `since setup -role NAME > since-setup.js` and apply it with `mongosh` as an administrator. |
| `index since_changes_... is missing` / `index ... differs from what Since needs` | Someone changed an index. Run the `dropIndex` call in the message if it names one, then apply the setup script again. |
| `since_changes has the collation "en"; it must have the simple (binary) collation` | The collection was created by hand. If the feed has never run, drop it and apply the setup script. If it holds data, do not drop it: its bookkeeping documents (the position counter, the generations, the identity) cannot be rebuilt, and dropping them makes every device download again. Restore it from a backup instead. |
| `the bookkeeping document(s) ... are missing from since_changes` or `since_locks holds N of 4096 lock bucket documents` | Apply the setup script again. It only adds. |
| `the role lacks find, insert, update, remove on since_changes` (or `since_locks`) | Run the `grantPrivilegesToRole` call in the message, or apply the setup script with `-role`. |
| `collection does not exist in the database "app"` | Check the collection name and `SYNC_DB_NAME`. |
| `is a view; change streams cannot follow a view` / `is a time-series collection` | Configure a real collection. For a view, the collection it reads. |
| `is a capped collection that devices write` | Set `writable: false`, or use an uncapped collection. |
| `_id type "double" is not supported; use objectId, binData (UUID), string, int or long` | Declare a supported `_id` type in the validator, or change the data. |
| `has a document with an _id of type string, but the collection's _id type is objectId; mixed _id types ...` | One `_id` type per collection. Fix or remove the documents named, or declare their type in the validator. If a document like that appears while the server runs, the feed stops with a critical event naming the collection and the type, and does not move past it. |
| `scope "a.b" is below the top level` / `scopeFk "a.b" is below the top level` | Scope fields are top-level fields. Add a top-level field that carries the value. |
| `changes.transactionSeconds (60) is not below the server's transactionLifetimeLimitSeconds (60)` (also `push.transactionSeconds`) | Lower the Since setting. The server would end the transaction first. |
| `the connection URL sets readPreference=...; Since reads from the primary only` | Remove `readPreference` from `DATABASE_URL`, or set it to `primary`. |
| Warning `ignored on MongoDB: ...` | `schema`, `feed.publication`, `feed.slot` and `push.lockTimeoutSeconds` do nothing on MongoDB. Remove them to silence it. |
| Warning `the role cannot insert into since_locks: ... up to 10 seconds late` | Run the `grantPrivilegesToRole` call in the message. Without it a change can reach devices up to about 10 seconds late while the source is quiet. |
| Warning `not readable with this role` (server settings) | Optional. Grant `clusterMonitor` to let `check-config` read the oplog window and the transaction and snapshot settings. |
| Warning `the oplog holds about N hours of writes` | Since roughly doubles the oplog volume. Raise the oplog to 24 hours or more. See [the DBA page](dba.md#the-write-cost). |
| Warning `N of M documents checked have a parent in ... that no longer exists` | Documents whose parent was deleted. They have no scope, so no device receives them. Delete or fix them in your application; MongoDB cannot prevent them. |

### Local journal

The local journal is an optional speed-up (`changes.localJournal`). Damage to it never costs correctness: pulls read the database meanwhile.

| Message | Fix |
| --- | --- |
| `journal: was removed with the old journal; remove it ...` (or `journal.<key>: ...`) | The config still has the `journal` section from an older version. Delete it. `changes.retentionDays` bounds how long deleted entries are kept, and `changes.localJournal` places the local copy. The old SQLite journal file can be deleted. |
| `local journal: the file is not usable, rebuilding it` / `local journal: rebuilding the copy` (warning) | The file was missing, damaged or failed its integrity check, or the copy no longer matched the table. It is replaced and refilled from `since_changes`. Nothing to do unless it repeats; then check the disk. |

### Auth

| Message | Fix |
| --- | --- |
| `auth.jwks: shared secret must be at least 32 bytes` | Use a longer secret: `openssl rand -hex 32`. |

The key set URL is fetched when the first token arrives, not at startup. If it is wrong, every request fails; see `token could not be verified` below.

## In the server log

| Log line | Meaning | Action |
| --- | --- | --- |
| `requests fail: the source database refused or did not answer` (`source-unavailable`) | Pulls or pushes get 503. The `err` names the SQLSTATE: `08xxx` the database is unreachable, `42501` a grant was revoked, `25006` the database or role is read-only, `57014` a statement timeout. | Fix the cause; devices retry on their own. Run `since check-config` for grants and read-only settings. |
| `feed disconnected; reconnecting` | The replication connection dropped, or the feed keeps failing on the same transaction (a revoked grant, for example). It reconnects with backoff up to `feed.maxBackoffSeconds`; pulls keep working from `since_changes`. | None unless it persists. After 2 minutes without progress, a `feed-down` alert fires, including when every reconnect starts streaming and fails again. |
| `since_changes needs a rebuild: it is rebuilt now, before the feed resumes, and devices keep their cursors` (`rebuild-needed`) | The feed position was lost or cannot be trusted: a first start, a dropped or invalidated slot, a restore, or a changed sync configuration. `why` says which. | Nothing. Since compares every synced row with its entry and writes the differences; the next lines are `since_changes rebuild started` and `finished`. If it is interrupted, the next start or `since rebuild` finishes it. If it was not expected, find out why the slot or the database changed. |
| `replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables` | The slot is ahead of what `since_changes` recorded. Expected after a restore of the database. | None. Devices past the restore point get `409 restored` and download again. |
| `dropped invalidated replication slot` | Postgres removed the slot's WAL (`max_slot_wal_keep_size`). Since recreates the slot and rebuilds. | Find out what held the slot back (a stopped Since, a long transaction); see [the slot](connectors/postgres.md#the-slot). |
| `change stream history lost: the recorded resume token no longer resumes, possibly a restore; starting a new generation and rebuilding from collections` (MongoDB) | The feed's stored position has left the oplog, or the replica set was restored or moved. Devices past a restore point get `409 restored`; others keep their cursors. | None. If it happens without a restore, the oplog is too short: see [the DBA page](dba.md#the-write-cost). |
| `a synced collection was dropped or renamed` (MongoDB) | A drop or rename of a synced collection, or of the database. Since rebuilds what it touched. | None. |
| `snapshot-window` event (MongoDB) | The feed is further behind than `minSnapshotHistoryWindowInSeconds`, or close to it. Until it catches up it reads the current state of documents instead of their state at commit time. | Find out why the feed is behind (a burst, a long outage). Raise `minSnapshotHistoryWindowInSeconds` if it will happen again. See [the DBA page](dba.md#the-write-cost). |
| `the writer lease was lost; the feed stops writing and acquires it again` | Another instance took the lease, or this one could not renew it in time. This instance keeps serving and acquires the lease again. | None. If it repeats, check the database's load and `changes.leaseSeconds`. |
| `waiting for the writer lease, which another instance (such as a running serve) holds` | A standby instance. Expected during a rolling update. | None. |
| `the replication slot is held by an earlier Since walsender; ending it, because this instance holds the writer lease` | A walsender of an earlier Since process outlived it (a stopped container, a dropped network) and held the slot. This instance holds the writer lease, so the stale one was ended with `pg_terminate_backend` and replication starts. | None. |
| `the replication slot is held by a session that is not Since's; waiting for it to let go, not ending it` | Another tool (`application name` says which, with its `user` and `client`) is streaming from Since's slot. Since never ends a session that is not its own. | Stop the other tool, or give it its own slot; the feed retries until the slot is free. |
| `table columns changed since startup; versions may differ from the reader until restart` | A synced table's columns changed while the server ran. | Restart the server. |
| `purge stopped` / `a purge batch ran longer than changes.transactionSeconds; trying smaller batches` | A purge pass was cut off, or batches are slow. What was purged stands. | None for one-offs. For a large backlog run `since purge` off-peak; see [the DBA page](dba.md#purge). |
| `local journal: ...` (warning) | The local copy is being rebuilt. | See [Local journal](#local-journal). |
| `the change feed stopped with an error it cannot retry; the server is exiting` | Usually `since_changes` could not be written: a full disk or a revoked grant. | Fix the cause and restart. |
| `token could not be verified` (error) | Since could not check tokens at all, usually because the `auth.jwks` URL cannot be fetched. Every device gets `401`. | `auth.jwks` must be the URL of the key set itself, usually ending in `/.well-known/jwks.json`, reachable from the server. `err` has the detail. |
| `push rejected` / `push conflict` | One line per push change that was not applied, with table, key, reason, the token's `sub`, and the device. | See [the client guide](client-guide.md#what-a-push-can-answer) for what each means for the app. |

## What devices see

### `401 unauthorized`

The response's `detail` says why the token was refused:

| `detail` | Cause | Fix |
| --- | --- | --- |
| `a bearer token is required` | No `Authorization: Bearer <token>` header. | Send it on every request. |
| `token key id is not in the key set` | The token's `kid` is not in the issuer's key set, even after a refresh. | Check `auth.jwks` points at the issuer that signed the token. |
| `token is malformed` | The bearer value is not a JWT at all: it does not have three dot-separated base64url parts. Usually the wrong string was sent (an API key, a session cookie, the literal word `null` or `undefined`, a token cut off or wrapped in quotes), or `Bearer ` is doubled. | Send the whole JWT from your auth provider, with `Authorization: Bearer <token>` and nothing else. Decode it with a JWT debugger to check it has three parts. |
| `token signature is invalid` | Signed with another key or secret. | With `secret:`, Since uses the secret byte for byte, never decoded from hex or base64: use the same string on both sides. With a URL, check it is your issuer's key set. |
| `token algorithm is not allowed` | An RS or ES token against a shared secret, or HS against a key set. | Match `auth.jwks` to how your issuer signs. |
| `token audience does not match` | `auth.audience` is set and the token's `aud` does not contain it: usually a token issued for another application. | Request a token for this audience from your issuer, or check the value of `auth.audience`. |
| `token issuer does not match` | `iss` differs from `auth.issuer`. | They must be equal byte for byte, trailing slash included. |
| `token has expired` | `exp` is in the past (60 seconds of clock skew are allowed). | Refresh the token before it expires. |
| `token has no scope claim` / `token scope claim is invalid`, or an empty pull with a valid token | The claim named by `auth.scopeClaim` is missing, is not an array of `dimension:value` strings, or has two values for one dimension. With the default name `scope`, an OIDC provider's own space-separated `scope` string (`"openid profile"`) can be read in its place. | Fix the claim in your issuer, or set `auth.scopeClaim` to a claim of your own such as `since_scope`. |
| `token scope dimension "x" is not a scope column of any table` | The token names a dimension none of the configured tables is scoped by, often a typo (`team:` for `team_id:`). The detail lists the server's dimensions. | Fix the claim in your issuer. |
| `token scope x:"..." is not a uuid` (or `not a number`) | The value cannot be one of that column's values. | Fix the claim in your issuer. |
| `token could not be verified` | The server could not check any token. | See the server log. |

Decode the token with any JWT debugger to compare its claims with the config.

### Everything else

| Device gets | Likely cause | Fix |
| --- | --- | --- |
| A pull with no rows | The token's scope matches no rows, or the table's scope columns are NULL for those rows. | Compare the token's `scope` with the scope columns. A token for `team_id:red` sees only rows whose `team_id` is `red`. |
| A table missing from pulls | The token lacks a dimension the table is scoped by. A table scoped by `tenant_id` and `site_id` needs both in the token. | Add the dimension to the token, or narrow the table's `scopes`. |
| `409` with `detail` `purged` | The device was offline longer than `changes.retentionDays`: its cursor is below the purge horizon. | Normal: the device pushes, downloads again and drops what it did not receive. If it happens often, raise `changes.retentionDays` above your longest offline period. |
| `409` `restored` | The device's cursor is from a generation Since does not know (and that the purge does not explain), or lies past what the generation recorded: the change history was rebuilt (for example after a database restore) and the cursor is past the rebuilt range, which can show a second or two before the rebuild appears in the server logs; usually because the database was restored to an earlier point (the log line `writer lease acquired` with `cause=restore_detected` or `cause=token_lost` marks the bump). Only devices past the restore point get it. | Normal after a restore. If no restore happened, check that the device is talking to the right server and database. |
| `409` `scope` | The token's scope changed since the cursor was issued. | Normal: the device downloads its new scope. |
| `409` `malformed` | The cursor cannot be read: it is from a version before `since_changes`, or was altered. | Normal once after an upgrade from the old design; the device downloads again. |
| `415` `unsupported-encoding` on push | The body was compressed with something other than zstd or gzip. | Send `Content-Encoding: zstd`, `gzip`, or an uncompressed body. |
| `403` `pull-only` on push | The server runs in `mode: "pull"`. | Set `"mode": "pull-push"`. |
| Push `rejected`, reason `scope` | A new row without its scope columns, scope values outside the token, or a change to a scope column. | Include the scope columns in new rows; move rows between scopes on the server. |
| Push `rejected`, reason `malformed`, `table "x" is not configured` | The change names a table the server does not sync: a typo, a table never added to `tables` in the config, or a table removed from it. The response is `200`; only that change is rejected. | Fix the name the app sends (it is the database table name), or add the table to `tables`, run `since setup` and restart. |
| Push `rejected`, reason `scope`, `no such ... row in the token's scope` | A new row's `scopeFk` parent was deleted, or is outside the token (another site or tenant). The two read the same on purpose. | Push the parent first, in the same request or an earlier one; or the parent was deleted on the server and the child should go too. |
| Push `rejected`, reason `read-only`, `column "..." is read-only to devices` | A column-level grant leaves the column out of what Since's role may insert or update. | Working as configured. Stop the app from editing that column, or grant the column if devices should write it. |
| Push `rejected`, reason `malformed`, `column "..." is binary and takes base64` | A binary (`bytea`) value that is not standard base64. | Send binary columns back exactly as pull delivered them. |
| A child row `rejected`, reason `constraint`, with a foreign-key message, when it was pushed with its parent | The relation is not declared, so Since kept the order sent and wrote the child first. | Declare the foreign key in the database and restart, or send the parent first. See [How push works](how-push-works.md#when-the-relation-is-not-declared). |
| Push `rejected`, reason `constraint` | The database refused the write. `detail` has its message. | Fix the data. A not-null column the device does not send needs a database default. |
| `400` `bad-request`, `unknown field "base"` (or `"prev"`, `"version"`) | The app sends the earlier push format. | Send each row whole as `{ "table", "key", "values" }`; see [Push](reference/api/push.md). |
| Push `conflict` on a `create-only` table | The row already exists and differs; devices never change existing rows there. | Replace the local copy with `current`. |
| A device's edit keeps losing (`conflict` under `latest`) | The row it sends carries an older timestamp than the database's: the app did not set the timestamp column on that local write, the device's clock is behind, or the row was sent back unedited at millisecond precision against a microsecond database value. | Set the timestamp on every local write, from one helper; check the device clock. See [Strategies](reference/api/push.md#strategies). |
| `503` `unavailable` | Since cannot reach the database. | Retry after `Retry-After`; check the database. |
| `503` `locked` on push | The push waited longer than `push.lockTimeoutSeconds` behind an office transaction on a row (or its parent), or ran past `push.transactionSeconds`. | Retry after `Retry-After`. If it is frequent, find the long office transaction. See [the DBA page](dba.md#the-share-lock-a-push-takes). |
| `503` `contended` or `busy` on push | A deadlock or serialization failure twice in a row, or more than `push.maxConcurrent` pushes in flight. | Retry after `Retry-After`. |
| A pull returns no rows, the same cursor, `more: true` and `Retry-After` | A change the next row depends on is still being recorded (the feed is catching up). | The device asks again after `Retry-After`. If it lasts, check `since_feed_up` and the feed log lines. |

## Capacity and performance

Numbers are from a 4-core test box. See [the DBA page](dba.md#throughput-ceiling) for the reasoning.

### Feed lag keeps growing

The applier handles about 125 to 190 source transactions per second (about 150 to 450 positions per second). Above that, `since_changes_feed_lag_seconds` grows without limit. A backlog drains at about 500 positions per second, and the replication slot retains WAL meanwhile (`since_feed_slot_retained_bytes`). Alert on those two, not on `pg_stat_replication` lag columns, which read 5 to 10 seconds when idle because Since acknowledges on a cadence.

### More WAL than before

About 200 bytes per write without Since, about 1,400 with it: about 1.2 KB extra per write (the change row, four indexes and bookkeeping rows). Plan disk, replicas and archive for it.

### `since_changes` indexes keep growing

After 35 minutes at 100 transactions per second with a purge each minute, indexes were 2.3 times a fresh build and still growing about 0.93 MB per minute on a mixed workload. Autovacuum keeps dead tuples flat but does not shrink indexes. When their total exceeds twice the fresh size, run `REINDEX INDEX CONCURRENTLY` on each `since_changes` index; the size query is in [the DBA page](dba.md#index-bloat). A 24-hour soak has not been run.

### The server runs out of memory on one transaction

The applier holds a whole source transaction in memory, about 2 KB per affected child row. Moving a parent with 1,000,000 children needs about 2 GB and takes about 6 minutes. Give the server memory for your largest parent move, or split the move into batches. Bounded streaming is planned for a later release.

### A device runs out of disk while syncing

Staging on the device holds a whole first sync (or a large move) before the app sees it, up to the client's `stagingLimit` (default 5,000,000 entries). The disk depends on the size of the rows: about 280 MB was measured for about 1,000,000 entries of small rows, and wide rows need proportionally more. This is the device's disk, not the server's memory, which is a different figure (the 2 KB per child row above). Give the device the room for its rows rather than lowering `stagingLimit`: below the limit the client applies at each group close and the app can briefly show partial, mixed-version data. See [the client guide](client-guide.md#a-long-sync-in-the-app).

### Pulls hang around a `TRUNCATE`

An application `TRUNCATE` on a synced table waits for in-flight pulls to finish, and pulls queue behind it. Avoid it during peak pull traffic.

`TRUNCATE ... CASCADE`, or a `TRUNCATE` of several synced tables in one statement, can deadlock against a pull. Postgres can abort the application's `TRUNCATE` (SQLSTATE `40P01`). A pull that loses is retried once. Truncate one table per statement and retry on `40P01`. See [the DBA page](dba.md#truncate).

### A pull page is slower than before

A pull page is about 40 percent slower than it was with the old journal. This was measured. The local copy offsets it. Tuning is planned after the v0.1.0 release.

### A device sees a parent before its children

Paging is not atomic. A page in between may hold a parent before all of its children arrive. A device never holds a child without its parent, and once its pull reaches `more: false` it holds the parent with all its children. This is expected; see [the client guide](client-guide.md#what-the-sdk-does-for-you).

Past the client's `stagingLimit`, a device applies at each group close and may briefly hold a parent with only some of its children until it catches up. The `synced` flag is false meanwhile. Apps should show a syncing state. A long first sync shows an old or empty view until it catches up.

## Migrating to UUID keys

Since needs a UUID primary key on every synced table, and a child that reaches scope through its parent (`scopeFk`) must reference that UUID key. The integer keys can stay, and code that only knows them keeps working. For a parent `orders`, a synced child `order_items`, and an unsynced table `invoices` that also references `orders`:

```sql
BEGIN;
-- 1. UUID keys beside the integers. The integers stay unique.
ALTER TABLE orders      ADD COLUMN uid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE orders      ADD CONSTRAINT orders_id_key UNIQUE (id);
ALTER TABLE order_items ADD COLUMN uid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE order_items ADD CONSTRAINT order_items_id_key UNIQUE (id);

-- 2. The child's UUID link to its parent, filled from the integer.
ALTER TABLE order_items ADD COLUMN order_uid uuid;
UPDATE order_items c SET order_uid = p.uid FROM orders p WHERE p.id = c.order_id;

-- 3. Drop every foreign key that references the old primary keys, synced
--    table or not. Postgres ties them to the key's index, so they block step 4.
ALTER TABLE order_items DROP CONSTRAINT order_items_order_id_fkey;
ALTER TABLE invoices    DROP CONSTRAINT invoices_order_id_fkey;

-- 4. Swap the primary keys.
ALTER TABLE orders      DROP CONSTRAINT orders_pkey;
ALTER TABLE orders      ADD PRIMARY KEY (uid);
ALTER TABLE order_items DROP CONSTRAINT order_items_pkey;
ALTER TABLE order_items ADD PRIMARY KEY (uid);

-- 5. Re-create the foreign keys, keeping their original ON DELETE actions.
ALTER TABLE order_items ADD CONSTRAINT order_items_order_uid_fkey
  FOREIGN KEY (order_uid) REFERENCES orders (uid) ON DELETE CASCADE;
ALTER TABLE invoices ADD CONSTRAINT invoices_order_id_fkey
  FOREIGN KEY (order_id) REFERENCES orders (id);
CREATE INDEX order_items_order_uid_idx ON order_items (order_uid);

-- 6. Keep both links filled and in agreement, whichever one a writer sets:
--    devices send only the UUID, existing code may send only the integer.
ALTER TABLE order_items ALTER COLUMN order_id DROP NOT NULL;
CREATE FUNCTION order_items_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' AND NEW.order_uid IS DISTINCT FROM OLD.order_uid THEN
    SELECT id INTO NEW.order_id FROM orders WHERE uid = NEW.order_uid;
  ELSIF TG_OP = 'UPDATE' AND NEW.order_id IS DISTINCT FROM OLD.order_id THEN
    SELECT uid INTO NEW.order_uid FROM orders WHERE id = NEW.order_id;
  ELSIF NEW.order_uid IS NOT NULL THEN
    SELECT id INTO NEW.order_id FROM orders WHERE uid = NEW.order_uid;
  ELSIF NEW.order_id IS NOT NULL THEN
    SELECT uid INTO NEW.order_uid FROM orders WHERE id = NEW.order_id;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER order_items_link BEFORE INSERT OR UPDATE ON order_items
  FOR EACH ROW EXECUTE FUNCTION order_items_link();
ALTER TABLE order_items ALTER COLUMN order_uid SET NOT NULL;
COMMIT;

-- The integer columns still fill from their sequences when Since inserts:
GRANT USAGE ON SEQUENCE orders_id_seq, order_items_id_seq TO since;
```

Then configure the tables. Keep the integer columns away from devices: a device that could write `order_id` would move a line to another order, possibly another tenant's, behind the UUID link's back, and a device-chosen `id` would collide with the sequence later.

```json
"orders":      { "exclude": ["id"] },
"order_items": { "scopeFk": { "order_uid": "orders" }, "exclude": ["id", "order_id"] }
```

If devices need to show the integers (an order number on screen), sync them but make them read-only instead: grant Since's role `INSERT` and `UPDATE` on every column except `id` and `order_id`, and push refuses a change that sets them with `read-only`.

To find every foreign key step 3 must cover:

```sql
SELECT conrelid::regclass AS from_table, conname
FROM pg_constraint WHERE contype = 'f' AND confrelid = 'orders'::regclass;
```

- `check-config` refuses a `scopeFk` whose foreign key references anything but the parent's primary key: Since resolves scope by that key, and the children would silently stop syncing.
- Without the sequence grant, inserts fail with `permission denied for sequence`, reported to the device as `rejected`.
- Tested end to end: an integer-only insert and a UUID-only insert through the Since role both end with both links filled, changing either link moves the other with it, the cascade still deletes the children, and `invoices` still protects its orders.

## Still stuck

Run `since check-config` and include its output, the server version (`since version`, or `since --version`), and the relevant log lines (they never contain row values) when you open an issue.
