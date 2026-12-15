# MongoDB connector

A database-level change stream. The stream's resume token is the feed position. Since records it in the `since_changes` collection of your application database, in the same transaction as the changes it follows. For what Since adds to the database, see [For the database administrator](../dba.md#mongodb).

## What it needs

- **A replica set, MongoDB 7.0 or later.** A single-node replica set is enough. A standalone `mongod` has no change streams and no multi-document transactions, so it cannot work. MongoDB 8.0 runs in a non-blocking test job and is not yet listed as supported.
- **`featureCompatibilityVersion` 7.0 or later**, and the default `writeConcernMajorityJournalDefault: true`.
- **A role for Since** with the privileges below. `since setup` prints it.
- **One `_id` type per collection**, and a collection that is a real collection (not a view, not time-series).
- **An oplog long enough** for your longest Since outage plus a rebuild. See [The change stream](#the-change-stream).

`since check-config` reports each missing piece with the call that fixes it.

### Setting up

`since setup` prints a mongosh script. It never connects. An administrator reads it and applies it:

```sh
since setup -config since.json -role since > since-setup.js
mongosh "$ADMIN_URI" --file since-setup.js
```

The script creates `since_changes` (with the simple collation and five indexes) and `since_locks`, seeds the bookkeeping documents and the 4,096 lock buckets, and creates the `since_sync` role and grants it to the user named by `-role`. It only adds, it is safe to run again, and the same inputs give the same bytes. Nothing is added to your collections or documents. The role functions need `userAdmin` on the database, so applying the script is the administrator's step.

Create the user first (`db.getSiblingDB("admin").createUser({user: "since", pwd: "...", roles: []})`). The connection never comes from the config file: use `SYNC_DB_TYPE=mongodb` with the other `SYNC_DB_*` variables, or a `mongodb://` or `mongodb+srv://` URL in `DATABASE_URL`. The database name is the path of the URL, or `SYNC_DB_NAME`.

### Declare the `_id` type of a collection that does not use ObjectIds

Since assumes a collection's `_id` is an ObjectId unless its `$jsonSchema` validator says otherwise. A read-only collection with a string, int32 or int64 `_id` (and a writable one with a binary UUID) must declare it, in the validator, before `since serve` is started. If it does not, `since serve` refuses to start as soon as documents exist (`has a document with an _id of type string, but the collection's _id type is objectId`), and `check-config` reports the same on a collection that has documents. On an empty collection `check-config` can only warn, because it cannot see the future documents. Add the property to the collection's existing validator (keep its other rules; this call shows only the `_id` part, so merge it in):

```js
db.runCommand({ collMod: "lookup", validator: { $jsonSchema: { bsonType: "object", properties: { _id: { bsonType: "string" } } } } })
```

Use `bsonType: "int"`, `"long"` or `"binData"` for the other types. The `check-config` message prints this call with your collection's name.

### The role and its privileges

| Resource | Actions | Why |
| --- | --- | --- |
| the application database (all collections) | `changeStream`, `find`, `listCollections`, `listIndexes` | the database-level stream, pull and rebuild reads, the catalog |
| each writable collection | `insert`, `update` | push. Push never deletes, so `remove` is not needed |
| `since_changes` | `find`, `insert`, `update`, `remove` | entries and bookkeeping. `remove` is for purge |
| `since_locks` | `find`, `update`, and `insert` | the push lock buckets. `insert` is for the feed's idle write (see below) |
| optional: `clusterMonitor` on `admin` | | `check-config` reads the oplog window, `transactionLifetimeLimitSeconds` and `minSnapshotHistoryWindowInSeconds`. Without it those lines say "not readable with this role" and nothing is blocked |
| optional: cluster `inprog` and `killAnySession` | | shortens a takeover after a writer died inside a transaction |

`check-config` verifies every required action and names the missing ones with a `grantPrivilegesToRole` call.

**Without `insert` on `since_locks`**, everything works, but while the source is quiet a change can reach devices up to about 10 seconds late instead of in well under a second. The feed makes one small idle write to move the stream forward, and the role cannot make it. `check-config` warns and prints the grant.

### Settings

Set these in the config file. All are optional.

| Key | Default | Meaning |
| --- | --- | --- |
| `feed.maxAwaitMillis` | `500` (50 to 10000) | How long an idle change stream waits for news. It sets how late the last group before an idle period is applied. |
| `feed.statusSeconds` | `10` (1 to 3600) | How often the feed records its position while the source is idle. |
| `feed.maxBackoffSeconds`, every `changes.*` key | as on Postgres | Same meaning and defaults. |
| `push.transactionSeconds` | `30` | The deadline of a push operation. Keep it below the server's `transactionLifetimeLimitSeconds`. |
| `push.maxConcurrent` | the driver's `maxPoolSize` (100) minus 2 | The most pushes in flight. |

`schema`, `feed.publication`, `feed.slot` and `push.lockTimeoutSeconds` are ignored on MongoDB, and `check-config` warns when you set them. A transaction does not wait for a document lock there: it conflicts at once.

In the connection URL, `readPreference` must be `primary` (or absent): `check-config` refuses any other value, because a secondary can be behind the stream. Since sets its own read concern and write concern for each operation, so `readConcernLevel` and `w` in the URL have no effect, and `check-config` warns about them.

## What is supported

- Pull, push, deletes, scopes, `scopeFk` children, `exclude`, all three conflict strategies, `totalPages`, the local journal, purge, rebuild and restores, with the same device contract and the same wire protocol as Postgres: the same sync semantics on replica sets of 7.0 or later, with the limits below. Each committed row version is delivered at least once and applied idempotently.
- Collections with a `$jsonSchema` validator and collections without one. Without a validator `check-config` warns that nothing checks what clients push and that a misspelled scope or `exclude` field cannot be detected. A document may hold fields the validator does not declare: pull sends them and push writes them, and the validator decides whether the database takes them.
- Writable collections whose `_id` is an ObjectId or a binary UUID (subtype 4). Read-only collections (`writable: false`) may also have a string, int32 or int64 `_id`.
- Several Since instances: one holds the writer lease, the others serve devices.

## What is not supported

| Not supported | What happens |
| --- | --- |
| A standalone `mongod` | `check-config` error with the `--replSet` and `rs.initiate()` steps |
| A sharded cluster (`mongos`) | `check-config` error |
| MongoDB before 7.0 | `check-config` error naming the version |
| Amazon DocumentDB, Azure Cosmos DB for MongoDB | `check-config` error when the server identifies itself as one. They differ in snapshot reads, transactions and change streams. Detection is best effort: one that reports nothing recognizable fails on its first change stream |
| Views and time-series collections | `check-config` error naming the collection |
| Capped collections, writable or not | `check-config` error. The server trims a capped collection with no change event, so devices would keep every trimmed document, and a capped collection cannot take every write a push may make |
| An `_id` that is an embedded document, an array, a double, a decimal, a date or a regex, and mixed `_id` types in one collection | `check-config` probes each collection and errors. If a document of another type appears later, the rebuild stops with an error naming the collection and the type, and the feed raises a critical event and stops at that change, logging it again at every reconnect. Nothing is skipped silently and nothing after it is applied: fix the data or the configuration |
| A scope field or `scopeFk` field below the top level (`a.b`) | `check-config` error |
| Client-side field level or queryable encryption on synced fields | Not detected. Randomized ciphertext changes on every write, so versions never settle |
| Primary-secondary-arbiter sets with a secondary down | Majority writes cannot be acknowledged, so the feed and pushes stop (change streams stop too). Not worked around |

## Types and versions

A document's version is computed from its top-level fields, `_id` included, except the ones in `exclude`. A document and a Postgres row that hold the same values have the same version.

| BSON type | Pull sends | Postgres type it matches |
| --- | --- | --- |
| null, undefined | `null` | `NULL` |
| bool | `true` or `false` | `boolean` |
| int32, int64 | a JSON number, every digit | `smallint`, `integer`, `bigint` |
| double | a JSON number. `NaN` and the infinities are the strings `"NaN"`, `"Infinity"`, `"-Infinity"` | `real`, `double precision` |
| decimal128 | a JSON number with every digit and its scale, never through a float. `NaN` and the infinities as strings | `numeric` |
| string | a string | `text` |
| ObjectId | 24 lowercase hex digits | text holding the hex |
| binData subtype 4 | a lowercase hyphenated UUID | `uuid` |
| binData, other subtypes | standard base64 | `bytea` |
| date | RFC 3339 UTC with `Z`, millisecond precision | `timestamptz` |
| embedded document, array | the JSON value | `jsonb` |
| timestamp (internal), regex, JavaScript, dbPointer, minKey, maxKey | the type's canonical Extended JSON text, as a string | none |

**A missing field is null.** Missing and `null` hash the same and arrive the same. A field declared in the collection's `$jsonSchema` `properties` but absent from a document arrives as `null`. A field that is not declared is part of the document only when it is present with a non-null value, so `{x: null}` and `{}` have the same version and the same wire form. A device cannot tell them apart. Adding a property to a validator rebuilds that collection once at the next start, because the declared field list is part of the table's configuration hash.

**What a pushed value is written as.** Since converts types and never validates data. For each field it decides in this order:

1. The type declared in the collection's `$jsonSchema` (a single `bsonType`, or a union with one non-null member): a string to ObjectId, UUID or date, a number to int32, int64, double or decimal128, base64 to binData.
2. The type the field already has in the stored document: an existing date stays a date, an existing ObjectId stays an ObjectId.
3. For a new, undeclared field: a string is a string, `true` and `false` are booleans, `null` is null, an object or array is an embedded document or array, a number written without a fraction or exponent that fits in 64 bits is int64, and any other number is a double. int32 and decimal128 are never chosen by default.

A value that does not fit is refused as `malformed`, naming the field and its type, never quoting the value. A field pushed as `null` is set to null, never removed. The database, through its validator, stays the last word.

## Pushes

A push is one transaction on the primary with snapshot reads and `w: majority`, so an acknowledged push survives a failover. Concurrent writes to the same document make one of them fail with a write conflict. That push is retried once, then answered `503` with `detail: contended`. A transaction that waits for a lock past the server's limit, or that runs past `push.transactionSeconds`, is answered `503` with `detail: locked`. A server that is not writable or stepping down is `source-unavailable`, like a lost connection on Postgres.

MongoDB has no savepoints, and a refused write inside a transaction (a duplicate key on a unique index, a validator failure) aborts the transaction. Since marks that change `rejected`, with `constraint` as the reason, and runs the push again without it. After a second abort in one push, the remaining changes run one transaction each. A push with no refusals is one transaction. Logs carry the error code, never the document. The validator's error details go to the device, never to the logs.

MongoDB has no column privileges, so a role cannot make one field read-only. Use `exclude`, or a validator.

**Scope checks against parents.** Postgres takes a share lock on a parent row while a push checks a child against it. MongoDB has no share lock, and Since must not write to your documents. Instead, Since keeps 4,096 lock documents in `since_locks`. A push increments the lock for every parent it reads for a scope check and every document it writes in a collection that some `scopeFk` points at. Two Since pushes that touch the same parent therefore conflict, and one retries, as on Postgres.

Your own application's writes are different. An application transaction that deletes or moves a parent at the same moment as a push does not conflict with it. The window is the length of the push transaction, from milliseconds up to `push.transactionSeconds`. What results:

- **Parent moved to another scope.** The feed moves the child with its parent. The pushing device receives a delete for the child on its next pull if it lost the parent's scope.
- **Parent deleted.** The child is written with a parent that no longer exists. It gets the scope `""`, so every device receives a delete for it. The child stays in the database as an orphan. MongoDB has no foreign keys, so your application can create the same orphan itself, and `check-config` counts `scopeFk` children whose parent is missing and warns.

An office update of a parent never waits for a push.

**Write skew.** The lock documents protect only Since pushes against each other. Your application's own writes take no lock document, so the protection against write skew covers only Since pushes.

**An unknown commit outcome.** When the server cannot tell whether a push's commit landed (`UnknownTransactionCommitResult`), Since retries the commit itself, never the writes, three times in all, and then answers `503`. The device sends the push again: a change that landed compares equal to the stored document and answers `applied` with nothing written, so nothing is applied twice and nothing that landed is answered as refused.

**A dropped or renamed collection.** A push never creates a collection, and never answers `gone` for a document of one that is missing: an insert, an edit or a version check against a synced collection that was dropped or renamed away fails the push with `503` and an error naming the collection, since a collection created by an insert would lack its validator and indexes, and a device told `gone` drops a row no pull brings back once the collection is renamed back. Rename it back or create it again as it was; devices send the push again. The check runs outside the push's transaction, so a drop or rename in the moment between the check and the write is not caught.

## The change stream

**Documents at commit time.** The feed reads the documents of each change in one snapshot read at the change's commit time, so a version is exact. This works while the commit time is inside `minSnapshotHistoryWindowInSeconds` (default 300 seconds). If the feed falls further behind (a long outage, a burst, a long rebuild), it reads the current state instead, which is correct for `since_changes` and may briefly show a device a delete and then the upsert of a child while it catches up. Past the window, changes coalesce: the intermediate versions of a document are dropped, and devices receive only its current state. Within the window, a document created and then deleted or moved away while the feed was behind still leaves a delete in the scope it was created in, as on Postgres; past it, that delete can be lost too. The metric `since_feed_image_lag_seconds` and the event `snapshot-window` warn before that point. To widen the window on every member:

```js
db.adminCommand({setParameter: 1, minSnapshotHistoryWindowInSeconds: 1800})
```

The cost is WiredTiger cache and disk for the extra history. Size it to the longest feed lag you expect.

**The oplog.** Since roughly doubles the oplog volume of synced writes, because each becomes a `since_changes` write too. Keep 24 hours or more: `oplogMinRetentionHours: 24`, or an oplog sized for 24 hours of the new volume. An outage past the window costs a rebuild, never a device re-download. `check-config` reports the window when the role can read it.

**Events that are not document changes.** A drop or rename of a synced collection, or of the database, starts a rebuild of what it touched. A drop or rename of `since_changes` ends the session with the setup command while `since_changes` is missing. When the stream replays such a drop and `since_changes` is there again (a restore of the whole database, `since_changes` included), it is taken as a restore: a new generation and a rebuild of every collection. Changes to validators are ignored while running, and the next start rebuilds the collection if its declared fields changed.

**Takeover.** An instance holds the writer lease. If it stops cleanly, it releases the lease at once. If it dies in the middle of a write transaction, the server ends that transaction after `transactionLifetimeLimitSeconds` (60 seconds by default), and only then can another instance take over. So takeover can take up to that plus `changes.leaseSeconds`, about 75 seconds by default, instead of about 15. Pulls and pushes are unaffected meanwhile. Only the feed waits. `check-config` refuses a `changes.transactionSeconds` or `push.transactionSeconds` at or above the server value when the role can read it.

When the role holds `inprog` and `killAnySession`, a standby that finds the lease expired looks up the dead writer's open transaction and ends its session with `killSessions`. It matches only sessions whose application name is `since-feed <database>`, so it never touches another session and two deployments on one cluster never match each other. Without those privileges it waits, and logs once why.

**Replays.** The feed merges consecutive source transactions into one write transaction, written in batches. When one fails between batches, the replay may merge fewer, so it reads the entries the failed attempt wrote and gives every `scopeFk` child it left with only a deleted entry a live row under its parent's current scope. That read comes in pages of `batchRows`, but what it collects is not bounded by them: it is at most the entries of one interrupted write transaction. Children of a collection the transaction emptied stay deleted.

## Restores and failovers

| Scenario | Result for devices |
| --- | --- |
| `mongorestore --drop` of the database while Since runs, `since_changes` included | Cursors past the restore point get `409 restored`. Others see nothing. The stream replays the restore's own drop of `since_changes` from the restored feed position, finds `since_changes` there again and takes it as a restore: new generation, rebuild |
| A restore of `since_changes` from a `mongodump` taken while Since was writing, without `--oplog` | Handled. Such a dump reads document by document, so it can hold entries and an `applied_through` above its position counter. Since moves the counter past the highest of them when it next takes the writer lease (at once when the restore is under a running writer, else at start), logs it, and starts the new generation above them, so no position is handed out twice. Cursors past the restored entries get `409 restored` |
| A restore with Since stopped | The stored resume token is older. Since resumes if it is still in the oplog, otherwise it rebuilds. Same result |
| A file system snapshot or point-in-time restore of the replica set | The stored token no longer resumes. Taken as a restore: new generation, rebuild |
| The database restored into another replica set | Every cursor gets `409 restored` |
| A failover that loses nothing | The stream resumes from the stored token on the new primary. No 409 |

A rebuild writes only differences, in short transactions, and devices keep their cursors.

`409 restored` means the change history was rebuilt (for example after a database restore) and the cursor is past the rebuilt range; the device downloads again. It can arrive a second or two before the rebuild shows in the server logs. The causes on MongoDB are a database restore (the whole database, or the replica set) and a stored resume token that no longer resumes; the device procedure is the same for all of them: download again. Dropping or renaming a collection does not produce `restored`: that collection's history is rebuilt under the same generation, so cursors stay valid, and the collection's rows reach devices as deletes and the rows of the name that replaces it. Every new generation is logged on the `writer lease acquired` line with the `generation` and `previous generation` numbers and a `cause` (`restore_detected`, `token_lost`, `operator_rebuild`, `operator_purge`, `first_acquire`, `restart`, `takeover` or `lease_expired`); a rebuild of one collection is logged with `cause=collection_dropped` or `collection_renamed`. A 409 can be matched to the bump that caused it by those numbers and by the time. Stop Since before a restore if you can. See [For the database administrator](../dba.md#mongodb).

## Getting a local mongod

You need a replica set even on a laptop. The quickest ways:

**Docker.**

```sh
docker run -d -p 27017:27017 mongo:7 mongod --replSet rs0 --bind_ip_all
mongosh --eval 'rs.initiate()'
```

**No Docker.** `dev/mongo/local.sh` installs mongod 7.0 from conda-forge into `~/.cache/since-mongo` (Linux x86-64), starts it as a single-node replica set, and prints `export SINCE_TEST_MONGO=127.0.0.1:27017`. `dev/mongo/local.sh stop` stops it, and `dev/mongo/local.sh clean` also deletes the data. It installs mongosh with npm when npm is present. Elsewhere, start any 7.0 `mongod` yourself:

```sh
mongod --replSet rs0 --dbpath ./data --port 27017 --bind_ip 127.0.0.1 --fork --logpath ./mongod.log
mongosh --eval 'rs.initiate()'
```

Homebrew has `mongodb-community@7.0` for macOS.

A complete example is in [`examples/mongodb`](../../examples/mongodb): a `since.json` and a `setup.js` that creates the example `todo` database. Run the tests against a server with `go test ./...` and `SINCE_TEST_MONGO=127.0.0.1:27017`.

**Building.** The MongoDB driver is part of every build. `go build -o since ./cmd/since`, `make build` and the Docker image all include it. There is no build tag.
