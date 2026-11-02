# MongoDB sync: design (v0.2)

Status: design round, for review. Nothing here is built. It brings MongoDB to full parity with the Postgres implementation of [since_changes](since-changes.md) as released in v0.1.0, using the lessons of the [build log](since-changes-log.md), without changing the [wire protocol](spec-wire.md), the [device contract](spec-device.md) or the [version encoding](spec-version.md).

Since stays a transport: it validates no data and runs no business rules. Every decision below is about moving documents correctly, never about judging them.

## 0. Summary of decisions

| Topic | Postgres (v0.1.0) | MongoDB (v0.2) |
| --- | --- | --- |
| Change table | `since.since_changes` table in the app database | `since_changes` collection in the app database (the configured database) |
| Position counter | `{"n"}` in the `position` row, moved under the lease row lock | Same document, `$inc` inside the fenced multi-document transaction |
| Lease fence | `UPDATE ... WHERE owner AND expires > clock_timestamp()`, row lock for the transaction | Pipeline `updateOne` with `$expr` on `$$NOW`, document write intent for the transaction |
| Feed | Logical slot, pgoutput | Database-level change stream, events projected down to keys and metadata |
| Feed position | LSN in `feed_position`, written with `applied_through` | Resume token (and its cluster time) in `feed_position`, written with `applied_through` |
| Row images | pgoutput tuple, TOAST may be unknown | Post-images read in one snapshot read at the transaction's cluster time; no pre/post-image collections, no `updateLookup` |
| Visibility wait | `pg_visible_in_snapshot` | None needed: streams return only majority-committed events, Since writes with `w: majority`, pulls read snapshots on the primary |
| Feed lost | Slot lost or behind | Resume history lost (oplog rolled over), invalid token, `invalidate` |
| Pull snapshot | REPEATABLE READ transaction | Snapshot session (`readConcern: snapshot`), one cluster time for entries and documents |
| Push | One transaction, savepoint per write, `FOR UPDATE`, `FOR SHARE` on parents | One transaction (`w: majority`), snapshot isolation with write conflicts; a refused write aborts the transaction, so the engine reruns without it (section 8.4) |
| 503 classes | SQLSTATE codes | MongoDB errors mapped onto the same SQLSTATE vocabulary (section 8.5) |
| Setup | `since setup` prints SQL | `since setup` prints a mongosh script |

## 1. Not supported in v0.2

| Not supported | Why | What the operator sees |
| --- | --- | --- |
| Standalone `mongod` (no replica set) | No change streams and no multi-document transactions. A single-node replica set is enough. | check-config error with the `--replSet` and `rs.initiate()` steps (exists today) |
| Sharded clusters (`mongos`) | `since_changes` would need a shard key that the partial unique index and the position order do not fit; the counter and lease documents would be single-shard hot spots; cross-shard transactions and the merged stream make commit order and grouping much harder to prove. Postgres has no equivalent, so there is nothing to keep parity with. | check-config error (today the catalog accepts `mongos`; that changes) |
| Views, time-series collections | No change streams on them. | check-config error naming the collection |
| Capped collections on a writable table | Capped collections cannot take every write a push may make in a transaction. Read-only (`writable: false`) capped collections are fine. | check-config error |
| `_id` that is an embedded document, an array, a double, a decimal, a date or a regex; mixed `_id` types in one collection | One `_id` type per collection gives one key text and one sort order (section 7.1). | check-config error for a declared type; the feed skips and counts a document of another type (open question 6) |
| Scope fields or `scopeFk` fields below the top level (`a.b`) | The catalog and the scope keys are top-level only, as columns are on Postgres. | check-config error |
| Client-side field level or queryable encryption on synced fields | Randomized ciphertext changes on every write, so versions never settle. | Not detected; documented |
| MongoDB before 7.0 | 6.0 reached end of life in 2025; CI runs 7.0 (8.0 does not start on the CI kernel, build log step 13). 8.0 is expected to work and is tested by testers before it is listed. | check-config error naming the version |
| Wire-compatible services (Amazon DocumentDB, Azure Cosmos DB for MongoDB) | They differ in snapshot reads, transactions and change streams. | check-config error when `hello` or `buildInfo` identifies them; otherwise undefined |

## 2. since_changes on MongoDB

### 2.1 Where it lives

One collection, `since_changes`, in the configured application database (the database named in the connection, `config.Database.Name`), created with the simple (binary) collation and no validator.

Why there and not in a database of its own named `since`:
- A Postgres schema is per database, so each application database has its own `since_changes`. A MongoDB database named `since` would be per cluster, and two Since deployments syncing two databases on one cluster would collide in it.
- A dump and restore of the application database carries `since_changes` with it, exactly as `pg_dump` carries the `since` schema. The restore rules of section 9.2 depend on that.
- Pull reads entries and documents in one snapshot and push reads entries inside its transaction. Both work across databases on a replica set, but one database keeps the privileges and the setup in one place.

The change stream watches the whole database and its first stage keeps only the configured collections (section 4.2), so Since's own writes are never decoded, as the explicit publication guarantees on Postgres.

### 2.2 Documents

An entry has the same fields as a Postgres row, with BSON types:

```
{ _id: ObjectId,                 // never read; the key is the three fields below
  source_table: string,          // "~since" for bookkeeping documents
  doc_id: string,                // canonical key text (section 7.1)
  scope: string,                 // canonical scope key; "*" unscoped; "" in no scope
  version: string | absent,      // h:<32 hex>; absent when unknown (never on MongoDB, see 4.4)
  edits: long, position: long, txn: long,
  changed_at: date,              // source commit time (event wallTime)
  parent: string | absent,       // scopeFk parent key text, children only
  deleted: bool,
  data: document | absent }      // bookkeeping values on "~since" documents
```

`parent` and `version` are absent rather than null, so the partial index on `parent` stays small and a missing field reads as Go nil.

Bookkeeping documents keep the doc ids and JSON shapes of `internal/changes` (`lease`, `position`, `applied_through`, `purge_horizon`, `feed_position`, `config_hash`, `setup_end`, `rebuild`, `generation:<20 digits>`), with one change in representation: times (`lease.expires`, `generation.at`) are stored as BSON dates so the fence can compare them with `$$NOW`. `Reader.Get` converts the stored document to the documented JSON (times as RFC 3339 UTC), so the database-neutral code reads the same shapes as on Postgres. `feed_position` is `{"token": <resume token _data hex>, "at": {"t": int, "i": int}}` instead of `{"lsn"}`. A fifth seeded document, `identity`, holds `{"id": <16 hex>}` (section 3.4).

### 2.3 Indexes

| Name (as in `internal/changes`) | Keys | Options | Why |
| --- | --- | --- | --- |
| `since_changes_pk` (new name) | `source_table, doc_id, scope` | unique | The Postgres primary key. `_id` is an ObjectId because a compound `_id` would duplicate the three fields and make every query name `_id.t` |
| `since_changes_live_idx` | `source_table, doc_id` | unique, `partialFilterExpression: {deleted: false}` | One live entry per document |
| `since_changes_scope_position_idx` | `scope, position, doc_id, deleted` | | Page selection per scope key. `doc_id` lets the tiebreak sort come from the index; `deleted` makes the first-sync count covered (section 9.4). Postgres has `(scope, position)` |
| `since_changes_position_idx` | `position, scope, doc_id` | | Tailing by the local journals, which need (position, scope, doc_id) order (`local.Origin.EntriesAfter`); purge by position |
| `since_changes_parent_idx` | `source_table, parent` | `partialFilterExpression: {parent: {$exists: true}}` | Children of a batch of parents |

Byte order of `scope` and `doc_id` is the simple collation's binary UTF-8 order, which is what `changes.ComparePositions` assumes. check-config refuses a `since_changes` with any other collation.

### 2.4 Positions without sequences

Postgres never used a sequence: the counter is a bookkeeping row moved inside the fenced transaction. MongoDB does the same.

- `NextPositions(n)`: `findOneAndUpdate({source_table: "~since", doc_id: "position", scope: ""}, {$inc: {"data.n": n}}, {returnDocument: "after"})` inside the write transaction; first is the result minus n plus one. The counter moves with the entries it numbers; an aborted transaction leaves no gap.
- Monotonic across instances: only the lease holder writes, and every write transaction first writes the lease document (section 3.2). Two transactions that both reach the counter cannot both commit: the second write to the same document fails with `WriteConflict` while the first is open.
- `MarkTableDeleted` reserves its own positions in the same transaction, as on Postgres.
- `SetAppliedThrough` refuses to move back or past the counter; `Set` refuses the managed documents. Same rules, same tests.

### 2.5 The counter regression guard and restores

Unchanged in principle: the store keeps in memory the highest position it has seen committed (reset on Acquire). `Begin` reads the counter right after the fence, and `NextPositions` checks it; a counter below the guard is `ErrRestored`, the session ends, the next Acquire starts a new generation after the counter as it now stands, and the rebuild runs. On MongoDB the usual cause is `mongorestore --drop` of the database while Since runs, which replaces `since_changes` with an older copy; the guard trips on the first write after it, before any position is reused.

What a device sees: exactly the Postgres behaviour. A cursor past the restore point answers 409 `restored`; others answer nothing.

## 3. The writer lease and generations

### 3.1 Time

All lease times are the database's: updates are pipeline updates using `$$NOW`, and filters use `$expr` with `$$NOW`. No client clock is compared with anything.

### 3.2 The fence

`Begin(owner)` starts a session transaction (`readConcern: snapshot`, `writeConcern: majority`, primary) whose first statement is:

```
updateOne({source_table: "~since", doc_id: "lease", scope: "",
           "data.owner": owner, $expr: {$gt: ["$data.expires", "$$NOW"]}},
          [{$set: {"data.expires": {$add: ["$$NOW", ttlMillis]}}}])
```

Zero matched is `ErrLeaseLost` (or `ErrNotSetUp` when the document is missing). From then on the transaction holds a write intent on the lease document until it ends: any other transaction that writes the lease document fails at once with `WriteConflict`, and a write outside a transaction waits for it. That is the row lock of Postgres, by another name.

- `Extend` repeats the same update inside the transaction.
- `Commit` runs the fenced update once more (the Postgres commit re-check) and then `commitTransaction`. Nobody can have taken the lease in between, because nobody can write the lease document while this transaction holds it.
- `CheckPlan` reads `position` and `applied_through` inside the transaction and compares, as on Postgres.
- A `commitTransaction` that fails with the `UnknownTransactionCommitResult` label is retried (commit is idempotent) up to three times within `transactionSeconds`; still unknown, it is reported as a failed batch and the applier replays, which writes nothing for what did commit. The guard is raised only on a known commit.
- A `WriteConflict` or a `TransientTransactionError` inside Since's own write transaction is a failed batch: the applier's replay handles it.

### 3.3 Acquire, Renew, Release

- `Acquire` is one transaction: the free-or-mine fenced update of the lease (setting owner, expiry and the next generation number, the larger of the lease's own and the highest `generation:` document, plus one), a read of `position`, and the insert of the generation document `{start: n+1, end: n, owner, at: $$NOW, id: <random 64-bit hex>}`. A `WriteConflict` on the lease document means a write transaction holds it, which means its owner holds the lease: answer `ok = false` at once. This replaces Postgres's one-second `lock_timeout`.
- `Renew` is one transaction: the fenced extension and the generation's `end` set to the counter when it moved. On a `WriteConflict` (its own write transaction is open) it retries with a short backoff until the renew interval passes; the feeder still skips Renew while it holds a write transaction, and Extend takes its place, exactly as on Postgres.
- `Release` sets the expiry to `$$NOW` when owner holds the lease.
- The lease operations use their own client session; MongoDB sessions are not connections, so a renewal never queues behind pulls.

### 3.4 Generations, identity and Vouch

Generation documents, their random ids, the purge of an old prefix, and `Vouch` (identity, generation id, range up to the next start minus one or the live counter, then the horizon) are the Postgres code's rules on documents, read in one snapshot session.

`Identity` cannot be the Postgres system identifier. It is the `identity` document's random id, written once by the setup script (`$setOnInsert` with a value generated by mongosh when the script runs, so the printed script stays byte-identical for the same inputs). It travels with a dump of the database, like the generation ids. See open question 1.

### 3.5 A writer that dies inside a transaction

Postgres ends an idle writer's session after the lease length (`idle_in_transaction_session_timeout`), freeing the lease row. MongoDB has no per-session equivalent: an open transaction whose client died is aborted by the server after `transactionLifetimeLimitSeconds` (default 60). Until then the lease document is held, and a standby cannot acquire.

What an operator sees: after a crash in the middle of a feed write, takeover can take up to `transactionLifetimeLimitSeconds` plus `leaseSeconds` (about 75 s by default) instead of about 15 s. Pulls and pushes are unaffected meanwhile; only the feed waits. A clean shutdown aborts its transaction and releases at once. check-config prints the server value when the role can read it and refuses `changes.transactionSeconds` or `push.transactionSeconds` at or above it. See open question 8.

## 4. The change feed

### 4.1 Session outline

The feed runs on the database-neutral feed core extracted from the Postgres package (task 1): the lease is acquired once per process and kept across reconnects, the start-of-session decisions (`changesStart`: feed position, rebuild mark, configuration hashes, `removedTables`, the delete-mode hash forgetting) and housekeeping are the same code. The MongoDB part only opens the stream, turns events into `apply.Txn` values, and reports positions.

Per session: hold the lease; read `feed_position`; open the stream with `resumeAfter` the stored token (or decide a rebuild, section 5); run a pending rebuild; stream; apply each group through the applier; record the token with `applied_through` in the group's last write transaction.

### 4.2 The stream

`db.watch(pipeline)` on the application database, primary read preference, with:

```
[{$match: {$or: [
    {"ns.coll": {$in: <configured collections>}},
    {"to.coll": {$in: <configured collections>}},           // renamed onto a synced name
    {"ns.coll": "since_changes", operationType: {$in: ["drop", "rename"]}},
    {operationType: {$in: ["dropDatabase", "invalidate"]}}]}},
 {$project: {fullDocument: 0, updateDescription: 0, fullDocumentBeforeChange: 0}}]
```

- No `fullDocument`, no `fullDocumentBeforeChange`, no `changeStreamPreAndPostImages`. Pre- and post-image collections are written inside the application's own write, which the design forbids ("nothing on the application's write path"), and they must be enabled per collection with `collMod`.
- The projection keeps `_id` (the resume token), `operationType`, `ns`, `to`, `documentKey`, `clusterTime`, `wallTime`, `lsid` and `txnNumber`. Events stay tiny, so no event can exceed 16 MB however large the update.
- Deletes carry only `documentKey._id`, which is all a delete needs (the Postgres design dropped `REPLICA IDENTITY FULL` for the same reason).
- `maxAwaitTimeMS` is `feed.maxAwaitMillis` (new, default 500): how long an idle `getMore` waits before it returns an empty batch with a newer post-batch resume token.

### 4.3 Groups: transactions and commit order

A replica set's stream is in oplog order, which is commit order. Events of one multi-document transaction carry the same `lsid`, `txnNumber` and `clusterTime` and are contiguous. A write outside a transaction has neither `lsid` nor `txnNumber` and its own `clusterTime`.

- A group is the run of events sharing (`clusterTime`, `lsid`, `txnNumber`), a single event for a write outside a transaction.
- The stream has no commit marker, so a group is complete when the next event belongs to another group, or when the cursor's post-batch resume token is past the group's last event (an empty batch after `maxAwaitTimeMS` proves it). The last group before an idle period is therefore applied up to `feed.maxAwaitMillis` late.
- Consecutive complete groups already received are merged into one `apply.Txn`, up to `changes.batchRows` documents, never waiting for more and never splitting a group. Without it a non-transactional `updateMany` of a million documents is a million applier transactions (the applier ceiling of build log step 10 is about 125 to 250 per second); with it, it is a few hundred. Merging is safe because the merged group's documents are read at the last group's cluster time (section 4.4): the state applied is a real committed state of the database, and a pull never sees part of any merged source transaction. The cost for devices: `txn`, and so `openGroup`, spans the merged groups, so a page boundary may report an open group slightly more often. See open question 5.

`Txn.CommitAt` is the last event's `wallTime`; `Txn.XID` is empty (no visibility wait, section 4.5); `Txn.FeedPosition` is the last event's token.

### 4.4 Documents at commit time

For a group, the feed collects the distinct (collection, `_id`) of its insert, update, replace and delete events and reads them all with a snapshot read at the group's cluster time (`readConcern: {level: "snapshot", atClusterTime: T}`), `_id: {$in: [...]}` in batches of `changes.batchRows`, projecting the synced fields. Present at T: an upsert with the document as it stood when the transaction committed. Absent at T: a delete (a document inserted and deleted inside the group is a delete with no entry, which writes nothing).

This is exact, which `updateLookup` is not (it returns the current document, possibly several transactions later), and it is one batched read per group instead of one lookup per event. `_id` cannot change, so a MongoDB change is never a key change (`OldKey` is the key for deletes only), and nothing is ever unknown: `Change.Unknown` is never set, so a MongoDB entry always has a version.

When the feed lags further behind than the server's `minSnapshotHistoryWindowInSeconds` (default 300), the read at T fails with `SnapshotTooOld`. The feed then reads at the current majority point instead, which is a later committed state of each document. That is still correct for since_changes (the entry's version and scope are those of a state at least as new as the event, and pull only ever sends live rows, read later still), it only folds later changes into this group. It is logged once per minute and counted in `since_feed_late_images_total`. A tester checks the claim in task 4.

### 4.5 Commit visibility

Postgres needs `pg_visible_in_snapshot` because logical decoding can deliver a commit before other sessions see it. MongoDB needs no wait: a change stream returns only majority-committed events, the post-image read is majority-committed, Since commits every `since_changes` transaction with `w: majority`, and every pull reads a snapshot on the primary at the current majority commit point, which is at or past Since's commit once that commit has returned. The applier's `WaitVisible` is nil.

### 4.6 Feed position and keepalives

- The resume token is written in the same transaction that moves `applied_through`, as the LSN is on Postgres. On restart the stream resumes after it; groups at or before it are skipped. A group re-read after a crash is applied again and writes nothing where it committed.
- An idle stream still advances its post-batch resume token. At most once per `feed.statusSeconds` (the Postgres status interval, 10 s) the feed records it as the feed position when nothing is in flight. This matters more than on Postgres: if other databases on the cluster fill the oplog while the synced collections are quiet, an unrecorded token falls out of the oplog and the next restart needs a rebuild for nothing.
- `since_changes_caught_up` is 1 when the last `getMore` returned no events and no group is pending; the lag gauge is now minus the `wallTime` of the oldest unapplied event, as on Postgres.
- The driver resumes a stream once on a transient error (failover, network). Anything else ends the session and the feed core reconnects with its backoff (`feed.maxBackoffSeconds`). `NotWritablePrimary` and `PrimarySteppedDown` are retried every minimum interval without growing, like Postgres's 57P03.

### 4.7 Events that are not document changes

| Event | Postgres analogue | MongoDB behaviour |
| --- | --- | --- |
| `drop` of a synced collection | TRUNCATE | The groups before it are applied; the rebuild mark is set for that collection with the drop event's token as `from`; the rebuild runs under the lease (it finds no documents and marks every entry deleted, children first, in batches); the stream resumes after the drop. A collection created again under the name is picked up by the same rebuild and the events after it |
| `rename` from or onto a synced name | none | Same as a drop, for every configured name in `ns` and `to` |
| `dropDatabase`, then `invalidate` | none | Rebuild of every collection; the new stream starts after the invalidate token (`startAfter`) |
| `drop` or `rename` of `since_changes` | dropping `since` | The session ends with `ErrNotSetUp` (serve logs the setup command) |
| `deleteMany({})` | a large DELETE | Ordinary deletes, merged into groups (section 4.3) |
| `create`, `createIndexes`, `modify` (validator changes) | DDL | Ignored while running. A validator change can change the declared fields and so the table's configuration hash; the next start rebuilds that collection, and check-config names it first |

The catalog (validators, indexes) is loaded at start and not reloaded, as on Postgres.

### 4.8 Lost history

Resuming fails when the stored token has left the oplog (`ChangeStreamHistoryLost`, code 286), when the token is not valid for this deployment (`InvalidResumeToken`, `ChangeStreamFatalError`), or after an invalidate. That is the slot-lost case: the feed core marks a rebuild with the "possibly a restore" wording of build log step 7 and 8, at WARN with `event=rebuild-needed`, once per start, and rebuilds (section 5). Devices keep their cursors.

## 5. Rebuild

The database-neutral `internal/changes/rebuild` package is used as is. MongoDB supplies its `Scanner` and the new feed position:

1. **T0 first.** Open a new change stream with no events consumed, take its post-batch resume token and cluster time T0, and store them as the rebuild mark's `from` (and as the new feed position in the mark's transaction). Everything committed after T0 is replayed after the rebuild; everything before it is in the documents the scan reads.
2. **Scan.** `ScanTable`: `find({_id: {$gt: after}}).sort({_id: 1}).limit(n)` with `readConcern: majority`, one short read per page, the documents converted by the one value encoder (section 7). `_id` order within one `_id` type is BSON order; the rebuild never compares it with `doc_id` order, as on Postgres.
3. **Deletes.** `LiveKeys` pages the live entries by `doc_id`; `Exists` asks `find({_id: {$in: keys}}, {_id: 1})` per `changes.probeRows` keys. A key text that cannot be converted to the collection's `_id` type does not exist.
4. **Resume** after T0. The overlap writes nothing for equal documents.

`since rebuild` and the progress, resume, partial-table, rewrite (`Txn.Rewrite`) and removed-table rules are shared code and behave exactly as on Postgres.

## 6. Pull

### 6.1 One snapshot

`Store.BeginRead` starts a client session with `snapshot: true`. Every read in it (bookkeeping, `Page`, `HasChanges`, generations, `CountLive`, and the documents read by `Fetch` under `changes.WithReadTx`) is at the same cluster time, chosen by the first read. That is the REPEATABLE READ snapshot of Postgres, across `since_changes` and the synced collections. It holds no transaction, has no 60-second limit and is bounded only by `minSnapshotHistoryWindowInSeconds`; a pull that takes longer gets `SnapshotTooOld` and is answered as a waiting page.

A session is not a connection, so the step 10 wedge (a pull holding its connection while it waits for a second one) cannot occur. Each read still waits at most five seconds for a pool connection and then answers `connector.ErrBusy`, as on Postgres.

### 6.2 Page selection

For each scope key the device holds, one query on `since_changes_scope_position_idx`:

```
{scope: k, position: {$lte: upTo},
 $or: [{position: {$gt: p}}, {position: p, doc_id: {$gt: d}}]}
sort {position: 1, doc_id: 1}, limit
```

(the tiebreak on `doc_id` applies only to the cursor's own scope key; other keys use `position > p`, or `position = p` with `scope > s` by the byte rule), merged in the application by (position, scope, doc_id), exactly as the Postgres store and the local journal merge. Same limits, same closure, same waiting page: all of that is in the engine.

### 6.3 Live documents and scope

`Fetch(table, keys)` is `find({_id: {$in: typedIds}})` in the pull's snapshot session, in batches of 500, projecting the synced fields. A key that does not convert to the `_id` type is absent (Postgres's `keyCannotMatch`). The `scopeFk` parent join is done by the engine, not the database: it already fetches the parents of a page's children with `Fetch` and computes each live scope (`internal/engine/pull.go`, `liveScope`). No `$lookup` is needed and none is used: one rule for every connector.

### 6.4 Scope filters

Scope keys are built from top-level fields with `changes.ScopeKey`; a field value's text is its canonical text (section 7.2), so an int32 `7`, an int64 `7` and a double `7.0` all read as `7`, as a token claim of `7` does. A missing or null scope field is scope `""`, like SQL NULL.

## 7. Keys, values and versions

### 7.1 Keys

One `_id` type per collection, from the validator's `_id` `bsonType`, else ObjectId (the catalog's rule today).

| `_id` type | `doc_id` and wire key text | Writable table allowed (configuration reference) |
| --- | --- | --- |
| ObjectId | 24 lowercase hex | yes |
| binData subtype 4 (UUID) | lowercase hyphenated UUID | yes |
| string | as stored | read-only only |
| int32, int64 | decimal | read-only only |

The same function renders a `scopeFk` field's value as the parent's key text (`apply.Options.KeyText`), so a child holding its parent's ObjectId as an ObjectId or as its hex string finds the same parent. The inverse (`ParseKey`) turns key text back into the typed `_id` for `Fetch`, `Exists`, `ScanTable` and push.

### 7.2 Values for the version

The version is computed by `version.Of` over the synced fields: every top-level field except those in `exclude`, `_id` included. The BSON value is first reduced to the Go value the encoder already takes:

| BSON type | Go value given to `version` | Tag | Postgres type with the same version |
| --- | --- | --- | --- |
| null, undefined | nil | 0 | NULL |
| bool | bool | 1 | boolean |
| int32, int64 | int64 | 2 | smallint, integer, bigint |
| double | float64 (`version.Number`) | 2 if integral and below 1e15, else 3; NaN, Infinity as tag 3 | real, double precision |
| decimal128 | exact decimal text (coefficient and exponent expanded, never through float64) as `json.Number`; NaN, Infinity, -Infinity as strings | 2 or 3; NaN and infinities tag 4 | numeric |
| string, symbol | string | 4 | text, varchar |
| ObjectId | 24 lowercase hex string | 4 | text holding that hex |
| binData subtype 4 | hyphenated lowercase UUID string | 4 | uuid |
| binData, other subtypes | []byte | 5 | bytea |
| date | time.Time (UTC, millisecond precision) | 6 | timestamptz with whole milliseconds |
| timestamp (internal BSON) | its canonical Extended JSON text | 4 | none |
| embedded document, array | map[string]any / []any | 7 | json, jsonb object or array |
| regex, JavaScript, dbPointer, minKey, maxKey | canonical Extended JSON text | 4 | none |

Inside an embedded document or array, values become JSON: int32, int64 and decimal128 as exact `json.Number`, double as float64, ObjectId and UUID as their strings, date as RFC 3339 UTC, other binData as standard base64, the rest as their canonical Extended JSON text. So a document stored as `{"b": 1, "a": [NumberDecimal("1.50"), 2]}` has the version of the jsonb vector `{"b": 1, "a": [1.50, 2]}` (`h:4f3e74bc...`).

**Absent fields.** A field declared in the collection's `$jsonSchema` `properties` but absent from a document is hashed and sent as null (tag 0), so a document migrated from a Postgres row with NULLs hashes like that row. A field neither declared nor present is not part of the row. The declared field list is part of the table's configuration hash, so a validator change rebuilds that collection at the next start. See open question 7.

**Parity, stated exactly.** The same logical row (same field names, values of the paired types in the table) has the same version on both engines. There is no session setting to pin: BSON values are typed, so the encoder sees one form per type. The frozen v1 layout and `internal/version/testdata/vectors.json` are untouched; a new `internal/connector/mongodb/testdata/bson_vectors.json` holds one BSON value per row above (as canonical Extended JSON) with its expected version, and the test asserts, by vector name, that each paired case has exactly the version of the Postgres vector (int32 `42` and `integer 42`, decimal128 `1.50`, `-0.000123`, `NaN`, double `-0`, `0.1`, `1e15`, `NaN`, `Infinity`, UUID, binData `00de5c`, `héllo`, empty string versus null, the two jsonb objects). The date vector uses a millisecond value, since the Postgres vector has microseconds a BSON date cannot hold.

### 7.3 Wire forms

Pull sends the values of the table above as the client guide's Postgres forms where a pair exists: numbers as JSON numbers with every digit (decimal128 never through a float), NaN and infinities as strings, dates as RFC 3339 UTC with `Z`, UUIDs and ObjectIds as strings, binData as standard base64, documents and arrays as JSON. The client guide gains a MongoDB column (task 6).

### 7.4 From the wire

`FromWire(v, col)` maps a pushed JSON value to the BSON value to compare and write, by the declared `bsonType`: a string to ObjectId, UUID or date where declared, a number to int32, int64, double or decimal128 by the declared type (never through float64 for decimal128 or int64), base64 to binData. A collection without a validator declares nothing; there the type of the field in the stored document decides (an existing date field stays a date, an ObjectId stays an ObjectId), and a new field takes the JSON type (integral numbers int64, others double). This needs the stored value, which `WireDecoder.FromWire` does not receive; see open question 4. A value that does not fit is refused as `malformed`, naming the field and type, never quoting the value. This converts types; it does not validate data. The database (its validator, if any) stays the last word.

## 8. Push

### 8.1 Transactions

A push is one transaction on the primary with `readConcern: snapshot` and `writeConcern: majority` (an acknowledged push must survive a failover; Postgres gets that from synchronous commit). A replica set is required, which the feed requires anyway.

### 8.2 Batch writer

MongoDB implements both `connector.Writer` (a transaction per change) and `connector.BatchWriter`:

| Batch method | MongoDB |
| --- | --- |
| `Lock(table, keys)` | `find({_id: {$in}})` in the transaction. No lock is taken: a concurrent write to one of these documents makes this transaction's own write to it fail with `WriteConflict` (first writer wins), which is the effect `FOR UPDATE` has for every row the push writes. A row the push only reads and leaves alone (an unchanged push, a `latest` push the server wins) may be answered with a `current` that is a moment old; the newer state reaches the device through pull |
| `Share(table, keys)` | The same read. See 8.3 for why the scope check stays correct without a share lock |
| `Entries(table, keys)` | `find` on `since_changes` by `source_table` and `doc_id` in the transaction: the live entry, else the newest deleted |
| `Apply(writes)` | In order. Insert: `insertOne` with the typed `_id`, then the stored document read back in the transaction. Update: `findOneAndUpdate({_id}, {$set: changed fields}, {returnDocument: "after"})`. A field pushed as null is set to null, never unset. The stored document's version comes from the one encoder |
| `Commit` | `commitTransaction`, with the unknown-result retry of 3.2; still unknown is the "outcome unknown" unavailable answer, which is safe to repeat |

### 8.3 Scope enforcement and the `gone` rule

The decision table of design section 10 and the order (gone before scope) are engine code and do not change. The parent and grandparent rows needed for the scope check and the `since_changes` entries for `gone` are read in the push transaction's snapshot.

Postgres takes `FOR SHARE` on parents because READ COMMITTED would otherwise let a parent move between the check and the commit. Under MongoDB's snapshot isolation the push reads the parent and writes only the child; an office transaction that moves the parent writes only the parent. Whichever commits second, the outcome is the serial order "push, then move": the push decided against the parent as it stood, and the feed then moves the child with its parent, the same final state Postgres reaches when the move waits for the push. If the office writes the child too, the two writes conflict and the push is retried. What a DBA sees: an office update of a parent never waits for a push on MongoDB (dba.md "The share lock a push takes" does not apply).

### 8.4 A refused write inside a transaction

Postgres isolates each write in a savepoint. MongoDB has no savepoints, and a write error inside a transaction (duplicate key on a unique index, validator failure) aborts the whole transaction. So:

1. `Batch.Apply` stops at the first refused write and returns `*connector.WriteAbortedError{Index: i, Err: <ConstraintError or PermissionError>}`; nothing of the transaction stands.
2. The engine records change i as `rejected` with that error and reruns the whole push without it as a fresh transaction (every row read and decided again against the live rows), as its contention retry already does.
3. After a second abort in one push, the engine runs the remaining changes one transaction each through `connector.Writer` (each refusal then costs only its own transaction), in order. The cost is bounded by two reruns plus one transaction per change; a push with no refusals is one transaction.

This is an engine change (a new error type and about forty lines in `internal/engine/push.go`); Postgres never returns the error and is unaffected. See open question 3.

### 8.5 Errors and the 503 classes

The engine classifies push failures by SQLSTATE (`internal/engine/push.go`). MongoDB errors are wrapped in a type with `SQLState()` returning the Postgres code of the same meaning, so the engine needs no change for this:

| MongoDB | SQLState given | Engine answer |
| --- | --- | --- |
| `WriteConflict` (112); any error labelled `TransientTransactionError` that is not a network error; `NoSuchTransaction` (251) after such an abort | `40001` | retried once, then 503 `contended` |
| `LockTimeout` (24), `LockBusy` (46) (a transaction waited past `maxTransactionLockRequestTimeoutMillis`, usually for DDL or an index build) | `55P03` | 503 `locked` |
| `MaxTimeMSExpired` (50), `ExceededTimeLimit` (262), the context deadline of `push.transactionSeconds` | `57014` | 503 `locked` |
| `TransactionExceededLifetimeLimitSeconds` (290) | `25P04` | 503 `locked` |
| `push.maxConcurrent` reached | none | 503 `busy` (engine) |
| network errors, server selection timeout, `NotWritablePrimary` (10107), `PrimarySteppedDown` (189), `InterruptedDueToReplStateChange` (11602), `ShutdownInProgress` (91) | none | source unavailable (`ErrUnavailable`), as a lost Postgres connection |
| `DuplicateKey` (11000) | `23505` | `ConstraintError{Constraint: <index name>}`; the key values in the message are redacted for logs as `redactKey` does |
| `DocumentValidationFailure` (121) | `23514` | `ConstraintError{Constraint: "validator"}`; `errInfo` goes to the device, never to logs |
| `Unauthorized` (13) | `42501` | `PermissionError` (collection level only: MongoDB has no column privileges, so read-only fields cannot be made by grants; use `exclude` or a validator) |
| `BSONObjectTooLarge` (10334) and other write errors | `22000` | `ConstraintError` with the code name |

`push.transactionSeconds` is the context deadline of every push operation (the driver sends it as `maxTimeMS`) and `maxCommitTimeMS`. `push.lockTimeoutSeconds` has no MongoDB equivalent (transactions do not wait on document locks, they conflict at once); check-config says it is ignored. There is no `PolicyError` (no row-level security).

## 9. Housekeeping and operations

### 9.1 Purge

`PurgeBatch` in one fenced write transaction: find the lowest-positioned entries `{deleted: true, changed_at < $$NOW - retention, position > horizon}` by `position` (limit `batchRows`, cut so no position is split), `deleteMany` them by `_id`, and move `purge_horizon`; the whole transaction carries `maxTimeMS = transactionSeconds`, and `MaxTimeMSExpired` is `ErrBatchTooSlow` (the pass halves the batch, as on Postgres). `PurgeGenerations` is the same prefix rule. `purgeBatchPauseMillis`, the young-entry rule and `since purge` are shared. There is no VACUUM: WiredTiger reuses freed space; `compact` returns it to the operating system (DBA page). The oplog carries one entry per purged document, which is the MongoDB form of the WAL cost.

### 9.2 Restores

| Scenario | Mechanism | Result for devices |
| --- | --- | --- |
| `mongorestore --drop` of the database while Since runs | drop events of synced collections start a rebuild; the restored, older `since_changes` trips the counter guard; new generation, rebuild | cursors past the restore point: 409 `restored`; others: nothing |
| Restore with Since stopped | the restored `feed_position` token is older; it resumes if still in the oplog, else lost history and rebuild; generation ids restored with the data | same |
| File-system snapshot or point-in-time restore of the replica set | a new oplog: the token is not found, lost history, rebuild, new generation | same |
| Failover with no loss | the stream resumes from the stored token on the new primary; generations unchanged; non-majority writes rolled back on the old primary were never in the stream nor in `since_changes` | no 409 |

The step 7 tests (restore under a running feed, restart-path restore, failover that loses nothing) are repeated with `mongodump`/`mongorestore` and `rs.stepDown()`.

### 9.3 The local journal

Unchanged and database-neutral. The MongoDB store implements `local.Origin` (`EntriesAfter` on `since_changes_position_idx`, plus identity, applied_through, horizon, generations), so the copy, its rebuild rules, its exact purge predicate and the "database first" rule hold as they are.

### 9.4 totalPages

`CountLive` is `countDocuments({scope: {$in: keys}, deleted: false, position: {$lte: upTo}}, {limit: cap + 1, maxTimeMS: 2000})` in the pull's snapshot session. With `deleted` in the scope index the count reads index keys only (no document fetch), which keeps a one-million-entry count well inside two seconds on ordinary hardware; a timeout, like any failure, leaves the fields out and the pull unchanged. No transaction is involved, so a failed count leaves the session usable without a savepoint.

### 9.5 Unchanged

`auth.scopeCipher` key rotation, the cursor format, the scope fingerprint, check and pull's 409 reasons, the waiting page and `openGroup` are engine code: no MongoDB difference.

### 9.6 Configuration hash and removed tables

`config.Hash` per table, computed from the catalog, with the declared validator fields included for MongoDB (section 7.2). The start-of-session logic (changed and removed tables, the partial rebuild mark that grows, `removedTables: keep` logging once and dropping the hash, `delete` marking entries deleted children first after forgetting the table's hash in its own committed transaction (step 13), the rewrite scan of a table configured again (step 12), and delete mode with live entries of unconfigured tables marking a rebuild at start (step 5)) is moved, not copied, into the shared feed core by task 1, so MongoDB behaves identically by construction. The step 12 and 13 tests run against both engines.

One difference: `KeyColumns` (for the deletes of a removed table) is always `["_id"]` on MongoDB, so the deletes of a removed collection that was also dropped can still be sent. On Postgres they cannot (build log step 5); devices on MongoDB drop those rows.

## 10. Configuration, check-config, server settings, DBA page

### 10.1 Configuration surface

| Key | MongoDB |
| --- | --- |
| `SYNC_DB_TYPE=mongodb`, `mongodb://` and `mongodb+srv://` URLs | as today; the database name comes from the path |
| `schema`, `feed.publication`, `feed.slot` | ignored; check-config warns when set |
| `feed.maxAwaitMillis` (new) | default 500, 50 to 10000: how long an idle stream waits, and so how late the last group before an idle period is applied |
| `feed.statusSeconds` | the Postgres status interval, made configurable (default 10) since it now also paces token recording |
| `feed.maxBackoffSeconds`, every `changes.*` key | same meaning and defaults |
| `push.lockTimeoutSeconds` | ignored on MongoDB (8.5) |
| `push.transactionSeconds`, `push.maxConcurrent` | same; `maxConcurrent` defaults from the driver pool size (`maxPoolSize`, default 100) minus 2 |
| URL `readPreference` other than `primary`, `readConcernLevel`, `w` | Since sets its own per operation; check-config errors on a non-primary read preference and warns on the others |

### 10.2 `since setup` for MongoDB

Prints a mongosh script, never connects, idempotent, add-only, byte-identical for the same inputs: create `since_changes` (simple collation) when missing; `createIndexes` with the five names; seed `lease`, `position`, `applied_through`, `purge_horizon` and `identity` with `$setOnInsert`; with `-role R`, create or update a role `since_sync` and grant it to R. Applied as `since setup -config F -role R > since-setup.js && mongosh "$ADMIN_URI" --file since-setup.js` (the role functions need `userAdmin` on the database, so it is the DBA's step).

### 10.3 Privileges (the `since_sync` role)

- On the application database (`{db: app, collection: ""}`): `find`, `changeStream`, `listCollections`, `listIndexes`.
- On `{db: app, collection: "since_changes"}`: `find`, `insert`, `update`, `remove`.
- On each writable collection: `insert`, `update` (no `remove`: push never deletes; the catalog's `CanWrite` currently asks for `remove` and is relaxed).
- Optional `clusterMonitor` on admin: lets check-config read the oplog window, `transactionLifetimeLimitSeconds` and `minSnapshotHistoryWindowInSeconds`. Without it those lines say "not readable with this role".

### 10.4 What check-config validates

Errors: not a replica-set member, `mongos`, a version below 7.0, a wire-compatible service; `since_changes` missing, a wrong index (name, keys, unique, partial filter), a non-simple collation, a missing seed document (each with the setup command); missing privileges; a configured collection that is missing, a view, time-series, or capped and writable; an unsupported or mixed `_id` type (mixed: a `$type` probe with a limit and a time bound); a scope or `scopeFk` path below the top level; `changes.transactionSeconds` or `push.transactionSeconds` at or above `transactionLifetimeLimitSeconds` when readable; a non-primary read preference.
Warnings and reports: collections without a validator (exists today); ignored keys; the oplog window in hours and the `since_changes` share of oplog writes once fed; `minSnapshotHistoryWindowInSeconds`; the pending rebuild and configuration changes per table; the changes state line (identity, generations, counter, horizon), through the same `stateDescriber` and `configChanger` hooks as Postgres.

### 10.5 Required server settings

- A replica set, single node or more, MongoDB 7.0 or later, `featureCompatibilityVersion` 7.0 or later.
- An oplog long enough for the longest Since outage plus a rebuild. Since roughly doubles the oplog volume of synced writes (each becomes a `since_changes` write too), so the window shrinks; recommend `oplogMinRetentionHours: 24` or an oplog sized for 24 hours of the new volume. An outage past the window costs a rebuild, never a device re-download.
- `writeConcernMajorityJournalDefault: true` (the default).
- A primary-secondary-arbiter set with a secondary down cannot acknowledge majority writes: the feed and pushes stop (change streams stop too). Documented, not worked around.

### 10.6 What the DBA page must say

A new section in `docs/dba.md` and a new `docs/connectors/mongodb.md`: what Since adds (one collection, five indexes, five seed documents, one role); the setup and the privileges; the write cost (one `since_changes` write with `w: majority` per synced write, the oplog volume and window); the post-image snapshot reads and `minSnapshotHistoryWindowInSeconds`; the lease, generations and the takeover bound after a crash inside a transaction (3.5); pushes as majority transactions, `WriteConflict` and the 503 classes; no share lock on parents; purge, its oplog volume and `compact`; restores and failovers (9.2); the PSA caveat; what is not supported (section 1) and why.

## 11. Test strategy

### 11.1 Layers

| Layer | Needs | Content |
| --- | --- | --- |
| Unit | nothing | BSON vectors and their parity with `vectors.json`; key text and its inverse for every `_id` type; `FromWire` per declared and stored type; event grouping and merging fed with recorded change events (JSON fixtures captured from 7.0: non-transactional writes, a transaction split over several `applyOps`, post-batch tokens, drop, rename both ways, dropDatabase and invalidate); the error mapping table; the feed core against `changestest` (the moved Postgres tests) |
| Store conformance | `SINCE_TEST_MONGO` | The Postgres store tests become a suite in `internal/changes/storetest`, run against both stores: handover after the writer is cut off, stalled writer, idle writer, generation per acquisition, `Vouch` at and around the horizon, non-owner renew, `applied_through` never back and never past the counter, no gap after a rollback, `ErrNotSetUp` for every method, the restore scenario, the counter set back under a live lease, Extend keeping a long transaction, Extend after a takeover. MongoDB only: a writer killed inside a transaction delays takeover until `transactionLifetimeLimitSeconds` (set to 5 s with `setParameter`) |
| Feed | `SINCE_TEST_MONGO` | Every rule of design section 5 on a fixture database (the collections of `dev/mongo/init.js` plus `scopeFk` children): child before parent, scope move with the child following, delete with only `_id`, a 20,000-document transaction in batches of 1,000 with `applied_through` moving once, a failed third and a failed final commit then a replay equal to a clean run, a non-transactional `updateMany` of 100,000 documents merged (throughput asserted), drop, rename, dropDatabase, lost history (feed position set to cluster time `Timestamp(1, 1)` gives `ChangeStreamHistoryLost`), the late-image fallback (`minSnapshotHistoryWindowInSeconds` set to 1, feed paused 3 s), `since_changes` never in the stream, the idle token recording |
| Pull and push | `SINCE_TEST_MONGO` | The connector-neutral HTTP harness of the Postgres e2e tests, made to take a connector: SQLite devices with deferred foreign keys at page sizes 1, 7 and default under churn, every device equal to the source; each 409 reason; waiting page; totalPages and its timeout path; the push decision table for three strategies on both paths; a duplicate key and a validator refusal inside a batch (others applied, one rejected, one rerun), three refusals (per-change fallback); `WriteConflict`, `MaxTimeMSExpired` and an unknown commit result injected with the `failCommand` fail point; every BSON vector pulled and pushed back unchanged gives `applied` and no change event |
| Restore | `SINCE_TEST_MONGO`, database tools | 9.2 with `mongodump`/`mongorestore` and `rs.stepDown()` |
| Testers | a replica set | The chaos model run, handovers with a killed writer, lost history under load, the first sync and the purge load of step 7, both `removedTables` modes with a kill in the middle |

Every task starts with its failing test: the test is committed first and shown failing for the expected reason, then the code.

### 11.2 Getting a mongod

- **CI**: the existing `mongodb` job (`mongo:7`, single-node replica set in Docker, `dev/mongo/init.js`), started with `--setParameter enableTestCommands=1` for the fail points, running `go test -tags mongo -timeout 30m ./...` with `SINCE_TEST_MONGO=localhost:27017`. The driver is pinned in `go.mod` instead of `go get @latest` (open question 2).
- **Docker locally**: `docker run -d -p 27017:27017 mongo:7 mongod --replSet rs0 --bind_ip_all --setParameter enableTestCommands=1`.
- **Without Docker**: a plain `mongod` binary. The test helper (`mongotest.Start`) needs no mongosh: when `hello` shows no set name it runs `replSetInitiate` itself through the driver (`directConnection=true`) and creates the fixture users and collections that `init.js` creates. A developer runs `mongod --replSet rs0 --dbpath $DIR --port 27017 --bind_ip 127.0.0.1 --setParameter enableTestCommands=1 --fork --logpath $DIR/log` from any 7.0 binary: the mongodb.com tarball, Homebrew `mongodb-community@7.0` on macOS, or conda-forge.
- **This sandbox** (checked with `which mongod docker`): no `mongod`; the Docker CLI is present but no daemon is running; `fastdl.mongodb.org` and `repo.mongodb.org` are refused by the proxy; `conda.anaconda.org` is reachable and conda-forge has `mongodb-7.0.34` for linux-64. The route here is `micromamba create -p $DIR -c conda-forge mongodb=7.0` (micromamba itself comes from conda-forge's `micromamba` package), then the `mongod` line above. Task 6 adds `dev/mongo/local.sh` doing exactly this, and tester briefs point to it.

## 12. Work breakdown

Six tasks in dependency order. Tasks 1 and 2 can run in parallel. "Opus" marks the correctness-sensitive ones: they touch the lease fence, the counter, the feed's grouping and positions, or the push decision path, where a mistake loses or resurrects rows silently.

### Task 1: Neutral feed core and store conformance suite (Opus)

- Move from `internal/connector/postgres` into `internal/changes/feedcore`, without behaviour change: the lease keeper (`changeSide`: acquire once per process, renew, skip renew during a write transaction, Extend at half a lease, release), `changesStart` with the rebuild mark, configuration hashes and `removedTables` logic, `catchUpApplied`, housekeeping start, the rebuild-needed event and the progress gauges. The connector supplies `StreamStart(ctx) (pos string, lost bool, err error)` (Postgres computes `lost` as "slot ahead of the recorded position").
- `cmd/since`: `changeStorer.ChangeStore` returns `changes.Store`, not `*postgres.Store`.
- Move the Postgres store tests into `internal/changes/storetest.Run(t, Harness)`; `Harness` opens a store, sets the counter back, cuts a writer off and kills a transaction.
- Failing test first: `feedcore` tests against `changestest` for each `changesStart` case (ported from the Postgres feed tests), red until the move. Gate: the full Postgres suite green, unchanged.

### Task 2: BSON value codec and parity vectors (Sonnet)

- `internal/connector/mongodb/bsonval`: `KeyText(v) (string, error)`, `ParseKey(t IDType, text) (any, error)`, `Row(doc bson.Raw, fields Fields) version.Row` (section 7.2, with declared-but-absent fields as nil), `ToWire(v) any`, `FromWire(v any, col config.Column, stored *bson.RawValue) (any, error)`, `ScopeText(v) string`.
- `testdata/bson_vectors.json` and the parity test by vector name. No server needed.
- Failing test first: the parity test referencing the Postgres vectors.

### Task 3: MongoDB change store and setup (Opus; needs 1)

- `internal/connector/mongodb/store.go`: `changes.Store`, `ReadTx` (snapshot session), `WriteTx` (fenced transaction), `changes.PageSource`, `changes.EntryCounter`, `changes.Purger`, `local.Origin`, `engine.KeyColumnSource`, `(*Catalog).ChangeStore(leaseTTL) changes.Store`, `ChangesState`.
- `changes.MongoSetupScript(db, role string, tables []string) string`, the one place the MongoDB setup is written; `since setup` picks it by database type.
- Failing test first: `storetest.Run` against MongoDB, plus the setup golden file and its idempotence on a throwaway database.

### Task 4: Change stream feed and rebuild scanner (Opus; needs 1, 2, 3)

- `internal/connector/mongodb/feed.go`: stream (4.2), grouping, completion and merging (4.3), images at commit time and the fallback (4.4), token recording (4.6), the event table (4.7), lost history (4.8), the rebuild's T0 (5); `ScanTable` and `Exists`; `(*Connector).Feed` returning a runner with `WriteChanges`, `RebuildChanges`, `PurgeChanges`, `ConfigChanges` and the gauges serve reads.
- Failing test first: the recorded-event grouping fixtures (unit), then the feed rules on a fixture database.

### Task 5: Pull reads and push writes (Opus for the engine change; needs 2, 3)

- `Fetch` in the pull's snapshot; `Begin`/`Tx` and `BeginBatch`/`Batch` (8.2); the error wrapper with `SQLState()` (8.5).
- Engine: `connector.WriteAbortedError` and the rerun then per-change fallback (8.4); `connector.StoredWireDecoder` if open question 4 is accepted.
- Failing test first: the push decision table on MongoDB, and a refusal inside a batch (red until 8.4 exists).

### Task 6: check-config, serve, docs, CI and local mongod (Sonnet; needs 3, 4, 5)

- check-config (10.4), the catalog's refusal of `mongos` and relaxed `CanWrite`; serve accepts MongoDB; the configuration keys (10.1) in `schema.json` and the reference.
- `docs/connectors/mongodb.md`, the DBA section (10.6), client guide MongoDB wire column, troubleshooting lines; remove "serve supports postgres today".
- CI: pinned driver, fail points enabled, full `-tags mongo` suite; the HTTP e2e harness made connector-neutral and run on MongoDB; `dev/mongo/local.sh`.
- Failing test first: a check-config test per error of 10.4 against the fake `Source`.

### Interfaces between tasks

| From | To | Interface |
| --- | --- | --- |
| 1 | 3, 4 | `storetest.Run(t, Harness)`; `feedcore.Side`, `feedcore.Start`, `feedcore.StreamStart` hook |
| 2 | 3, 4, 5 | `bsonval.KeyText`, `ParseKey`, `Row`, `ToWire`, `FromWire`, `ScopeText` |
| 3 | 4, 5 | `mongodb.Store`, its `ReadTx` session reachable through `changes.ReadTxFrom` for `Fetch` |
| 4 | 6 | the runner methods `cmd/since` type-asserts (`changeFeeder`, `changeRebuilder`, `changePurger`, `stateDescriber`, `configChanger`) |
| 5 | 6 | `connector.Connector` complete for MongoDB |

## 13. Open questions

1. **Identity.** The replica set's `replicaSetId` (needs `clusterMonitor` or `replSetGetConfig`) or a random id seeded by setup? Recommendation: the seeded `identity` document. It needs no extra privilege and behaves like the generation ids under dump and restore; generation ids and the counter guard already catch restores.
2. **Driver dependency.** CI fetches `go.mongodb.org/mongo-driver/v2@latest` at build time and the code is behind `-tags mongo`. Recommendation: pin the driver in `go.mod` (reproducible and reviewable), keep the tag for v0.2 development, and drop it at the v0.2 release so release binaries serve MongoDB.
3. **Refusals in a batch.** Accept the engine change of 8.4 (rerun without the refused change, then one transaction per change after a second abort)? Recommendation: yes. The alternative, one transaction per change always, costs a 500-row push about 500 majority commits.
4. **Types for collections without a validator.** `WireDecoder.FromWire` cannot see the stored value. Recommendation: an optional `connector.StoredWireDecoder` that the engine calls with the locked row's value when the connector implements it, so an ObjectId or date field keeps its type and a row sent back untouched writes nothing.
5. **Merged groups.** Merging consecutive complete groups (4.3) departs from "one source transaction per apply". Recommendation: accept, bounded by `changes.batchRows` and by events already received. It changes no state a device can observe except a coarser `openGroup`, and without it a large `updateMany` makes the feed hours late.
6. **Mixed `_id` types in one collection.** Recommendation: unsupported in v0.2. The feed skips such a document, logs once per collection and counts `since_feed_skipped_documents_total{reason="id-type"}`; check-config probes for them.
7. **Declared but absent fields.** Recommendation: hash and send them as null (7.2), for parity with rows migrated from Postgres. The cost: adding a property to a validator rebuilds that collection once.
8. **Takeover after a crash inside a transaction** is bounded by `transactionLifetimeLimitSeconds` (default 60), not by the lease. Recommendation: accept and document; do not ask DBAs to lower a cluster-wide setting that also limits the application's transactions.
9. **MongoDB 8.0.** Recommendation: list 7.0 as the minimum and 8.0 as supported only after a tester run on a kernel where `mongo:8` starts.
