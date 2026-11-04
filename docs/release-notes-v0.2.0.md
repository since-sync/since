# Release notes: v0.2.0

Date: 2026-11-03 (not tagged yet). These notes are for an operator and for an app developer.

## What is new: MongoDB

Since can now sync from MongoDB. The sync semantics are the same as with Postgres: pull with cursors, groups, push with the table's strategy, purge, and handling of restores. The source must be a replica set of version 7.0 or later. A single-node replica set is enough.

Every committed row version is delivered to a device at least once, and a device applies it idempotently. Since does not promise more than that.

The driver is part of every build now. There is no build tag. `go build ./cmd/since`, `make build` and the Docker image all serve MongoDB.

### How it works, in short
- A database-level change stream feeds `since_changes`, a collection Since owns in your application database. The stream's resume token is the feed position, saved in the same transaction as the changes it follows.
- Push runs in a transaction. Lock buckets in a second collection, `since_locks`, stand in for the share lock Postgres takes on a parent row.
- Nothing is added to your collections: no fields, no triggers.
- Restores, rebuilds and writer failover work as they do with Postgres, with the limits below.

### How to configure it
See [the MongoDB connector page](connectors/mongodb.md). It covers setup (`since setup`, the `since_sync` role), the settings, what is and is not supported, and getting a local `mongod`. `since check-config` reports what is missing. Problems are listed in [troubleshooting.md](troubleshooting.md).

## Known limits
- Replica sets of 7.0 or later only. 8.0 runs in a CI job that does not block a merge, so it is not listed as supported.
- Not supported: sharded clusters, standalone servers, Amazon DocumentDB, Azure Cosmos DB.
- Not supported: views, time-series collections and capped collections.
- One `_id` type per collection (ObjectId or UUID for a writable collection).
- Direct application writes are not covered by the Since lock buckets. Write-skew protection holds only between Since pushes. Your own code that writes the same documents at the same moment is not serialized with them.
- Takeover of the writer lease can take up to `transactionLifetimeLimitSeconds` (60 s by default, so about 75 s in all instead of about 15) when the role lacks `inprog` and `killAnySession`. The standby waits for the dead writer's open transaction to expire. Pulls and pushes are unaffected meanwhile.
- Documents are read at the commit time of each change. If the feed falls behind past the history window (`minSnapshotHistoryWindowInSeconds`, 300 s by default), it reads the current state instead. Changes coalesce: the intermediate versions of a document are dropped, and devices receive its current state. A delete of a document that was created and moved away while the feed was behind can be lost too.
- The idle write that keeps the stream moving is a no-op upsert into `since_locks`. It needs write access to that collection. Without it, changes can reach devices up to about 10 seconds late while the source is quiet.
- A standby that never held the writer lease can serve a device that was installed while a table was not configured, if that table is configured again later. That device misses the rows of the table until it downloads again.
- A collection dropped or renamed in the moment between a push's existence check and its write is not caught. A collection that is already missing when the push starts gives a 503, and the device sends the push again once the collection is back.
- A restore of `since_changes` from a `mongodump` taken while Since was writing (without `--oplog`) can leave entries and `applied_through` above the position counter, as can a counter reset backwards by hand. Since moves the counter past them when it next takes the writer lease, so no position is reused; cursors past the restored entries get `409 restored`.
- After a write transaction of the feed fails between batches, its replay reads the entries the failed attempt wrote and keeps the stranded children among them in memory at once, not bounded by `batchRows`. That is at most one interrupted write transaction in size.
- Log noise: a `WriteConflict` on the first purge, and `change stream event without a resume token` after a rebuild. Both are known and do not stop the feed.

## What was tested
- Unit and integration tests against a real replica set, in CI and locally.
- Model-based chaos runs on a single node and on a three-member replica set. Devices sync, push and apply while the primary is killed and the server restarts, and a model checks what each device holds. The runs found several defects during the cycle, which are fixed. The final runs are evidence, not a proof.
- Fault tests on a three-member set: step-downs, a killed primary, oplog rollover, and writer failover.
- Injected-restore chaos runs on a single node (the position counter set back mid-run, 540 s, 40 devices, seed 61), final code: two runs, no differences on any of 44 devices at any checkpoint, no stuck pulls, no apply failures. They gave 8 and 7 `409 restored` answers. Every one matched a logged generation bump: 11 by the previous generation id, 4 answered about 1.6 s before the bump was logged (the rebuild is logged after the cursor is refused), none unmatched. The runs logged 19 and 23 generation bumps, each with a cause (18 and 22 `first_acquire`, 1 `restore_detected` each).
- Three-member primary-kill runs on the final code (270 s, 24 devices, 7 to 11 primary kills per run): across seeds 71, 72 and 73, 9 of 12 runs passed with no differences (seed 71 passed 3 of 5, seed 72 passed 4 of 5, seed 73 passed 2 of 2). The three failures were two extra rows of one kind (the first traced, the second not traced but of the same shape) and one of another kind. The first kind is a device-model gap in the test harness (a reset device pushed a new row before its first sync finished and never swept it; a first sync sends no deletes, see the client guide). The other is a device whose push was given up in a burst of 503 answers and left pending. Both were fixed in the harness and the later runs passed. The second case was not reproduced in three reruns and its cause is not proven. These runs gave no `409 restored` answers; every bump was a first start.
- Earlier in the cycle the same restore runs found three defects, now fixed with tests: a restore under a running feed left pulls waiting on a superseded generation (the local journal copy now rebuilds when a generation starts inside the copied positions), a replayed shorter merge of a source transaction could leave moved child rows without a live entry, and a counter set back under existing entries reused positions (the counter now moves past every position in use).
- An earlier 540 s run, with drops and renames of collections and no injected restore, saw 13 `409 restored` answers. They were not reproduced: three runs on the old code and three on the final code (same seed, load and fault mix) gave none. Cause logging did not exist when they happened, so they stay unexplained. Devices had no differences at any checkpoint in that run.
- The Postgres suite is unchanged and still runs on every change.

## Not measured
- MongoDB 8.0 in CI does not block merges. Results there are not a gate.
- Atlas and other managed services. Nothing was run against them.
- Throughput and feed lag at scale.
- Very large transactions near the 16 MB document and transaction limits.
- Long step-downs, clock skew and long network partitions.
- The effect of the no-op upserts on oplog size. Synced writes roughly double the oplog volume; keep 24 hours or more.
- Pull load and connection pool limits.

## Upgrading
- A Postgres setup needs no change.
- For MongoDB, follow [the MongoDB connector page](connectors/mongodb.md) from the start.
