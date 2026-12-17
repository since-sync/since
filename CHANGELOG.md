# Changelog

All notable changes to Since are listed here. The format follows Keep a Changelog.

## [0.3.0-beta.2] - 2026-12-17

Packaging only; the server's behaviour is unchanged from 0.3.0-beta.1.

### Added
- A container image at `ghcr.io/since-sync/since` (linux/amd64 and linux/arm64).
- Ready-made binaries on the Releases page: Linux x86-64, arm64 and armv7, macOS, and Windows (untested).
- `quickstart/`: Postgres with an example table and a Since server in one `docker compose up`.
- The guide, published at https://since-sync.github.io/since/.

## [0.3.0-beta.1] - 2026-12-16

The first beta. See [the beta notes](docs/beta-notes.md) for what it was tested with and its known limits.

### Added
- SQL Server as a source, on Change Tracking (experimental).
- Request logs (one line per pull and push), refused-token logs, a log file with rotation, and more metrics.
- `since purge` and `since rebuild` on SQL Server; `make build-nocgo`; `make test-docker`, which runs every suite in Docker.
- An acceptance suite that runs the same scenarios on PostgreSQL, MongoDB and SQL Server.

### Fixed
- MongoDB: two transactions could hold the write lease at once when they began in the same millisecond; a write conflict could be reported as a restore.
- The same insert sent twice at the same moment was reported as rejected although the row was stored.
- SQL Server: the first copy of an existing table could stall for minutes; text in `varchar` columns could be corrupted; a `TRUNCATE` while the server was stopped went unnoticed.
- After a restart and a purge, a device far behind was told `restored` where `purged` was meant.

## [0.2.0] - 2026-11-03

### Added
- MongoDB as a source: the same sync semantics as Postgres, on replica sets of 7.0 or later. A database-level change stream fills `since_changes`; push runs in a transaction with lock buckets in `since_locks`. Each committed row version is delivered at least once and applied idempotently.
- `since setup` prints a script for MongoDB, with the `since_sync` role. `since check-config` reads the server settings, the two collections and the `_id` types.
- CI jobs for MongoDB: a single-node replica set, a non-blocking 8.0 job and a three-member fault-injection job. `dev/mongo/local.sh` gives a local `mongod` without Docker.

### Changed
- The MongoDB driver is part of every build. The `mongo` build tag is gone, and so is the "this build has no MongoDB driver" message. The binary grows by about 90 KB.

### Known limits
- Replica sets of 7.0 or later only. No sharded clusters, standalone servers, DocumentDB or Cosmos DB. No views, time-series or capped collections. One `_id` type per collection.
- Direct application writes are not covered by the Since lock buckets; write-skew protection covers only Since pushes.
- Takeover can take up to `transactionLifetimeLimitSeconds` without the `inprog` and `killAnySession` privileges.
- Past the 300 s history window, intermediate versions are dropped.
- The idle no-op upsert needs write access to `since_locks`.
- A standby that never held the lease can serve a device installed without a table that is configured again later; that device misses the rows.
- A drop or rename between the push existence check and the write is not caught.
- The first sync can stall after the counter document is reset backwards.
- Log noise: a first purge `WriteConflict`, and `change stream event without a resume token` after rebuilds.

### Not measured
- MongoDB 8.0 (non-blocking in CI), Atlas and managed services, throughput and feed lag at scale, transactions near 16 MB, long step-downs, clock skew and partitions, the oplog cost of the no-op upserts, pull load and pool limits.

See `docs/release-notes-v0.2.0.md` for details.

## [0.1.0] - 2026-11-02

### Added
- One table owned by Since, `since.since_changes`, filled from Postgres logical replication. A writer lease and generations keep one writer at a time and recognize restores.
- Pull with cursor v2 (opaque), waiting pages, and four 409 reasons: `purged`, `restored`, `scope`, `malformed`.
- Groups: pull pages carry `openGroup`. A device applies when it is caught up, reports a `synced` flag, and bounds staging with `stagingLimit` (default 5,000,000 entries).
- First sync progress: the first page carries `totalPages` (an estimate, capped at 1,000,000 entries with `totalPagesCapped`).
- Push with `version`, and the 503 answers `contended`, `locked`, `busy` and source unavailable.
- Purge by age, in batches, on a timer and with `since purge`. `changes.purgeBatchPauseMillis` spreads a large purge.
- Restore and rebuild handling, including a restore while the server runs.
- A local copy (journal) of the table on each instance, with an integrity check.
- Key rotation with `auth.scopeCipher.previousKeys`.
- Protocol version 3, sent and answered in the `Since-Protocol` header.
- A DBA page (`docs/dba.md`) and a soak kit in `dev/soak`.

### Changed
- The old SQLite journal, the feed's scope stamping and `REPLICA IDENTITY FULL` are gone. The `journal` config section is refused; use `changes.localJournal`.
- Pulls take their metadata inside the snapshot and wait at most 5 s for a connection, then answer 503 `busy`.
- Read sessions get a 60 s idle-in-transaction timeout.
- The feed sends standby status from its own timer during a long apply.
- Start-up message after a possible restore reworded to "replication slot ahead of recorded feed position, possibly a restore; starting a new generation and rebuilding from tables".
- The piped setup command in the docs uses `set -o pipefail`.
- Upgrading: move the `journal` config section to `changes.localJournal`; `REPLICA IDENTITY FULL` is no longer needed.
- Fixed: a table removed under `removedTables: keep` and configured again is rescanned, and every device, including one installed while the table was unconfigured, receives its current rows. The rescan writes all of that table's live rows at new positions, so a large table causes a burst of changes to every device.

### Known limits
- If Since is stopped, its replication slot keeps WAL and can fill the disk; set `max_slot_wal_keep_size`. An invalidated slot is dropped and recreated, and `since_changes` is rebuilt.
- A device offline longer than the retention period gets 409 `purged` and downloads again.
- The reference client is an example: it does not wait on `Retry-After`, and there is no Go device library.
- The example client turns large integers inside `json` or `jsonb` column values into strings when it reads them, so pushing an unrelated edit of that row writes them back as strings. Production clients should keep exact numbers.
- The applier holds one whole source transaction in memory, about 2 KB per affected child.
- About 7 times the WAL per write (about 200 bytes without Since, about 1,400 with).
- A throughput ceiling per transaction: about 125 to 190 source transactions per second on the 4-core test box.
- `TRUNCATE ... CASCADE` can deadlock against pulls, and the application's `TRUNCATE` can be the victim. Pulls retry once.
- Past `stagingLimit` a device may briefly hold a parent with a subset of its children. Apps use the `synced` flag. A long first sync shows an old or empty view until it catches up.
- A pull page is about 40 percent slower than with the old journal. The local copy can offset this when enabled; the two were not measured together. Tuning is post-release work.
- During a long bootstrap through a stretch of unconfigured entries, the server can answer with empty pages that have `more: true` and a moved cursor. A client must adopt the new cursor and continue, not treat the page as a wait.
- Index bloat needs `REINDEX CONCURRENTLY`. See `docs/dba.md`.

### Not measured
- The 24 hour bloat soak and the 2 percent write-overhead gate were skipped by decision. The kit is in `dev/soak`. The DBA page says long-term growth is not yet measured.

See `docs/release-notes-v0.1.0.md` for details and numbers.
