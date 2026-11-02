# Release notes: v0.1.0

Date: 2026-11-02. These notes are for an operator and for an app developer.

## What Since does now

### The change table and the feed
- Since adds one table, `since.since_changes`, and owns it. It holds one row per synced document, plus a few bookkeeping rows.
- A logical replication feed fills it. Nothing is added to your tables: no triggers, no columns, no `REPLICA IDENTITY FULL`.
- One instance at a time writes, the one holding the writer lease. Each time an instance takes the lease it starts a new generation. Generations are how Since recognizes a restore.
- Details for the DBA: [dba.md](dba.md).

### Pull
- Cursors are v2 and opaque. A client never reads them.
- A pull can answer 409 for four reasons: `purged`, `restored`, `scope`, `malformed`. One device procedure covers all four: download again.
- Waiting pages let a device wait for new changes.
- The first page of a first sync carries `totalPages`, an estimate. It is capped at 1,000,000 entries (`totalPagesCapped: true` means "at least"). Later pages do not carry it.

### Groups and the device rule
- A page with `openGroup: true` ends inside a source transaction.
- The device applies only when it is caught up (`openGroup: false` and `more: false`). Until then it stages pages.
- The device reports a `synced` flag. Show a "syncing" state while it is false.
- `stagingLimit` bounds one pass (default 5,000,000 entries). Past it, the device applies at each group close and counts `stagingOverflows`.
- Details: [client guide](client-guide.md#groups).

### Push
- A push sends `version` only to prove the row existed. It is not used to detect conflicts: the table's strategy decides.
- The 503 answers are `contended`, `locked`, `busy` and source unavailable. Repeating a push is safe.

### Purge
- Deleted entries older than `changes.retentionDays` (default 90) are purged in batches, by position, on a timer (every 60 minutes) and on demand with `since purge`.
- Run a large first purge off-peak with `since purge`.

### Restores and rebuilds
- A dump, a point-in-time or snapshot restore gives 409 `restored` only to devices whose cursor is past the restore point.
- A restore while the server runs is handled: the first write after the counter goes back loses the lease, and the next session starts a new generation and rebuilds from your tables.

### The local copy
- Each instance keeps a local copy (journal) of the table, with an integrity check (SQLite `quick_check` on open: the whole file up to 128 MiB, the header only above that). A copy that fails the check is rebuilt from the database. It trims with the same predicate as the purge.

### Key rotation
- Add old keys to `auth.scopeCipher.previousKeys`. Cursors are sealed with the current key and opened with the current key, then each previous key. Nothing is sealed with a previous key.

### Protocol version 3
- Every response carries `Since-Protocol: 3`. A client sends its own in the same request header. A client that sends none is counted as protocol 2.

### Connection hints and tooling fixes
- A pull waits at most 5 s for a database connection, then answers 503 `busy`.
- Read sessions get a 60 s idle-in-transaction timeout.
- The setup command is piped with `set -o pipefail`.
- The old `journal` config section is refused. Use `changes.localJournal`.

## Upgrading

- Move the old `journal` config section to `changes.localJournal` (the old section is refused with a message naming the new key).
- `REPLICA IDENTITY FULL` is no longer needed. You may set the tables back to `DEFAULT`.
- A client that does not send `Since-Protocol: 3` still works with the old page behaviour (it ignores `openGroup`); it can show a parent before all of its children until it catches up. The server counts pulls by protocol in `since_pull_protocol_total`.

## What it costs

Two sets of measurements. Read the box notes with them.

### Cost snapshot (step 7 and 8 round)
Measured on a shared 2-CPU box with the local journal on:
- Purge: 2M deleted entries purged in 11 to 14 s in 400 batches with no lock waiters.
- WAL: about 300 bytes per purged row (600 MB for 2M rows).
- Application writes rose from p50 4 ms to a median of about 50 ms during the purge.
- First sync of 517k rows took 21 s (157 MB).
- An incremental 2,000-row page: p50 67 ms, p95 80 ms.
- A 500-row push: p50 76 to 83 ms.
- The feed caught up in 13 s after a 60 s burst at 114 rows per second.

### Release gates (step 10)
Measured on a shared 4-core box with fsync off. Treat them as shape, not as promises, and expect different numbers on durable storage. The model-based chaos runs (4 runs of 8 minutes with 50 devices) found no violations; that is evidence, not a proof.
- WAL: about 200 bytes per write without Since, about 1,400 with.
- Feed lag p99 under 0.14 s up to 376 positions per second.
- Ceiling: about 125 to 190 source transactions per second. Beyond it, lag grows.
- Fan-out of 1,000,000 children: about 2 GB of server memory and about 6 minutes.
- Indexes were 2.3 times a fresh build after 35 minutes.
- Unthrottled on the shared box, throughput fell 22 percent and p99 write latency rose 29 percent with Since on. At a steady 210 writes per second the difference was inside the noise (12 percent between identical runs).
- During a purge on the 2-CPU box, application write p50 rose from about 4 ms to about 50 ms. Run purge off-peak, or raise `changes.purgeBatchPauseMillis` and lower `changes.batchRows`.
- On a 1,000,000-child fan-out, devices see an old view (a device that is leaving the scope) or an empty view (a device that is entering it) for about 23 minutes at page size 7, until they catch up.

## Fixed late in the cycle

A table removed under `removedTables: keep` and configured again is rescanned, and every device, including one installed while the table was unconfigured, receives its current rows. The rescan writes all of that table's live rows at new positions, so a large table causes a burst of changes to every device (about 7 times the WAL per row, growth of `since_changes`, and applier memory as for any large change). Re-add large tables off-peak and watch the slot lag. The rescan runs only for a table that has no stored configuration hash while other hashes exist. A changed scope or column list changes the hash and takes the normal rescan path. On a first start nothing is rewritten, which is correct.

## Known limits
- Replication slot retention: if Since is stopped, Postgres keeps WAL for its slot and the disk can fill. Set `max_slot_wal_keep_size`. If Postgres invalidates the slot, Since drops it, creates a new one and rebuilds `since_changes` from your tables; devices keep their cursors.
- A device offline longer than the retention period (90 days by default) gets 409 `purged` and downloads again.
- The reference client (TypeScript) is an example, not a production library. It does not wait on `Retry-After` for waiting pages, and there is no Go device library.
- The applier holds one whole source transaction in memory, about 2 KB per affected child. Size memory for your largest parent move, or split it into batches.
- About 7 times the WAL per write (200 to 1,400 bytes). Size disk, replicas and archive for it.
- The throughput ceiling is per transaction, about 125 to 190 per second on the 4-core test box.
- `TRUNCATE ... CASCADE` (or a multi-table `TRUNCATE`) can deadlock against pulls. The application's `TRUNCATE` can be the victim (SQLSTATE `40P01`). Pulls retry once. Truncate one table per statement and retry on `40P01`.
- Past `stagingLimit` a device may briefly hold a parent with a subset of its children. Apps use the `synced` flag. A long first sync shows an old or empty view until it catches up. The device never holds a child without its parent.
- A pull page is about 40 percent slower than with the old journal. This was measured. The local copy can offset it when it is enabled, but the two were not measured together. Tuning is post-release work.
- With `removedTables: delete`, removing a large table takes tens of seconds (20 to 40 s for 50,000 entries in testing). If Since is stopped during that removal and restarted with the table configured again, the stored configuration hash was not yet forgotten, so the table is not rewritten and its live entries stay at old positions. Old devices and devices with an empty cursor still converge. A device installed while the table was unconfigured and the removal half done can miss rows, and that needs a second instance serving at the time. Keep mode is instant and does not have this window. Let the removal finish before configuring the table again, or run `since rebuild`.
- A long bootstrap through a stretch of unconfigured entries can return empty pages with `more: true`, no `Retry-After` and a moved cursor. A client must adopt the new cursor and continue. The reference client does.
- Index bloat: deleting does not shrink indexes. Rebuild with `REINDEX INDEX CONCURRENTLY` when the total is over twice the fresh size. See [dba.md](dba.md#index-bloat).

More: [dba.md](dba.md), [troubleshooting.md](troubleshooting.md#capacity-and-performance).

## Not measured
- The 24 hour bloat soak was not run. Long-term index growth is unmeasured.
- The 2 percent write-overhead gate was not measured. On the test box, noise between identical runs was 12 percent.
- Both were skipped by decision for this release. The kit is in `dev/soak`. The DBA page says long-term growth is not yet measured.
