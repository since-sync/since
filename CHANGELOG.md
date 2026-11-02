# Changelog

All notable changes to Since are listed here. The format follows Keep a Changelog.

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
- The applier holds one whole source transaction in memory, about 2 KB per affected child.
- About 7 times the WAL per write (about 200 bytes without Since, about 1,400 with).
- A throughput ceiling per transaction: about 125 to 190 source transactions per second on the 4-core test box.
- `TRUNCATE ... CASCADE` can deadlock against pulls, and the application's `TRUNCATE` can be the victim. Pulls retry once.
- Past `stagingLimit` a device may briefly hold a parent with a subset of its children. Apps use the `synced` flag. A long first sync shows an old or empty view until it catches up.
- A pull page is about 40 percent slower than with the old journal. The local copy can offset this when enabled; the two were not measured together. Tuning is post-release work.
- With `removedTables: delete`, removing a large table takes tens of seconds. If Since is stopped during that removal and restarted with the table configured again, the table is not rewritten. A device installed in that window can miss rows. Let the removal finish before you configure the table again, or run `since rebuild`.
- During a long bootstrap through a stretch of unconfigured entries, the server can answer with empty pages that have `more: true` and a moved cursor. A client must adopt the new cursor and continue, not treat the page as a wait.
- Index bloat needs `REINDEX CONCURRENTLY`. See `docs/dba.md`.

### Not measured
- The 24 hour bloat soak and the 2 percent write-overhead gate were skipped by decision. The kit is in `dev/soak`. The DBA page says long-term growth is not yet measured.

See `docs/release-notes-v0.1.0.md` for details and numbers.
