# Postgres change feed and jsonb-path scopes

Date: 2026-10-11. Status: approved design, awaiting implementation plan.

## Goal

Finish milestone 1 (pull-only over HTTP) on PostgreSQL so it can go to market. After this work, `since serve` against a Postgres database fills the journal continuously from logical replication, and a client pulling over HTTP receives every insert, update and delete in its scope without anyone seeding entries by hand. The SDK (milestone 3) is out of scope.

The acceptance target is the local Supabase database `lms-supabase` (Postgres 17, `wal_level=logical`, role `postgres` with REPLICATION). Its tables carry scope inside a jsonb column (`team->>'_id'`), have no foreign keys, and already have expression indexes on that path. The product therefore has to express scope as a jsonb path. Both pieces, the path scope and the feed, ship under this one spec because the feed stamps scopes and the test database has no other kind.

## What exists

- `internal/journal`: metadata-only entries on SQLite. `Append` persists a connector position atomically with the entries it follows, which is what makes resume-after-restart exact.
- `internal/scope`: token sets, `Stamp` for a row's own scope columns, `StampVia` for scopeFk children through a `Resolver`, `Filter` for snapshot predicates.
- `internal/connector/postgres`: catalog (layer-2 validation, `ChangeFeed` checks wal_level, the REPLICATION attribute and a publication), reader (scoped snapshot, fetch by key, cached `ParentScope` with `Invalidate`), writer (push).
- `internal/engine`: pull (bootstrap pinned at a journal position, incremental from the journal) and push. `cmd/since` wires them and logs that the feed is not wired.
- `docker-compose.yml`: Postgres 16 with logical WAL, role `since_rw` with REPLICATION, publication `since_pub FOR ALL TABLES`, test schema and seed.

## Part 1: scope by jsonb path

### Config

A scope column may be a dotted path: `"scopes": { "team._id": true }` means column `team`, top-level key `_id`. One level only. Plain column names keep working unchanged. The dimension name clients carry in tokens, and the name stamped on journal entries, is the full path: `team._id:4894ce8b...`.

Layer 1 (file against itself): a path has exactly one dot, and neither side is empty. The base column of a path cannot be excluded, same rule as a plain scope column. `scopeFk` stays column-only in this spec; a path form for it is a follow-up.

Layer 2 (file against the catalog): the base column exists and its type is `json` or `jsonb`; anything else is an error naming the column and its actual type. For plain scope columns the existing checks apply.

A helper in `internal/config` splits a scope name into `(column, key, isPath)` so every consumer renders it the same way.

### SQL rendering

Wherever the Postgres connector renders a scope column it uses one function: a plain column becomes `"col"`, a path becomes `"col"->>'key'`. That covers the snapshot predicate (`Snapshot`), the parent lookup (`ParentScope`), and the index suggestion (`IndexStatement`, which renders `("team" ->> '_id')`).

### Index recognition

The catalog loader currently renders an expression index position as an empty name, which the prefix check skips. It will instead render the expression through `pg_get_indexdef(indexrelid, position, true)` and, when it matches `(col ->> 'key')` with the standard `::text` cast, record it as `col.key`. The existing prefix check then recognizes the `lms-supabase` indexes without change, and a missing one is suggested in the same form.

### Scope values from a row

The reader already decodes json and jsonb into Go values. Scope extraction from a decoded row for a path: the base value must be a JSON object and the key's value must be a string or a number; its text form is the scope value. Anything else (missing column, NULL, missing key, nested object, boolean, null) is treated as a NULL scope column: the row is never delivered, and the feed writes no entry. The same extraction is used by `ParentScope`, by push's insert and update scope checks (`insertScope`, `rowInScope`), and by the feed.

Delivered rows keep the jsonb column whole; nothing is rewritten.

### Push

Push's rule that a client may not change a scope column applies to the base column: a mutation that sets `team` on a scoped table is rejected with the existing `scope` reason. The insert check reads the key out of the submitted JSON object.

## Part 2: journal epoch

Today a deleted or replaced journal file silently makes old cursors point at new sequence numbers, and a feed that cannot resume exactly has no way to tell clients. The journal gets an epoch.

- The SQLite store keeps a `meta` table with `epoch`, a random 8-hex-character string set when the file is created. `Store` gains `Epoch(ctx) (string, error)` and `RotateEpoch(ctx) (string, error)`.
- Cursors carry it: steady `c:<epoch>:<n>`, bootstrap `b:<epoch>:<P>:<i>:<k>`. A cursor whose epoch differs from the journal's returns `409 cursor-too-old`, and the client bootstraps. An empty cursor bootstraps as before. Push's staleness check reads the sequence only after the epoch matches; a mismatched epoch rejects the whole push with the same 409.
- Rotation keeps existing entries. Clients of the new epoch bootstrap at the current head and only read after it, so old entries are harmless and retention removes them.

`docs/protocol/pull.md` and `push.md` document the new cursor shapes and the epoch rule.

## Part 3: the feed

### Config

A new optional top-level `feed` section in since.json:

```jsonc
"feed": { "publication": "since_pub", "slot": "since" }
```

Both default as shown. Names are validated as Postgres identifiers in layer 1. `Catalog.Publication` is set from it.

### Catalog checks added to `ChangeFeed`

In addition to the current checks, each configured table must:

- have `relreplident = 'f'` (REPLICA IDENTITY FULL); otherwise an error with `ALTER TABLE "t" REPLICA IDENTITY FULL;` to paste. Without it a delete carries only the primary key and cannot be stamped, and a scope move cannot be detected.
- be in the configured publication (`pg_publication_tables`), and the publication must publish insert, update and delete (`pg_publication.pubinsert`, `pubupdate`, `pubdelete`); otherwise an error with `ALTER PUBLICATION ... ADD TABLE ...` or the `CREATE PUBLICATION` statement.

The publication "any publication covers the schema" fallback is removed: the feed must know which publication to subscribe to, so the name is always resolved (default `since_pub`).

### Dependencies

`github.com/jackc/pglogrepl` and `github.com/jackc/pgx/v5` (for `pgconn` and `pgproto3`) are added for the replication connection only. The SQL side stays on `lib/pq`. Consolidating on pgx is a possible later refactor, not part of this work.

### Component

`internal/connector/postgres/feed.go` (plus `feed_decode.go` for tuple decoding) defines `Feed`, built from the catalog, the config, the reader (for `ParentScope`, `Invalidate` and `Fetch`), and the journal store. `Feed.Run(ctx) error` blocks until the context ends and is what `serve` starts in a goroutine.

Position string: the commit LSN in Postgres's `X/Y` form. Connector name in the journal: `postgres`.

### Start and resume

On every (re)connect:

1. Open a replication connection (`replication=database` on the DSN).
2. Read the journal's persisted position for `postgres`, and query `pg_replication_slots` for the configured slot.
3. Decide:
   - Slot missing, no position: create the slot (`pgoutput`) and start at its consistent point. First run.
   - Slot present, position known: `START_REPLICATION` at the persisted LSN. Normal restart. Since Since only acknowledges LSNs it has already committed to the journal, the slot never advanced past the persisted position, so no WAL is missing.
   - Slot present, no position (journal file is new or was replaced): rotate the epoch, start at the slot's `confirmed_flush_lsn`. Every client bootstraps.
   - Slot missing, position known (someone dropped the slot): rotate the epoch, create the slot, start at its consistent point, log an error naming the gap. Every client bootstraps.
4. Log one line with the decision, the slot, the publication and the start LSN.

### Streaming and entry mapping

pgoutput protocol version 1, `publication_names` from config. Messages:

- `Relation`: cached by relation id (schema, table, columns with names, type OIDs, key flags). Only relations in the configured schema and table set produce entries; everything else is ignored.
- `Begin` / `Commit`: entries accumulate per transaction and are appended at `Commit` with the commit LSN as the position. An empty transaction (nothing configured changed) still appends with the position so the slot can be acknowledged.
- `Insert`: op `insert`, key and scopes from the new tuple, version from the new tuple.
- `Update`: op `update`, key, scopes and version from the new tuple. If the old tuple's scopes differ from the new tuple's (a row moved tenants), an additional `delete` entry stamped with the old scopes precedes it, so the old tenant's clients drop the row. If the key changed, the delete carries the old key.
- `Delete`: op `delete`, key and scopes from the old tuple, version empty.
- `Truncate` of a configured table: rotate the epoch and log a warning. Clients bootstrap. Same policy as the MongoDB design for `drop`.
- `Type`, `Origin`, `Message`: ignored.

Entry construction:

- Key: primary key columns from the catalog's `TableInfo`, text values joined with `connector.KeySep`, in declared order. Numbers and uuids in WAL text form equal what the reader renders through `asText`, which the version test below also pins.
- Scopes: for a scoped table, build a `scope.Row` from the tuple (plain column text, or the path extraction from decoded jsonb) and call `scope.Stamp`. For a scopeFk table call `scope.StampVia` with the reader as resolver. A NULL or missing scope means no entry. When the changed table is itself a scopeFk parent, call `reader.Invalidate(table, key)` before building entries for later messages in the same transaction, so a child changed in the same transaction sees the parent's new scope.
- Version: `version.Of` over the synced columns decoded from the tuple (next section). A tuple with any column marked unchanged-TOAST falls back to one `reader.Fetch` for the key; if the row is gone by then the version is empty.

### Decoding WAL text to the reader's value kinds

pgoutput delivers column values as text. `feed_decode.go` turns text into the same Go values the reader's `normalize` produces, keyed by the catalog's column type: `t`/`f` to bool; numeric kinds to `json.Number`; `json`/`jsonb` to decoded JSON; `bytea` (`\x` hex) to bytes; `timestamp`, `timestamptz` and `date` parsed to `time.Time` with the reader's date-at-midnight-UTC rule; everything else stays a string. The point of this file is hash equality with the reader, which a test enforces.

### Acknowledgement

After each successful `Append`, the feed sends a standby status update with the committed LSN as write, flush and apply positions. A keepalive with reply-requested is answered with the last persisted LSN. A status update is sent at least every 10 seconds regardless. Nothing is ever acknowledged ahead of the journal.

### Failures

- Connection loss or a protocol error: log, close, reconnect with exponential backoff from 1 second to 30 seconds, running the start-and-resume logic again. HTTP keeps serving from the journal throughout.
- `Append` failure: fatal for the feed goroutine (the journal is local; a failed write is a disk problem), returned from `Run`, and `serve` exits non-zero.
- Slot cannot be created (permissions, `max_replication_slots` reached) or the publication is missing at startup: `Run` returns the error before any WAL is read and `serve` exits non-zero with the message. The same conditions at reconnect time are logged at error level and retried with the same backoff.
- A relation message for a configured table whose columns no longer match the catalog (schema drift): log an error and keep going using the relation message's columns for key and scope positions. Full drift handling stays an open item.

### Serve wiring

`run` in `cmd/since/main.go` builds the feed after the store and starts `Run` in a goroutine; a returned error cancels the server context. The "change feed consumer is not wired yet" warning goes away. `check-config` prints the feed section (publication, slot) with the rest of the summary.

## Testing

Unit tests (no database):

- Config: path parsing, layer-1 errors for bad paths, exclusion of a path's base column, feed-section defaults and identifier validation.
- Scope extraction from decoded rows: object with string key, number key, missing key, nested object, NULL.
- Journal: epoch set on create, rotation, cursor codec with epoch, 409 on mismatch through the engine.
- Feed mapping: pgoutput messages built directly as pglogrepl structs, fed through the mapper with a fake resolver and a fake store, asserting entries for insert, update, delete, scope move (delete under old scopes plus update), NULL scope (no entry), scopeFk child, unknown relation (ignored), and that the position is appended even for empty transactions.
- Decoding: for every column type in the test schema, decoding the WAL text form equals the reader's normalized value, and `version.Of` matches.

Integration tests (compose Postgres, `SINCE_TEST_PG`):

- `testdata/schema.sql` gains `REPLICA IDENTITY FULL` on every table the tests configure; the publication stays `FOR ALL TABLES`.
- Feed end to end: start the feed on a fresh journal, run inserts, updates and deletes through SQL on employees and training_records, and assert the journal entries, their scopes and their versions. Versions must equal what `Fetch` returns for the same rows.
- Move an employee to another site: the journal shows a delete under the old site and an update under the new one.
- Restart: stop the feed after some commits, change more rows, start it again on the same journal, and assert no entry is lost or duplicated and the slot's confirmed LSN advanced.
- Fresh journal with an existing slot: the epoch rotates and a pre-rotation cursor gets 409 through the HTTP API.
- The e2e HTTP test stops seeding the journal by hand and uses the feed.
- Catalog: a table without REPLICA IDENTITY FULL fails `ChangeFeed` with the ALTER statement; a table outside the publication fails with the ADD TABLE statement.

Manual acceptance against `lms-supabase` (documented in `dev/supabase/README.md` with the SQL to run):

- `ALTER TABLE ... REPLICA IDENTITY FULL` on employees, employee_certificates, trainings; `CREATE PUBLICATION since_pub FOR TABLE` those three.
- A `since.json` scoping all three by `team._id`, a local JWKS file, and a scratch script that mints a token for one team.
- `since serve`, then `curl` check and pull through a bootstrap, then change rows in psql and see them arrive on the next pull, including a delete.

## Documentation updates

- `docs/configuration.md`: the path form for `scopes`, the `feed` section, REPLICA IDENTITY FULL and the publication in the Postgres setup block.
- `docs/protocol/pull.md`, `push.md`: cursor shapes with the epoch and the 409 rule.
- New `docs/connectors/postgres.md`: slot and publication handling, resume cases, scope-move and truncate behavior, what REPLICA IDENTITY FULL costs.
- `README.md` status and `docs/roadmap.md`: milestone 1 complete; `docs/requirements.md` open items: remove the consumer, add "path form for scopeFk".
- `internal/config/schema.json`: the `feed` section and the path pattern for scope names.

## Out of scope

Metrics endpoint, config reload, scopeFk children of a parent that moved scope, a path form for `scopeFk`, the MongoDB feed, pure-Go SQLite, batching several commits into one `Append` (measure first).
