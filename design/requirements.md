# Since: Requirements and Scope

Version 2 · 2026-10-03

## Positioning

A brownfield sync server for small teams: keep your server database, keep your client storage, add offline sync in an afternoon.

Existing sync engines are built for new apps. They own the server dataset (a document store), the client database (a sync service, Zero, a query-sync engine), or push the write path onto the developer (a sync service, Electric). Since owns neither end. It reads your database's native change feed, delivers scoped changes over HTTP, and writes client changes back into your database with conflict detection.

The product is a wrapper over features the databases already have: change feeds, scoping by column, signed tokens. Its value is that someone did the tedious part correctly once, in a single binary a two-person team can run.

## Problem

| Engine | Server data lives | Client storage | Write path | Scoping |
| --- | --- | --- | --- | --- |
| a document store's sync gateway | In a document store (second dataset) | an embedded document database | Built in | Developer-written sync function assigns channels |
| a sync service | Your database | a sync service-owned SQLite | Developer implements upload to their own API | Developer-written sync rules |
| a shape-stream engine | Your Postgres | Developer materializes a stream | Through your API | Developer-defined shapes |
| Zero / a query-sync engine | Your database | Engine-owned client state | Developer-written server mutators | Developer-defined queries |
| **Since** | **Your database** | **Yours, or a supported engine via adapter** | **Built in, with conflict detection** | **Scope columns declared once; grants in the JWT** |

Two failures recur. Nobody owns the write path end to end, so conflict detection becomes the developer's problem and is usually left unsolved. And scoping is always developer-authored rules that drift from the data and must be maintained forever.

## Goals

1. Sync against an existing database using its native change feed; never require a migration.
2. Deliver only the rows a user is scoped to, with scoping declared once as columns, not as rules.
3. Write client changes back to the source database with correct conflict detection, owned by the server.
4. Let clients keep their existing local storage; provide adapters for a short list of supported engines.
5. Expose a three-call HTTP API (`check`, `pull`, `push`) that any client can implement without the SDK.
6. Run as one static binary on an edge device or a heavy server with the same config.
7. Hold no application data by default; everything the server stores is rebuildable from the customer's database.
8. Be installable by a small team in an afternoon.

## Non-goals

- An ORM, query engine, replacement database, or client database.
- An RBAC or policy engine. Since solves *containment* (which tenant and site), not *permission* (which fields, which actions).
- Developer-written sync rules, sync queries, or channel-assignment functions as the primary path.
- Understanding application entities. The engine knows tables, keys, operations, scopes, sequences, and hashes.
- Cross-scope queries on the client. One token syncs one scope set, by design.
- Watching or inspecting application data. The server reads rows only when a client asks for them.
- a document store as a source database.
- **Writable tables keyed by integers, sequences, composite or text keys.** Every table devices write needs a single-column UUID primary key; read-only tables may keep any single-column key. Devices mint keys offline; a server-assigned key would mean renumbering rows on the device after every push, and a mapping the journal could never lose. One identity everywhere is the simpler contract.

## Core principles

1. **The schema is the source of truth, and it lives in one place: theirs.** Scopes, keys, and foreign keys are read from the customer's catalog. Columns sync by default; the developer names exclusions.
2. **The server owns sync metadata; the customer owns the dataset.** Journal, cursors, scope tags, and version hashes belong to the server. Application rows do not, unless a table explicitly opts into row caching.
3. **Everything the server stores is rebuildable.** Drop the SQLite file, replay from the database, and the server is correct again.
4. **Data-model blind, schema-aware.** Tables, primary keys, operations, scope columns, sequences, hashes; never entities or business meaning.
5. **Nothing is written without proof of what the client saw.** Every push is a compare-and-set against the version the client last received.

The test for any new feature: *would a small, tired team still get this running in an afternoon?*

## Integration levels

Two audiences, not a maturity ladder.

**Level 1: the API.** The server gives you changes and accepts rows back. Local persistence, local change capture, outbox, and conflict handling in the UI are the developer's. Any client in any language can implement it.

**Level 2: the SDK with a supported engine.** The SDK brings no database. The developer hands it their database handle, and an adapter does four things: apply a pull batch atomically into the existing schema, capture local changes, suppress echoes of applied pulls, and keep an outbox of pending pushes. Level 2 always ships with an explicit supported-engine list; an engine not on the list is Level 1, not a gap.

Adapter constraints:

- An adapter may install SQLite triggers into a local change-log table for capture (Room, Drift, GRDB, raw SQLite). Engines without triggers or row-level hooks require writes to go through the adapter, documented as such.
- Adapters are small and community-contributable; the SDK core has no storage opinion.
- Conflicts and rejections surface to the app as events; the adapter never drops a write silently.

HTTP is the baseline transport. Server-Sent Events or long polling may be added later as a "changes available" hint; a client must always be able to sync with HTTP alone.

## Authorization

Authorization is a short list in the token and a short list of column names per table.

**Scopes are columns.** For each synced table, the config names the columns that count as scope. All named columns must exist; the server fails at startup if one doesn't.

```json
"scopes": {
  "employees":   { "tenant_id": true, "site_id": true },
  "work_orders": { "tenant_id": true, "site_id": true },
  "shift_types": { "tenant_id": true }
}
```

**Grants are in the JWT.** The JWT is the developer's own: Since registers their issuer and signing keys, reads one claim, and never issues tokens of its own (server-to-server exchange and sync-side sessions were considered and rejected: a second token with its own expiry is a burden on every developer). The claim carries a flat array of scope values, one value per dimension. **Encrypting the claim's value with `scopeCipher` is strongly recommended** so scope identifiers are never readable from the token.

```json
"scope": ["tenant:42", "site:7"]
```

The token never carries more than one value per dimension. A token with 100 sites is a flaw in the customer's auth design and is rejected, not accommodated.

**Matching rule (AND).** A row is delivered only if *every* scope column declared for its table has a value in the token and that value matches. A declared column with no entry in the token means the row is skipped. A table that declares only `tenant_id` matches on tenant and ignores site.

**Foreign-key hop.** A table without a scope column of its own reaches one through a foreign key, at most one hop, stated in full: `scopeFk: { "employee_id": "employees" }`, the column on this table and the scoped table it points at. The file reads on its own; the catalog check confirms the database's foreign key agrees. At capture time the connector looks up the parent's scope values once, cached, and stamps them on the child's journal entry; bootstrap is a join on the same key. Beyond one hop, the developer denormalizes the scope column.

**Constraint on the schema, not the developer:** every synced table must either have scope columns or a one-hop foreign key to a table that does. Anything else is global reference data or not syncable. The developer never restates a relationship the database already knows.

**Scope changes.** A new token with a different scope set is treated as a new bootstrap for that set. Revocation latency equals token lifetime; use short-lived tokens with refresh.

**Push side.** The scope columns of the incoming row and, for updates, of the existing row must both match the token. Everything else is enforced by the database's own constraints.

**What this does not do.** Containment only. Field-level visibility, row-level permission within a scope, and action-level rights stay in the application. An optional JavaScript hook for adjusting scopes may ship later, off by default.

## Configuration

Five environment variables and one JSON file that fits on a screen.

| Variable | Required | Default |
| --- | --- | --- |
| `SYNC_DB_TYPE` | yes | `postgres`, `mongodb`, `sqlserver`, `mysql` |
| `SYNC_DB_HOST` | yes | none |
| `SYNC_DB_NAME` | yes | none |
| `SYNC_DB_USER` | yes | none |
| `SYNC_DB_PASSWORD` | yes | none |
| `SYNC_DB_PORT` | no | 5432 / 27017 / 1433 / 3306 |
| `SYNC_DB_SCHEMA` | no | `public` / `dbo`; ignored for MongoDB |
| `SYNC_DB_TLS` | no | `true` |
| `DATABASE_URL` | alternative | a single connection string; discrete variables win if both are set |

The JSON file holds references, never secrets: `${ENV_VAR}` and `file:///path` are resolved at startup. Works with Infisical, AWS Secrets Manager, Vault, and Kubernetes secrets through their injectors without a vendor SDK in the binary.

```jsonc
{
  "mode": "pull",                          // "pull" | "pull-push"
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "https://auth.example.com/.well-known/jwks.json",
    "scopeClaim": "scope"
  },
  "tables": {
    "employees": {
      "scopes": { "tenant_id": true, "site_id": true },
      "exclude": ["password_hash", "internal_notes"],
      "conflictResolution": { "strategy": "server", "columns": { "notes": "client" } }
    },
    "training_records": {
      "scopeFk": { "employee_id": "employees" },
      "conflictResolution": "client"
    },
    "shift_types": {
      "scopes": { "tenant_id": true },
      "writable": false
    }
  },
  "journal": { "retentionHours": 168 }
}
```

Rules:

- All columns sync by default; `exclude` lists the few that don't. Scope columns cannot be excluded.
- JSON with `//` comments accepted. A JSON Schema ships with the binary.
- `mode` is top-level. Per-table `writable: false` covers reference tables that must never accept client writes.
- No per-table performance knobs in v1.
- Validation has two layers, both mandatory: the file against itself (no database) and the file against the catalog (tables, columns, keys, foreign keys, change feed; indexes as warnings). `since check-config` runs both; `serve` refuses to start on either; a reload that fails either layer is rejected and the old config keeps serving.

## Pull

The journal holds metadata about what changed, never the rows. Rows are read from the customer's database only when a client asks.

**Feed consumption runs always.** Postgres retains WAL for an unconsumed slot until the disk fills; Mongo's oplog is a rolling window. SQL Server Change Tracking is pull-based, but one model is used everywhere.

**Journal entry.** `sequence`, `table`, `row_id`, `operation`, `scopes`, `hash`. No application data. Journal size is bounded by change rate × retention, never by table size. Rows that never changed within retention have no journal entry, and nothing on the pull or push path needs one.

**The three calls**

| Call | Client sends | Server returns |
| --- | --- | --- |
| `check` | cursor | `hasChanges`, latest sequence |
| `pull` | cursor, batch limit | changes (rows fetched by id), deletes, next cursor |
| `push` | cursor, changed rows | per-row result: applied, merged, conflict (current row + diff), rejected (reason), gone |

Cursors are opaque, resumable, and idempotent to repeat.

**Incremental pull.** Read journal entries after the cursor matching the token's scopes; fetch those rows by primary key in batches; return them with hashes. Ten updates to one row coalesce into one fetch. A row deleted between capture and fetch becomes a delete.

**Bootstrap (first sync).** A pull with no cursor:

1. Note the current journal position **P** before reading any row.
2. Run the scoped snapshot per table (`WHERE tenant_id = ? AND site_id = ? ORDER BY pk LIMIT n`), paginated by primary key. The client records the last key per table so an interrupted bootstrap resumes.
3. Hand the client cursor **P** when every table is done.
4. The client pulls from P. Changes during the snapshot are in the journal after P; duplicates are harmless; deletes arrive as delete entries.

Bootstrap bypasses the journal entirely. Retention must exceed bootstrap duration. A client whose cursor has fallen off retention bootstraps again.

**Why `WHERE` for bootstrap and `id` for incremental.** With an index on the scope columns, the scoped `WHERE` is one contiguous index range scan. Fetching the same million rows by id is a million random reads. Holding every key in the server's SQLite would not save the customer's database: delivering a bootstrap still means reading row data from it.

**Per-table row cache (deferred).** A later switch stores full rows in the journal for a table, so pull and bootstrap never touch the database, at the cost of the server holding that table's recent rows. A footprint knob: edge runs metadata-only; heavy central servers may enable it on hot tables.

**Large rows.** Some tables carry heavy columns: long text bodies, JSON documents, base64 blobs. A table marked `"largeRows": true` is served in its own pages with a smaller row count, so a page of fat rows never shares a response with two thousand thin ones. The cursor decides where those pages fall; the client sees the same `pull` shape and runs the same loop. There is no `pageSize`, no column-level setting, no separate blob endpoint, and no streaming API. A second call would mean a second cursor to keep consistent, and splitting a row across two fetches would split the version that push's compare-and-set depends on.

**Compression.** Negotiated with the standard `Accept-Encoding` header rather than a query parameter: zstd when the client accepts it, gzip otherwise, plain JSON when it asks for neither. Most HTTP clients already ask for gzip, so they get it with no code; clients opt in to zstd.

**Freshness.** For Postgres and Mongo there is no timer; the journal lags the database by milliseconds. A change not yet journaled is delivered on the next pull, never missed. For SQL Server, poll on demand when `check` arrives and the last poll is older than a small threshold; default 1 to 2 s.

## Push and conflicts

The server owns compare-and-set, versioning, and field-level merge. The full contract is in [docs/reference/api/push.md](../docs/reference/api/push.md).

**A change** is a row, not an operation: `table`, `key`, `values` (edited columns or the whole row), and, for a row the device pulled, `base` (the version it last received) and optionally `prev` (the values it last received). No operation field, no client id, no deletes. A row removed on the device is local eviction; a row meant to go away everywhere is soft-deleted, which is an edit. Server-side deletes reach devices through pull.

**How the server decides**

1. **Shape and writability.** Table configured, key a UUID, columns exist and are not excluded, mode is `pull-push`, table is writable.
2. **Journal staleness check.** Entries for this key after the device's cursor are reported as `missed`, before the database is touched.
3. **Read the row, locked.** Missing and the journal's newest entry for it is a delete: `gone`, never resurrected. Missing otherwise: a new row, inserted if its scope matches the token. Present: its scope must match the token, and scope columns may be sent but never changed.
4. **Already there.** Columns that hold the device's value are no-ops. A change with nothing left is `applied` and writes nothing, which is what makes retries safe without an id.
5. **Compare-and-set.** No `base` on an existing row that differs: `conflict`, nothing written blind. `base` equal to the row's version: write.
6. **Merge when the base is older.** Columns only the device changed (current equals `prev`) are written. Columns both sides changed are resolved by the column's rule or the table's strategy. No device value is dropped without being returned.

**Version without touching the schema.** The hash of the row's synced columns is its version. No `updated_at`, no `version` column, no clocks.

**Conflict resolution**, per table, usually set once in `defaults`. A strategy decides colliding columns without a rule: `server` (default, first sync to land), `client` (last sync to land), or `latest` (a timestamp column the developer names, including a `column.key` path into json). Column rules override it per column: `reject`, or `server`/`client` to pin a side. Since picks a side and never alters data: there is no `sum`, `append`, `max` or `min`, because judging values is domain logic. Accumulating data is modeled as rows of its own (one row per part used, per note) and reconciled by the application. Every rule is idempotent, so a retried push is safe. Resolver functions supplied by the developer are a later addition. Detection never uses a clock; only `latest` reads one, and only to decide. Rules on columns that don't exist, and a `latest` strategy without a usable timestamp column, fail validation.

| Outcome | Meaning |
| --- | --- |
| `applied` | Inserted, updated, or already there; the row holds the device's values |
| `merged` | Base did not match; non-colliding fields written, colliding ones resolved; `overridden` lists what the server chose instead |
| `conflict` | A colliding field has rule `reject`; nothing written; current row and diff returned |
| `rejected` | Can never apply: scope, read-only, constraint, excluded column, malformed |
| `gone` | The row was deleted on the server |

**Why this and not what others do.** a document database keeps both versions and picks a winner by edit count; an embedded document database picks by edit count or, since 4.0, by timestamp; another engine replaces the whole object by server arrival order; another product merges per field with CRDTs but only because it owns the whole data model. None merge by default except another product, and none can do it on a brownfield SQL table. Since can, because the schema names the fields and `prev` says which ones the device changed. The one idea borrowed from a document database is that a losing value is never silently lost; the one rejected is storing conflict branches, which would make the journal a dataset.

**Idempotency.** No client ids and no retry table. A retried change finds the row already holding its values and is `applied` without a write, before or after a restart.

**Echo.** Every accepted write re-enters through the change feed; the originating client sees its own `version` arrive and skips the apply.

**Batching.** Push is capped at 500 changes per request. On PostgreSQL a push is one transaction with one locked read per table and its writes pipelined in one round trip, each in a savepoint so a refused write stands alone. With a database 10 ms away, a 100-row push takes about 70 ms batched against 6.7 s one transaction per change. A client with more sends requests in order and waits for each result before the next.

## Database support

| Tier | Database | Mechanism | Cursor | Customer setup |
| --- | --- | --- | --- | --- |
| 1 | PostgreSQL | Logical replication (`pgoutput`) | LSN | `wal_level=logical`, a publication, a slot |
| 1 | MongoDB | Change streams | Resume token | Replica set |
| 2 | MySQL / MariaDB | Binlog, ROW format, GTIDs | GTID | Two server flags |
| 2 | SQL Server | Change Tracking | Change version | `ALTER DATABASE … SET CHANGE_TRACKING = ON` |
| Later | DynamoDB, CosmosDB, CockroachDB | Native feeds | none | none |
| Skip | Oracle, SQLite-as-server, a document store | none | none | none |

Each connector converts its native feed into the common journal entry, provides catalog introspection, executes scoped snapshot and fetch-by-id queries, and applies pushed writes inside a transaction. The engine contains no database-specific logic.

## Server runtime

One static Go binary, one SQLite file, one JSON config.

**Go**: cross-compiles to a static binary, small resident memory, mature libraries for every Tier 1 and 2 feed.

**SQLite** for the journal, in WAL mode, via a pure-Go driver so the binary stays static. The workload is small appends, range scans by scope and sequence, and point lookups by key. DuckDB was considered and rejected: columnar, single-writer, CGO, tuned for analytical scans this workload never issues.

Everything is bounded by config: retention window, journal size cap, concurrent bootstraps, batch sizes. The storage interface exists from day one so a shared journal can replace SQLite when a customer needs more than one node.

## Security

- Secrets never in config; `${ENV_VAR}` and `file://` references only.
- Never log a connection string.
- TLS to the database and from clients by default.
- Least-privilege database role, with the `CREATE ROLE` snippet per database in the docs.
- JWT verification against the registered issuer and JWKS; identity comes only from the token. The scope claim should be encrypted with `scopeCipher` (AES-256-GCM, shared key) so scope identifiers are never readable from a token at rest on a device or in a log.
- Tokens with more than one value per scope dimension are rejected.
- Request size limits, rate limits on `push`, a cap on concurrent bootstraps.
- A row outside the token's scope is indistinguishable from a row that doesn't exist.

## Operational behavior

**Startup checks (catalog only)**

- Every configured table and scope column exists, and the table's primary key is a single UUID column. Anything else → fail.
- Every `scopeFk` column exists and its foreign-key constraint, where declared, points at the configured target. Mismatch → fail.
- No scope column is excluded. Violation → fail.
- Every `exclude` column exists. Missing → fail.
- Scope and `scopeFk` columns are indexed. Missing → **warn, not fail**: one log line per table with the `CREATE INDEX` statement ready to paste.
- The change feed is enabled on the database. Missing → fail with the enablement steps.

**Retention.** Entries older than the window are deleted in batches. Default 168 hours, so a device offline for a week resumes from its cursor. The key of a deleted row is kept apart from the entries for `deletedKeyDays` (default 365), so a create retried long after the delete is still answered `gone`.

**Failure recovery.** Feed interruption resumes from the persisted position. Corrupt or deleted SQLite → rebuild from the feed, mark all cursors stale, clients bootstrap.

**Observability.** Feed lag, journal size, pull/push throughput, conflict rate by table, bootstrap count and duration, active clients, oldest cursor age. Logs never include row data.

## Open items

- Pure-Go SQLite driver (modernc.org/sqlite) in place of the cgo one, for a static binary.
- First Level 2 engine.
- Scope-value type coercion against integer or UUID columns.
- Canonical hash definition across connectors and SDK.
- Scope-column changes on an existing row (parent moving tenants).
- Schema drift handling on reload.
- Large-scope bootstrap sizing on mobile.
- Global reference tables: sync to everyone by default, or explicit `global: true`.
- Postgres exported-snapshot bootstrap as strict mode.
- Encrypted (JWE) tokens and opaque-token introspection; `scopeCipher` covers encrypted claim values today.
- Path form for `scopeFk` (`"scopeFk": { "employee._id": "employees" }`) for schemas that keep the parent reference inside jsonb.
- A slot abandoned by a stopped server pins WAL until someone drops it; a staleness alarm belongs with the metrics work.
