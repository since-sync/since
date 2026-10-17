# Pull and check

`GET /sync/check` asks whether anything is waiting. `GET /sync/pull` fetches it. Together with [push](push.md) they are the whole public surface.

Both take a bearer token whose scope claim decides what the caller can receive. A row is delivered only when every scope column its table declares matches the token; a `scopeFk` table is filtered by its parent.

## Cursors

A cursor is an opaque string the server issues and the client stores. Clients never construct or interpret one. Two shapes exist, documented so an implementer knows what to expect in logs:

| Shape | Meaning |
| --- | --- |
| `c:<e>:<n>` | Steady state: the client has everything up to journal position *n*. *e* is the journal epoch and a tag of the token's scope, as in `c:d7a45ae6.77953ced:0`. |
| `b:<e>:<J>:<i>:<k>` | Bootstrap in progress under epoch *e*, caught up to journal position *J*, the snapshot resuming table *i* after key *k*. |

The epoch identifies the journal's lifetime. It changes when the journal file is replaced, when the server's change feed could not resume exactly where it left off, and when the feed creates its replication slot (creating one waits for transactions already open, and a device that bootstrapped meanwhile may have read rows the slot will not report changes to). Every cursor issued before the change answers `409 cursor-too-old`. The client reacts the same way as to retention: pull with no cursor and bootstrap.

An empty cursor means "I have nothing": the next pull starts a bootstrap. A client persists the cursor from every successful pull **after** it has applied that page's changes, and never advances it before.

## Check

```
GET /sync/check?cursor=c:9f3c1a07:128034
Authorization: Bearer …
```

```json
{ "hasChanges": true, "cursor": "c:9f3c1a07:128048" }
```

`hasChanges` is whether the journal holds anything after the cursor that this token's scope covers. `cursor` is the journal head, informational. An empty or bootstrap cursor always has changes. Check is cheap, one indexed lookup, and is what a client polls; pull is what it calls when check says yes.

## Pull

```
GET /sync/pull?cursor=c:9f3c1a07:128034&limit=500
Authorization: Bearer …
```

```json
{
  "cursor": "c:9f3c1a07:128048",
  "more": false,
  "bootstrap": false,
  "changes": [
    { "table": "employees", "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" }, "op": "upsert",
      "version": "h:9b1e…", "row": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40", "tenant_id": 42, "site_id": 7, "status": "open", "notes": "" } },
    { "table": "employees", "key": { "id": "3e8a0c5f-1d7b-4e2a-8f6c-0b9d4a2e7c18" }, "op": "delete" }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `cursor` | Store this once the page is applied. |
| `more` | True when another page is waiting; call again immediately. |
| `bootstrap` | True while the server is delivering a snapshot rather than changes. |
| `changes[].op` | `upsert` (the row as it stands now) or `delete`. |
| `changes[].key` | The primary key column and its UUID, lowercase and dashed. |
| `changes[].version` | The row's [version](version.md). A device may store it or ignore it; push never takes it. |
| `changes[].row` | Every synced column. Excluded columns never appear. |

`limit` caps rows per page; the server caps a page at `pull.maxRows` rows (2000 unless the [configuration](../configuration.md) says otherwise) and may return fewer than asked.

### Large rows

The preview does not handle optimized transport. A page is limited by row count, never by size, and every row carries every synced column, so 500 rows with a 2 MB column each make a 1 GB page. There is no per-table paging for wide rows, no byte cap per page, and no attachment path.

Until it lands:

- `exclude` columns that hold files or blobs, and serve them from your own API by row key. Base64 blobs barely compress (about 1.9x), so compression does not rescue them.
- Lower `limit` on devices that sync tables with long text or JSON columns.

When optimized transport arrives, the cursor carries the paging and the client loop does not change.

### Compression

Pull and push responses are compressed when the request allows it, with the standard `Accept-Encoding` header:

| Request sends | Response |
| --- | --- |
| `Accept-Encoding: zstd` (alone or with others) | zstd, `Content-Encoding: zstd` |
| `Accept-Encoding: gzip` (or `*`) | gzip, `Content-Encoding: gzip` |
| nothing, or neither | plain JSON |

A coding with `q=0` is refused. Responses carry `Vary: Accept-Encoding`. `check` is never compressed; it is a few bytes.

Most HTTP clients already send `Accept-Encoding: gzip` and decode it transparently (browsers, OkHttp on Android, URLSession on iOS), so they get gzip without any code. Ask for zstd explicitly where the client can decode it. How much either saves depends on the rows: measured pages shrank 5x to 9x with zstd and 4.7x to 6x with gzip. Text-heavy rows sit at the high end; rows that are mostly UUIDs and version hashes, which are random, at the low end. Columns holding base64 blobs barely compress at all (about 1.9x); see [transport compression benchmarks](../../transport-compression-benchmarks.md).

## Bootstrap

A pull with no cursor:

1. The server notes the journal head, **J**, before reading a single row.
2. It snapshots every table the token can see, parents before children (see [Apply order](#apply-order)), by primary key, `limit` rows at a time.
3. Each page also carries **catch-up**: what changed since J among the rows the snapshot has already sent, in an earlier page or in this one. A change to a row the snapshot has not reached yet is left out, since the snapshot reads that row as it stands when it gets there; a delete always goes, since the device may hold that row already (one it pushed during the first sync). Catch-up and snapshot rows go out in one page, ordered like any other page (see [Apply order](#apply-order)), and the page moves J forward.
4. When more than a page has changed since J, the page carries catch-up alone and the snapshot waits for it. The snapshot never runs ahead of changes the device has not seen.
5. Each page returns a bootstrap cursor; the client stores it like any other, so an interrupted bootstrap resumes at the same table, key and journal position rather than starting over.
6. The page that finishes the snapshot has `more: false` and a steady cursor `c:<e>:J`. The client's next pull is incremental from there, exactly as any later pull.

A row that changes during the bootstrap may arrive twice, in the snapshot and again in catch-up. Applying an upsert twice is harmless.

Before reading the journal, each page waits briefly (up to about two seconds) for the change feed to record what the database had committed when the snapshot was read. A parent and child created during the first sync (a work order and its checklist) therefore arrive in the same page, parent first. Only when the feed lags further than that can the parent arrive one page after its child; a device that enforces foreign keys then fails that page, keeps its cursor, and pulls it again a few seconds later, when the page is rebuilt with the parent in it (see the [client guide](../../client-guide.md#pull)).

A bootstrap under heavy write load spends more of its pages on catch-up. If it cannot keep up within the journal's retention, its cursor answers `409 cursor-too-old` and the device starts over.

## Incremental

The server reads journal entries after the cursor whose scopes the token covers, collapses them to the newest per row, fetches those rows from the source database by key, and returns them. Ten updates to one row are one `upsert`. A row that was changed and then deleted before the fetch is returned as a `delete`.

### Apply order

Pages are ordered parents first, and each page is consistent as a whole: applied in one transaction with foreign-key checks deferred to its commit (see below), it refers only to rows the device already holds or that the page carries.

- The bootstrap reads parent tables before the tables that reference them (through `scopeFk` or a foreign key the database declares).
- Within a page, deletes come first, children before parents, then upserts, parents before children.
- A cascade delete is journaled children first, so even a page boundary cannot deliver a parent's delete before its children's.

A device that enforces foreign keys locally (Room does by default) must apply each page in one transaction with the checks deferred to its commit: in SQLite, `PRAGMA defer_foreign_keys = ON` at the start of the transaction; in Room, `deferred = true` on each `@ForeignKey`. The order above keeps a page close to applicable row by row, but not always: a lookup row deleted in the same page as the rows that stopped referring to it is deleted first, while the local rows still refer to it. Deferred checks see the page whole, and also cover the rare first-sync page that holds a child ahead of its parent when the change feed lags.

The order comes from the schema Since reads at startup, never from row values: `scopeFk` in the config and the foreign keys the database declares between configured tables. A relation the database does not declare is unknown to Since, and its tables arrive in name order. Declare the foreign key, and restart. `check-config` lists each table's position in the order, so a relation that is missing shows before a device ever syncs.

Rows are fetched live, so a client may receive a value newer than the journal entry that triggered it. That is intended: the journal says *which* rows, the database says *what* they contain.

## Errors

| Status | `error` | When |
| --- | --- | --- |
| `400` | `bad-cursor` | A cursor this server did not issue. |
| `400` | `bad-request` | `limit` is not a positive integer. |
| `401` | `unauthorized` | Token missing, expired, bad signature, wrong issuer, no scope claim, more than one value per scope dimension, a scope dimension no table uses, or a scope value of the wrong type for its column. `detail` names which, for example `token has expired` or `token scope team_id:"red" is not a uuid, the type of team_id`. |
| `409` | `cursor-too-old` | The cursor predates the journal's retention window, or carries an epoch the journal no longer has. Pull with no cursor to bootstrap. |
| `503` | `unavailable` | The source database is unreachable. `Retry-After` is set. |

## Client loop

```
cursor = stored cursor or ""
loop:
  if cursor != "" and not check(cursor).hasChanges: sleep; continue
  page = pull(cursor, limit)
  apply page.changes atomically to local storage
  cursor = page.cursor; store it
  if page.more: continue immediately
  sleep
```

A client that pushes should pull first when check says changes are waiting, so it holds the newest rows before it pushes its own.
