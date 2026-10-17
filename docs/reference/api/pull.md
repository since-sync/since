# Pull and check

`GET /sync/check` asks whether anything is waiting. `GET /sync/pull` fetches it. Together with [push](push.md) they are the whole public surface.

Both take a bearer token whose scope claim decides what the caller can receive. A row is delivered only when every scope column its table declares matches the token; a `scopeFk` table is filtered by its parent.

## Cursors

A cursor is an opaque string the server issues and the client stores. Clients never construct or interpret one. Two shapes exist, documented so an implementer knows what to expect in logs:

| Shape | Meaning |
| --- | --- |
| `c:<e>:<n>` | Steady state: the client has everything up to journal position *n* of journal epoch *e*. |
| `b:<e>:<P>:<i>:<k>` | Bootstrap in progress under epoch *e*, pinned at journal position *P*, resuming table *i* after key *k*. |

The epoch identifies the journal's lifetime. It changes when the journal file is replaced or when the server's change feed could not resume exactly where it left off, and every cursor issued before the change answers `409 cursor-too-old`. The client reacts the same way as to retention: pull with no cursor and bootstrap.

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
| `changes[].version` | The row's [version](version.md). Store it with the row; push sends it back as `base`. |
| `changes[].row` | Every synced column. Excluded columns never appear. |

`limit` caps rows per page; the server caps a page at 2000 rows and may return fewer than asked.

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

1. The server notes the journal head, **P**, before reading a single row.
2. It snapshots every table the token can see, parents before children (see [Apply order](#apply-order)), by primary key, `limit` rows at a time. Each page returns a bootstrap cursor; the client stores it like any other, so an interrupted bootstrap resumes at the same table and key rather than starting over.
3. The final page has `more: false` and a steady cursor `c:<e>:P`.
4. The client's next pull is incremental from P and delivers everything that changed since, exactly as any later pull does.

Rows are read live, a page at a time, so a snapshot page can hold a row newer than the pass over its parent's table: a work order and its checklist created while a device is part way through its first sync. Each snapshot page therefore carries the parents its rows reference (through `scopeFk` or a declared foreign key, and their parents in turn) ahead of those rows, so it applies under foreign keys however the writes were timed. A parent the device already holds comes again unchanged, and a row whose parent was deleted meanwhile is left out; its delete follows in the incremental pages. A page can therefore hold more rows than `limit`, at most the rows plus their distinct parents.

A row that changes during the bootstrap may arrive twice, in the snapshot and again in the incremental pages. Applying an upsert twice is harmless.

Retention must exceed the bootstrap's duration: the steady cursor it ends with points at P.

## Incremental

The server reads journal entries after the cursor whose scopes the token covers, collapses them to the newest per row, fetches those rows from the source database by key, and returns them. Ten updates to one row are one `upsert`. A row that was changed and then deleted before the fetch is returned as a `delete`.

### Apply order

Every page can be applied in the order it arrives under foreign-key constraints:

- The bootstrap reads parent tables before the tables that reference them (through `scopeFk` or a foreign key the database declares), and each snapshot page carries the parents of its rows ahead of them.
- Within an incremental page, deletes come first, children before parents, then upserts, parents before children.
- A cascade delete is journaled children first, so even a page boundary cannot deliver a parent's delete before its children's.

A device that enforces foreign keys locally (Room does by default) can apply pages as they come.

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

A client that pushes should pull first when check says changes are waiting, so its `base` values are current and fewer pushes come back `merged` or `conflict`.
