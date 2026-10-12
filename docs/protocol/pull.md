# Pull and check

`GET /v1/sync/check` asks whether anything is waiting. `GET /v1/sync/pull` fetches it. Together with [push](push.md) they are the whole public surface.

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
GET /v1/sync/check?cursor=c:9f3c1a07:128034
Authorization: Bearer …
```

```json
{ "hasChanges": true, "cursor": "c:9f3c1a07:128048" }
```

`hasChanges` is whether the journal holds anything after the cursor that this token's scope covers. `cursor` is the journal head, informational. An empty or bootstrap cursor always has changes. Check is cheap, one indexed lookup, and is what a client polls; pull is what it calls when check says yes.

## Pull

```
GET /v1/sync/pull?cursor=c:9f3c1a07:128034&limit=500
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

`limit` caps rows per page; the server also caps by its own `pull.maxRows` (default 2000) and may return fewer than asked. Tables configured with `largeRows` are paged on their own with fewer rows; the cursor carries that, and the client loop does not change.

`encoding=zstd` (planned) asks for a zstd-compressed body. Without it the body is plain JSON. The Level 2 SDK will request it by default.

## Bootstrap

A pull with no cursor:

1. The server notes the journal head, **P**, before reading a single row.
2. It snapshots every table the token can see, in name order, by primary key, `limit` rows at a time. Each page returns a bootstrap cursor; the client stores it like any other, so an interrupted bootstrap resumes at the same table and key rather than starting over.
3. The final page has `more: false` and a steady cursor `c:<e>:P`.
4. The client's next pull is incremental from P and delivers whatever changed during the snapshot. Some rows arrive twice; applying the same row twice is harmless. Deletes during the snapshot arrive as `delete` entries.

The bootstrap reads only the source database, never the journal, so rows that never changed need no journal entry. Retention must exceed the bootstrap's duration.

## Incremental

The server reads journal entries after the cursor whose scopes the token covers, collapses them to the newest per row, fetches those rows from the source database by key, and returns them. Ten updates to one row are one `upsert`. A row that was changed and then deleted before the fetch is returned as a `delete`.

Rows are fetched live, so a client may receive a value newer than the journal entry that triggered it. That is intended: the journal says *which* rows, the database says *what* they contain.

## Errors

| Status | `error` | When |
| --- | --- | --- |
| `400` | `bad-cursor` | A cursor this server did not issue. |
| `400` | `bad-request` | `limit` is not a positive integer. |
| `401` | `unauthorized` | Token missing, expired, bad signature, wrong issuer, no scope claim, or more than one value per scope dimension. |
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
