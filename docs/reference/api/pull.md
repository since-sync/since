# Pull and check

`GET /sync/check` asks whether anything is waiting. `GET /sync/pull` fetches it. Together with [push](push.md) they are the whole public surface.

Both take a bearer token whose scope claim decides what the caller can receive. A row is delivered only when every scope column its table declares matches the token; a `scopeFk` table is filtered by its parent.

## Cursors

A cursor is an opaque string the server issues and the client stores. Clients never construct, parse or compare one. It carries the identity of the database cluster, a generation, the position the client has reached, and a fingerprint of the token's scope; to the client it is only a string to keep and send back. It begins with `v2.`, which is all a log reader needs to know.

An empty cursor means "I have nothing": the next pull is a first sync. A client stores the cursor from every successful pull **after** it has applied that page's changes, in the same local transaction, and never advances it before. A protocol 3 client is the exception while a pass is under way: pages go to staging and their cursors are only used for the next pull; the stored cursor moves with the page that catches the pass up (see [groups](#groups)).

A cursor never passes a change that is still in flight in the source database. When the next rows depend on such a change, the page stops just before it (see [waiting pages](#waiting-pages)).

A cursor the server cannot vouch for answers [409](#409).

## Check

```
GET /sync/check?cursor=v2.…
Authorization: Bearer …
```

```json
{ "hasChanges": true, "cursor": "v2.…" }
```

`hasChanges` is whether anything after the cursor is waiting that this token's scope covers. `cursor` is the cursor you sent, informational; keep storing the one pull gives you. An empty cursor always has changes. Check is cheap and is what a client polls; pull is what it calls when check says yes. A cursor the server cannot vouch for answers 409 on check exactly as on pull.

## Pull

```
GET /sync/pull?cursor=v2.…&limit=500
Authorization: Bearer …
```

Both parameters are optional. `cursor` is empty or absent on a first sync. `limit` is not required: without it the page holds up to `pull.maxRows` rows (2000 by default), the most the server ever sends. A `limit` from 1 up to `pull.maxRows` is honoured, a larger one is capped to `pull.maxRows` without an error, and `0`, a negative number or anything that is not an integer is `400`.

```json
{
  "cursor": "v2.…",
  "more": false,
  "bootstrap": false,
  "openGroup": false,
  "totalPages": 3,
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
| `bootstrap` | True only while the page's cursor is still inside the server's own initial fill of `since.since_changes` (the first `serve` after setup), and so false on the last page and on every page of a first sync pulled from a server that has been running. It does not say that this device is on a first sync: the device knows that, because it sent an empty cursor. Do not build a first-sync progress state on it; use `synced` (see the [client guide](../../client-guide.md#how-a-pass-is-applied)) and, for a progress bar, `totalPages`. |
| `totalPages` | Optional integer, on the first page of a first sync only (a request with an empty cursor); never on a later page. An estimate of how many pages the whole pull takes: the live entries in the token's scope, counted once, divided by the page size actually used (after the cap), rounded up, at least 1. Absent when the server could not count in time, and from servers before this field. It is an estimate: never use it to decide completion. Only `more: false` means the pull is done. Additive; clients that do not know it ignore it. |
| `totalPagesCapped` | Present and `true` only with `totalPages`, when the count stopped at 1,000,000 entries: `totalPages` then means "at least". Absent otherwise. |
| `openGroup` | True when the page ends inside a group: the next change belongs to a source transaction this page already started. A protocol 3 client keeps pages in staging until one arrives with `openGroup: false` and `more: false`. Since protocol 3. |
| `changes[].op` | `upsert` (the row as it stands now) or `delete` (the row was deleted, or is no longer in this token's scope). |
| `changes[].key` | The primary key column and its UUID, lowercase and dashed. |
| `changes[].version` | The row's [version](version.md). Store it and send it back with the row on push. |
| `changes[].row` | Every synced column. Excluded columns never appear. |

Changes come in position order. Applied in one local transaction with foreign keys deferred to its commit, every page leaves the device consistent (see [Applying a page](#applying-a-page)).

`limit` caps rows per page; it is optional, defaults to `pull.maxRows` and is capped at it (2000 unless the [configuration](../configuration.md) says otherwise); the server may return fewer than asked. A page may exceed `limit` by the rows its last change refers to, which are sent with it so the page applies; it never exceeds `limit` plus `pull.maxRows`, and the first change's rows always arrive whole.

A table removed from the server's configuration still has its deletes sent, so a device that has the table drops the rows; its other changes are not sent. A device ignores a delete for a table it does not have.

### Groups

A group is one source transaction's changes in the token's scope: a parent moved with all its children, an order and its lines. A page may end part way through one; it then carries `openGroup: true`. `limit` stays the client's choice and the server never exceeds it to finish a group.

A protocol 3 client keeps the changes of every page of a pull pass in a hidden staging area (a staging table in the device database), not in the tables the app reads, across group closes. When a page arrives that closes its group and has `more: false` (the pass is caught up: the end of the feed as the server reported it), it applies staging and that page in one local transaction with foreign keys deferred, empties staging and stores that page's cursor. So the stored cursor only sits where the device has applied, and the app's tables only move to states the source held. Each staged page's cursor is stored as the staged cursor, in the same local transaction that adds the page to staging; the stored cursor does not move until the caught-up apply, which clears both. On a restart, or any pull loop that was interrupted, the pull resumes from the staged cursor with staging as it is, so a long first sync is not started again; a device with no staged cursor pulls from the stored cursor. A client that instead empties staging and resumes from the stored cursor is still correct, only slower. A 409 empties staging and the staged cursor. A pass that fits in one page is applied exactly as before.

Why the head and not each group close: the server keeps one entry per row, at the latest transaction that touched it. A later transaction that rewrites some children of a moved parent takes those children out of the earlier group, so that group can close with the parent and only some of its children. The full set is only certain at a caught-up point.

Staging is bounded by a client setting, `stagingLimit`, and the limit bounds a whole pass, not one group. The default is 5,000,000 entries (changes). It is part of the client contract, not only of the example client: any client that stages must have the setting, and must expose or emulate three things so the app can see what state it is in:

- **`synced`**: true only after an apply at a caught-up point; false while a pass is past its first page, and after a fallback until it catches up.
- **`stagingLimit`**: the bound above, with the default above.
- **`stagingOverflows`**: a counter of passes that outgrew the limit and fell back, which the app can read or report.

(The example client names them `synced`, `onSyncState` and `stagingOverflows`; another client may use other names, but the app needs the same three facts.)

A device entering a scope stages its whole first sync, up to the limit, before the app sees any of it. Staging disk depends on the size of the rows, not on a fixed amount per change: about 280 MB for about 1,000,000 entries of small rows was measured, and wide rows cost proportionally more, so size it from your own row size. When staging would pass the limit the client does not fail: for the rest of the pass it applies staging each time a group closes (a group larger than the limit page by page, each page consistent under deferred foreign keys), reports that it is catching up (`synced` false), and counts the fallback (`stagingOverflows`). It never holds a child without its parent; it may briefly hold a parent with some of its children, and converges by the head, where `synced` is true again. Lowering `stagingLimit` gives up consistency: past it the app can show partial, mixed-version data, so do not lower the default to save disk. A large group costs round trips too: a parent with 1,000,000 children, pulled at `limit=7`, is about 150,000 pages.

A page with `openGroup: true` and `more: false` is not a caught-up page: the server's answer ended inside a group, so keep pulling with its cursor and do not apply anything yet. The client applies only on a page with `openGroup: false` and `more: false`. The same holds for a waiting page, which repeats the `openGroup` its cursor already had.

A client before protocol 3 ignores `openGroup` and applies every page as it comes, as it always did: each page is consistent under foreign keys, but a large group can be partly visible between pages.

**Protocol version.** Every response carries `Since-Protocol: 3`. A client sends its own in a `Since-Protocol` request header; one that sends none is counted as protocol 2 in the `since_pull_protocol_total{protocol}` metric, so an operator can see which devices still run an older client.

### Waiting pages

When the next rows depend on a change still in flight, the answer is `200` with `changes: []`, the same cursor, `more: true` and a `Retry-After` response header (in seconds; it is a header, never a field of the JSON body). It is not an error: store nothing, wait that long, pull again with the same cursor. Its `openGroup` is the one the cursor already had, so staging stays as it is. A waiting page can also appear transiently, and empty, on a first sync, while the feed records a change the first pages depend on; a client must not read it as "no data". If a cursor is held in this way until it falls behind the retention period, the next answer is 409 `purged`.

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

## First sync

A pull with an empty cursor is a first sync. The server sends every row the token can see, page by page, and each page returns a cursor that is bound to a consistent snapshot of the data as of the first page. The client stores each cursor like any other, so an interrupted first sync resumes where it stopped rather than starting over.

- A first sync sends no deletes for rows deleted before it began. A row deleted while it runs is sent as a delete.
- A row that changes during the first sync may arrive more than once. Applying an upsert twice is harmless.
- A first sync ends with the page that has `more: false`; the client's next pull is incremental, exactly as any later pull. `bootstrap` is not the marker for it (it is false on the last page, and normally on every page, see the field table above).
- The first answer can be a waiting page (`changes: []`, `more: true`, `Retry-After`). That is transient. An empty page is never "no data" until a page with `more: false` arrives.
- A first sync is not refused as `purged` while it runs, even if the retention period passes meanwhile.

## Applying a page

A page is consistent as a whole, not row by row: it can delete a lookup row in the same page as the rows that stopped referring to it. A device that enforces foreign keys locally (Room does by default) must apply each page in one transaction with the checks deferred to its commit: in SQLite, `PRAGMA defer_foreign_keys = ON` at the start of the transaction; in Room, `deferred = true` on each `@ForeignKey`. See the [client guide](../../client-guide.md#what-the-sdk-does-for-you).

A pending row (a local change not yet pushed) is never overwritten or deleted by a pull, with one exception: a pending row that still references a row the page deletes. It cannot stay, because the deferred foreign key would fail the commit at every retry, and it cannot be pushed, because its parent is gone on the server. The client moves its values to its rejected list with reason `parent-deleted` and deletes it with the parent, in the same transaction, and tells the app as for a `rejected` push result. A local foreign key with `ON DELETE SET NULL` or `CASCADE` resolves itself.

Rows are always fetched as they stand, so a client may receive a value newer than the change that triggered it. That is intended.

## Errors

| Status | `error` | When |
| --- | --- | --- |
| `400` | `bad-request` | `limit` is not a positive integer. |
| `401` | `unauthorized` | Token missing, expired, bad signature, wrong issuer, no scope claim, more than one value per scope dimension, a scope dimension no table uses, or a scope value of the wrong type for its column. `detail` names which, for example `token has expired` or `token scope team_id:"red" is not a uuid, the type of team_id`. |
| `409` | `cursor-too-old` | A cursor the server cannot vouch for. `reason` says why; see below. |
| `503` | `unavailable` | The source database is unreachable. `Retry-After` is set. |

### 409

```json
{ "error": "cursor-too-old", "reason": "purged", "detail": "…" }
```

| `reason` | Meaning | Usual cause |
| --- | --- | --- |
| `purged` | The cursor is older than the retention period (90 days by default), or was held behind an in-flight change until it passed it. | A device offline for longer than the retention period. |
| `restored` | The change history was rebuilt and the cursor is past the rebuilt range. | The usual cause is a database restore (a backup, a point-in-time restore or a disk snapshot); on MongoDB it is also a stream position that no longer resumes. Only cursors past the restore point get this. The device downloads again, as for every 409 reason. |
| `scope` | The token's scope differs from the one the cursor was issued for, or the server's scope rules changed. | The user switched team or site, or the configuration changed what a scope means. |
| `malformed` | The cursor cannot be read. | A damaged cursor, one sealed under a key the server no longer holds, or one issued before this protocol. |

The device does the same for every reason: push what is pending, mark every synced row, pull from an empty cursor until `more` is false (storing and unmarking each row received), then delete the rows still marked. The reason is for logs and support. See the [client guide](../../client-guide.md#when-the-server-says-409).

## Client loop

```
cursor = staged cursor or stored cursor or ""
loop:
  push pending rows
  if cursor != "" and not check(cursor).hasChanges: sleep; continue
  page = pull(cursor, limit)
  if page.changes is empty and page.more: wait the Retry-After header; continue
  caughtUp = not page.openGroup and not page.more
  if not caughtUp and not fallback and staging + page.changes > stagingLimit: fallback = true; synced = false
  if not caughtUp and (not fallback or (page.openGroup and staging + page.changes <= stagingLimit)):
    add page.changes to staging and store page.cursor as the staged cursor, in one local transaction
    cursor = page.cursor; synced = false; continue
  apply staging and page.changes (a pending child of a deleted parent goes to the rejected list,
    reason parent-deleted, and is deleted), empty staging and the staged cursor, store page.cursor,
    in one local transaction
  if caughtUp: synced = true; fallback = false
  cursor = page.cursor
  if page.more: continue immediately
  sleep
```

A client always pushes before it pulls, so a pull never overwrites a row it has not yet sent.
