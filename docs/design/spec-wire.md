# Spec: wire protocol

Status: for approval. Endpoints, authentication, compression and request limits stay as today; this spec lists what the redesign changes.

## Cursor

An opaque string the server issues and the device stores after applying the page it came with. Devices never build or parse it.

```
v2.<base64url payload>                    without auth.scopeCipher
v2.<key id>.<base64url sealed payload>    with auth.scopeCipher
```

The payload holds the generation, the position, the token's scope fingerprint, and the tiebreak (scope key and document id of the last row sent at that position), so rows sharing a position are never split across pages. An empty cursor means "nothing yet": a first sync. The cursors of a first sync also hold where it began (applied_through when its first page was read), until the position passes it. A cursor never passes an entry that a page left without its operation because its change was still in flight: it stops just before the earliest such entry (stopped where it started, the page waits), and if it is held there until the purge horizon passes it, it answers 409 `purged`.

When `auth.scopeCipher` is set, the payload is sealed with AES-256-GCM under a key derived from the scopeCipher key, so a cursor shows nothing of the scope or the rows; the key id stays in the clear so a server that still holds a replaced key opens the cursors it sealed. A plain cursor is still read, and answered with a sealed one. Without scopeCipher the payload is plain base64url. Either way devices treat the cursor as opaque.

The scope fingerprint is a hash of the token's scope claims and of the scope rules (which columns define each scope, and the scopeFk edges), never of the list of tables: adding or removing a table keeps every cursor, and a change to what a scope means answers 409 `scope`.

## GET /sync/check?cursor=…

`200 {"hasChanges": bool, "cursor": "<the same cursor>"}`. Answered from the local journal; it never queries the customer database when the journal is current. A cursor Since cannot vouch for answers 409 as pull does.

## GET /sync/pull?cursor=…&limit=…

`limit` is capped by `pull.maxRows` (default 2,000).

```json
{
  "cursor": "v2.…",
  "more": true,
  "bootstrap": false,
  "openGroup": false,
  "totalPages": 3,
  "changes": [
    { "table": "work_orders", "key": { "id": "…" }, "op": "upsert",
      "version": "h:…", "row": { … } },
    { "table": "checklist_items", "key": { "id": "…" }, "op": "delete" }
  ]
}
```

- Changes are in position order. Applied in one transaction with foreign keys deferred, every page leaves the device consistent.
- A page may exceed `limit` by the rows its last entry refers to (sent with it so the page applies), and never exceeds `limit` plus `pull.maxRows`; the first entry's rows always go whole.
- `op` is `upsert` (the row as it stands, with its `version`) or `delete` (deleted, or no longer in this token's scope).
- `bootstrap` is true while the cursor the page hands out is below the end of the first setup scan, so it is false on the last page of a first sync. It says where the server's own initial fill stands, not how far a device's pull has got; use `totalPages` for that.
- `totalPages` (optional, additive; owner-approved, no protocol change) is an integer estimate of the pages the whole first sync takes, on the first page only (empty cursor) and never later: the live entries in the token's scope up to `applied_through`, counted once in the pull's own read snapshot, divided by the effective page size, rounded up, at least 1. `totalPagesCapped: true` accompanies it when the count stopped at 1,000,000 entries ("at least"). The count has a short statement timeout; if it fails or times out the fields are omitted and the pull is otherwise unchanged. It is never a completion signal: only `more: false` ends a pull. The cursor format and pages are unaffected.
- A first sync (from an empty cursor) sends no deletes for rows deleted before it began; a row deleted while it runs is sent as a delete. Its cursors are not refused as `purged` while the purge horizon is at or below where it began.
- The deletes of a table removed from the configuration are sent, so a device that has the table drops the rows; its other changes are not.
- `openGroup` (protocol 3) is true when the page ends inside a group: one source transaction's entries in the token's scopes, found from the entries' transaction positions (the next entry's transaction started at or before the cursor's position; the server reads one entry past `limit` to know). The cursor format does not change and `limit` is never exceeded to finish a group.
- **Device staging.** A protocol 3 device stages every page of a pull pass out of its live tables and applies them only at a caught-up point: a page that closes its group (`openGroup: false`) and has `more: false`, the end of the feed as the server reported it. Staging, that page and its cursor go in one local transaction with foreign keys deferred. The stored cursor only sits where the device has applied; staging spans group closes and is never stored as the cursor; the staged cursor is saved with the staging in the same transaction, so a restart continues the pass from it (a device that still discards its staging and resumes from the stored cursor remains correct). Staging is bounded by a device setting (the example client's `stagingLimit`, default 5,000,000 entries) that bounds the whole pass, so a device entering a scope stages its whole first sync up to the limit.
- **Overflow.** When staging would pass the limit, the device does not fail. It falls back for the rest of the pass: staging is applied each time a group closes (a group larger than the limit page by page, each page consistent under deferred foreign keys), the device reports that it is catching up (`synced` false in the example client), and it counts the fallback. The next caught-up page restores `synced`.
- **Gate reading.** "A device never holds a child without its parent. Whenever it reports caught up, it never holds a moved parent without all of its children. While catching up past the staging limit it may briefly hold a parent with a subset of its children, and it converges by the head." "Hold" means visible in the device's live tables.
- **Limitation: compaction splits groups.** `since_changes` keeps one entry per row, moved to the latest transaction that touched it. A later transaction that rewrites some children of a moved parent takes those entries out of the earlier group, so that group can close on the wire with the parent and only the untouched children. Exactness therefore holds at caught-up points, not at every group close; that is why the device applies at the head. Found by chaos testing (page size 1, a parent with 200 children, 100 rewritten while the device is inside the group; and a 150,000-child move with 80 percent rewritten right behind it). No server or wire change.
- **Waiting page.** When the next rows depend on a change still in flight, the answer is `200` with `changes: []`, the same cursor, `more: true`, and a `Retry-After` header (default 2 seconds). The device waits that long before pulling again.

## 409: cursor Since cannot vouch for

```json
{ "error": "cursor-too-old", "reason": "purged", "detail": "…" }
```

| `reason` | Meaning |
| --- | --- |
| `purged` | The cursor is older than the retention period (default 90 days) |
| `restored` | The database was restored to an earlier point |
| `scope` | The token's scope differs from the one the cursor was issued for |
| `malformed` | The cursor cannot be read, including cursors issued before this protocol |

The device reacts the same way to every reason ([device contract](spec-device.md#on-409)); the reason is for logs and support.

## POST /sync/push

```json
{
  "changes": [
    { "table": "work_orders", "key": { "id": "…" },
      "values": { … the whole row … }, "version": "h:…" }
  ]
}
```

- `version` is the version the device last received for that row, from a pull or a push result. Omit it for a row the device created and has not had acknowledged. It is never compared; it only proves the row existed.
- `base` and `prev` still answer 400 with a hint.
- A top-level `cursor` in the request is accepted and ignored, and the response carries none: a push does not move the device's pull position. The per-row `missed` list is removed.

Decision per row:

| Row in the database | Deleted entry in `since_changes` | Pushed `version` | Result |
| --- | --- | --- | --- |
| exists | any | any | the table's strategy decides, against the live row |
| missing | yes | any | `gone` |
| missing | no | present | `gone` |
| missing | no | absent | inserted, after the scope check |

Contention. A push never waits for ever on the customer's database. Its transaction runs under `lock_timeout` (`push.lockTimeoutSeconds`, default 5) and `statement_timeout` (`push.transactionSeconds`, default 30; also `transaction_timeout` on Postgres 17 and later), and at most `push.maxConcurrent` pushes run at once. Each answer is `503` with `Retry-After`, no results, and nothing written (the device sends the same request again):

| `detail` | Cause |
| --- | --- |
| `contended` | The database aborted the push in a serialization failure or a deadlock (SQLSTATE `40001`, `40P01`) twice. The first failure is retried once by the server after a short random delay, as a fresh transaction: every row is locked and read again and every change decided again against the live row, so a change is written by the attempt that commits and by no other. |
| `locked` | A row stayed locked past the lock timeout, or the transaction ran past its time (`55P03`, `57014`, `25P04`). Not retried. |
| `busy` | `push.maxConcurrent` pushes were already running. Answered at once. |

These are counted in `since_push_contended_total{reason}` and are not the source-unavailable event, which stays for a database that cannot be reached. A pull is never held up by a waiting push.

Results keep today's shape (`applied`, `conflict` with `current`, `rejected` with `reason`, `gone`), and `applied` and `conflict` carry the stored row's `version`.

## Compatibility

Protocol version 3 (this spec, with `openGroup`). Every response carries `Since-Protocol: 3`; a client sends its own in the same request header, and one that sends none is protocol 2, counted as such in `since_pull_protocol_total`. A protocol 2 client ignores `openGroup` and keeps applying every page as it comes.

A cursor issued before this protocol answers 409 `malformed` once; the device re-downloads by the contract and continues. Devices that never send `version` keep working: their pushes of a row whose deleted entry was already purged insert it again, the one case `version` exists to prevent.
