# Spec: wire protocol

Status: for approval. Endpoints, authentication, compression and request limits stay as today; this spec lists what the redesign changes.

## Cursor

An opaque string the server issues and the device stores after applying the page it came with. Devices never build or parse it.

```
v2.<base64url payload>
```

The payload holds the generation, the position, the token's scope fingerprint, and the tiebreak (scope key and document id of the last row sent at that position), so rows sharing a position are never split across pages. An empty cursor means "nothing yet": a first sync.

## GET /sync/check?cursor=…

`200 {"hasChanges": bool, "cursor": "<the same cursor>"}`. Answered from the local journal; it never queries the customer database when the journal is current. A cursor Since cannot vouch for answers 409 as pull does.

## GET /sync/pull?cursor=…&limit=…

`limit` is capped by `pull.maxRows` (default 2,000).

```json
{
  "cursor": "v2.…",
  "more": true,
  "bootstrap": false,
  "changes": [
    { "table": "work_orders", "key": { "id": "…" }, "op": "upsert",
      "version": "h:…", "row": { … } },
    { "table": "checklist_items", "key": { "id": "…" }, "op": "delete" }
  ]
}
```

- Changes are in position order. Applied in one transaction with foreign keys deferred, every page leaves the device consistent.
- `op` is `upsert` (the row as it stands, with its `version`) or `delete` (deleted, or no longer in this token's scope).
- `bootstrap` is true until the cursor passes the end of the first setup scan, for progress display only.
- A pull from an empty cursor sends no deletes.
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
- A top-level `cursor` is accepted and ignored. The per-row `missed` list is removed.

Decision per row:

| Row in the database | Deleted entry in `since_changes` | Pushed `version` | Result |
| --- | --- | --- | --- |
| exists | any | any | the table's strategy decides, against the live row |
| missing | yes | any | `gone` |
| missing | no | present | `gone` |
| missing | no | absent | inserted, after the scope check |

Results keep today's shape (`applied`, `conflict` with `current`, `rejected` with `reason`, `gone`), and `applied` and `conflict` carry the stored row's `version`.

## Compatibility

A cursor issued before this protocol answers 409 `malformed` once; the device re-downloads by the contract and continues. Devices that never send `version` keep working: their pushes of a row whose deleted entry was already purged insert it again, the one case `version` exists to prevent.
