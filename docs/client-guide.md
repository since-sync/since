# Client guide

How to write the sync side of an app against Since's HTTP API: the loop that keeps a device current, what a push must carry, and what to do with every answer the server can give. How the app stores rows and tracks its own edits is its own design; Since only sees the requests. The examples are TypeScript, but nothing here depends on a language or a storage engine.

Tracking edits for you (watching local tables, keeping the outbox, applying pages) is the job of the client SDK on the [roadmap](../design/roadmap.md). Over plain HTTP it is the app's.

A complete, runnable client is in [`examples/client`](../examples/client): [`since-client.ts`](../examples/client/since-client.ts) is a whole client in under 300 lines, keeping rows in memory, and [`demo.ts`](../examples/client/demo.ts) runs two devices that edit the same row against the server from [Getting started](getting-started.md). It is one way to meet the contract below, not a storage design to copy.

```sh
cd examples/client
npm install
SINCE_JWT_SECRET=... node --experimental-strip-types demo.ts
```

## What Since needs from the client

| | What | Comes from | Sent as |
| --- | --- | --- | --- |
| **cursor** | One string for the whole database | every pull | the next pull, and every push |
| **rows** | Each row the user created or changed, whole, as the local store holds it | the app | `values` |
| **timestamp** | For a `latest` table, its timestamp column (`updated_at`), set by the app on every local write | the app | inside `values` |

That is all. The device keeps no versions, no "before" values and no list of edited columns for Since. Pull also delivers a `version` per row; a device may store it or ignore it, push never takes it.

**Set the timestamp in one place.** Since compares the timestamp a row carries and never sets it, so every local write must set it, for example through one helper that every create and edit goes through. A write that forgets it pushes an old timestamp and loses. Back-office writes to the database that should win over devices must update it too.

## The loop

```ts
async sync(): Promise<void> {
  await this.pullAll();
  if (await this.pushAll()) await this.pullAll();
}
```

Pull first, so the device pushes against the newest rows it can know about. Push, then pull again to collect the changes the push produced. Run `sync()` when the app starts, when it regains connectivity, after the user edits something (debounced), and on a timer while it is in the foreground. `check` is cheap, so polling every 15 to 60 seconds is fine.

## Pull

```ts
async pullAll(): Promise<void> {
  if (this.cursor !== "") {
    const check = await this.request("GET", `/sync/check?cursor=${encodeURIComponent(this.cursor)}`);
    if (!check.hasChanges) return;
  }
  for (;;) {
    const page = await this.request("GET", `/sync/pull?cursor=${encodeURIComponent(this.cursor)}&limit=500`);
    this.applyPage(page);
    if (!page.more) return;
  }
}
```

Apply each page and store its cursor **in one local transaction**. If the app is killed halfway, neither the rows nor the cursor moved, and the same page is pulled again. Applying a row twice is harmless.

- **`upsert`** is the row as it stands now. Store it. If the user has an edit to that row not yet acknowledged, keep the local row: the push sends it and the table's strategy decides.
- **`delete`** removes the row, and any edit to it not yet sent. The row is gone on the server, and a push of it would come back `gone` anyway.
- If your local schema enforces foreign keys, defer the checks to the end of each page's transaction: in SQLite, run `PRAGMA defer_foreign_keys = ON` at its start; in Room, set `deferred = true` on each `@ForeignKey`. This is required: a page is complete as a whole, not row by row (a lookup row deleted in the same page as the rows that stopped referring to it, for example). See [Apply order](reference/api/pull.md#apply-order). If a page still fails a foreign-key check (rare: the server's change feed was running behind during a first sync), roll it back, keep the cursor, and pull the same cursor again after a few seconds; the page is rebuilt with what arrived meanwhile.
- **`bootstrap: true`** pages are a snapshot. A device can show a progress state until a page arrives with `more: false`. A row changed during the first sync may arrive twice; applying it again is harmless. See [Bootstrap](reference/api/pull.md#bootstrap).

## Create, edit, delete

**Create** a row by minting its UUID on the device. That key is the row's identity on every device and in your database, forever. Include the scope columns (`team_id`, `site_id`) in a new row; the server checks they match the token. Set the timestamp column.

**Edit**: change the row in local storage, set the timestamp column, and mark the row as waiting to be pushed. Further edits before the push only change the row again.

**Delete** for everyone is an edit: set your soft-delete column (`deleted_at`, `is_deleted`) and let the app hide such rows. Removing a row from local storage is never sent; it is only the device forgetting a row, and the next bootstrap brings it back if it is still in scope. See [Deletes](concepts.md#deletes).

## Push

Each created or edited row becomes one change, the row whole:

```json
{ "table": "tasks", "key": { "id": "9f2c41d0-..." },
  "values": { "id": "9f2c41d0-...", "team_id": "red", "title": "Buy milk", "done": true,
              "notes": "", "updated_at": "2026-10-20T14:30:00.123Z" } }
```

There is no `base`, `prev` or `version`; sending one gets `400`. A key the database does not hold is a new row; one it holds is decided by the table's strategy (see [Strategies](reference/api/push.md#strategies)).

Send values in the form pull delivered them. A row pulled and pushed back unchanged writes nothing.

| Column type | Arrives as | Notes |
| --- | --- | --- |
| timestamp with time zone | RFC 3339 text with the offset the database renders, `"2026-10-20T14:30:00.123-07:00"` | Compare as instants, not as text. Push takes any RFC 3339 time; words such as `"yesterday"` are refused. |
| timestamp (without time zone) | RFC 3339 text with `Z`, `"2026-10-20T14:30:00.123Z"` | The column has no zone; Since reads it as UTC and marks it so. |
| date | `"2026-10-20"` | A calendar day, the same in every time zone. Parsing it with `new Date(...)` in JavaScript makes it midnight UTC, which a phone west of UTC shows as the day before; keep it as text or parse it as a local date. Push takes `YYYY-MM-DD` only: `toISOString()` of a local midnight is the day before in UTC, so it is refused rather than stored a day off. |
| bigint, numeric, decimal | a JSON number with every digit, `9007199254740993`, `123456789012345678.91` | Many JSON parsers (JavaScript's `JSON.parse` and `response.json()`, Python's `json` for decimals) round numbers beyond about 15 significant digits. Use a parser that keeps them exact (`json-bigint` or `lossless-json` in JavaScript, `json.loads(..., parse_float=Decimal)` in Python, `UseNumber` in Go). A rounded value pushed back overwrites the exact one. |
| NaN, Infinity in a numeric or floating-point column | the string `"NaN"`, `"Infinity"`, `"-Infinity"` | JSON has no such numbers. Send it back the same way. |
| array | the database's array literal as text, `"{a,\"b c\"}"` | Not a JSON array; push it back in the same form. |
| bytea, binary | standard base64 | |
| json, jsonb | the JSON value itself | Numbers inside are exact too. |

Only the columns whose values differ from the database's are written, and a row identical to the database's writes nothing.

Send at most 500 changes per request (more gets `413 too-many` with nothing decided), and do not send the next request until the results of the previous one are recorded. Results come back in the order the changes were sent.

**A retry is the same request.** When a push gets no response, send exactly the same body again: rows that already landed come back `applied` with nothing written. Edits the user made while it was in flight go in the next push, after the results arrive.

Order within a request does not matter: the server writes parent rows before the rows that reference them, for relations it knows: `scopeFk` and foreign keys the database declares. A relation enforced only in application code is unknown to Since, so for those tables send the parent first yourself. Across requests order always matters. When there are more than 500 changes to send, put a new row in the same request as the new rows that reference it, or in an earlier one.

## Every push result

| Status | What happened | What the device does |
| --- | --- | --- |
| `applied` | The row holds the device's values: inserted, updated, or already there. | Store `row`, the row as it now stands. The edit is done. |
| `conflict` | Nothing written: the strategy kept the database's row (`latest` found it later, or `create-only` found the row already there). | Replace the local copy with `current`. The app may show the user what they had. |
| `rejected` | The change can never apply as sent. `reason` says why. | Drop the edit and report it. See below. |
| `gone` | The row was deleted on the server. | Delete it locally. |

If the user edited the row again while the push was in flight, keep that newer local row and push it next time.

| `reason` | Usual cause in an app |
| --- | --- |
| `scope` | The row, a new row's scope columns, or a parent it points at are outside the token. Often a stale token after the user switched team or site. |
| `read-only` | The table is `writable: false`, the server runs in `pull` mode, or the push would change a column protected by a column-level grant (`detail` names it). The app should not offer editing there. |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null constraint, a value of the wrong type, or a business rule enforced by a trigger. `detail` has the database's message, which can be shown to the user. Fix the data and push again. |
| `excluded` | The app sent a column the server never syncs. |
| `malformed` | A bug: a key that is not a UUID, an unknown column, a missing field, binary that is not base64, a value of the wrong kind for the column (a boolean for a text column), or a `latest` row without a readable timestamp. |

Most rejections are permanent for the change as sent, but `constraint` can also come from the server's setup (a missing grant, a missing sequence permission). Keep the rejected values somewhere the user or a support tool can see them, rather than discarding them silently.

`rejected` and `conflict` are also logged on the server with the device id and reported to operators (see [Monitoring](deployment.md#monitoring)), so a bug that only shows on some devices is visible without asking users for logs.

## Errors

| Status | Meaning | What the device does |
| --- | --- | --- |
| `401` | Token missing, expired, or invalid. `detail` says which, including a scope claim the server's tables cannot match. | Refresh the token and retry. A scope problem is the issuer's to fix. |
| `409` `cursor-too-old` | On pull or check: the cursor expired, the server's journal was replaced, or the token's scope is not the one the cursor was issued for. Push never answers it: a push with an old cursor is decided as usual. | Clear the cursor and the local synced rows, keeping rows not yet sent, and pull: the next pull is a bootstrap. A bootstrap sends no deletes, so a synced row kept from before would stay even if it was deleted or left the scope meanwhile. Push the unsent rows as usual; a row deleted meanwhile comes back `gone` while the journal remembers its key. |
| `413` | Push body over 4 MB after decompression (`too-large`), or over 500 changes (`too-many`). Nothing was decided. | Send fewer changes per request. |
| `503` | The database is unreachable, or failed for a reason unrelated to the changes. No results; nothing in the request is final. | Keep the edits and send the same request again after `Retry-After` seconds. |
| network error | No response. | Retry later with backoff, with the same request. |

## Compression

Send `Accept-Encoding: zstd, gzip` if your HTTP stack can decode zstd, and `gzip` otherwise. Compress large pushes too, with `Content-Encoding: zstd` or `gzip`: after days offline the upload is the bigger direction. Most stacks already ask for gzip and decode it for you. Measured pages shrank 5x to 9x with zstd and somewhat less with gzip, depending on how much of each row is text rather than UUIDs and hashes. On a metered link that is the difference that matters. See [Compression](reference/api/pull.md#compression).

## Tokens and device id

- Use the JWT your app already gets from its auth provider. Since needs the issuer to put the scope claim in it, for example `"scope": ["team_id:red"]`. Ask for a fresh token before it expires; any request with an expired one gets `401`.
- **When the token's scope changes** (the user switches site or team), clear the cursor and the local synced data, and sync: the next pull is a bootstrap of the new scope. A cursor carries a fingerprint of the scope it was issued for, so one kept across the switch gets `409 cursor-too-old` rather than silently missing the new scope's rows.
- Send a `Since-Device` header with a random id the app generates on first launch and keeps. It only appears in the server's logs and operator reports, so a misbehaving device can be found. Do not use hardware ids. If your issuer can put a device claim in the token, configure `auth.deviceClaim` and the header is not needed.

## Checklist

- [ ] Every table the app writes has a UUID primary key, minted on the device for new rows.
- [ ] Pull pages and their cursor are applied in one local transaction.
- [ ] Every local write sets the timestamp column, from one helper, for `latest` tables.
- [ ] A push sends each row whole; a pull never overwrites a local row not yet acknowledged.
- [ ] A retry resends the same request; edits made meanwhile wait for the next push.
- [ ] Every push result status is handled: `applied`, `conflict` (replace the local copy with `current`), `rejected` and `gone`.
- [ ] `409` bootstraps without losing edits not yet sent.
- [ ] Deletes the user means are soft deletes; local removals are never pushed.
- [ ] The app sends `Since-Device`.
