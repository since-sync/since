# Client guide

How to write the sync side of an app against Since's HTTP API: the loop that keeps a device current, what a push must carry, and what to do with every answer the server can give. How the app stores rows and tracks its own edits is its own design; Since only sees the requests. The examples are TypeScript, but nothing here depends on a language or a storage engine.

Tracking edits for you (watching local tables, keeping the outbox, applying pages) is the job of the client SDK on the [roadmap](../design/roadmap.md). Over plain HTTP it is the app's.

A complete, runnable client is in [`examples/client`](../examples/client): [`since-client.ts`](../examples/client/since-client.ts) is a whole client in under 400 lines, keeping rows and staging in memory (`npm test` runs its staging tests), and [`demo.ts`](../examples/client/demo.ts) runs two devices that edit the same row against the server from [Getting started](getting-started.md). It is one way to meet the contract below, not a storage design to copy.

```sh
cd examples/client
SINCE_URL=http://localhost:8080 SINCE_JWT_SECRET=... node --experimental-strip-types demo.ts
```

It needs Node 22.6 or later and no `npm install`: the demo and the tests import nothing outside Node (`npm install` is only for `npm run check`, which type-checks with `tsc`). `SINCE_URL` is the server's address (it defaults to `http://localhost:8080`), and `SINCE_JWT_SECRET` is the secret the server was started with.

## What Since needs from the client

| | What | Comes from | Sent as |
| --- | --- | --- | --- |
| **cursor** | One opaque string for the whole database, kept per token scope | every pull | the next check and pull |
| **version** | Per synced row, as last received | every pull and push result | the row's push, as `version` |
| **rows** | Each row the user created or changed, whole, as the local store holds it | the app | `values` |
| **timestamp** | For a `latest` table, its timestamp column (`updated_at`), set by the app on every local write | the app | inside `values` |

That is all. The device keeps no "before" values and no list of edited columns for Since. Store the `version` of each row exactly as received (an opaque string, never compared by the device), and send it back when you push that row; a row created on the device and not yet acknowledged has none.

**Cursor storage.** Store the cursor exactly as the server gave it, per token scope, and send it back untouched. Never build, parse, compare or edit one: its form can change. Replace it only in the same local transaction that applies the page it came with (for a pull pass spread over several pages, the page that catches it up; see [Groups](#groups)), so a killed app never holds a cursor ahead of its rows. An empty string means "nothing yet" and starts a first sync.

**Set the timestamp in one place.** Since compares the timestamp a row carries and never sets it, so every local write must set it, for example through one helper that every create and edit goes through. A write that forgets it pushes an old timestamp and loses. Back-office writes to the database that should win over devices must update it too.

## The loop

```ts
async sync(): Promise<void> {
  await this.pushAll();
  await this.pullAll();
}
```

Always push first, then pull: a pull never overwrites a row with an edit not yet sent, and the pull collects the changes the push produced. Run `sync()` when the app starts, when it regains connectivity, after the user edits something (debounced), and on a timer while it is in the foreground. `check` is cheap, so polling every 15 to 60 seconds is fine.

## Pull

```ts
async pullAll(): Promise<void> {
  this.discardStaging(); // staging left by a crash or an interrupted pull; pullCursor = cursor
  if (this.cursor !== "") {
    const check = await this.request("GET", `/sync/check?cursor=${encodeURIComponent(this.cursor)}`);
    if (!check.hasChanges) return;
  }
  for (;;) {
    const { body: page, headers } = await this.requestWithHeaders("GET", `/sync/pull?cursor=${encodeURIComponent(this.pullCursor)}&limit=500`);
    if (page.changes.length === 0 && page.more) {
      // Waiting page. Retry-After is a response header, not a field of the body.
      const seconds = Number(headers.get("Retry-After")) || 2;
      await sleep(seconds * 1000);
      continue;
    }
    // Staged until caught up (openGroup false and more false); then staging,
    // the page and the cursor in one transaction. Past stagingLimit, applied
    // at each group close instead, with synced false until caught up.
    this.applyPage(page);
    if (!page.more) return;
  }
}
```

Apply what you pulled and store its cursor **in one local transaction** (staged pages with the page that catches the pass up; see [Groups](#groups)). If the app is killed halfway, neither the rows nor the cursor moved; the staged pages and their cursor are kept, and the pass continues from them. Applying a row twice is harmless. Send `Since-Protocol: 3` on every request. `limit` is optional: left out it defaults to the server's `pull.maxRows` (2000), a value from 1 to that is honoured, a larger one is capped without an error, and `0`, a negative or a non-integer value is `400`.

- **Defer foreign keys to the page's commit.** If your local schema enforces foreign keys, run the whole page with the checks deferred to the end of its transaction: in SQLite, `PRAGMA defer_foreign_keys = ON` at its start; in Room, `deferred = true` on each `@ForeignKey`. This is required: a page is complete as a whole, not row by row (a lookup row deleted in the same page as the rows that stopped referring to it, for example). See [Applying a page](reference/api/pull.md#applying-a-page).
- **`upsert`** is the row as it stands now. Store the row and its `version`. If the user has an edit to that row not yet acknowledged, keep the local row: the push sends it and the table's strategy decides.
- **`delete`** removes the row, and the local rows that reference it (its children) unless they have edits not yet sent. A row with an edit not yet sent is skipped: the next push decides it. A delete for a table the app does not have is ignored.
- **A waiting page** (`changes: []`, `more: true`, with a `Retry-After` response header) is not an error. Store nothing, wait that many seconds (read the header, not the body), and pull again with the same cursor. It can occur transiently, and empty, on a first sync too: an empty page with `more: true` is never "no data". An empty `more: true` page with no `Retry-After` header is not a wait: the pass is moving through entries that are not synced, so there is nothing to apply, so use the page's cursor for the next pull and pull again at once.
- **First sync.** A pull with an empty cursor is a first sync, and it ends with the page that has `more: false`. Do not use `bootstrap` for a progress state: the server sets it only while its own initial fill of `since_changes` is under way, so it is normally false throughout; use `synced` (see [Groups](#groups)). A row changed during the first sync may arrive twice; applying it again is harmless. A first sync sends no deletes for rows deleted before it began. See [First sync](reference/api/pull.md#first-sync).
- **Groups are whole at caught-up points.** A group (one source transaction's changes in the token's scope, such as a parent moved with all its children) may span pages. A client that stages as below never holds a child without its parent, and whenever it reports caught up (`synced`) it never holds a moved parent without all of its children. Only after the staging limit is passed may it briefly hold a parent with some of its children, and it converges by the head. A client that applies every page as it comes (before protocol 3) may hold a parent before all of its children have arrived between pages; it never holds a child without its parent, and when the pull ends (`more: false`) it holds the parent with all of its children.

### Groups

A page with `openGroup: true` ends inside a group. A page with `openGroup: true` and `more: false` is not caught up: keep pulling and do not apply (the same can be true of a waiting page, which repeats its cursor's `openGroup`). Since protocol 3 (every response carries `Since-Protocol: 3`), apply at caught-up points only:

- Put each page's changes in a staging table in the device database, not in the tables the app reads, and pull the next page with that page's cursor. Do not store that cursor as the stored cursor; a client may store it with the staging as a staged cursor (below). Keep staging across group closes.
- When a page arrives with `openGroup: false` and `more: false` (the pass is caught up: the end of the feed as the server reported it), in one local transaction with foreign keys deferred: apply the staged changes in order, then the page's, empty the staging table, and store the page's cursor. The stored cursor therefore only sits where the device has applied, and the app's tables only move to states the source held.
- Why not at each group close: the server keeps one entry per row, at the latest transaction that touched it. A later transaction that rewrites some children of a moved parent takes those children out of the earlier group, so the earlier group can close with the parent and only the untouched children. The whole set is only certain at the head.
- When the app starts, and whenever a pull loop was interrupted, continue from the staged cursor if the staging table kept one, otherwise empty the staging table and pull from the stored cursor. The pass is pulled again from there.
- Bound staging with a setting, `stagingLimit`, default 5,000,000 entries. It bounds a whole pass, not one group. This is part of the contract for any client that stages, not a feature of the example client. When staging would pass it, do not fail: for the rest of the pass apply staging each time a page closes its group (a group larger than the limit page by page; every page is consistent under deferred foreign keys), and store each cursor with its rows. The device may then briefly hold a parent with some of its children; it converges by the head. Lowering the limit gives up consistency, so do not lower the default to save disk (see [A long sync in the app](#a-long-sync-in-the-app)).
- Expose the state, because the app needs it. Any client must provide, under whatever names: **`synced`** (true only after an apply at a caught-up point; false while a pass is past its first page, and after a fallback until it catches up), a way to be told when it changes (the example client's `onSyncState` hook), and **`stagingOverflows`** (a counter of passes that outgrew `stagingLimit`, to read or report). Show a "syncing" state while `synced` is false, and make room on disk (or raise `stagingLimit`) if the counter grows.
- A pass that fits in one page arrives with `openGroup: false` and `more: false` and is applied exactly as before.

Staging costs disk and delays what the app sees. Since the limit bounds a whole pass, a device entering a scope stages its whole first sync, up to the limit, before any of it appears. How much disk that is depends on the size of the rows: about 280 MB was measured for about 1,000,000 entries of small rows, and wide rows cost proportionally more, so size it from your own rows. The disk is freed when the pass applies. A large group also costs round trips: a parent with 1,000,000 children at `limit=7` is about 150,000 pages; at `limit=500`, about 2,000. A server answers `openGroup` only from protocol 3; an older server never sends it, and the client then applies every page as it comes.

### Showing progress

On a first sync (an empty cursor) the first page may carry `totalPages`, an estimate of how many pages the whole pull takes, and `totalPagesCapped: true` when it means "at least". Count the pages you receive in this pass yourself; take the total only from that first page, never from later ones.

- Percentage = `pagesDone / pagesTotal`. If `pagesDone` passes the estimate, show `pagesTotal = pagesDone` (never over 100 percent).
- When the field is missing (an older server, a pass from a stored cursor, or the server could not count in time) or capped, show a spinner and a row counter instead of a percentage.
- Remember the page size can change between runs (the server's `pull.maxRows`, or your own `limit`), so do not carry a total across passes: start again at each pass, and after a 409.
- Never use it to decide completion: only `more: false` ends the pull. The example client exposes `progress` (`pagesDone`, `pagesTotal`, `capped`) and an `onProgress` hook.

### A long sync in the app

A first sync, or a move of a large parent, can take a while, and for all of it the app's tables still show the old state (or nothing). Build the screen around that:

- Show a "syncing" state while `synced` is false. A device that has never synced has nothing to show yet: say it is syncing, with whatever progress you track yourself (pages or entries received).
- Keep showing the last applied state. The tables only move when a pass applies, so what the app reads is always a state the source held; do not blank it while the next pass runs.
- Never treat an empty first sync as "no data". An empty result before `synced` is true means nothing has been applied yet (a waiting page can arrive empty and the pass can be many pages long). Only after an apply at a caught-up point, with `synced` true, does an empty table mean the user has no rows.
- Do not lower `stagingLimit` to save disk. Past the limit the client applies at each group close instead of at the head, so the app can briefly show partial, mixed-version data (a parent with some of its children), which is the consistency staging exists to prevent. Leave the 5,000,000 default, and give the device the disk it needs for its own row sizes.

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

Add `"version": "h:..."` when the device has one for the row, the value it last received from a pull or a push result; omit it for a row created on the device and not yet acknowledged. It is never compared, it only proves the row existed, so a row deleted on the server comes back `gone` instead of being inserted again. `base` and `prev` get `400`. A key the database does not hold is a new row; one it holds is decided by the table's strategy (see [Strategies](reference/api/push.md#strategies)).

Send values in the form pull delivered them. A row pulled and pushed back unchanged writes nothing: push converts what you send to the value the database would hold and compares it with the stored row, column by column, so an untouched value always matches.

**The rule: store every value you did not edit exactly as it arrived, and send it back verbatim.** Do not reformat a time, round a number, re-encode bytes or turn a string into a number on the way through local storage. The table below gives a storage type per platform that keeps each form intact.

### Wire forms by type

The first column names the Postgres type, the second the MongoDB type that travels the same way. A row with `none` in the second column has no MongoDB counterpart.

| Postgres type | MongoDB type | Arrives as | What you send back | Kotlin storage | Swift storage |
| --- | --- | --- | --- | --- | --- |
| `smallint`, `integer`, `bigint` | `int32`, `int64` | a JSON number, every digit: `9007199254740993` | a JSON number with no fraction (a number as a string is accepted too) | `Long` | `Int64` |
| `numeric`, `decimal` | `decimal128` | a JSON number with every digit and its scale: `123456789012345678.91`, `1.50` | a JSON number, or a number as a string; never through a binary float | `BigDecimal` (stored as `String` in SQLite) | `Decimal`, or `String` beyond 38 digits |
| `numeric` `NaN`, `Infinity`, `-Infinity` | `decimal128` `NaN`, `Infinity`, `-Infinity` | the string `"NaN"`, `"Infinity"`, `"-Infinity"` | the same string | `String` alongside the number, or `BigDecimal?` plus a flag | `String` alongside the number |
| `real`, `double precision` | `double` | a JSON number: `0.1`, `1e+15`, `4949593300000000`, `-230691010` | the same number, verbatim, never through a `Float` (a number as a string is accepted too) | `Double` | `Double` |
| `real`, `double precision` `NaN`, `Infinity`, `-Infinity` | `double` `NaN`, `Infinity`, `-Infinity` | the string `"NaN"`, `"Infinity"`, `"-Infinity"` | the same string (JSON has no such numbers) | `Double` (`Double.NaN`, `Double.POSITIVE_INFINITY`), mapped back to the string | `Double` (`.nan`, `.infinity`), mapped back to the string |
| `money` | none | text as the database prints it: `"$1,234.56"`, `"-$0.50"` | **only** the string pull delivered, unchanged | `String` | `String` |
| `boolean` | `bool` | `true`, `false` | `true` or `false` | `Boolean` | `Bool` |
| `text`, `varchar`, `char(n)` | `string` | a string; `char(n)` keeps its trailing spaces | a string | `String` | `String` |
| `uuid` | `binData` subtype 4 | lowercase, hyphenated: `"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"` | a UUID string (capitals and braces are accepted) | `String` or `UUID` | `UUID` or `String` |
| (no Postgres type) | `ObjectId` | 24 lowercase hex digits: `"650f1c2ab3c4d5e6f7a8b9c0"` | the 24 hex digits (capitals are accepted). The server writes an ObjectId when the field is declared `objectId` in the collection's validator, or already holds one | `String` | `String` |
| `bytea` | `binData`, other subtypes | standard base64: `"AN5c"` | standard base64 | `ByteArray` | `Data` |
| `date` | none (a BSON `date` is a time) | `"2026-10-20"` | `YYYY-MM-DD` | `LocalDate` | `String`, or `DateComponents` |
| `date` BC, after year 9999, `infinity`, `-infinity` | none | the database's text: `"0044-03-15 BC"`, `"10000-01-01"`, `"infinity"` | the same string | `String` | `String` |
| `timestamp with time zone` | `date`, to the millisecond | RFC 3339 in UTC with `Z`: `"2026-10-20T21:30:00.123456Z"` | any RFC 3339 time; the same instant at another offset is the same value | `Instant` | `Date` (keeps microseconds only approximately: store the string too if the column is compared) |
| `timestamp` (without time zone) | `date`, to the millisecond | RFC 3339 with `Z`: `"2026-10-20T14:30:00.123Z"`; the column has no zone, Since reads it as UTC | any RFC 3339 time | `Instant` (or `LocalDateTime` at UTC) | `Date` |
| `timestamp`, `timestamptz` `infinity`, `-infinity`, BC, after year 9999 | none | the string `"infinity"`, `"-infinity"`, or the database's text | the same string | `String` | `String` |
| `time`, `timetz` | none | text: `"10:30:00.5"`, `"10:30:00+05:30"` | the string | `String` (or `LocalTime` for `time`) | `String` |
| `interval` | none | text: `"1 day 02:03:04.5"` | the string | `String` | `String` |
| `json`, `jsonb` | embedded document, array | the JSON value itself; numbers inside exact | the JSON value | `String` holding the JSON, or a JSON tree with exact numbers | `Data` or `String` holding the JSON |
| arrays | array: arrives as a JSON array, not as text | the database's array literal as text: `"{a,\"b c\"}"`, not a JSON array | the same literal as a string | `String` | `String` |
| `oid` | none | text: `"16384"` | the string (a number is accepted) | `String` | `String` |
| enums, `inet`, `cidr`, ranges, geometric, `xml`, any other type | `regex`, JavaScript, internal `timestamp`, `minKey`, `maxKey`: the canonical Extended JSON text, as a string | the database's text: `"happy"`, `"10.0.0.1"`, `"[1,5)"` | the string; the database judges it | `String` | `String` |

Notes:

- **`timestamptz` is UTC with `Z`**, whatever zone the database or the user is in. Compare times as instants, not as text, and convert to local time only for display. Words such as `"yesterday"` are refused.
- **Infinite timestamps and dates** arrive as the strings `infinity` and `-infinity`. Model the column as "a time or one of these strings" rather than failing to parse the row.
- **`real` is stored as a 32-bit float**, so push stores the nearest one to what you send. Send back the number pull delivered, untouched, and nothing is written. A value you edit or compute may hold more precision than `real` keeps: push writes it and the database rounds it, and the row push returns (`RETURNING` hands back the stored text) carries the rounded value. Store what push returns, so your copy matches the database's and the next push of the row writes nothing.
- **`money` and `oid` round-trip only as the string pull delivered.** The device must never compose one (`"1234.56"` or a number for a money column): the text is the database's own money format (currency symbol, grouping), a number is refused as `malformed`, and a composed string is the database's to accept or refuse. If devices edit amounts, ask for the column to be `numeric`; `check-config` warns about money columns on writable tables.
- **NaN and the infinities** in a `numeric`, `real` or `double precision` column travel as the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, in both directions.
- **Large numbers.** Many JSON parsers (JavaScript's `JSON.parse` and `response.json()`, Python's `json` for decimals, Swift's `JSONSerialization`) round numbers beyond about 15 significant digits. Use a parser that keeps them exact (`json-bigint` or `lossless-json` in JavaScript, `json.loads(..., parse_float=Decimal)` in Python, `UseNumber` in Go, `kotlinx.serialization` with `JsonPrimitive.content` into `BigDecimal`, a custom decoder that reads the raw number text in Swift). A rounded value pushed back overwrites the exact one.
- **A JSON `null` and SQL `NULL` look the same.** In a `json` or `jsonb` column, the JSON value `null` and a SQL `NULL` both arrive as `null`, and both have the same row version. A device cannot tell them apart; pushing `null` back writes SQL `NULL` only if the column held something else.
- **Dates are calendar days.** Parsing `"2026-10-20"` with `new Date(...)` in JavaScript makes it midnight UTC, which a phone west of UTC shows as the day before; keep it as text or parse it as a local date. Push takes `YYYY-MM-DD` only: `toISOString()` of a local midnight is the day before in UTC, so a full timestamp is refused rather than stored a day off.
- **MongoDB.** The MongoDB column is the BSON type a value arrives from and, for pushed values, the type it is written as. See [the MongoDB connector](connectors/mongodb.md#types-and-versions) for how the server picks the type of a pushed value (the collection's validator first, then the type the field already has, then a default). Three differences matter to a client. **A missing field arrives as `null`:** a field the collection's validator declares but a document lacks, and a field present with the value `null`, look the same on the wire and have the same version, so a device cannot tell them apart. **Arrays and documents are JSON,** not Postgres array text. **int32 and int64 are one wire type:** both arrive as a JSON number, and the server writes a new number as int64 unless the validator or the stored value says otherwise.
- A value that cannot be one of the column's values (a number for a text column, a string that is no time for a timestamp) is rejected as `malformed`, and `detail` names the column, its type and the forms it accepts.

Only the columns whose values differ from the database's are written, and a row identical to the database's writes nothing.

Send at most 500 changes per request (more gets `413 too-many` with nothing decided), and do not send the next request until the results of the previous one are recorded. Results come back in the order the changes were sent.

**A retry is the same request.** When a push gets no response, send exactly the same body again: rows that already landed come back `applied` with nothing written. Edits the user made while it was in flight go in the next push, after the results arrive.

Order within a request does not matter: the server writes parent rows before the rows that reference them, for relations it knows: `scopeFk` and foreign keys the database declares. A relation enforced only in application code is unknown to Since, so for those tables send the parent first yourself. Across requests order always matters. When there are more than 500 changes to send, put a new row in the same request as the new rows that reference it, or in an earlier one.

## Every push result

| Status | What happened | What the device does |
| --- | --- | --- |
| `applied` | The row holds the device's values: inserted, updated, or already there. | Store `row`, the row as it now stands, and its `version`. The edit is done. |
| `conflict` | Nothing written: the strategy kept the database's row (`latest` found it later, or `create-only` found the row already there). | Replace the local copy with `current` and its `version`. The app may show the user what they had. |
| `rejected` | The change can never apply as sent. `reason` says why. | Drop the edit and report it. See below. |
| `gone` | The row was deleted on the server. | Delete it locally, clear its pending mark, and tell the app. |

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
| `409` `cursor-too-old` | On pull or check: the server cannot vouch for the cursor. `reason` is `purged`, `restored`, `scope` or `malformed`. Push never answers it. | Resync as described [below](#on-409). |
| `413` | Push body over 4 MB after decompression (`too-large`), or over 500 changes (`too-many`). Nothing was decided. | Send fewer changes per request. |
| `503` on push | The push was not decided; nothing was written and no result is final. `detail` is `contended` (the database aborted the push twice in a row), `locked` (a row stayed locked past the time limit), `busy` (the server is running as many pushes as it allows), or a message that the source database is unavailable. | Keep the edits and send the same request again after `Retry-After` seconds, with growing delays if it repeats. The same push is safe to repeat. See [push](reference/api/push.md#503). |
| `503` on pull or check | The database is unreachable. | Retry after `Retry-After` seconds, with backoff. |
| network error | No response. | Retry later with backoff, with the same request. |

### On 409

Whatever the `reason`, the device does the same; the reason is for logs and support:

1. Push every pending row, as in the loop above.
2. Mark every synced row (a column or a side table).
3. Pull from an empty cursor until `more` is false. Store each row received and unmark it; leave rows with edits not yet sent alone.
4. Delete every row still marked.

The app's data stays usable throughout. If the download is interrupted, the device resumes it with the cursor it has stored, and the sweep happens only once it completes. A first sync sends no deletes, which is why the sweep is needed.

The same rule covers rows that arrive in push results before a first sync has finished, for example a device that was reset and then pushed a new row. The first sync will not mention such a row if it was deleted before the sync began, so either hold new rows back until the first sync is done, or, when such a row is pushed during the sync, unmark it as its push result is stored so the sweep leaves it alone.

| `reason` | Why it happens | Note for the device |
| --- | --- | --- |
| `purged` | The device was offline longer than the retention period (90 days by default). | Expected for a long-idle device. Rows with unsent edits survive and are pushed first. |
| `restored` | The server rebuilt its change history (for example after a database restore) and the cursor is past the rebuilt range. This can arrive a second or two before the rebuild shows in the server logs. Dropping or renaming a collection does not produce it: that collection's history is rebuilt under the same generation and cursors stay valid. The usual cause is a database restore to a point before the cursor; on MongoDB it is also a resume token that no longer resumes. | The procedure is unchanged: download again. Rows the restore lost are swept in step 4. Edits not yet sent are pushed as usual. |
| `scope` | The token's scope differs from the cursor's, or the server's scope rules changed. | After a team or site switch, the old scope's rows are swept in step 4. Keep one cursor per scope. |
| `malformed` | The cursor cannot be read (damaged, or issued before this protocol). | Same procedure; it happens once after an upgrade. |

## Compression

Send `Accept-Encoding: zstd, gzip` if your HTTP stack can decode zstd, and `gzip` otherwise. Compress large pushes too, with `Content-Encoding: zstd` or `gzip`: after days offline the upload is the bigger direction. Most stacks already ask for gzip and decode it for you. Measured pages shrank 5x to 9x with zstd and somewhat less with gzip, depending on how much of each row is text rather than UUIDs and hashes. On a metered link that is the difference that matters. See [Compression](reference/api/pull.md#compression).

## Tokens and device id

- Use the JWT your app already gets from its auth provider. Since needs the issuer to put the scope claim in it, for example `"scope": ["team_id:red"]`. Ask for a fresh token before it expires; any request with an expired one gets `401`.
- **When the token's scope changes** (the user switches site or team), start with an empty cursor for the new scope. A cursor carries a fingerprint of the scope it was issued for, so one kept across the switch gets `409` with reason `scope` rather than silently missing the new scope's rows; the [409 procedure](#on-409) then resyncs.
- Send a `Since-Device` header with a random id the app generates on first launch and keeps. It only appears in the server's logs and operator reports, so a misbehaving device can be found. Do not use hardware ids. If your issuer can put a device claim in the token, configure `auth.deviceClaim` and the header is not needed.

## Checklist

- [ ] Every table the app writes has a UUID primary key, minted on the device for new rows.
- [ ] Pull pages and their cursor are applied in one local transaction, with foreign keys deferred to its commit.
- [ ] Pages go to staging until a page with `openGroup: false` and `more: false` applies the pass; staging and its cursor are kept across restarts and the pass resumes from them; the client has a staging limit (default 5,000,000, not lowered), falls back past it, and exposes `synced` and `stagingOverflows`; progress, if shown, counts pages itself and treats `totalPages` as an estimate only; the app shows a syncing state while `synced` is false and never reads an empty first sync as "no data".
- [ ] The cursor is stored as given, never parsed, and `version` is stored per row and sent back on push.
- [ ] Sync pushes first, then pulls.
- [ ] Every local write sets the timestamp column, from one helper, for `latest` tables.
- [ ] A push sends each row whole; a pull never overwrites a local row not yet acknowledged.
- [ ] A retry resends the same request; edits made meanwhile wait for the next push.
- [ ] Every push result status is handled: `applied`, `conflict` (replace the local copy with `current`), `rejected` and `gone`.
- [ ] `409` (any reason) runs the push, mark, pull, sweep procedure without losing edits not yet sent.
- [ ] `503` on push is retried with the same request after `Retry-After`.
- [ ] Deletes the user means are soft deletes; local removals are never pushed.
- [ ] The app sends `Since-Device`.
