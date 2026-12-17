# Client guide

How an app keeps a device current with Since, using the SDK's SQLite host: you open your SQLite file, construct the client, and read and write your tables with plain SQL. Saving pulled rows, noticing your writes, pushing them, conflicts, resync, retries and scheduling are the SDK's. This page covers what you write, what you will see, the rules that keep data intact, and the escape hatch for an app that stores rows somewhere other than SQLite.

The SDK is [`@since-sync/client`](https://github.com/since-sync/since-js) for React Native, Expo, the web and Node. A runnable two-device demo is in the client repository under `examples/node-demo`. If you write your own client over plain HTTP (Kotlin, Swift, anything else), the contract in [your own storage](#your-own-storage-the-hooks) and the [API reference](reference/api/) is what to meet; everything below that describes what the SDK does is what your client must do too.

## The three things you do

**1. Open your SQLite file, or attach to the one you already have.**

```ts
import { open } from "@op-engineering/op-sqlite";   // or expo-sqlite, or better-sqlite3 on Node
const db = open({ name: "app.db" });                // the handle your ORM already uses is fine
```

Pass the handle as `db` to share the connection your app and ORM already use. Or pass `sqlite: { path }` and the SDK opens the file itself (on Node with better-sqlite3; elsewhere give `sqlite.open`), turns on WAL with a busy timeout, closes it on `stop()`, and hands you the handle as `since.db`. Drivers were written against better-sqlite3 12, expo-sqlite 16 and op-sqlite 15.

**2. Construct the client.**

```ts
import NetInfo from "@react-native-community/netinfo";
import { AppState } from "react-native";
import { SinceClient, ReactNativeConnectivity } from "@since-sync/client";

const since = new SinceClient({
  baseUrl: "https://sync.example.com",
  db,
  token: (refresh) => auth.getToken(refresh),       // a fresh token when refresh is true
  connectivity: new ReactNativeConnectivity(NetInfo, AppState),
  onEvent,                                          // see the event switch below
});
await since.ready;   // rejects if an existing table cannot be used (see adopt mode)
```

In a browser use `new BrowserConnectivity()`; in Node or tests use `new ManualConnectivity()` and call `set({ online })` yourself, or leave `connectivity` out and the device counts as always online, unmetered and in the foreground.

**3. Read and write your tables with SQL.**

```ts
await db.execute("UPDATE tasks SET done = ?, updated_at = ? WHERE id = ?", [1, new Date().toISOString(), id]);
```

Triggers the SDK puts on each synced table record every INSERT and UPDATE, whichever tool made it, and the next push sends the row as it is then. With op-sqlite (its update hook) and expo-sqlite (pass `addDatabaseChangeListener` through `expoSqliteDriver(db, { addDatabaseChangeListener })` and open with `enableChangeListener: true`) pushes start on their own. With better-sqlite3, which has no change hook, call `since.notifyChanged()` after writing. It returns at once and never throws; the push goes out about two seconds later, and edits in a burst share one push.

**Set the timestamp in one place.** Since compares the timestamp a row carries and never sets it, so every local write must set it (`updated_at` on a `latest` table), for example through one helper that every create and edit goes through. A write that forgets it pushes an old timestamp and loses. Back-office writes to the database that should win over devices must update it too.

**Create** a row by minting its UUID on the device (as text; see [keys as text](#keys-are-text)). That key is the row's identity on every device and in your database, forever. Include the scope columns (`team_id`, `site_id`) in a new row; the server checks they match the token. Set the timestamp column.

**Edit** the row and set the timestamp column. Further edits before the push only change the row again; the push sends the row whole as it is then.

## What the SDK does for you

- Syncs at start, when the network comes back, when the app returns to the foreground, after `notifyChanged()`, and every `intervalSeconds` (default 10) while online and in the foreground. An interval tick is one small `check` request; it pulls only when the server has changes.
- Always pushes first, then pulls: a pull never overwrites a row with an edit not yet sent, and the pull collects the changes the push produced.
- Runs one sync at a time. Anything asked for during a sync runs once after it.
- Waits out server back-off (`Retry-After`) on every trigger, reconnect included, and retries a push that got no answer with the same request.
- Skips metered networks and low battery unless you set `syncOnMetered` or `syncOnLowBattery` (pass a `battery` function that returns true when low).
- Refreshes the token after a `401` by calling your `token` function with `refresh` true.
- Compresses: it asks for gzip and compresses large pushes (after days offline the upload is the bigger direction). Supply a `zstd` codec (for example from a WebAssembly build) to use zstd, which shrank measured pages 5x to 9x against 4.7x to 6x for gzip. On a metered link that is the difference that matters; see [Compression](reference/api/pull.md#compression). A client of your own sends `Accept-Encoding: zstd, gzip` if its HTTP stack can decode zstd and `gzip` otherwise, and compresses large pushes with `Content-Encoding: zstd` or `gzip`.
- Sends `Since-Protocol: 3` on every request.

Readable at any time: `since.synced`, `since.progress` (`{ page, totalPages }` during a first sync, else `null`), `since.stagingOverflows`, `since.online` and `since.lastError`.

Options: `autoSync` (default true; false means nothing runs until you call `syncOnce()`), `intervalSeconds`, `debounceMillis` (default 2000), `syncOnMetered`, `syncOnLowBattery`, `connectivity`, `battery`, `deviceId`, `tokenHasDevice`, `limit` (pull page size, default 500; a server caps it at its `pull.maxRows`, and `0` or a negative value is `400`), `stagingLimit` and `zstd`.

## The event switch

Everything that happens reaches `onEvent`. It is called on the sync path, so return quickly and do not start a sync from it.

```ts
function onEvent(e: SyncEvent) {
  switch (e.kind) {
    case "tables-changed":              // a pull or a push result wrote these tables
      liveQueries.refresh(e.tables);
      break;
    case "sync-state":                  // e.synced: caught up or not
      ui.setSynced(e.synced);
      break;
    case "progress":                    // first sync: e.page of about e.totalPages (0 when unknown)
      ui.setProgress(e.page, e.totalPages, e.capped);
      break;
    case "conflict":                    // the server kept its row; e.row is what the user had
      ui.showConflict(e.row);
      break;
    case "rejected":                    // e.reason: scope, read-only, constraint, excluded, malformed, parent-deleted
      ui.showRejected(e.row, e.reason, e.detail);
      break;
    case "gone":                        // the row was deleted on the server; the SDK removed it
      ui.showRemoved(e.row);
      break;
    case "auth-failed":                 // a refreshed token was refused too
      auth.signIn();
      break;
    case "push-refused":                // 403: the server is in pull mode
      ui.disableEditing(e.detail);
      break;
    case "push-too-large":              // one row is over the push size limit and was left out
      ui.showTooLarge(e.row);
      break;
    case "resync-required":             // a 409; the SDK is downloading again (e.reason, e.detail)
    case "staging-overflow":            // a pass outgrew stagingLimit (e.stagingOverflows)
    case "apply-failed":                // saving a page kept failing (e.detail, e.error)
    case "tier-refused":
    case "offline":                     // ten minutes in a cycle with no successful request
    case "error":
      log.warn(e.kind, e);
      break;
    // "sync-started", "sync-finished", "sync-skipped" (reason: offline, metered,
    // low-battery, not-before) and "connectivity-changed" are for status lines.
  }
}
```

## Tables the SDK keeps

One table per synced server table, named as on the server, the row key as primary key and one column per key the server sends. Columns have no declared type, so every value reads back as it arrived (`1.50` stays `1.50`, `true` stays `true`; booleans are stored as 1 and 0, nested values as JSON text, numbers a double cannot hold as their text). A column the server starts sending later is added; nothing is ever dropped or renamed. Keep app-only data in your own tables, joined by key.

`tables` (optional) gives the table order, parents first, and names existing tables to adopt at start so writes before the first pull are captured. Without it, tables are ordered as they first arrive, with local foreign keys moving parents first.

The SDK also keeps `since_state` (cursor, staging, resync flag), `since_staging`, `since_versions`, `since_marks`, `since_missing`, `since_tables`, `since_columns`, `since_changes_local` (your edits not yet pushed) and `since_rejected`: refused and conflicting edits, with your values (`row_values`) and the server's row (`server_row`), for the app to show. The SDK never removes entries from `since_rejected`; delete the ones the user has seen.

### Keys are text

Key columns hold the server's canonical key text, so your plain SQL must match and write keys as text (`WHERE id = '42'`, not `WHERE id = 42`). A numeric key you insert as a number is not found by the SDK. A UUID is its lowercase hyphenated text.

### Absent columns and server defaults

A row stored before a column existed reads NULL there, and `since_missing` notes that the server never sent it, so a push leaves the column out instead of sending NULL. The note goes once your UPDATE changes the value or a pull brings it. A local INSERT works the same way: columns it leaves NULL are pushed as absent, so the server's defaults apply (an `id`, a `created_at`, a `done` that defaults to false).

The one consequence: an explicit NULL on a brand-new row is not sent. A later UPDATE that changes the column sends it. An UPDATE that writes NULL over NULL changes nothing the trigger can see, so to send a NULL on purpose, set a value first.

### Using a table you already have (adopt mode)

If a table of the server's name already exists, the SDK uses it when its primary key is the row key and its columns can be completed by adding the missing ones. Its app-only columns (ones the server never sends) stay local and are never pushed. Otherwise it refuses, and `since.ready` (or, for a table first seen in a pull, the sync's `apply-failed` event) carries a message such as:

```
since: cannot use the existing table "tasks": its primary key is (uid) but the row key on the server is (id). Rename or drop it, or change it to match, then start again.
```

The part after the table name says what to change. The SDK refuses:

| The existing table | Message says |
| --- | --- |
| is a view | it is a view, and synced rows need a table |
| is a STRICT table | it is a STRICT table, which refuses values whose type differs from the declared one |
| has no primary key | its primary key must be the row key |
| has a different primary key | its primary key is (...) but the row key on the server is (...) |
| has `INTEGER PRIMARY KEY` | its key is INTEGER PRIMARY KEY, which SQLite fills in itself; keys must come from the server or be made by the app as text |
| uses `AUTOINCREMENT` | it uses AUTOINCREMENT, so its keys are assigned locally |
| has a CHECK constraint | it has a CHECK constraint, which could refuse a row the server sends |
| has a key column with `COLLATE NOCASE` or another collation than BINARY | keys must compare exactly (BINARY) |
| has a NOT NULL column without a default that the server does not send | its column is NOT NULL with no default, and the server does not send it |
| has a trigger of yours that rewrites rows of the same table | it would turn every pulled row into a local edit |
| had its row key change on the server | its row key was (...) and the server now sends (...) |

Server table or column names that start with `sqlite_` or `since_`, or that differ only in letter case, are refused too. Generated columns are left out of apply and capture. `WITHOUT ROWID` tables are fine, and your own `ON DELETE CASCADE` foreign keys are fine.

### The one migration rule

Your migrations must never change the columns of the synced tables or touch the `since_` tables; adding indexes on synced tables is fine. Do not let a migration tool manage `since_` tables (exclude them from its schema diff). If a copy-and-rename migration drops the SDK's triggers, the SDK puts them back at the start of the next sync.

### Sharing the connection

- **Inside your ORM's transaction.** When the SDK writes while your code has a transaction open on the shared handle, it uses a SAVEPOINT inside it, never BEGIN. Its writes then commit or roll back with yours.
- **A second connection** (a worker, another library) needs WAL mode and a `busy_timeout` on both, or writes will fail with "database is locked".
- **Foreign keys.** The SDK defers foreign key checks to the end of each of its transactions, which is required: a page is complete as a whole, not row by row (a lookup row deleted in the same page as the rows that stopped referring to it, for example). Tables the SDK creates have no foreign keys, so a pending child of a row the server deleted is pushed and comes back rejected. In an adopted table with a local foreign key, such a child is moved to `since_rejected` (reason `parent-deleted`) and deleted instead, and you get a `rejected` event.

## Deletes

**A delete for everyone is an edit:** set your soft-delete column (`deleted_at`, `is_deleted`) and let the app hide such rows. Removing a row from local storage is never sent. A local DELETE is only the device forgetting the row, it cancels an insert not yet pushed, and the next resync brings the row back if it is still in scope. See [Deletes](concepts.md#deletes).

When the database deletes a row, the device receives a `delete` and the SDK removes the row and the local rows that reference it, unless they have edits not yet sent (a row with an edit not yet sent is skipped: the next push decides it). A push of a row deleted on the server comes back `gone`: the SDK deletes it locally, clears its pending mark and sends a `gone` event.

## What a push can answer

Each created or edited row becomes one change, the row whole, with the `version` last received for it (the SDK keeps it; a row created on the device and not yet acknowledged has none). The server decides per row, and the SDK acts on the answer:

| Status | What happened | What the SDK does | What the app does |
| --- | --- | --- | --- |
| `applied` | The row holds the device's values: inserted, updated, or already there. | Stores `row`, the row as it now stands, and its `version`; the edit is done. | Nothing. |
| `conflict` | Nothing written: the strategy kept the database's row (`latest` found it later, or `create-only` found the row already there). | Replaces the local copy with `current` and its `version`; records your values in `since_rejected`; sends a `conflict` event. | May show the user what they had. |
| `rejected` | The change can never apply as sent. `reason` says why. | Records the values in `since_rejected`, restores the last received row (or deletes the row if there is none), sends a `rejected` event. | Drops the edit and reports it. |
| `gone` | The row was deleted on the server. | Deletes it locally, clears its pending mark, sends a `gone` event. | Tells the user, if it matters. |

If the user edited the row again while the push was in flight, the SDK keeps that newer local row and pushes it next time.

| `reason` | Usual cause in an app |
| --- | --- |
| `scope` | The row, a new row's scope columns, or a parent it points at are outside the token. Often a stale token after the user switched team or site. |
| `read-only` | The table is `writable: false`, the server runs in `pull` mode, or the push would change a column protected by a column-level grant (`detail` names it). The app should not offer editing there. |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null constraint, a value of the wrong type, or a business rule enforced by a trigger. `detail` has the database's message, which can be shown to the user. Fix the data and push again. |
| `excluded` | The app sent a column the server never syncs. |
| `parent-deleted` | The row points at a parent that was deleted on the server. The app drops the child or attaches it to another parent. |
| `malformed` | A bug: a key that is not a UUID, an unknown column, a missing field, binary that is not base64, a value of the wrong kind for the column (a boolean for a text column), or a `latest` row without a readable timestamp. |

Most rejections are permanent for the change as sent, but `constraint` can also come from the server's setup (a missing grant, a missing sequence permission). Keep the rejected values somewhere the user or a support tool can see them rather than discarding them silently; `since_rejected` is that place.

`rejected` and `conflict` are also logged on the server with the device id and reported to operators (see [Monitoring](deployment.md#monitoring)), so a bug that only shows on some devices is visible without asking users for logs.

A push carries at most 500 changes (more gets `413 too-many` with nothing decided) and the SDK does not send the next request until the results of the previous one are recorded. Results come back in the order the changes were sent. A retry is the same request: when a push gets no response, the SDK sends exactly the same body again, and rows that already landed come back `applied` with nothing written.

Order within a request does not matter: the server writes parent rows before the rows that reference them, for relations it knows (`scopeFk` and foreign keys the database declares). A relation enforced only in application code is unknown to Since, so for those tables list the parent first in `tables`. Across requests order always matters; the SDK sorts each page parents first and puts a new row in the same request as the new rows that reference it when it can.

## Values and wire forms

**The rule: store every value you did not edit exactly as it arrived, and send it back verbatim.** Do not reformat a time, round a number, re-encode bytes or turn a string into a number on the way through local storage. A row pulled and pushed back unchanged writes nothing: push converts what you send to the value the database would hold and compares it with the stored row, column by column, so an untouched value always matches. The SDK's SQLite host keeps this rule for you (columns have no type, and the wire type of each column is remembered), so it matters most for the values *you* write and for the hooks path. The table gives a storage type per platform that keeps each form intact.

### Wire forms by type

The first column names the Postgres type, the second the MongoDB type that travels the same way. A row with `none` in the second column has no MongoDB counterpart.

| Postgres type | MongoDB type | Arrives as | What you send back | Kotlin storage | Swift storage |
| --- | --- | --- | --- | --- | --- |
| `smallint`, `integer`, `bigint` | `int32`, `int64` | a JSON number, every digit: `9007199254740993` | a JSON number with no fraction (a number as a string is accepted too) | `Long` | `Int64` |
| `numeric`, `decimal` | `decimal128` | a JSON number with every digit and its scale: `123456789012345678.91`, `1.50` | a JSON number, or a number as a string; never through a binary float | `BigDecimal` (stored as `String` in SQLite) | `Decimal`, or `String` beyond 38 digits |
| `numeric` `NaN`, `Infinity`, `-Infinity` | `decimal128` `NaN`, `Infinity`, `-Infinity` | the string `"NaN"`, `"Infinity"`, `"-Infinity"` | the same string | `String` alongside the number, or `BigDecimal?` plus a flag | `String` alongside the number |
| `real`, `double precision` | `double` | a JSON number: `0.1`, `1e+15`, `4949593300000000`, `-230691010` | the same number, verbatim, never through a `Float` (a number as a string is accepted too) | `Double` | `Double` |
| `real`, `double precision` `NaN`, `Infinity`, `-Infinity` | `double` `NaN`, `Infinity`, `-Infinity` | the string `"NaN"`, `"Infinity"`, `"-Infinity"` | the same string (JSON has no such numbers) | `Double` (`Double.NaN`, `Double.POSITIVE_INFINITY`), mapped back to the string | `Double` (`.nan`, `.infinity`), mapped back to the string |
| `money` (Postgres; SQL Server `money` and `smallmoney` travel as `numeric`, with four fractional digits: `1234.5600`) | none | text as the database prints it: `"$1,234.56"`, `"-$0.50"` | **only** the string pull delivered, unchanged | `String` | `String` |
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


## A long sync in the app

A first sync, or a move of a large parent, can take a while, and for all of it the app's tables still show the old state (or nothing), because the SDK applies a pass at a caught-up point only (see [how a pass is applied](#how-a-pass-is-applied)). Build the screen around that:

- Show a "syncing" state while `since.synced` is false. A device that has never synced has nothing to show yet: say it is syncing, with the progress you have.
- Keep showing the last applied state. The tables only move when a pass applies, so what the app reads is always a state the source held; do not blank it while the next pass runs.
- Never treat an empty first sync as "no data". An empty result before `synced` is true means nothing has been applied yet (a waiting page can arrive empty and the pass can be many pages long). Only after an apply at a caught-up point, with `synced` true, does an empty table mean the user has no rows.
- A first sync is a pull with an empty cursor and ends with the page that has `more: false`. A row changed during it may arrive twice, and applying it again is harmless. A first sync sends no deletes for rows deleted before it began. See [First sync](reference/api/pull.md#first-sync).
- Do not lower `stagingLimit` to save disk. Past the limit the SDK applies at each group close instead of at the head, so the app can briefly show partial, mixed-version data (a parent with some of its children), which is the consistency staging exists to prevent. Leave the 5,000,000 default, and give the device the disk it needs for its own row sizes. Watch `since.stagingOverflows` (or the `staging-overflow` event) and make room on disk if it grows.

### Showing progress

On a first sync (an empty cursor) the first page may carry `totalPages`, an estimate of how many pages the whole pull takes, and `totalPagesCapped: true` when it means "at least". The SDK counts the pages it receives and reports them in the `progress` event and `since.progress`; it takes the total only from that first page.

- Percentage = `page / totalPages`. If `page` passes the estimate, show `totalPages = page` (never over 100 percent).
- When `totalPages` is 0 (an older server, a pass from a stored cursor, or the server could not count in time) or `capped` is true, show a spinner and a row counter instead of a percentage.
- The page size can change between runs (the server's `pull.maxRows`, or your own `limit`), so do not carry a total across passes: start again at each pass, and after a 409.
- Never use it to decide completion: only `more: false` ends the pull, and the SDK handles that.
- Do not use `bootstrap` as a progress state. The server sets it only while its own initial fill of `since_changes` is under way, so it is normally false throughout; use `synced`.

## When the server says 409

Check and pull answer `409 cursor-too-old` when the server cannot vouch for the cursor (push never does). Whatever the `reason`, the SDK does the same, and sends a `resync-required` event with it:

1. Push every pending row, as in the loop above.
2. Mark every synced row (a table in the SDK, `since_marks`).
3. Pull from an empty cursor until `more` is false. Store each row received and unmark it; leave rows with edits not yet sent alone.
4. Delete every row still marked.

The app's data stays usable throughout. If the download is interrupted, the SDK resumes it with the cursor it has stored (the resync flag is stored too), and the sweep happens only once it completes. A first sync sends no deletes, which is why the sweep is needed.

The same rule covers rows that arrive in push results before a first sync has finished, for example a device that was reset and then pushed a new row. The first sync will not mention such a row if it was deleted before the sync began, so a row confirmed by a push result during a resync is unmarked as its result is stored, and the sweep leaves it alone. A hooks host must do the same.

| `reason` | Why it happens | Note for the device |
| --- | --- | --- |
| `purged` | The device was offline longer than the retention period (90 days by default). | Expected for a long-idle device. Rows with unsent edits survive and are pushed first. |
| `restored` | The server rebuilt its change history (for example after a database restore) and the cursor is past the rebuilt range. This can arrive a second or two before the rebuild shows in the server logs. Dropping or renaming a collection does not produce it: that collection's history is rebuilt under the same generation and cursors stay valid. The usual cause is a database restore to a point before the cursor; on MongoDB it is also a resume token that no longer resumes. | The procedure is unchanged: download again. Rows the restore lost are swept in step 4. Edits not yet sent are pushed as usual. |
| `scope` | The token's scope differs from the cursor's, or the server's scope rules changed. | After a team or site switch, the old scope's rows are swept in step 4. Keep one cursor per scope. |
| `malformed` | The cursor cannot be read (damaged, or issued before this protocol). | Same procedure; it happens once after an upgrade. |

## Other answers

| Status | Meaning | What the SDK does |
| --- | --- | --- |
| `401` | Token missing, expired, or invalid. `detail` says which, including a scope claim the server's tables cannot match. | Calls your `token(refresh = true)` and retries. If the new token is refused too, sends `auth-failed`. A scope problem is the issuer's to fix. |
| `403` on push | The server runs in `pull` mode. | Sends `push-refused` and goes on to pull. |
| `409` `cursor-too-old` | See above. | Resyncs. |
| `413` | Push body over 4 MB after decompression (`too-large`), or over 500 changes (`too-many`). Nothing was decided. | Splits the push; a single row over the limit is left out and reported as `push-too-large`. |
| `503` on push | The push was not decided; nothing was written and no result is final. `detail` is `contended` (the database aborted the push twice in a row), `locked` (a row stayed locked past the time limit), `busy` (the server is running as many pushes as it allows), or a message that the source database is unavailable. | Keeps the edits and sends the same request again after `Retry-After` seconds, with growing delays if it repeats. See [push](reference/api/push.md#503). |
| `503` on pull or check | The database is unreachable. | Retries after `Retry-After` seconds, with backoff. |
| network error | No response. | Retries later with backoff, with the same request. After ten minutes with no successful request in a cycle it sends `offline`. |

## What the app still decides

**Tokens.** Use the JWT your app already gets from its auth provider; your `token` function returns it. Since needs the issuer to put the scope claim in it, for example `"scope": ["team_id:red"]`. Return a cached token until it nears expiry, and a fresh one when `refresh` is true: any request with an expired token gets `401`.

**Switching scope.** When the token's scope changes (the user switches site or team), the cursor no longer matches: a cursor carries a fingerprint of the scope it was issued for, so one kept across the switch gets `409` with reason `scope` rather than silently missing the new scope's rows, and the SDK resyncs as above. Run one sync with the old token first (`await since.syncOnce()`), so pending rows of the old scope are pushed under the scope that can accept them, then return the new token from your `token` function. Keep one cursor per scope: one SQLite file per scope does this, and it avoids downloading again when the user switches back.

**Device id.** Pass `deviceId`, a random id the app generates on first launch and keeps. It is sent as `Since-Device` and only appears in the server's logs and operator reports, so a misbehaving device can be found. Do not use hardware ids. If your issuer can put a device claim in the token, configure `auth.deviceClaim` on the server, set `tokenHasDevice: true`, and the header is not sent.

**Background work.** The SDK registers no background task. To sync in the background, call `since.syncOnce(signal)` from your WorkManager or BGTaskScheduler task, with an `AbortSignal` that fires at the task's deadline. Call `since.stop()` when you are done with the client.

**What to show and when.** Which events reach the user, whether to offer editing when the server is read-only, whether to sync on metered networks or low battery, and what to do with rows in `since_rejected`.

## Your own storage (the hooks)

Without `db` or `sqlite` you give all six hooks yourself, and the SDK keeps the network, the order of operations and the schedule. With `db` or `sqlite`, any hook in `host` overrides the SQLite host's (for example to wrap `apply`). The specification is [section 2 of the client core design](design/client-core.md#2-the-hooks).

### Your three obligations

1. **Save what the SDK hands you.** Implement `load` (return the stored cursor and flags) and `apply` (write a batch of pulled changes and the cursor in one transaction).
2. **Hand over what to send.** Implement `pending` (return rows edited locally and not yet pushed) and `settle` (record the server's answer for each row). Rows stay in your storage until `pending` collects them; you never push anything yourself.
3. **Call `notifyChanged()` after you save a local edit.** If the device is offline, on a metered network, low on battery or in the middle of a sync, the SDK remembers that a push is owed and sends it with the next sync. Nothing is lost if the app is killed first: the first sync after start always pushes.

Also give a `token` hook and an `event` function, which receives everything that happens.

### The four storage rules

**Rule 1: apply a page and store the cursor in one transaction.** On `apply` kind `commit`, in one local transaction, with foreign key checks deferred to its commit (SQLite: `PRAGMA defer_foreign_keys = ON`; Room: `deferred = true` on each `@ForeignKey`): take the staged entries in the order they were staged, then `changes`; for each, an `upsert` stores the row and its `version` (if the row is pending, skip it), and a `delete` removes the row and the local rows that reference it unless they are pending (a delete of a row or table you do not have is not an error); then empty staging, and store `cursor`. Applying a row twice is harmless, and a `commit` can be delivered twice with the same contents. Store the cursor exactly as the server gave it, never parse, compare or edit one; an empty string means "nothing yet" and starts a first sync. A pending row that still references a row the batch deletes cannot stay: move its values to your rejected list with reason `parent-deleted`, delete it with the parent in the same transaction, and return it from `apply`. Kind `stage` appends `changes` to staging, all or nothing, and stores `cursor` as the staged cursor in the same transaction, invisible to the app; `discard` empties staging; `begin-resync` is rule 4.

**Rule 2: report local changes for push.** `pending` returns rows created or edited and not yet decided by a push result, each row whole as stored, with the version last received (empty for a row never acknowledged) and a `rev` that changes on every edit. Store each row's `version` exactly as received and never compare it.

**Rule 3: suppress echoes.** Rows written by `apply` (a pull) or by `settle` (a push result) are not local changes: they must not become pending. A host that marks pending rows in its own edit helper meets this for free; a host that captures changes with triggers must switch capture off, or tag the writes, inside those two hooks.

**Rule 4: on resync, mark everything, pull from scratch, delete what was not touched, keep pending local edits.** On `begin-resync`, in one transaction, mark every synced row, set the stored cursor to empty, set the resync flag, and empty staging. Unmark every row stored while the flag is set (including rows from push results). On a commit with `sweep`, delete every row still marked that is not pending, clear the marks and clear the flag.

`settle` records one push response in one local transaction. Compare the `rev` it carries with the row's current one: if they match, the edit is done; if the row was edited again in flight, store the version only and keep the row pending.

| Status | `rev` unchanged | `rev` changed (edited in flight) |
| --- | --- | --- |
| `applied` | Store `row` and `version`; clear pending | Store `version` only; the row stays pending |
| `conflict` | Store `row` (the database's `current`) and `version`; clear pending | Store `version` only; stays pending |
| `gone` | Delete the row (and its non-pending children); clear pending | Same: the row no longer exists on the server |
| `rejected` | Keep the sent values in a rejected list the app can show; restore the last received row (delete it if there is none); clear pending | Keep the sent values in the rejected list; the newer edit stays pending |

### How a pass is applied

A group is one source transaction's changes in the token's scope, such as a parent moved with all its children. A page can end inside a group (`openGroup: true`), and a page with `openGroup: true` and `more: false` is not caught up. Since protocol 3 the core applies at caught-up points only:

- It puts each page's changes in staging (`apply` kind `stage`), not in the tables the app reads, and pulls the next page with that page's cursor. It stores that cursor as the staged cursor, not as the stored cursor.
- When a page arrives with `openGroup: false` and `more: false` (caught up), it sends one `commit` with `staged: true`: staged changes in order, then the page's, staging emptied, the page's cursor stored. The stored cursor only sits where the device has applied, and the app's tables only move to states the source held.
- Why not at each group close: the server keeps one entry per row, at the latest transaction that touched it. A later transaction that rewrites some children of a moved parent takes those children out of the earlier group, so the earlier group can close with the parent and only the untouched children. The whole set is only certain at the head.
- When the app starts, and whenever a pass was interrupted, the core continues from the staged cursor if `load` reports one, otherwise it sends `discard` and pulls from the stored cursor. Both are correct; the first is faster.
- Staging is bounded by `stagingLimit` (default 5,000,000 entries, for a whole pass). Past it the core does not fail: for the rest of the pass it commits at each group close, with `synced` false until it catches up, and counts the fallback in `stagingOverflows`. A device may then briefly hold a parent with some of its children; it never holds a child without its parent, and converges by the head.
- Staging costs disk and delays what the app sees: a device entering a scope stages its whole first sync, up to the limit, before any of it appears. About 280 MB was measured for about 1,000,000 entries of small rows; wide rows cost proportionally more, so size it from your own rows. The disk is freed when the pass applies. A large group also costs round trips: a parent with 1,000,000 children at `limit=7` is about 150,000 pages; at `limit=500`, about 2,000.
- A pass that fits in one page arrives with `openGroup: false` and `more: false` and is applied exactly as before. A client from before protocol 3 applies every page as it comes and may hold a parent before all of its children have arrived; it never holds a child without its parent.
- A waiting page (`changes: []`, `more: true`, a `Retry-After` header) is not an error: the core stores nothing, waits that many seconds and pulls again with the same cursor. An empty `more: true` page with no `Retry-After` is not a wait: the pass is moving through entries that are not synced, so the core pulls again at once with its cursor.

### The outbox example

A complete host over in-memory rows and an outbox, written against the four rules. A real host does the same writes inside one database transaction per call.

```ts
import { SinceClient, type Batch, type Change, type Host, type Local, type Outcome,
         type PendingPage, type Row, type State, type SyncEvent } from "@since-sync/client";

interface Stored { row: Row; version: string }

class TaskStore implements Host {
  state: State = { cursor: "", resyncing: false, staged: "", stagedCount: 0 };
  staging: Change[] = [];
  rows = new Map<string, Stored>();                          // what the app reads
  server = new Map<string, Stored>();                        // each row as the server last sent it
  outbox = new Map<string, { seq: number; local: Local }>(); // edited, not yet decided
  marked = new Set<string>();                                // not seen again since a resync began
  rejected: { row: Local; reason: string; detail: string }[] = [];
  seq = 0;

  getToken: () => string;
  constructor(getToken: () => string) { this.getToken = getToken; }
  token = async () => this.getToken();
  load = async (): Promise<State> => ({ ...this.state });
  event(e: SyncEvent): void { /* the event switch above */ }

  // Rule 1: a page and its cursor land together. Rule 4: a resync marks, then sweeps.
  async apply(_signal: AbortSignal, b: Batch): Promise<Local[]> {
    const clearStaging = () => { this.staging = []; this.state.staged = ""; this.state.stagedCount = 0; };
    if (b.kind === "discard") clearStaging();
    else if (b.kind === "stage") {
      this.staging.push(...b.changes);
      this.state.staged = b.cursor;
      this.state.stagedCount = this.staging.length;
    } else if (b.kind === "begin-resync") {
      clearStaging();
      this.state.cursor = "";
      this.state.resyncing = true;
      this.marked = new Set(this.rows.keys());
    } else {                                                 // commit
      for (const c of b.staged ? [...this.staging, ...b.changes] : b.changes) {
        const id = c.key.id;
        this.marked.delete(id);
        if (this.outbox.has(id)) continue;                   // a pending row is never overwritten or deleted
        if (c.op === "delete") { this.rows.delete(id); this.server.delete(id); }
        else { const s = { row: c.row!, version: c.version! }; this.rows.set(id, s); this.server.set(id, s); }
      }
      clearStaging();
      this.state.cursor = b.cursor;
      if (b.sweep) {
        for (const id of this.marked) if (!this.outbox.has(id)) { this.rows.delete(id); this.server.delete(id); }
        this.marked.clear();
        this.state.resyncing = false;
      }
    }
    return []; // pending children of deleted parents would be returned here; this schema has no foreign keys
  }

  // Rule 2: the app's own save() fills the outbox. apply and settle never do (rule 3).
  save(table: string, id: string, values: Row): void {
    const version = this.rows.get(id)?.version ?? "";
    this.rows.set(id, { row: values, version });
    const rev = String(++this.seq);
    this.outbox.set(id, { seq: this.seq, local: { table, key: { id }, values, version, rev } });
  }

  async pending(_signal: AbortSignal, after: string, max: number): Promise<PendingPage> {
    const rows = [...this.outbox.values()].filter((e) => e.seq > Number(after || 0))
      .sort((a, b) => a.seq - b.seq).slice(0, max);
    return { rows: rows.map((e) => e.local), next: rows.length ? String(rows[rows.length - 1].seq) : "" };
  }

  async settle(_signal: AbortSignal, outcomes: Outcome[]): Promise<void> {
    for (const o of outcomes) {
      const id = o.sent.key.id;
      const e = this.outbox.get(id);
      const editedSince = e !== undefined && e.local.rev !== o.sent.rev; // changed while the push was in flight
      if (!editedSince) this.outbox.delete(id);
      if (o.status === "applied" || o.status === "conflict") {
        const s = { row: o.row!, version: o.version };
        this.server.set(id, s);
        if (editedSince) this.rows.get(id)!.version = o.version; // keep the newer local row
        else this.rows.set(id, s);
      } else if (o.status === "gone") {
        this.outbox.delete(id); this.rows.delete(id); this.server.delete(id);
      } else {                                               // rejected: keep it where the user can see it
        this.rejected.push({ row: o.sent, reason: o.reason, detail: o.detail });
        if (!editedSince) { const s = this.server.get(id); if (s) this.rows.set(id, s); else this.rows.delete(id); }
      }
    }
  }
}

const store = new TaskStore(() => auth.token());
const since = new SinceClient({ baseUrl: "https://sync.example.com", host: store });

store.save("tasks", id, { id, team_id: "red", title: "Buy milk", done: true, updated_at: new Date().toISOString() });
since.notifyChanged();                                       // obligation 3
```

## Checklist

- [ ] The app opens or attaches its SQLite file and constructs the client; `since.ready` is awaited and its failure is shown to the developer.
- [ ] Every table the app writes has a UUID primary key, minted on the device for new rows, and the app's SQL reads and writes keys as text.
- [ ] Every local write sets the timestamp column, from one helper, for `latest` tables.
- [ ] With better-sqlite3 (no change hook), `notifyChanged()` is called after local writes.
- [ ] Migrations never change the synced tables' columns or touch the `since_` tables.
- [ ] Deletes the user means are soft deletes; local removals are never expected to reach the server.
- [ ] `onEvent` handles `conflict`, `rejected`, `gone`, `auth-failed` and `push-refused`, and rows in `since_rejected` are shown, not lost.
- [ ] The app shows a syncing state while `since.synced` is false and never reads an empty first sync as "no data"; progress, if shown, treats `totalPages` as an estimate only.
- [ ] `stagingLimit` is not lowered, and a growing `stagingOverflows` is acted on.
- [ ] Values the user did not edit are never reformatted; large numbers are read with a parser that keeps every digit.
- [ ] Tokens: `token(refresh)` returns a fresh token when asked; on a scope switch, one sync runs with the old token first.
- [ ] The app passes a `deviceId` (or the issuer's device claim is configured).
- [ ] Background syncing, if wanted, calls `syncOnce(signal)` from the platform's task.
- [ ] A hooks host stores a pull page and its cursor in one transaction with foreign keys deferred, never overwrites a pending row from a pull, keeps staging and its cursor across restarts, stores the cursor as given and each row's `version` as received, settles every push status, and on a 409 runs push, mark, pull, sweep without losing edits not yet sent.
