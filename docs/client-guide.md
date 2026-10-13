# Client guide

How to write the sync side of an app against Since: what to store on the device, the loop that keeps it current, and what to do with every answer the server can give. The examples are TypeScript, but nothing here depends on a language or a storage engine.

A complete, runnable client is in [`examples/client`](../examples/client): [`since-client.ts`](../examples/client/since-client.ts) is the whole client in under 300 lines, and [`demo.ts`](../examples/client/demo.ts) runs two devices that edit the same row against the server from [Getting started](getting-started.md):

```sh
cd examples/client
npm install
SINCE_JWT_SECRET=... node --experimental-strip-types demo.ts
```

## What the device stores

Three things per synced row, plus one cursor for the whole database:

| | What | Comes from | Used for |
| --- | --- | --- | --- |
| **server** | The row as the server last sent it, and its `version` | pull, and push results | What the app shows, under any local edits |
| **base** | A copy of *server* taken when the user first edits the row | the device | `base` and `prev` on push |
| **pending** | Columns edited on the device, not yet acknowledged | the app | `values` on push |
| **cursor** | One string | every pull | The next pull and every push |

The row the app shows is *server* with *pending* on top.

The version is not optional. A change without `base` is a create; a change with one is an edit. A device that does not keep versions can create rows, but every edit to an existing row comes back `conflict`.

*Base* is kept apart from *server* on purpose. While an edit is pending, pulls keep updating *server* so the user sees everyone else's changes, but *base* stays frozen at the version the user actually edited. If the device sent the newer version instead, the server would conclude the device had seen a value it never saw, and the device's edit would silently win over a change made in between. With the frozen base, the server sees that both sides changed the row and applies your conflict rules.

In SQLite, one way to hold this is the app's own table plus one bookkeeping table:

```sql
CREATE TABLE tasks (                 -- the app's table, what the UI reads
  id TEXT PRIMARY KEY, team_id TEXT, title TEXT, done INTEGER, notes TEXT, updated_at TEXT
);
CREATE TABLE sync_rows (
  tbl          TEXT NOT NULL,
  id           TEXT NOT NULL,
  version      TEXT,                 -- server version, NULL for a row never acknowledged
  server_json  TEXT,                 -- server values
  base_version TEXT,                 -- frozen while edits are pending
  base_json    TEXT,
  pending_json TEXT,                 -- edited columns, NULL when clean
  PRIMARY KEY (tbl, id)
);
CREATE TABLE sync_state (cursor TEXT NOT NULL);
```

When a pull or a push result changes *server*, write the app table as *server* with *pending* applied. How you lay this out is your design; Since only needs the values back on push.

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

```ts
private applyPage(page: PullPage): void {
  for (const c of page.changes) {
    const id = rowId(c.table, c.key);
    if (c.op === "delete") {
      this.rows.delete(id);
      continue;
    }
    const e = this.rows.get(id) ?? { table: c.table, key: c.key };
    e.server = { version: c.version!, values: c.row! };
    this.rows.set(id, e);
  }
  this.cursor = page.cursor;
}
```

- **`upsert`** replaces *server*. Pending edits stay and still show on top.
- Pages arrive in an order that applies under foreign keys (deletes children first, upserts parents first), so a local schema that enforces them needs no deferral. See [Apply order](reference/api/pull.md#apply-order).
- **`delete`** removes the row and any pending edit for it. The row is gone on the server, and a push of it would come back `gone` anyway.
- **`bootstrap: true`** pages are a snapshot. A device can show a progress state until a page arrives with `more: false`.

## Create, edit, delete

**Create** a row by minting its UUID on the device. That key is the row's identity on every device and in your database, forever.

```ts
create(table: string, keyColumn: string, values: Values): string {
  const id = crypto.randomUUID();
  const key = { [keyColumn]: id };
  this.rows.set(rowId(table, key), { table, key, pending: { ...values, [keyColumn]: id } });
  return id;
}
```

Include the scope columns (`team_id` here) in a new row. The server checks they match the token.

**Edit** records only the columns the user changed, and freezes *base* on the first edit:

```ts
edit(table: string, key: Key, values: Values): void {
  const e = this.rows.get(rowId(table, key))!;
  if (!e.pending) e.base = e.server;
  e.pending = { ...e.pending, ...values };
}
```

**Delete** for everyone is an edit: set your soft-delete column (`deleted_at`, `is_deleted`) and let the app hide such rows. Removing a row from local storage is never sent; it is only the device forgetting a row, and the next bootstrap brings it back if it is still in scope. See [Deletes](concepts.md#deletes).

## Push

Each row with pending edits becomes one change: its key, the pending values, and, for a row the device has a base for, `base` and `prev`:

```ts
function toPush(e: Entry): PushChange {
  const change: PushChange = { table: e.table, key: e.key, values: { ...e.pending } };
  if (e.base) {
    change.base = e.base.version;
    change.prev = {};
    for (const col of Object.keys(change.values)) change.prev[col] = e.base.values[col];
  }
  return change;
}
```

Send values in the form pull delivered them: binary columns as base64, times as RFC 3339 text. A row pulled and pushed back unchanged writes nothing.

Always send `prev`. It is what lets the server tell a column only the device changed (written without contest) from a column both sides changed (decided by your conflict rules). Without it, every differing column is treated as a collision.

Send at most 500 changes per request, and do not send the next request until the results of the previous one are recorded. Results come back in the order the changes were sent.

Order within a request does not matter: the server writes parent rows before the rows that reference them, for relations it knows: `scopeFk` and foreign keys the database declares. A relation enforced only in application code is unknown to Since, so for those tables send the parent first yourself. Across requests order always matters. When an outbox holds more than 500 changes, put a new row in the same request as the new rows that reference it, or in an earlier one.

## Every push result

```ts
switch (r.status) {
  case "applied":
  case "merged":
    e.server = { version: r.version!, values: r.row! };
    if (r.overridden?.length) this.hooks.onOverridden?.(e.table, e.key, r.overridden);
    e.pending = unsent(e.pending, sent.values);
    break;
  case "conflict": {
    e.server = { version: r.version!, values: r.current! };
    const choice = this.hooks.onConflict?.(e.table, e.key, r.diff ?? [], r.current!) ?? "discard";
    if (choice === "discard") e.pending = unsent(e.pending, sent.values);
    break;
  }
  case "rejected":
    this.hooks.onRejected?.(e.table, e.key, r.reason ?? "", r.detail);
    e.pending = unsent(e.pending, sent.values);
    break;
  case "gone":
    this.rows.delete(id);
    break;
}
e.base = e.pending ? e.server : undefined;
```

| Status | What happened | What the device does |
| --- | --- | --- |
| `applied` | The row holds the device's values. | Replace *server* with `row` and `version`; clear what was sent. |
| `merged` | Some columns were written; in others (`overridden`) the server's rule kept another value. | Same as `applied`. Tell the user if an `overridden` value matters to them. |
| `conflict` | Nothing written. A `reject` rule fired, or the device pushed a row it has no base for and the row differs. | Replace *server* with `current`. Show `diff` and let the user choose: drop their values, or keep them and push again (now based on `current`, so it goes through). |
| `rejected` | The change can never apply as sent. `reason` says why. | Drop the pending values and report it. See below. |
| `gone` | The row was deleted on the server. | Delete it locally. |

`unsent` keeps any column the user changed again while the push was in flight, and those stay pending on top of the new *server*.

| `reason` | Usual cause in an app |
| --- | --- |
| `scope` | The row, or a new row's scope columns, are outside the token. Often a stale token after the user switched team or site. |
| `read-only` | The table is `writable: false`, the server runs in `pull` mode, or the column is protected by a column-level grant (`detail` names it). The app should not offer editing there. |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null constraint. `detail` has the database's message. Fix the data and push again. |
| `excluded` | The app sent a column the server never syncs. |
| `malformed` | A bug: a key that is not a UUID, an unknown column, a missing field. |

Most rejections are permanent for the change as sent, but `constraint` can also come from the server's setup (a missing grant, a missing sequence permission). Keep the rejected values somewhere the user or a support tool can see them, rather than discarding them silently.

`rejected` and `conflict` are also logged on the server with the device id and reported to operators (see [Monitoring](deployment.md#monitoring)), so a bug that only shows on some devices is visible without asking users for logs.

## Errors

| Status | Meaning | What the device does |
| --- | --- | --- |
| `401` | Token missing, expired, or invalid. | Refresh the token and retry. |
| `409` `cursor-too-old` | The cursor expired, or the server's journal was replaced. | Clear the cursor and every row without pending edits, keep pending edits and their bases, and sync: the next pull is a bootstrap, then the edits are pushed. An edit to a row deleted meanwhile comes back `gone`. |
| `413` | Push body over 4 MB. | Send fewer changes per request. |
| `503` | The database is unreachable. | Retry after `Retry-After` seconds. |
| network error | No response. | Retry later with backoff. A push whose response was lost is safe to send again: rows already holding the values come back `applied` with nothing written. |

## Compression

Send `Accept-Encoding: zstd, gzip` if your HTTP stack can decode zstd, and `gzip` otherwise. Compress large pushes too, with `Content-Encoding: zstd` or `gzip`: after days offline the upload is the bigger direction. Most stacks already ask for gzip and decode it for you. Measured pages shrank 5x to 9x with zstd and somewhat less with gzip, depending on how much of each row is text rather than UUIDs and hashes. On a metered link that is the difference that matters. See [Compression](reference/api/pull.md#compression).

## Tokens and device id

- Use the JWT your app already gets from its auth provider. Since needs the issuer to put the scope claim in it, for example `"scope": ["team_id:red"]`. Ask for a fresh token before it expires; any request with an expired one gets `401`.
- **When the token's scope changes** (the user switches site or team), clear the cursor and the local synced data, and sync: the next pull is a bootstrap of the new scope. The server cannot tell a new scope from an old cursor; a cursor kept across the switch silently misses the new scope's existing rows.
- Send a `Since-Device` header with a random id the app generates on first launch and keeps. It only appears in the server's logs and operator reports, so a misbehaving device can be found. Do not use hardware ids. If your issuer can put a device claim in the token, configure `auth.deviceClaim` and the header is not needed.

## Checklist

- [ ] Every synced table has a UUID primary key, minted on the device for new rows.
- [ ] Pull pages and their cursor are applied in one local transaction.
- [ ] *Base* is frozen at the first edit and sent as `base` and `prev`.
- [ ] Every push result status is handled, including `gone` and `rejected`.
- [ ] `409` clears the cursor and bootstraps without losing pending edits.
- [ ] Deletes the user means are soft deletes; local removals are never pushed.
- [ ] The app sends `Since-Device`.
