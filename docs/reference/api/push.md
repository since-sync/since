# Push

`POST /sync/push` sends rows a device created or edited. The server works out what each one is, applies it against the source database with column-level merge, and returns exactly what it did.

The contract in one paragraph: a device sends rows, not operations. Each row carries its key, its values, and the version the device last pulled, if it pulled one. The server decides whether the row is new, an edit, a retry, or a row deleted on the server meanwhile. Nothing is written without the device proving what it saw, and nothing the device sent is dropped silently.

## Request

```json
{
  "cursor": "c:9f3c1a07:128034",
  "changes": [
    {
      "table": "work_orders",
      "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
      "base": "h:9b1e…",
      "prev":   { "status": "open", "notes": "" },
      "values": { "status": "done", "notes": "replaced belt" }
    },
    {
      "table": "work_orders",
      "key": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95" },
      "values": { "site_id": 7, "tenant_id": 42, "status": "open", "asset_id": "5b0e9d24-7c3a-4f18-a6e2-9d1c0b8f3a57" }
    }
  ]
}
```

The first change edits a row the device pulled. The second is a row the device created: no `base`, and a key the device minted.

| Field | Type | Required | Meaning |
| --- | --- | --- | --- |
| `cursor` | string | yes | The device's current pull cursor, or `""` before its first pull. Lets the server report what the device has not yet received. A cursor too old for that (past retention, another epoch) does not stop the push: the changes are decided as usual, without `missed`, and the device's next pull answers `409` and bootstraps. |
| `changes` | array | yes | At most 500 per request; more is refused whole with `413 too-many` before anything is decided. In any order: the server writes parents before children (see [Transactions and ordering](#transactions-and-ordering)). A device with more sends several requests in order and does not send request N+1 until it has processed the results of N. Push is capped below pull because a pushed row is a transaction and a pulled row is a read. |
| `changes[].table` | string | yes | A configured table. |
| `changes[].key` | object | yes | The primary key column and its UUID. A device mints the key of a row it creates. Any spelling is accepted (capitals, braces, no dashes); the server compares the canonical lowercase form. |
| `changes[].values` | object | yes | The row's columns as the device has them: the edited columns, or the whole row. A device that sends the whole row also sends `prev` for every column it sends (below); without it, every column that differs from the server counts as an edit. Scope columns may be sent but never changed. Values take the form pull sends: binary columns as standard base64, times as RFC 3339 text, a `date` as `YYYY-MM-DD` only (a full timestamp is refused rather than cut to its UTC day). A number may be sent as a JSON number or as a string of one; both compare alike. |
| `changes[].base` | string | for every edit | The `version` the device last pulled for this row. Its presence is what makes the change an edit; its absence makes it a create. A device must store each row's version to edit it. |
| `changes[].prev` | object | with the whole row | The values the device last pulled, per column, exactly as pull delivered them. With it, a column the device did not touch is recognized and left alone, and a column the server has not changed since is the device's alone and written without contest. Without it, every column that differs counts as changed on both sides and goes to the table's conflict resolution. |

**Exact values.** `prev` is compared exactly, and pull delivers `numeric`, `bigint` and numbers inside `json` columns with every digit. A client whose JSON parser turns numbers into IEEE doubles (JavaScript's `JSON.parse`, `response.json()`) rounds `9007199254740993` and `12345678901234.5678`, and sends the rounded value back: without `prev` that overwrites the exact value, and with `prev` it never matches, so the device's edit always collides. Parse pages with a parser that keeps big numbers exact (in JavaScript, `json-bigint` or `lossless-json`), or keep such columns as strings on the device.

**Compression.** A device may compress the body with `Content-Encoding: zstd` or `gzip`; after days offline the upload is the larger direction. The 4 MB limit applies to the body after decompression. Any other encoding gets `415`.

**Device identity.** Operators see which device sent a push that went wrong. If the server sets `auth.deviceClaim` and the token carries that claim, the claim names the device: it is signed, so it is trusted. Otherwise an optional `Since-Device` request header does, as the app reports it. Use a random id the app generates on first launch and keeps (not IMEI, MAC or other hardware ids). Neither changes how the push is processed; both appear only in operators' logs and alert reports, next to the token's `sub`. Mapping a device to its app version or owner is the app's own data.

There is no operation field and no client-made id. There is no delete: a row a device removes locally is local eviction and is never sent. A row that should disappear everywhere is soft-deleted (an `is_deleted` or `deleted_at` column), and that is an ordinary edit. Rows deleted on the server reach devices through [pull](pull.md).

How a device keeps `base` and `prev` is its own design: a column, a side table, anything. Every pull delivers `version` and the row's values, which are exactly what a later push sends back.

## How the server decides

For each change, in order:

1. **Shape.** Table configured, key a valid UUID, `values` present, every column exists and is not excluded, a key in `values` (if sent) is the same row, and binary values are valid base64. Failure: `rejected`, reason `malformed` or `excluded`.
2. **Writable.** Server mode is `pull-push` and the table is writable. Failure: `rejected`, reason `read-only`.
3. **What the device missed.** Journal entries for this row after the device's `cursor` are listed in `missed`. This needs no database read.
4. **Read the row**, locked for the rest of the transaction, then:

| Row on the server | Journal | `base` | Result |
| --- | --- | --- | --- |
| missing | | present | `gone`. The device pulled this row, so it existed; keys are never reused, so it was deleted. Nothing is written. Decided without the journal, so a lost journal or an expired retention window cannot bring the row back. A row Since's role can still read but not lock for update (a row-level security policy for UPDATE hides it) is not gone: `rejected`, reason `scope`. |
| missing | remembers the key as deleted | absent | `gone`. A create retried after the server deleted it. The journal remembers a deleted key for `journal.deletedKeyDays` (a year by default), long after the entries themselves are pruned. |
| missing | no delete | absent | A new row. Scope columns must be present and match the token, and so must every parent it references (below). Inserted: `applied`. |
| exists, outside the token's scope | | | `rejected`, reason `scope`. The device cannot tell this from a row it may not touch. |
| exists, already holds every sent value | | any | `applied`, nothing written. This is what makes a retried push harmless. |
| exists, differs | | absent | `conflict`, nothing written, `current` and `diff` returned. The device created this row and it has since changed, or the device lost its base; either way it rebases. |
| exists, differs | | equals the row's version | The differing columns are written: `applied`. |
| exists, differs | | older than the row's version | Column-level merge (below): `merged`, or `conflict` if a `reject` rule fires. |

A changed scope column, or a changed `scopeFk` column, is `rejected` with reason `scope` in every row of that table. Moving a row between sites is a server-side operation.

**Parents.** A `scopeFk` column is the row's scope: on a create, the parent it names must exist and be in the token's scope (a parent scoped through `scopeFk` is checked through its own parent), or the result is `rejected`, reason `scope`, with a detail such as `work_order_id=...: no such work_orders row in the token's scope`. Every other foreign key is the app's data, not scope, and Since does not check where it points: a row in the token's scope that references another site's row is written as sent, and a reference to a row that does not exist is the database's own foreign-key refusal (`rejected`, reason `constraint`). To keep references inside a scope, let the database enforce it; see [Scopes](../../concepts.md#references-between-scopes).

**Read-only columns.** A column Since's database role may not write, because a column-level grant leaves it out, is checked before anything is written. A create that sets such a column gets `rejected`, reason `read-only`, naming it; a create that sends it empty (`null`) leaves it to the database's default. An edit that changes such a column is `rejected` the same way. A change is all or nothing: its other columns are not written either.

A read-only or scope column that differs only because the row moved since the device's `base` (the office approved it, a trigger stamped `updated_by`), and that the device sent without a `prev` saying it edited it, is the device's stale copy, not an edit. The server's value stands, the column is reported in `overridden` with rule `server (read-only)` or `server (scope)`, and the device's real edits are merged as usual.

**Merge.** For each column the device would change:

1. If the device's value equals its own `prev`, the device did not edit the column (it sent the whole row): whatever the server holds stands, and the column is not written, merged, or checked as a write.
2. If the server's current value equals the device's `prev` for it, only the device changed it: write the device's value.
3. Otherwise both sides changed it, or the device sent no `prev`: the column's rule decides, or the table's strategy when it has none. A `reject` rule on any column means nothing from this change is written; the result is `conflict` with the colliding columns in `diff`.
4. The surviving columns are written in one statement. The result is `merged`, with `applied` and `overridden`. If every column went to the server, nothing is written and the result is still `merged`, so the device learns the current version and what it lost.

The journal holds no row data, so the server never reconstructs the row at `base`; `prev` carries exactly the history the merge needs.

The version comparison inside the transaction is the guarantee. The journal's view (`missed`, and deletes) lags the database by feed latency, milliseconds in practice.

## Response

Always `200` when the request itself was valid. Per-change outcomes are in the body, in the order the changes were sent; a non-200 status means the request was not processed at all (see Errors).

```json
{
  "results": [
    {
      "table": "work_orders",
      "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
      "status": "merged",
      "version": "h:c71d…",
      "row": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40", "site_id": 7, "tenant_id": 42, "status": "blocked", "notes": "replaced belt", "asset_id": null, "quantity": 12 },
      "applied": ["notes"],
      "overridden": [
        { "field": "status", "yours": "done", "current": "blocked", "rule": "server" }
      ]
    },
    {
      "table": "work_orders",
      "key": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95" },
      "status": "applied",
      "version": "h:0a8f…",
      "row": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95", "site_id": 7, "tenant_id": 42, "status": "open", "notes": "", "asset_id": "5b0e9d24-7c3a-4f18-a6e2-9d1c0b8f3a57", "quantity": 0 },
      "applied": ["asset_id", "site_id", "status", "tenant_id"]
    }
  ],
  "cursor": "c:9f3c1a07:128034"
}
```

| `status` | Meaning | Written? |
| --- | --- | --- |
| `applied` | The row now holds the device's values: inserted, updated, or already there. | yes, or nothing needed |
| `merged` | The row had moved. `applied` lists columns written, `overridden` those where the server's rule chose another value. | partially |
| `conflict` | Nothing written. `current` holds the row as it stands, `diff` the colliding columns, `version` the row's version to rebase onto. | no |
| `rejected` | The change can never apply as sent. `reason` says why. | no |
| `gone` | The row was deleted on the server. The device drops its copy. | no |

Every result carries `table`, `key` (canonical form), and `status`. `version` is present whenever the row exists afterwards; the device stores it as its new `base`. On `applied` and `merged`, `row` is the row as it now stands: every synced column, including values the database filled in (defaults, triggers), exactly as a pull of that version would deliver it. The device replaces its copy with it, so its next edit has a complete `prev` without waiting for the change to come back through pull. `missed` lists journal sequences the device had not pulled for this row.

A `conflict`:

```json
{
  "table": "work_orders",
  "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
  "status": "conflict",
  "version": "h:5e22…",
  "current": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40", "status": "blocked", "notes": "", "quantity": 12 },
  "diff": [
    { "field": "status", "yours": "done", "current": "blocked" }
  ]
}
```

| `reason` | When |
| --- | --- |
| `scope` | The row, or a new row's scope columns, fall outside the token's scope; a parent the row references is missing or outside it; the change would alter a scope column; or a row-level security policy refused it. |
| `read-only` | Table has `writable: false`, the server runs in `pull` mode, or the change writes a column Since's database role has no grant to insert or update (a column made read-only with a column-level grant; `detail` names only those columns). |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null constraint, a value of the wrong type, or a trigger or function that raised an error (with any SQLSTATE but the transient ones: serialization failure, deadlock, lock or statement timeout, lost connection, shutdown) or skipped the row. `detail` carries the database's message (unique and foreign key values redacted). Logs and operator reports get the SQLSTATE, the constraint and the function, never the message. |
| `excluded` | `values` names an excluded column. |
| `malformed` | Missing or ill-typed field, a key that is not a UUID, or an unknown column. |

## Conflict resolution

Configured per table, usually once under `defaults`. It applies only to columns both sides changed; the version comparison decides whether there are any.

```json
"work_orders": {
  "conflictResolution": {
    "strategy": "latest",
    "timestamp": "edited_at",
    "columns": { "notes": "client", "status": "reject" }
  }
}
```

A column with a rule uses the rule. Every other colliding column follows the strategy:

| Strategy | Colliding column takes | `rule` reported in `overridden` |
| --- | --- | --- |
| `server` (default) | The current value. | `server` |
| `client` | The device's value. | none; the column is in `applied` |
| `latest` | The device's value when the push's `timestamp` is later than the stored row's, else the current value. Compared once per change, as RFC 3339 instants or as numbers. | `latest (server edited_at is later)`, `latest (push carries no edited_at)`, or `latest (edited_at is not comparable)` |

| Column rule | Behavior | Types |
| --- | --- | --- |
| `server` / `client` | Pin the column to one side whatever the strategy. | any |
| `reject` | Write nothing from this change. Return `conflict`. | any |

Every strategy and rule picks one side's value as sent, or writes nothing; none judges or alters values. The same change applied twice leaves the same row, so a retry is always safe. Accumulating data (parts used, notes) belongs in rows of its own, not in a rule.

`"conflictResolution": "client"` is shorthand for `{ "strategy": "client" }`. A rule on a column that does not exist, and a `latest` strategy without a usable timestamp column, are config errors at startup.

## Versions

`version` is the hash of the row's synced columns in canonical form. The server computes it; the device only stores and returns it. It is the same value pull delivers. Hash definition (columns, ordering, type serialization) is in [version.md](version.md).

## Retries

A device that lost a response sends the same changes again. No id is needed: a change whose values the row already holds is `applied` with nothing written, and its `version` is the row's current one. A retried new row finds the row it created and the same answer. A device processes results in order and updates its stored row and `base` from `row` and `version` on every `applied` and `merged` result, and from `current` and `version` on `conflict`.

## Echo

Every write the server makes re-enters through the change feed and appears in the journal like any other change. The device sees it on its next pull with the same `version` the push returned, and can skip applying it.

## Transactions and ordering

Changes are decided parents first: a table that references another configured table, through `scopeFk` or a foreign key the database declares, is decided after it. Among changes to the same table, or to tables at the same depth, the order sent is kept. So a device that creates a work order and its checklist offline can push both in one request, in whatever order its outbox holds them: the work order is written first, and the checklist's scope is checked against it inside the same transaction. The same holds for tables with scopes of their own, such as a downtime record and its root-cause analysis, as long as the database declares the foreign key between them. Results always come back in the order the changes were sent.

Since learns the relations from the configuration and from the database's catalog when it starts ([How push works](../../how-push-works.md) walks through it step by step):

- **Declare the foreign key.** A relation that exists only in application code (an `rca.downtime_id` column with no `REFERENCES`) is invisible to Since, and changes to those tables are decided in the order sent. The device must then send the parent before the child itself. Declaring the constraint is the fix, and it also stops orphan rows.
- **Restart after adding one.** A foreign key added while the server runs is picked up on the next start.
- **Cycles keep the order sent.** Two tables that reference each other have no parent; changes to them are decided in the order the device sent them.

On PostgreSQL the whole push is one transaction: the rows it touches are read and locked with one query per table (keys in sorted order, so concurrent pushes cannot deadlock), each change is decided against the locked row, and the writes go to the database in a single round trip, each in its own savepoint. A write the database refuses is rolled back alone and reported in its result; the changes before and after it stand. Two changes to the same row in one push are applied one after the other, the second against the row the first produced.

A device that needs several changes to land together models them as one row, or reconciles from the per-change results. Connectors that cannot batch apply each change in its own transaction, with the same results.

## Errors (whole request)

| Status | When |
| --- | --- |
| `400` | Body is not valid JSON, lacks `changes`, has a field push does not know (`detail` names it), or carries a `cursor` this server never issued. |
| `401` | Token missing, expired, bad signature, more than one value per scope dimension, a scope dimension no table uses, or a scope value of the wrong type for its column. `detail` names which. |
| `403` | Server runs in `pull` mode. |
| `413` | `too-large`: body over 4 MB, after decompression. `too-many`: more than 500 changes; nothing was decided, split the outbox and send again. |
| `415` | `Content-Encoding` other than `zstd`, `gzip` or none. |
| `503` | The source database is unreachable, or failed for a reason unrelated to the changes (a dropped connection, a deadlock, a commit whose outcome is unknown, a revoked grant, a read-only database). Operators get a `source-unavailable` alert. No result is returned and none is final: send the same request again after `Retry-After`. Changes that did land come back `applied` with nothing written. |

Rate limiting belongs to the load balancer or gateway in front of Since.

## What the server never does

- Write a row without a `base` that matches, or a merge computed from a matched `base`.
- Bring back a deleted row. An edit to it is always `gone`. A create retried for it is `gone` while the journal remembers the key: `journal.deletedKeyDays`, a year by default, unless the journal itself is lost.
- Drop a device's value without returning it in `overridden` or `diff`.
- Let a device change scope columns.
- Store conflict branches. Resolution happens at push time; the journal holds metadata only.
- Log row data.

## Worked example

Row at version `f1`: `status: open, notes: "", quantity: 10`.

Ben pushes `{ base: f1, values: { status: "blocked", quantity: 12 } }`: `applied`, version `f2`.

Ana pushes `{ base: f1, values: { status: "done", notes: "replaced belt" }, prev: { status: "open", notes: "" } }` with the table config above.

- `notes`: current `""` equals Ana's `prev`, so only Ana changed it: written.
- `status`: current `blocked` differs from Ana's `prev` `open`, so both changed it: rule `reject`, nothing is written, the result is `conflict` with `current` and `diff: [{ field: status, yours: done, current: blocked }]`.

With no rule on `status` and the default `server` strategy instead: `notes` is written, `status` keeps `blocked`, the result is `merged`, `applied: ["notes"]`, `overridden: [{ field: status, yours: done, current: blocked, rule: server }]`, version `f3`.

With `"strategy": "latest", "timestamp": "edited_at"` and no rule on `status`: if Ana's push carries an `edited_at` later than Ben's, `status` becomes `done`; if Ana's phone clock is behind, `status` keeps `blocked` and the result reports `rule: "latest (server edited_at is later)"`. The strategy trusts the column it is given.

Meanwhile the office deletes the row. Ana's phone, offline, edits its copy and later pushes `{ base: f3, values: { notes: "checked" } }`. The journal shows the delete: `gone`. Her next pull removes the row from the phone.
