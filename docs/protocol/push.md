# Push

`POST /v1/sync/push` submits client-originated changes. The server applies each one against the source database with field-level merge and returns, per mutation, exactly what it did.

The contract in one paragraph: every mutation says which version of the row the client last saw. If the row has not moved, the mutation applies. If it has, the server merges the fields that don't collide, applies the configured rule to the fields that do, and returns every value it did not apply. Nothing is written without the client proving what it saw, and nothing the client sent is dropped silently.

## Request

```json
{
  "cursor": "c:9f3c1a07:128034",
  "mutations": [
    {
      "id": "m-7f3a9c",
      "table": "work_orders",
      "op": "update",
      "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
      "base": "h:9b1e…",
      "set":  { "status": "done", "notes": "replaced belt" },
      "prev": { "status": "open", "notes": "" }
    },
    {
      "id": "m-7f3a9d",
      "table": "work_orders",
      "op": "insert",
      "key": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95" },
      "base": null,
      "set": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95", "site_id": 7, "tenant_id": 42, "status": "open", "asset_id": "5b0e9d24-7c3a-4f18-a6e2-9d1c0b8f3a57" }
    },
    {
      "id": "m-7f3a9e",
      "table": "work_orders",
      "op": "delete",
      "key": { "id": "3e8a0c5f-1d7b-4e2a-8f6c-0b9d4a2e7c18" },
      "base": "h:44c0…"
    }
  ]
}
```

| Field | Type | Required | Meaning |
| --- | --- | --- | --- |
| `cursor` | string | yes | The client's current pull cursor. Lets the server see what the client has not yet received. |
| `mutations` | array | yes | Applied in order. At most `push.maxMutations` (default 500). A client with more sends several requests in order and does not send request N+1 until it has processed the results of N, since a later mutation may carry a `base` an earlier one moved. The push cap is deliberately smaller than the pull cap: a pull row is a journal scan and a batched read, a push mutation is a transaction. |
| `mutations[].id` | string | yes | Client-generated, unique per client. Used to recognize retries. |
| `mutations[].table` | string | yes | A configured table. |
| `mutations[].op` | `insert` \| `update` \| `delete` | yes | |
| `mutations[].key` | object | yes | The primary key column and its UUID. A new row's key is minted by the client. Any spelling is accepted (capitals, braces, no dashes) and the server compares the canonical lowercase form. |
| `mutations[].base` | string \| null | yes | The row version the client last received: the `version` from pull, or `null` for an insert the client believes is new. |
| `mutations[].set` | object | insert, update | Changed columns only. An update never sends unchanged columns. |
| `mutations[].prev` | object | update | For each column in `set`, the value the client saw before its change. This is what makes field-level merge exact without the server holding row history: a column whose current value still equals `prev` was changed only by the client. A column in `set` with no `prev` entry is treated as a collision. |

Rules on the request:

- `set` must not contain scope columns on an update. Scope is not something a client changes; moving a row between sites is a server-side operation.
- `set` must contain every scope column on an insert, and their values must match the token.
- `set` must not contain excluded columns. The server rejects the mutation rather than silently dropping the field.
- An `update` with an empty `set` is rejected.
- `base` is required and opaque. A client that lost its base for a row must pull that row again before pushing it.

## Response

Always `200` when the request itself was valid. Per-mutation outcomes are in the body; a non-200 status means the whole request was not processed (see Errors).

```json
{
  "results": [
    {
      "id": "m-7f3a9c",
      "status": "merged",
      "version": "h:c71d…",
      "applied": ["notes"],
      "overridden": [
        { "field": "status", "yours": "done", "current": "blocked", "rule": "server" }
      ]
    },
    { "id": "m-7f3a9d", "status": "applied", "version": "h:0a8f…" },
    { "id": "m-7f3a9e", "status": "applied" }
  ],
  "cursor": "c:9f3c1a07:128034"
}
```

| `status` | Meaning | Row written? |
| --- | --- | --- |
| `applied` | Base matched (or insert found no row). Every field in `set` is now in the database. | yes |
| `merged` | Base did not match. The server merged; `applied` lists fields written, `overridden` lists fields where the server's rule chose a value other than the client's. | yes, partially |
| `conflict` | Base did not match and at least one colliding field has rule `reject`. Nothing from this mutation was written. `current` holds the row as it stands, `diff` the colliding fields. | no |
| `rejected` | The mutation can never apply: out of scope, table not writable, constraint failure, excluded column, malformed. `reason` says why. | no |
| `gone` | Update or delete against a row that no longer exists. | no |

Common fields on every result: `id`, `status`. `version` is present whenever the row exists after the operation and is the value the client stores as its new `base`.

A `conflict` result in full:

```json
{
  "id": "m-7f3a9c",
  "status": "conflict",
  "version": "h:5e22…",
  "current": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40", "status": "blocked", "notes": "", "quantity": 12 },
  "diff": [
    { "field": "status", "yours": "done", "current": "blocked" }
  ]
}
```

A `rejected` result:

```json
{
  "id": "m-7f3a9d",
  "status": "rejected",
  "reason": "scope",
  "detail": "site_id=9 is outside the token's scope"
}
```

| `reason` | When |
| --- | --- |
| `scope` | Row or `set` falls outside the token's scope set. |
| `read-only` | Table has `writable: false`, or the server runs in `pull` mode. |
| `constraint` | The database refused the write (unique, foreign key, check, not-null). `detail` carries the database's message with values redacted. |
| `excluded` | `set` names an excluded column. |
| `malformed` | Missing or ill-typed field. |
| `too-many` | Over `push.maxMutations`. The whole request is still processed up to the limit; the rest carry this reason. |

## How the server decides

For each mutation, in order. Stop at the first step that produces a result.

1. **Shape.** Table configured, `op` valid, `key` complete, `set` present where required. Failure → `rejected: malformed`.
2. **Writable.** Server mode is `pull-push` and the table is writable. Failure → `rejected: read-only`.
3. **Scope on the request.** On insert, `set` carries every scope column and the values match the token. On update, `set` carries no scope column. Failure → `rejected: scope`.
4. **Retry check.** If `id` was seen from this client recently, return the stored result without touching anything.
5. **Journal staleness check.** Look up journal entries for this key with sequence greater than the client's `cursor`. If there are none, the client is current as far as the journal knows; continue. If there are, the server already knows the row moved: skip to step 7 with that knowledge. This is fast and needs no database read.
6. **Transaction begins.** Read the current row by key. Check its scope columns against the token (failure → `rejected: scope`; the client never learns whether the row exists). If absent on update or delete → `gone`. If present on insert, compare the row's hash to the hash of `set`: equal means this client's own earlier insert landed, return `applied`; different → `conflict` with the existing row.
7. **Compare the version.** Hash the current row. Equal to `base` → write `set`, return `applied`. Not equal → merge, one field at a time, for each column in `set`:
    1. If the column's current value equals the client's `prev` for it, only the client changed it → write the client's value.
    2. Otherwise both sides changed it (or the client sent no `prev`) → apply that column's rule, or the table's strategy when it has none (next section). `reject` on any column means nothing from this mutation is written; return `conflict` with the colliding columns in `diff`.
    3. Write the surviving columns in one statement, commit, return `merged` with `applied` and `overridden` populated. If every column went to the server, nothing is written and the result is still `merged`, so the client learns the current version and what it lost.

    The journal holds no row data, so the server never reconstructs the row at `base`; `prev` carries exactly the history the merge needs and nothing more.
8. **Delete.** Base matches → delete, return `applied`. Base does not match → apply the table's `onDelete` rule: `delete-wins` (default) deletes anyway and returns `applied`; `update-wins` keeps the row and returns `conflict` with `current`.

The journal check (step 5) is an optimization with history: it lets the server say precisely which changes the client missed. The hash comparison inside the transaction (step 7) is the guarantee, because the journal lags the database by feed latency.

## Conflict resolution

Configured per table, usually once under `defaults`. Applied only to columns both sides changed; the version comparison in step 7 decides whether there are any.

```json
"work_orders": {
  "conflictResolution": {
    "strategy": "latest",
    "timestamp": "edited_at",
    "columns": { "notes": "append", "quantity": "sum", "status": "reject" },
    "onDelete": "delete-wins"
  }
}
```

A column with a rule uses the rule. Every other colliding column follows the strategy:

| Strategy | Colliding column takes | `rule` reported in `overridden` |
| --- | --- | --- |
| `server` (default) | The current value. | `server` |
| `client` | The client's value. | none; the column is in `applied` |
| `latest` | The client's value when the push's `timestamp` is later than the stored row's, else the current value. Compared once per mutation, as RFC 3339 instants or as numbers. | `latest (server edited_at is later)`, `latest (push carries no edited_at)`, or `latest (edited_at is not comparable)` |

| Column rule | Behavior | Types |
| --- | --- | --- |
| `server` / `client` | Pin the column to one side whatever the strategy. | any |
| `append` | Current value + separator + client value. Separator defaults to `"\n"`; configurable as `{"append": {"sep": " | "}}`. | string |
| `max` / `min` | Keep the greater / lesser. | number, timestamp |
| `sum` | Current + (client value − `prev`). Falls back to `server` when the client sent no `prev`. | number |
| `reject` | Do not write the mutation. Return `conflict`. | any |

`"conflictResolution": "client"` is shorthand for `{ "strategy": "client" }`. Rules that don't fit the column's type, and a `latest` strategy without a usable timestamp column, are config errors at startup.

## Versions

`version` is the hash of the row's synced columns in canonical form. The server computes it; the client only stores and returns it. It is the same value pull delivers, so a client never needs a second code path. Two rows with identical content have identical versions; that is intended, since it is what lets a retried insert be recognized.

Hash definition (columns, ordering, type serialization) is specified in `protocol/version.md`.

## Retries and idempotency

A client retries a push with the same `id`s after any network failure. The server keeps a short-lived map from `(client, id)` to the result it returned, so a retry within the window returns the identical response without touching the database. Outside the window the mutation is re-evaluated, and the version check makes it safe: a retried update against a row the client already changed sees its own `version` and no-ops as `applied`; a retried insert is recognized by hash; a retried delete finds the row `gone`, which the client treats as success.

Clients must process results in order and update their stored `base` per row from `version` on every `applied` and `merged` result, and from `conflict` results too (the row is now known at that version).

## Echo

Every write the server makes re-enters through the change feed and appears in the journal like any other change. The originating client sees it on its next pull. Clients recognize their own change by comparing the pulled row's `version` to the one they already hold and skip the apply.

## Transactions and ordering

Mutations in one request are applied one at a time, each in its own database transaction, in the order sent. A failure on mutation N does not roll back 1…N−1. A client that needs several mutations to land together models them as one row, or sends them and reconciles from the per-mutation results. Batch atomicity is not offered in v1; the `atomic: true` flag is reserved for a later version.

## Errors (whole request)

| Status | When |
| --- | --- |
| `400` | Body is not valid JSON, lacks `cursor` / `mutations`, or carries a `cursor` this server never issued. |
| `401` | Token missing, expired, bad signature, or carries more than one value per scope dimension. |
| `403` | Server runs in `pull` mode. |
| `409` | `cursor` is older than the journal's retention window. The client must bootstrap before pushing. A cursor from another journal epoch is answered the same way; see [pull.md](pull.md) for what an epoch is. |
| `413` | Body over `push.maxBodyBytes` (default 4 MB). |
| `429` | Rate limit. `Retry-After` is set. |
| `503` | Source database unreachable. Safe to retry. |

## What the server never does

- Write a row without a `base` that matches, or a merge computed from a matched `base`.
- Drop a client value without returning it in `overridden` or `diff`.
- Let a client change scope columns, or learn whether a row outside its scope exists.
- Store conflict branches. Resolution happens at push time; the journal holds metadata only.
- Log row data.

## Worked example

Row at version `f1`: `status: open, notes: "", quantity: 10`.

Ben pushes `{ base: f1, set: { status: "blocked", quantity: 12 } }` → `applied`, version `f2`.

Ana pushes `{ base: f1, set: { status: "done", notes: "replaced belt" }, prev: { status: "open", notes: "" } }` with the table config above.

- `notes`: current `""` equals Ana's `prev` → only Ana changed it → write.
- `status`: current `blocked` differs from Ana's `prev` `open` → both changed → rule `reject` → nothing is written; result is `conflict` with `current` and `diff: [{ field: status, yours: done, current: blocked }]`.

With no rule on `status` and the default `server` strategy instead: `notes` is written, `status` keeps `blocked`, result is `merged`, `applied: ["notes"]`, `overridden: [{ field: status, yours: done, current: blocked, rule: server }]`, version `f3`.

With `"strategy": "latest", "timestamp": "edited_at"` and no rule on `status`: if Ana's push carries an `edited_at` later than Ben's, `status` becomes `done`; if Ana's phone clock is behind and her `edited_at` is earlier, `status` keeps `blocked` and the result reports `rule: "latest (server edited_at is later)"`. The strategy trusts the column it is given.
