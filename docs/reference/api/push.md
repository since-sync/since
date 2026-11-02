# Push

`POST /sync/push` sends rows a device created or edited. The device sends each row whole, exactly as its local store holds it. Since writes it or keeps the database's row, as the table's strategy says, and tells the device which for every row.

The contract in three sentences: push each row whole, including the table's timestamp column. Since compares that timestamp with the row in the database at that moment and, depending on the table's strategy, either writes your row or keeps the database's, then tells you which for each row. Since never merges columns, never validates your values and never checks your clock: the timestamp you send is the only thing it judges.

The device tracks one thing besides the row: the `version` it last received for it. There are no "before" values and no list of edited columns. A device offline for a hundred days sends the rows it has.

## Request

```json
{
  "changes": [
    {
      "table": "work_orders",
      "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
      "values": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40", "site_id": 7, "tenant_id": 42,
                  "status": "done", "notes": "replaced belt", "updated_at": "2026-10-20T14:30:00.123Z" },
      "version": "h:5e22…"
    }
  ]
}
```

| Field | Type | Required | Meaning |
| --- | --- | --- | --- |
| `changes` | array | yes | At most 500 per request; more is refused whole with `413 too-many`. In any order: the server writes parents before children (see [Transactions and ordering](#transactions-and-ordering)). |
| `changes[].table` | string | yes | A configured table. |
| `changes[].key` | object | yes | The primary key column and its value. A device mints the UUID of a row it creates. Any spelling of a UUID is accepted (capitals, braces, no dashes). |
| `changes[].values` | object | yes | The row as the device holds it. Values take the form pull sends them in: binary as standard base64, times as RFC 3339 text. For a `latest` table it must carry the timestamp column. |
| `changes[].version` | string | no | The version the device last received for that row, from a pull or a push result. Omit it for a row the device created and has not had acknowledged. An opaque string: the server never compares it, it only proves the row existed (see [How the server decides](#how-the-server-decides)). |

There is no operation field and no client-made id. `base` and `prev` are refused with `400` and a hint naming `version`. A top-level `cursor` in the request is accepted and ignored: a push does not move the device's pull position. There is no delete: a row a device removes locally is local eviction and is never sent. A row that should disappear everywhere is soft-deleted (an `is_deleted` or `deleted_at` column), and that is an ordinary row.

**Compression.** A device may compress the body with `Content-Encoding: zstd` or `gzip`. The 4 MB limit applies after decompression. Any other encoding gets `415`.

**Device identity.** If the server sets `auth.deviceClaim` and the token carries that claim, the claim names the device. Otherwise an optional `Since-Device` header does. Either only labels the device in operators' logs and reports; it never changes how a push is decided.

## Strategies

Each writable table has one strategy, `latest` unless it names another. `latest` needs the table's timestamp column:

```json
"work_orders": { "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" } }
```

| Strategy | An incoming row for a key that already exists |
| --- | --- |
| `latest` | Compares the incoming row's timestamp with the database row's at that moment. Incoming is later or equal: written. Database is later: not written, `conflict`. |
| `client` | Always written. No timestamp is compared. |
| `create-only` | Never written: devices create rows in this table but never change them (inspections, readings, signatures). `conflict`. |

A new row (no row with that key in the database) is inserted under every strategy.

The timestamp column must be a date or time column, or a key inside a `json`/`jsonb` column written `column.key`; `check-config` refuses anything else. It is the app's own column: Since compares the value as it is and never sets it. The app sets it on every local write, for example from one helper, and so does any back-office write that should win over devices.

## How the server decides

For each change, in order:

1. **Shape.** Table configured, key valid, `values` present, every column exists and is not excluded, a key in `values` (if sent) is the same row, values of the right kind for their columns. Failure: `rejected`, reason `malformed` or `excluded`.
2. **Writable.** Server mode is `pull-push` and the table is writable. Failure: `rejected`, reason `read-only`.
3. **Read the row**, locked for the rest of the transaction, as it stands in the database right now (not as of any pull), then:

| Row in the database | Result |
| --- | --- |
| missing, and the server has a record that the row was deleted | `gone`. A row the server deleted is not brought back by a device. |
| missing, and the device sent a `version` | `gone`. The `version` proves the row existed, so it was deleted, even when the record of the delete has since expired. |
| missing, no record, no `version` | A new row. Its scope columns, or its `scopeFk` parent, must match the token. Inserted: `applied`. |
| exists, outside the token's scope | `rejected`, reason `scope`. |
| exists, already holds every value sent | `applied`, nothing written. This is what makes a retried push harmless, whatever the strategy. |
| exists, differs | The strategy decides: written (`applied`) or not (`conflict`). |

Only the columns whose values differ are written, so a column the device sent unchanged is never touched. A device may send scope columns but never change them (`rejected`, reason `scope`); moving a row between scopes is a server-side operation. A column Since's database role may not write, because a column-level grant leaves it out, cannot be changed by a device (`rejected`, reason `read-only`).

**What `latest` costs.** It decides whole rows. If two people edit different columns of the same row, the later timestamp wins the whole row and the other edit is lost:

> The office reassigns work order 4411 to crew B at 09:00 (`updated_at` 09:00). A technician, offline since Monday, closed the same work order on Tuesday at 10:00 on his tablet (`updated_at` Tuesday 10:00) and syncs on Wednesday. The database's row is later, so his row comes back `conflict` with the office's row in `current`. His closing notes are not written; his app shows them to him or sends them again.

Data that must survive alongside other edits belongs in rows of its own: time entries, parts used, notes and photos as child rows, which no one else edits. A delta SDK that sends only changed columns is planned as an optional add-on.

**Clocks and precision.** Since trusts the timestamp as sent: a device whose clock runs a day ahead wins every comparison for a day. Times are compared as instants, at the precision each side carries; Postgres keeps microseconds and JavaScript milliseconds, so a row a device sends back unedited is a little older than the database's and loses, which leaves the database's row in place. Equal timestamps accept the incoming row.

**When the timestamp is missing.** An incoming row for a `latest` table without a readable timestamp is `rejected`, reason `malformed`. A database row whose timestamp is empty or not a time cannot be compared and is kept: `conflict`.

**Note: hard deletes and `version`.** Since does not expect rows to be hard-deleted: devices never delete, and rows meant to disappear are soft-deleted. A device that sends the `version` it holds for a row gets `gone` for a row deleted on the server, however long ago. A device that never sends `version` is protected only while the server still remembers the delete (90 days by default); after that, its push of the deleted row is inserted again. Send `version` whenever the device has one.

## Response

Always `200` when the request itself was valid. Per-change outcomes are in the body, in the order the changes were sent.

```json
{
  "results": [
    { "table": "work_orders", "key": { "id": "9f2c41d0-6b1e-4a7c-9d3e-2b8f5a1c7e40" },
      "status": "applied", "version": "h:0a8f…",
      "row": { "id": "9f2c41d0-…", "site_id": 7, "tenant_id": 42, "status": "done", "notes": "replaced belt", "updated_at": "2026-10-20T14:30:00.123Z" } },
    { "table": "work_orders", "key": { "id": "c71d5e02-8a4f-4b3e-9c1d-6e0f2a8b4d95" },
      "status": "conflict", "version": "h:5e22…",
      "current": { "id": "c71d5e02-…", "status": "blocked", "notes": "", "updated_at": "2026-10-21T09:00:00Z" } }
  ]
}
```

| `status` | Meaning | Written? |
| --- | --- | --- |
| `applied` | The row now holds the device's values: inserted, updated, or already there. `row` is the row as it now stands, including values the database filled in; `version` is its version. | yes, or nothing needed |
| `conflict` | The strategy kept the database's row. `current` is that row and `version` its version. The device replaces its copy with both, and may show the user what it had. | no |
| `rejected` | The change can never apply as sent. `reason` says why. | no |
| `gone` | The row was deleted on the server. The device drops its copy. | no |

Every result carries `table`, `key` (canonical form) and `status`. The response carries no cursor.

| `reason` | When |
| --- | --- |
| `scope` | A new row's scope columns, or its `scopeFk` parent, fall outside the token's scope; the row exists outside it; or the change would alter a scope column. Also a row-level security policy refusing the write. |
| `read-only` | Table has `writable: false`, the server runs in `pull` mode, or the change writes a column Since's database role has no grant to insert or update. |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null constraint, a value of the wrong type, or a trigger or function that raised an error or skipped the row. `detail` carries the database's message (unique and foreign key values redacted). Logs and operator reports get the SQLSTATE, the constraint and the function, never the message. |
| `excluded` | `values` names an excluded column. |
| `malformed` | A missing or ill-typed field, a bad key, an unknown column, or a `latest` row without a readable timestamp. |

## Retries

A device that lost a response sends the same request again. No id is needed: a row whose values the database already holds is `applied` with nothing written, under every strategy. A retried new row finds the row it created and gets the same answer.

## Echo

Every write the server makes reaches pulls like any other change. The device sees it on its next pull, holding the same values the push returned in `row`.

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
| `400` | Body is not valid JSON, lacks `changes`, has a field push does not know (`detail` names it; `base` and `prev` get a hint naming `version`). |
| `401` | Token missing, expired, bad signature, more than one value per scope dimension, a scope dimension no table uses, or a scope value of the wrong type for its column. `detail` names which. |
| `403` | Server runs in `pull` mode. |
| `413` | `too-large`: body over 4 MB, after decompression. `too-many`: more than 500 changes; nothing was decided, split the outbox and send again. |
| `415` | `Content-Encoding` other than `zstd`, `gzip` or none. |
| `503` | The push was not decided. No result is returned and none is final; nothing was written. Send the same request again after `Retry-After`. See below. |

### 503

The body is `{"error": "unavailable", "detail": "…"}` with a `Retry-After` header. Retrying is always safe: changes that did land come back `applied` with nothing written. Retry with backoff, never faster than `Retry-After`, and keep the edits.

| `detail` | Meaning | What the device does |
| --- | --- | --- |
| `contended` | The database aborted the push twice in a row because of a conflict with other transactions (a serialization failure or deadlock). The server already retried once. | Send the same push again after `Retry-After` (1 second). |
| `locked` | A row the push needs stayed locked by another transaction past the lock timeout, or the push ran past its time limit. The server did not retry. | Send the same push again after `Retry-After` (5 seconds), with growing delays if it repeats. |
| `busy` | The server was already running as many pushes as it allows (`push.maxConcurrent`). Answered at once. | Send the same push again after `Retry-After` (1 second). |
| a message about the source database being unavailable | The source database is unreachable, or failed for a reason unrelated to the changes (a dropped connection, a commit whose outcome is unknown, a revoked grant, a read-only database). Operators get a `source-unavailable` alert. | Send the same push again after `Retry-After`, with backoff. |

`contended`, `locked` and `busy` are about load on the database, not about the request, and do not raise the outage alert. A pull is never held up by a waiting push.

Rate limiting belongs to the load balancer or gateway in front of Since.

## What the server never does

- Merge columns from two versions of a row, or alter a value the device sent.
- Judge the data: where a reference points, whether a value makes sense, whether the device's clock is right.
- Bring back a row deleted on the server while the server remembers its delete, or when the device sends its `version`.
- Drop a device's row without saying so: a row not written comes back `conflict` with the database's row, or `rejected` with a reason.
- Let a device change scope columns.
- Log row data.
