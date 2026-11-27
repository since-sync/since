# How push works

What the server does with a `POST /sync/push`, step by step. The [push reference](reference/api/push.md) defines the request and every result; this page explains how the server gets there, so you can predict what it will do with your tables.

## Before any push: the table graph

When the server starts, it reads the database catalog and builds a graph of the configured tables:

- Every **foreign key the database declares** from one configured table to another is an edge, child to parent. On PostgreSQL these come from `pg_constraint`.
- Every **`scopeFk`** in the config is an edge too.
- Foreign keys to tables Since does not sync (a lookup table, an audit table) are ignored.

Each table gets a **rank**: its depth in that graph. A table that references no other configured table is rank 0; a table that references a rank-0 table is rank 1, and so on.

```
downtime_events   rank 0
rcas              rank 1   (rcas.downtime_id REFERENCES downtime_events)
work_orders       rank 0
checklist_items   rank 1   (scopeFk work_order_id -> work_orders)
parts_used        rank 1   (scopeFk work_order_id -> work_orders)
```

Ranks are computed once and kept in memory. Two tables that reference each other have no parent between them; their changes keep the order the device sent.

A foreign key added while the server runs is picked up on the next start.

## A push, step by step

A device that recorded a breakdown offline sends its root-cause analysis before the downtime record it belongs to, each row whole:

```json
{ "cursor": "c:9f3c1a07:128034",
  "changes": [
    { "table": "rcas",            "key": { "id": "b1..." }, "values": { "id": "b1...", "downtime_id": "a7...", "site_id": 7, "tenant_id": 42, "finding": "bearing failure", "updated_at": "2026-10-20T14:31:00.000Z" } },
    { "table": "downtime_events", "key": { "id": "a7..." }, "values": { "id": "a7...", "site_id": 7, "tenant_id": 42, "reason": "conveyor stopped", "updated_at": "2026-10-20T14:30:00.000Z" } }
  ] }
```

### 1. Check each change on its own

Table configured, key a UUID, columns exist and are not excluded, table writable in this mode. No database access. A change that fails here gets its result now (`rejected`, `malformed` or `read-only`) and takes no further part.

### 2. Sort parents first

The remaining changes are sorted by their table's rank. The sort keeps ties in the order sent: changes of equal rank, including every change to the same table, keep the order sent.

```
sent:     [ rcas (1), downtime_events (0) ]
decided:  [ downtime_events, rcas ]
```

Each change remembers its position in the request.

### 3. Open one transaction and lock

On PostgreSQL the whole push is one transaction. It starts by setting `since.sub`, `since.device` and `since.device_source` for that transaction only, so triggers can record who made each change ([Who changed what](concepts.md#who-changed-what)). The server reads and locks every row the push names, one query per table:

```sql
SELECT ... FROM rcas            WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE;
SELECT ... FROM downtime_events WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE;
```

Tables are locked in name order and keys in sorted order, so two pushes touching the same rows wait for each other instead of deadlocking. From here until the commit, nobody else can change these rows.

### 4. Decide each change, parents first

Each change is decided against its locked row, in memory:

- **`downtime_events`**: no row, and the journal has no delete for this key: a new row. Its scope columns match the token. The insert is queued, not yet sent.
- **`rcas`**: no row: a new row. Its scope columns are its own (`site_id`, `tenant_id`), so they are checked against the token directly. Its `downtime_id` is an ordinary foreign key, not scope: where it points is the app's data, and the database's own constraint checks the row exists. Its insert is queued behind the downtime record's.

Had either row existed, the table's strategy would decide here whether the pushed row is written (`applied`, only the differing columns) or the database's row kept (`conflict`); a row already holding the pushed values is `applied` with nothing written.

A change to a column Since's role may not write (a column-level grant leaves it out) is refused here as `read-only`, before anything reaches the database.

The full decision table (create, retry, strategy, `gone`) is in the [push reference](reference/api/push.md#how-the-server-decides).

### 5. A child that takes its scope from its parent

A `scopeFk` table has no scope columns of its own: a checklist item belongs to whichever site its work order does. To check a new checklist item, the server needs its work order's site.

If that work order is created earlier in the same push, it exists only inside this transaction. So before deciding the child, the server sends the queued writes, and then reads the parent's site from the row the write returned, held in memory. A parent that already existed is looked up in the database. Either way, a child whose parent is outside the token's scope is `rejected` with reason `scope`.

Only `scopeFk` is checked this way, because it is the row's scope. Other foreign keys, such as `rcas.downtime_id`, are the app's data: Since does not check where they point (see [References between scopes](concepts.md#references-between-scopes)).

### 6. Write

Queued writes go to the database in one round trip, each wrapped in its own savepoint:

```sql
SAVEPOINT s1; INSERT INTO downtime_events (...) VALUES (...) RETURNING ...; RELEASE SAVEPOINT s1;
SAVEPOINT s2; INSERT INTO rcas            (...) VALUES (...) RETURNING ...; RELEASE SAVEPOINT s2;
```

The database checks `rcas.downtime_id REFERENCES downtime_events` on the second insert and finds the row the first one wrote. `RETURNING` hands back each written row; the server hashes it into the row's new `version` and returns it as `row`.

If the database refuses a write, only that savepoint is rolled back and the other changes still stand:

- A unique, foreign key, check or not-null violation, a value of the wrong type, or anything a trigger or function raises (a plain `RAISE EXCEPTION` included) comes back `rejected` with reason `constraint` and the database's message in `detail`. A trigger that returns `NULL` and so skips the row comes back the same way, saying so.
- A column the role has no grant to write comes back `rejected` with reason `read-only`.
- A row-level security policy that refuses the row comes back `rejected` with reason `scope`.

The device sees the database's message, which may quote its own values. Logs and operator reports never do: they carry the constraint, the SQLSTATE and where it was raised.

Errors that say nothing about the change (a lost connection, a deadlock or serialization failure, a lock or statement timeout, a server shutting down) fail the whole push with `503` instead, and nothing in it is final.

A second change to a row already written in this push is decided after that write lands, against the row it produced.

### 7. Commit and answer

The transaction commits and results go back **in the order the changes were sent**, whatever order they were decided in:

```json
{ "results": [
    { "table": "rcas",            "key": { "id": "b1..." }, "status": "applied", "version": "h:...", "row": { ... } },
    { "table": "downtime_events", "key": { "id": "a7..." }, "status": "applied", "version": "h:...", "row": { ... } }
  ], "cursor": "c:9f3c1a07:128034" }
```

If the database cannot be reached, or a lock, a write or the commit fails for a reason that says nothing about the change itself (a dropped connection, a deadlock), the whole request gets `503` and no results. Nothing in it is final, so the device keeps its changes and sends the same request again. A commit can fail after it actually landed; the retry then finds rows already holding the device's values and answers `applied` with nothing written.

### 8. Back to every device

The committed rows enter PostgreSQL's change feed like any other write. The server journals them, and every device in scope receives them on its next pull, including the device that pushed, with the same versions push returned.

## Connectors without batching

A connector that cannot hold the push in one transaction applies each change in its own, still parents first. The downtime record is committed before the RCA is looked at, so the outcome is the same; what is lost is atomicity across changes and the single round trip.

## When the relation is not declared

If `rcas.downtime_id` has no `REFERENCES` constraint, Since does not know the two tables are related. Both are rank 0 and the order sent is kept:

| Device sends | What happens |
| --- | --- |
| downtime record, then RCA | Both written. |
| RCA, then downtime record | The RCA is written first. With no constraint the database accepts it, and the downtime record follows in the same transaction, so the end state is the same. If the link is enforced some other way (a trigger, a check in a function), the RCA's write fails, comes back `rejected constraint`, and the downtime record is still written. |

Declare the foreign key, and restart the server. It makes the order automatic and stops orphan rows.

## Limits

- **Order holds within one request.** A device with more than 500 changes sends several requests; put a new row in the same request as the new rows that reference it, or an earlier one.
- **One hop for scope.** `scopeFk` reaches a parent that has scope columns of its own. Ordering has no such limit: a chain of declared foreign keys of any depth is ordered root first.
- **Cycles.** Tables that reference each other keep the order sent.
