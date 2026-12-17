---
title: Rejected rows
parent: Client SDK
nav_order: 5
description: "What the Since client does with a row the server refused, where it keeps it, and how your app shows and clears it."
---

# Rejected rows

<span class="label label-green">Available</span>

A push can come back `rejected` for one row. The server refused that edit, and the rest of the push still applied. The SDK tells your app with a `rejected` event and keeps the values so you can show them.

## What your app gets

```ts
case "rejected":
  ui.showRejected(e.row, e.reason, e.detail);
  break;
```

- `e.row` has the `table`, the `key`, and the `values` the device sent.
- `e.reason` says why. Its values are:

| `reason` | Usual cause |
| --- | --- |
| `scope` | The row, its new scope columns, or its parent is outside the token. Often a token from before the user switched team or site. |
| `read-only` | The table is read-only, the server is in pull mode, or the change writes a column the database does not allow devices to write. |
| `constraint` | The database refused the write: a unique, foreign key, check or not-null rule. `detail` holds the database's message, which you can show. |
| `excluded` | The app sent a column the server never syncs. |
| `malformed` | A bug: a key that is not a UUID, an unknown column, or a value of the wrong kind. |
| `parent-deleted` | A child row was pending while its parent was deleted on the server. |

## Where the SDK keeps it

The SDK keeps every rejected edit in a table named `since_rejected`:

| Column | Holds |
| --- | --- |
| `tbl` | The table name. |
| `key` | The row key. |
| `rev` | The edit marker. Together with `tbl` and `key` it is the primary key. |
| `reason` | The reason, as above. |
| `detail` | The message. |
| `row_values` | The values the device sent. |
| `server_row` | The server's row, when the server sent one. |
| `at` | When it was recorded. |

The SDK never removes these rows. Delete them when the user has seen them:

```ts
const rows = db.prepare("SELECT tbl, key, rev, reason, detail, row_values, server_row FROM since_rejected").all();
const row = rows[0];
db.prepare("DELETE FROM since_rejected WHERE tbl = ? AND key = ? AND rev = ?").run(row.tbl, row.key, row.rev);   // row is one result of the SELECT above
```

## What the app should do

1. Show the user what was refused and why.
2. For `scope`, ask the user to check their team or site, and sign in again if needed.
3. For `constraint`, let the user fix the data. Save the row again, which sets its timestamp, and the next push sends it.
4. Keep the rejected values somewhere a support tool can read them, rather than dropping them.

A complete example is on the [Rejected row example]({% link examples/rejected-row.md %}) page.
