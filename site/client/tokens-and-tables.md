---
title: Tokens and your tables
parent: Client SDK
nav_order: 6
---

# Tokens and your tables

<span class="label label-green">Available</span>

## Tokens

Give the client a `token` function. It is called with `refresh` set to `true` after the server answers `401`, so it can return a new token.

```ts
token: (refresh) => auth.getToken(refresh),
```

If the refreshed token is also refused, the SDK sends `auth-failed`. Sign the user in again.

A token must carry the scope claim the server reads, for example `"scope": ["team_id:red"]`. If the scope changes, the server answers `409` with reason `scope`, and the SDK downloads again.

## Keys are text

Key columns hold the server's key text. Write keys as text in SQL. A UUID is its lowercase hyphenated text.

## Absent columns

A column the server never sent reads `NULL`. An insert that leaves a column `NULL` sends it as absent, so the server's default applies. An explicit `NULL` on a new row is not sent. To send a `NULL` on purpose, set a value first.

## Using a table you already have (adopt mode)

If a table with the server's name already exists, the SDK uses it when its primary key is the row key and its columns can be completed. App-only columns stay local and are never pushed. Otherwise it refuses, and `since.ready` rejects with a message such as:

```
since: cannot use the existing table "tasks": its primary key is (uid) but the row key on the server is (id). Rename or drop it, or change it to match, then start again.
```

The SDK refuses these, and names the reason in the message:

| The existing table | Why it is refused |
| --- | --- |
| a view | Synced rows need a table. |
| a STRICT table | It refuses values whose type differs from the declared one. |
| no primary key, or a different one | The primary key must be the row key. |
| `INTEGER PRIMARY KEY` | SQLite fills it in itself. Keys must be text. |
| `AUTOINCREMENT` | Its keys are assigned locally. |
| a CHECK constraint | It could refuse a row the server sends. |
| a key column with `COLLATE NOCASE` | Keys must compare exactly (BINARY). |
| a NOT NULL column with no default that the server does not send | The server never fills it in. |
| a trigger that rewrites rows of the same table | Every pulled row would become a local edit. |

Server table or column names that start with `sqlite_` or `since_` are refused too.

## The one migration rule

Migrations must never change the columns of a synced table or touch the `since_` tables. Adding indexes to synced tables is fine. Do not let a migration tool manage `since_` tables.

## The tables the SDK keeps

One table per synced server table, with the row key as primary key. The SDK also keeps `since_state`, `since_staging`, `since_versions`, `since_marks`, `since_missing`, `since_tables`, `since_columns`, `since_changes_local` (your edits not yet pushed) and `since_rejected`. Keep your own app data in your own tables, joined by key.
