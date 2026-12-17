---
title: Troubleshooting
nav_order: 8
description: "Error messages from the Since server and client, what each means, and the fix."
---

# Troubleshooting

<span class="label label-green">Available</span> for the messages listed. Messages are quoted exactly as the server or the client prints them, so you can search this page for the line you see.

## Check the config

Run this first when the server will not start:

```sh
./since check-config --config examples/todo/since.json
```

| Message | Fix |
| --- | --- |
| `SYNC_DB_TYPE is required: one of postgres, mongodb, mysql, sqlserver` | No connection is set in this terminal. Set `SYNC_DB_TYPE`, `SYNC_DB_HOST`, `SYNC_DB_NAME`, `SYNC_DB_USER` and `SYNC_DB_PASSWORD`, or `DATABASE_URL`. The connection never comes from the config file. Every terminal needs them. |
| `pq: SSL is not enabled on the server` | A local database without TLS. Set `SYNC_DB_TLS=false`. Keep TLS on everywhere else. |
| `publication "since_pub" does not exist` | Run `since setup` and apply its output. It creates the publication over your synced tables. |
| `wal_level is "replica"; set wal_level = logical in postgresql.conf and restart the server` | Set `wal_level = logical` and restart Postgres. |
| `role "since" cannot open a replication connection` | `ALTER ROLE since REPLICATION;` |
| `primary key is composite (...)` | Add a single `uuid` key column and make the old key a unique constraint. |
| `conflictResolution.timestamp: required: latest is the default strategy and compares the edit time` (or `required for the latest strategy`) | Name the timestamp column, such as `"timestamp": "updated_at"`, or set `"client"` or `"create-only"`. |
| `conflictResolution.strategy: "server" was replaced` | The `server` strategy was removed. Use `latest`, `client` or `create-only`. |
| `journal: was removed with the old journal` | Delete the `journal` section from the config. |

## Starting the server

| Message in the log | Meaning and fix |
| --- | --- |
| `feed disconnected; reconnecting` | The database connection dropped. The server keeps answering from its change table and retries. Nothing to do unless it lasts. After 2 minutes without progress, a `feed-down` alert fires. |
| `since_changes needs a rebuild: it is rebuilt now, before the feed resumes, and devices keep their cursors` | Expected on a first start. Wait for `since_changes rebuild finished`. |
| `token could not be verified` | The server could not get the keys to check tokens. Every device gets `401`. Check `auth.jwks`. It takes one of two forms: the URL of the key set itself, which must be reachable from the server, or `secret:` followed by a shared secret (the examples use `"secret:${SINCE_JWT_SECRET}"`, for development). |
| `waiting for the writer lease, which another instance (such as a running serve) holds` | A second server is running. Expected during a rolling update. |

## Devices and tokens

The server answers a bad token with `401` and a `detail`:

| `detail` | Fix |
| --- | --- |
| `a bearer token is required` | Send `Authorization: Bearer <token>` on every request. |
| `token is malformed` | The value is not a JWT with three parts. Send the whole token, with nothing else around it. |
| `token signature is invalid` | Use the same secret string on both sides. With `secret:`, Since uses the string byte for byte. |
| `token has expired` | Request a new token from your issuer. |
| `token issuer does not match` | `iss` must equal `auth.issuer` exactly, trailing slash included. |

A pull with a valid token and no rows usually means the token's scope matches no rows. A token for `team_id:red` sees only rows whose `team_id` is `red`.

## Pushes

| What the device gets | Fix |
| --- | --- |
| `rejected`, reason `scope` | A new row without its scope columns, scope values outside the token, or a change to a scope column. Include the scope columns in new rows. |
| `rejected`, reason `malformed`, `table "x" is not configured` | The table name is wrong, or the table is not in `tables`. Fix the name, or add the table, run `since setup`, and restart. |
| `rejected`, reason `read-only` | A column the database role may not write. Stop the app editing that column. |
| `conflict` on a row that should have won | The row sent an older timestamp. Set the timestamp on every local write, and check the device clock. |
| `503` `locked` | A push waited too long behind a transaction on the same row. Retry after `Retry-After`. |
| `413 too-many` | More than 500 changes in one push. The server allows at most 500 per push. The client SDK keeps to that limit, so this points to a custom client. |

## Client SDK

| Message | Fix |
| --- | --- |
| `since: cannot use the existing table "tasks": its primary key is (uid) but the row key on the server is (id). Rename or drop it, or change it to match, then start again.` | Make the existing table match, or rename it. |
| `since: cannot use the existing table "tasks": its column is NOT NULL with no default, and the server does not send it. Rename or drop it, or change it to match, then start again.` | Give the column a default, or drop the column from the local table. |
| A `rejected` event with `reason` `malformed` | A bug in your app: a key that is not text, a value of the wrong kind, or a `latest` row without a timestamp. |

## Still stuck?

Search the [server log]({% link server/logs.md %}) for the device id, then look at the [rejected rows]({% link client/rejected-rows.md %}) page.
