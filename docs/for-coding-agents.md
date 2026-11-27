# For coding agents

How to stand up a Since server on a local machine, point a client at it, check your work, and what to read, in order. Commands are meant to be run as written. Everything here uses the todo example in [`examples/todo`](../examples/todo).

## What you need

- Go 1.24 or later and a C compiler (the local journal's SQLite driver uses cgo).
- PostgreSQL 16 or 17 with `wal_level = logical`, and a superuser to set up the database. `SHOW wal_level;` tells you; changing it needs a restart. For a throwaway database use `docker compose up -d --wait` from the repository root: it starts Postgres with logical replication on port 54329 (user and password `postgres`). Set `PGHOST=localhost PGPORT=54329 PGUSER=postgres PGPASSWORD=postgres` and use the `SYNC_DB_PORT=54329` line below.
- `psql`, `curl`, `openssl` and `python3`.
- Node 22.6 or later, for the client.

## Stand up a server

From the repository root. Replace the `export` values if your Postgres is elsewhere.

```sh
make build                                                       # writes ./since
createdb todo
psql -v ON_ERROR_STOP=1 -d todo -f examples/todo/setup.sql       # table, seed rows, role "since"

export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_NAME=todo \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=since SYNC_DB_TLS=false
# export SYNC_DB_PORT=54329                                      # only with docker compose
export SINCE_JWT_SECRET=$(openssl rand -hex 32)

set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
./since check-config --config examples/todo/since.json
./since serve --config examples/todo/since.json                  # listens on :8080; run it in the background
```

`since setup` only prints SQL (it never connects); the pipe applies it. The first `serve` fills `since.since_changes` from the existing rows, so devices receive nothing for a moment. `curl -i localhost:8080/healthz` answers `204` while the server runs.

## The smallest config

This is `examples/todo/since.json`. `scopes` names the column that decides which rows a token sees; `conflictResolution` decides what happens when a device pushes a row that already exists; `jwks` with `secret:` accepts tokens signed with a shared secret, which is for local use only.

```json
{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:${SINCE_JWT_SECRET}" },
  "defaults": {
    "scopes": { "team_id": true },
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": { "tasks": {} }
}
```

Every table a device writes needs a single-column UUID primary key, and the timestamp column must be set by whoever writes (devices and back-office code). Every field is in the [configuration reference](reference/configuration.md).

## Mint a token

```sh
TOKEN=$(python3 examples/todo/token.py red)      # HS256, valid one hour, scope claim ["team_id:red"]
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

The script reads `SINCE_JWT_SECRET`, and its issuer matches the config. The call returns the two `red` tasks and not the `blue` one. A cursor in the answer goes into `?cursor=` on the next call; never build or parse one.

## The client quickstart

The package is not published to npm; build it from this repository once, then use it by path.

```sh
git clone --depth 1 https://github.com/since-sync/since-js /tmp/since-js && (cd /tmp/since-js && npm install && npm run build)
mkdir -p /tmp/since-app && cd /tmp/since-app
npm init -y >/dev/null && npm pkg set type=module
npm install better-sqlite3 /tmp/since-js
```

Save as `app.ts` and run it with `TOKEN=$TOKEN node --experimental-strip-types app.ts`:

```ts
import Database from "better-sqlite3";
import { SinceClient } from "@since-sync/client";

const db = new Database("app.db");
db.pragma("journal_mode = WAL");
const since = new SinceClient({
  baseUrl: "http://localhost:8080",
  db,
  token: () => process.env.TOKEN!,
  onEvent: (e) => e.kind === "tables-changed" && console.log("changed:", e.tables),
});
await since.ready;
await since.syncOnce();                                  // first sync creates the tasks table
console.log(db.prepare("SELECT title, done FROM tasks").all());
db.prepare("UPDATE tasks SET done = 1, updated_at = ? WHERE title = 'Buy milk'").run(new Date().toISOString());
since.notifyChanged();                                   // better-sqlite3 has no change hook
await new Promise((r) => setTimeout(r, 3000));          // the push goes out after about two seconds
since.stop();
```

Then `psql -d todo -c "select title, done from tasks"` shows the edit. Rules the SDK needs you to keep: keys are text in SQL (`WHERE id = '...'`), every local write sets `updated_at`, and migrations never touch the synced tables' columns or the `since_` tables. The full list is in the [client guide](client-guide.md).

## Checks to run

| Where | Command | What it proves |
| --- | --- | --- |
| repository root | `go vet ./... && go test ./...` | Go code; tests needing a database are skipped without one |
| repository root | `docker compose up -d --wait && make test-integration` | The same against Postgres and MongoDB |
| repository root | `make lint` | `go vet` and no em-dashes anywhere |
| repository root | `./since check-config --config examples/todo/since.json` | The config is valid and the database matches it (`--offline` checks the file alone) |
| client repository | `npm run check && npm test` | The SDK type-checks and replays the conformance fixtures (https://github.com/since-sync/since-js) |
| client repository | `npm run e2e` | The SDK against a real server and Postgres; needs `SINCE_BIN` (default `/tmp/since`) and a Postgres superuser |
| repository root | `scripts/llms-full.sh` | Regenerates `llms-full.txt`; commit the result when docs change |

## What to read, in order

1. [llms.txt](../llms.txt): the index of these docs.
2. [Concepts](concepts.md): scopes, cursors, versions, conflicts, deletes.
3. [Client guide](client-guide.md): what the SDK does and what the app must do.
4. [Client repository README](https://github.com/since-sync/since-js): options and the tables the SDK keeps.
5. [Pull and check](reference/api/pull.md), [push](reference/api/push.md), [row versions](reference/api/version.md), and [openapi.yaml](reference/api/openapi.yaml).
6. [Configuration](reference/configuration.md).
7. [Troubleshooting](troubleshooting.md): every error message, its cause and its fix.
8. [Client core design](design/client-core.md), only if you change the SDK or write a host.

[llms-full.txt](../llms-full.txt) is the same docs concatenated in reading order (without the design notes), for a single read.
