# Since

Since is an open-source, offline-first sync server: it adds offline sync to an app that already has a Postgres, MongoDB or SQL Server database (MongoDB and SQL Server are experimental), for React Native, Expo and Node developers: a small server follows your database's change feed, and a client SDK keeps the app's own SQLite file current while you read and write it with plain SQL.

**How this was built.** Since was designed and directed by one engineer with ten years of building and researching offline sync systems. Most of the code was written by AI agents under that direction. Every decision was made by a human, and every change had to pass the test suites before it was kept (see the [beta notes](docs/beta-notes.md)). Contributions are welcome from people and from AI agents alike, on the same terms: the tests pass, and a named person answers for the change.

- **Your database stays yours.** No extra columns or triggers on your tables. Since keeps one table of its own, `since_changes`, in a separate `since` schema. Your web app and jobs keep writing as they do, and their changes reach devices.
- **The device keeps its own SQLite.** Since is a transport, not a database. The SDK saves pulled rows into your SQLite file, notices your writes, and pushes them. Other storage (Room, Core Data, IndexedDB) works over the same HTTP API.
- **Scoping is a column.** Name your tenant or team columns once; the JWT you already issue says which values a device holds.
- **No silent overwrites.** A device pushes each row whole, and a per-table strategy you choose (latest timestamp wins, device always wins, or create-only) decides whether it is written. A row not written comes back with the database's row, so the device knows.
- **Small to run.** One binary, one JSON config, one SQLite journal that holds no row data.

```
Your database ──change feed──▶ Since ──check / pull / push──▶ SDK ──▶ the app's SQLite
      ▲                          │
      └──── pushed writes ───────┘
```

## Install

| Way | For | How |
| --- | --- | --- |
| **Quickstart** | Trying it in five minutes | `cd quickstart && docker compose up -d --build` brings up Postgres with an example table and a Since server. See [quickstart/](quickstart/). |
| **Container image** | Running it | `docker pull ghcr.io/since-sync/since` (linux/amd64 and linux/arm64). See [Deployment](docs/deployment.md#docker). |
| **Binary** | A small box, or no Docker | One static file per system (Linux x86-64, arm64 and armv7, macOS, Windows) on the [Releases page](https://github.com/since-sync/since/releases). Unpack it and run `./since version`. |
| **From source** | Changing it | `make build`, below. |

The binaries are built without cgo: they run anywhere, and they run without the local journal that the image and a `make build` have (the server then reads `since_changes` directly). The Windows binary is not tested.

## Quickstart, server

Needs Go 1.24, `psql`, `openssl`, `python3` and `curl` (the last three only for this example's token and test request), a C compiler for the local journal (optional: `make build-nocgo` builds without one), and a Postgres with `wal_level = logical` where you can connect as a superuser. This uses the todo example; [Getting started](docs/getting-started.md) explains each step and shows how to point it at your own database.

```sh
git clone https://github.com/since-sync/since && cd since && make build
createdb todo && psql -d todo -f examples/todo/setup.sql   # as a superuser: example table, and the role Since uses
export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_NAME=todo \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=since SYNC_DB_TLS=false
export SINCE_JWT_SECRET=$(openssl rand -hex 32)

set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
./since serve --config examples/todo/since.json &
TOKEN=$(python3 examples/todo/token.py red)                  # a development token for team "red"
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

The config is `examples/todo/since.json`:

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

`since setup` only prints SQL; you review it and apply it as a database administrator. In production, point `jwks` at your auth provider's key set instead of a shared secret.

## Quickstart, client

Node with better-sqlite3 is shown; on React Native pass your expo-sqlite or op-sqlite handle as `db` and add a `connectivity` option ([client repository](https://github.com/since-sync/since-js)). Install it with `npm install @since-sync/client better-sqlite3`.

```ts
import Database from "better-sqlite3";
import { SinceClient } from "@since-sync/client";

const db = new Database("app.db");                  // 1. open your SQLite file
db.pragma("journal_mode = WAL");

const since = new SinceClient({                     // 2. construct the client
  baseUrl: "http://localhost:8080",
  db,
  token: () => process.env.TOKEN!,                  // your auth provider's job in a real app
  onEvent: (e) => e.kind === "tables-changed" && console.log("changed:", e.tables),
});
await since.ready;
await since.syncOnce();                             // wait for the first sync

console.log(db.prepare("SELECT title, done FROM tasks").all());

db.prepare("UPDATE tasks SET done = 1, updated_at = ? WHERE title = 'Buy milk'")
  .run(new Date().toISOString());                   // 3. write SQL, as always
since.notifyChanged();                              // better-sqlite3 has no change hook
```

The SDK created the `tasks` table in your file on the first pull; your update is captured and pushed about two seconds later. Run `psql -d todo -c "select title, done from tasks"` to see it arrive. The client repository's [`examples/node-demo`](https://github.com/since-sync/since-js/tree/main/examples/node-demo) is a runnable two-device version.

## Documentation

**Start with the guide: [since-sync.github.io/since](https://since-sync.github.io/since/).** It walks through the server, the client and worked examples, step by step. The pages below are the reference.

| | |
| --- | --- |
| [llms.txt](llms.txt), [llms-full.txt](llms-full.txt) | An index of these docs for coding agents, and the docs concatenated in reading order. |
| [Getting started](docs/getting-started.md) | Run Since against Postgres and sync your first rows with `curl`, in ten minutes. |
| [Client guide](docs/client-guide.md) | The SDK: open, construct, write SQL; events, adopting an existing table, soft deletes, the hooks. |
| [Concepts](docs/concepts.md) | Scopes, cursors, versions, conflicts and deletes. |
| [HTTP API](docs/reference/api/) | [Pull and check](docs/reference/api/pull.md), [push](docs/reference/api/push.md), [row versions](docs/reference/api/version.md), and the same as [OpenAPI](docs/reference/api/openapi.yaml). |
| [Configuration](docs/reference/configuration.md) | Every field of the config file and environment. |
| [client repository](https://github.com/since-sync/since-js) | Options, tables the SDK keeps, the scheduler, background work. |
| [How push works](docs/how-push-works.md) | What the server does with a push: ordering, locking, writing, step by step. |
| [Deployment](docs/deployment.md) | Docker, Kubernetes, systemd, the journal, monitoring and alerts. |
| [PostgreSQL](docs/connectors/postgres.md), [MongoDB](docs/connectors/mongodb.md), [SQL Server](docs/connectors/sqlserver.md) | How each change feed works and what it needs. |
| [Troubleshooting](docs/troubleshooting.md) | Every error message, its cause and its fix. |
| [For coding agents](docs/for-coding-agents.md) | Commands to stand up a server locally, the checks to run, and what to read in order. |
| [Design](docs/design/client-core.md), [roadmap](design/roadmap.md) | How the client core and the SQLite host are specified, and what is planned. |

## Requirements

- **A database Since can follow:**

  | Database | Status |
  | --- | --- |
  | PostgreSQL | Supported in the beta. Logical replication (`wal_level = logical`). Tested on 16 and 17. |
  | MongoDB | Experimental. It passes the same acceptance, client and restart-and-kill soak tests as PostgreSQL, but has far fewer hours of running behind it, and two fixes made on 2026-12-15 (the purge under load, and the write lease) have not yet been re-proven in a long run. A replica set (a single node is enough), version 7.0 or later; tested on 7.0, with 8.0 in a non-blocking test job. Not supported: standalone servers, sharded clusters, views, time-series collections, and a writable collection whose `_id` is not an ObjectId or a UUID. See [the MongoDB page](docs/connectors/mongodb.md). |
  | SQL Server | Experimental. It passes the same tests as PostgreSQL. It first ran against a real server on 2026-12-13, and two data defects (text conversion and TRUNCATE detection) were found and fixed in the release review. Change Tracking (no CDC and no Enterprise edition needed). Tested on SQL Server 2022 (2019 in a non-blocking job); 2016, Azure SQL Database and Managed Instance are expected to work and not yet tested. A table devices write needs a single `uniqueidentifier` key. See [the SQL Server page](docs/connectors/sqlserver.md). |
  | MySQL | Planned. |

  Experimental means: use it for trials and for data you can restore. It becomes supported when the checks listed in the [beta readiness notes](docs/design/beta-readiness.md) pass, which is a README change, not a new release. The [beta notes](docs/beta-notes.md) list what this beta was tested with and its known limits, and the guide's [benchmarks](site/server/benchmarks.md) show how it behaves under load.
- **A UUID primary key on every table devices write.** Devices create rows offline and mint their keys. [Migrating an integer key](docs/troubleshooting.md#migrating-to-uuid-keys) keeps the integer for existing code. Tables devices only read (`writable: false`) keep any single-column key, and a reference table every device receives in full (statuses, units) is declared with `"scopes": false`.
- **A JWT issuer** you already use, or a shared secret for internal services.
- **Persistent local or block storage** for the journal.

Since is pre-release: the protocol only adds fields and never changes the meaning of existing ones, but expect rough edges.

**Not in this release: optimized transport for large rows.** Every row travels whole inside a JSON pull page, paged by row count only. There is no per-table paging for wide rows, no byte cap per page, and no separate path for files. A table with large columns (base64 images, scanned documents, long JSON bodies) can produce pages of hundreds of megabytes. Until this lands, `exclude` such columns from sync and fetch the files through your own API. See [Large rows](docs/reference/api/pull.md#large-rows).

## Build

```sh
make build                      # Go 1.24+ and a C compiler (the SQLite journal uses cgo); make build-nocgo needs none
./since check-config --config since.json
./since serve --config since.json
```

Or build the container image: `docker build -t since .` (see [Deployment](docs/deployment.md#docker)).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Design notes behind the protocol and the roadmap are in [design/](design/).

## License

[Apache-2.0](LICENSE)
