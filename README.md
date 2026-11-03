# Since

**Keep your database. Keep your local storage. Add sync.**

Since is an open-source sync server for apps that work offline. It follows your existing database's own change feed, serves each device the rows it is allowed to see over a three-call HTTP API, and writes device edits back to your database with conflict detection the server owns.

- **Your database stays yours.** No extra tables, columns, or triggers. Your web app and jobs keep writing as they do, and their changes reach devices.
- **Your device storage stays yours.** SQLite, Room, Core Data, IndexedDB: the API is JSON over HTTP, and you apply rows however you store them.
- **Scoping is a column.** Name your tenant or team columns once; the JWT you already issue says which values a device holds.
- **No silent overwrites.** A device pushes each row whole, and a per-table strategy you choose (latest timestamp wins, device always wins, or create-only) decides whether it is written. A row not written comes back in the response with the database's row, so the device knows.
- **Small to run.** One binary, one JSON config, one SQLite journal that holds no row data.

## How it works

```
Your database ──change feed──▶ Since ──check / pull / push──▶ devices
      ▲                          │
      └──── pushed writes ───────┘
```

```sh
# Is anything new for me?
curl "$SINCE/sync/check?cursor=$CURSOR" -H "Authorization: Bearer $TOKEN"
# Give it to me.
curl "$SINCE/sync/pull?cursor=$CURSOR"  -H "Authorization: Bearer $TOKEN"
# Here is what I changed.
curl "$SINCE/sync/push" -H "Authorization: Bearer $TOKEN" \
     -d '{"cursor":"...","changes":[{"table":"tasks","key":{"id":"..."},"values":{"id":"...","tenant_id":7,"done":true,"updated_at":"..."}}]}'
```

A whole configuration can be this small:

```json
{
  "mode": "pull-push",
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "https://auth.example.com/.well-known/jwks.json"
  },
  "defaults": {
    "scopes": { "tenant_id": true },
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": {
    "tasks": {},
    "comments": { "scopeFk": { "task_id": "tasks" } }
  }
}
```

## Documentation

| | |
| --- | --- |
| [Getting started](docs/getting-started.md) | Run Since against Postgres and sync your first rows with `curl`, in ten minutes. |
| [Concepts](docs/concepts.md) | Scopes, cursors, versions, conflicts and deletes. |
| [Client guide](docs/client-guide.md) | The sync loop for your app, with a runnable [TypeScript client](examples/client). |
| [How push works](docs/how-push-works.md) | What the server does with a push: ordering, locking, writing, step by step. |
| [Configuration](docs/reference/configuration.md) | Every field of the config file and environment. |
| [API reference](docs/reference/api/) | [Pull and check](docs/reference/api/pull.md), [push](docs/reference/api/push.md), [row versions](docs/reference/api/version.md). |
| [Deployment](docs/deployment.md) | Docker, Kubernetes, systemd, the journal, monitoring and alerts. |
| [PostgreSQL](docs/connectors/postgres.md) | How the change feed works and what it needs. |
| [MongoDB](docs/connectors/mongodb.md) | What it needs, the role, what is and is not supported, and how to get a local replica set. |
| [Troubleshooting](docs/troubleshooting.md) | Every error message, its cause and its fix. |

## Requirements

- **A database Since can follow:**

  | Database | Status |
  | --- | --- |
  | PostgreSQL | Works. Logical replication (`wal_level = logical`). Tested on 16 and 17. |
  | MongoDB | Works, with limits. A replica set (a single node is enough), version 7.0 or later; 8.0 runs in a non-blocking test job and is not yet listed as supported. Not supported: standalone servers, sharded clusters, views, time-series collections, and a writable collection whose `_id` is not an ObjectId or a UUID. The driver is compiled in only with `-tags mongo` for now (`go build -tags mongo ./cmd/since`). See [the MongoDB page](docs/connectors/mongodb.md). |
  | MySQL, SQL Server | Planned. |
- **A UUID primary key on every table devices write.** Devices create rows offline and mint their keys. [Migrating an integer key](docs/troubleshooting.md#migrating-to-uuid-keys) keeps the integer for existing code. Tables devices only read (`writable: false`) keep any single-column key, and a reference table every device receives in full (statuses, units) is declared with `"scopes": false`.
- **A JWT issuer** you already use, or a shared secret for internal services.
- **Persistent local or block storage** for the journal.

Since is a preview: the protocol is stable in shape and only grows, but expect rough edges.

**Not in the preview: optimized transport for large rows.** Every row travels whole inside a JSON pull page, paged by row count only. There is no per-table paging for wide rows, no byte cap per page, and no separate path for files. A table with large columns (base64 images, scanned documents, long JSON bodies) can produce pages of hundreds of megabytes. Until this lands, `exclude` such columns from sync and fetch the files through your own API. See [Large rows](docs/reference/api/pull.md#large-rows).

## Build

```sh
make build                      # Go 1.24+ and a C compiler: the SQLite journal uses cgo
./since check-config --config since.json
./since serve --config since.json
```

Or build the container image: `docker build -t since .` (see [Deployment](docs/deployment.md#docker)).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Design notes behind the protocol and the roadmap are in [design/](design/).

## License

[Apache-2.0](LICENSE)
