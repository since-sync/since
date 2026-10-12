# Since

**Keep your database. Keep your local storage. Add sync.**

Since is an open-source synchronization server for existing applications. It reads your database's native change feed, delivers scoped changes to clients over a three-call HTTP API, and writes client changes back with conflict detection the server owns.

- No proprietary database on the server or the client.
- No sync rules or sync queries to write and maintain.
- No SDK you have to rebuild your app around.
- One static binary, one SQLite file, one JSON config.

> Status: pre-release. Pull-only sync on PostgreSQL runs end to end: logical replication fills the journal, bootstrap and incremental pull serve clients over HTTP, and push with field-level merge works in pull-push mode. MongoDB has catalog validation only. See [docs/requirements.md](docs/requirements.md), [docs/roadmap.md](docs/roadmap.md), and the protocol under [docs/protocol](docs/protocol).

## How it works

```
Your database ──native change feed──▶ since ──check / pull / push──▶ your clients
Postgres · MongoDB · MySQL · SQL Server                             SQLite · Room · IndexedDB · yours
```

**Scoping is a column, not a rule.** Tell Since which columns are your tenant and site. Grants arrive in the JWT you already issue (Since never mints a token of its own), and we recommend encrypting that claim with `scopeCipher`. A row is delivered only when every declared scope column matches the token.

**Writes go back to your database.** Every push is a compare-and-set against the version the client last saw. The server detects stale writes from its own journal before touching the database, then verifies against the row inside the transaction. Nothing is written blind.

**The server holds metadata, never your data.** The journal records what changed (table, key, operation, scopes, hash); rows are read from your database when a client asks. Delete the journal and Since rebuilds it.

## Quick look

```json
{
  "mode": "pull",
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "https://auth.example.com/.well-known/jwks.json",
    "scopeClaim": "scope"
  },
  "defaults": { "scopes": { "tenant_id": true, "site_id": true } },
  "tables": {
    "employees": { "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } }
  }
}
```

```sh
export SYNC_DB_TYPE=postgres SYNC_DB_HOST=db.internal SYNC_DB_NAME=app \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=...
since serve --config since.json
```

A client with a token carrying `["tenant:42", "site:7"]` then calls `check`, `pull`, and `push`. That's the whole public surface. Every field is documented in [docs/configuration.md](docs/configuration.md); `since check-config` validates the file against itself and against your database's catalog, and `since schema` prints the JSON Schema.

## Requirements

- **Every synced table has a single-column UUID primary key.** Postgres `uuid`, SQL Server `uniqueidentifier`, or a MongoDB `_id` that is an ObjectId or a binary UUID. Devices create rows offline and mint their keys themselves, so a row has one identity everywhere and nothing is ever renumbered. Integer, sequence, composite, and text keys are refused by `check-config`.
- The database's native change feed is enabled: logical replication on Postgres, a replica set on MongoDB.
- Persistent local or block storage for the journal (see [docs/deployment.md](docs/deployment.md)).

## Integration levels

- **Level 1: the API.** Three HTTP calls, an opaque cursor, a JSON change format. You own local persistence and change capture. Works with any storage engine in any language.
- **Level 2: the SDK.** Brings no database. Hand it your database handle and an adapter applies pulls, captures local changes, suppresses echoes, and keeps an outbox. Ships with an explicit list of supported engines; anything else is Level 1.

## Database support

| Tier | Database | Mechanism |
| --- | --- | --- |
| 1 | PostgreSQL | Logical replication (`pgoutput`) |
| 1 | MongoDB | Change streams |
| 2 | MySQL / MariaDB | Row-format binlog with GTIDs |
| 2 | SQL Server | Change Tracking |

Postgres ships first.

## Building and running

```sh
go build ./cmd/since
since check-config --config since.json   # file + catalog validation
since serve --config since.json --listen :8080
```

Requires Go 1.24 or later. The SQLite journal currently uses a cgo driver; the switch to a pure-Go driver for a fully static binary is tracked in the roadmap.

To run it in Docker, Compose, Kubernetes, or under systemd, see [docs/deployment.md](docs/deployment.md). The journal needs persistent local or block storage; the server checks this on start.

For local development, `docker compose up -d --wait` starts PostgreSQL (logical WAL, test schema and seed rows loaded) and MongoDB (single-node replica set), and `make test-integration` runs the connector tests against them.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Database connectors and local-storage adapters have a clear extension contract and are the easiest place to start.

## License

[Apache-2.0](LICENSE)
