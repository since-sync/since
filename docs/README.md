# Since documentation

Start with [Getting started](getting-started.md), then read [Concepts](concepts.md). An index for coding agents is [llms.txt](../llms.txt).

**Guides**

- [Getting started](getting-started.md): run Since against Postgres and sync your first rows with `curl`.
- [Concepts](concepts.md): scopes, cursors, versions, conflicts and deletes.
- [Client guide](client-guide.md): the SDK for your app: open your SQLite file, construct the client, write SQL. Events, adopting a table, the hooks for other storage.
- [For coding agents](for-coding-agents.md): commands to stand up a server locally, the checks to run, and what to read in order.
- [How push works](how-push-works.md): what the server does with a push, step by step.
- [Deployment](deployment.md): Docker, Kubernetes, systemd, the local journal, monitoring and alerts.
- [For the database administrator](dba.md): what Since adds, grants, the writer lease, purge, restores.
- [Troubleshooting](troubleshooting.md): every error message, its cause and its fix.

**Reference**

- [Configuration](reference/configuration.md): the config file and the environment.
- [Pull and check](reference/api/pull.md), [Push](reference/api/push.md), [Row versions](reference/api/version.md), [OpenAPI](reference/api/openapi.yaml): the HTTP API.
- [PostgreSQL](connectors/postgres.md): the change feed, the replication slot and the publication.
- [MongoDB](connectors/mongodb.md): the change stream, the role, what is supported, and a local replica set.
- [SQL Server](connectors/sqlserver.md): Change Tracking, the one second idle poll, retention, what your DBA will ask, and what is supported.
