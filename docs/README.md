# Since documentation

Start with [Getting started](getting-started.md), then read [Concepts](concepts.md).

**Guides**

- [Getting started](getting-started.md): run Since against Postgres and sync your first rows with `curl`.
- [Concepts](concepts.md): scopes, cursors, versions, conflicts and deletes.
- [Client guide](client-guide.md): the sync loop for your app, with a runnable TypeScript client.
- [How push works](how-push-works.md): what the server does with a push, step by step.
- [Deployment](deployment.md): Docker, Kubernetes, systemd, the local journal, monitoring and alerts.
- [For the database administrator](dba.md): what Since adds, grants, the writer lease, purge, restores.
- [Troubleshooting](troubleshooting.md): every error message, its cause and its fix.

**Reference**

- [Configuration](reference/configuration.md): the config file and the environment.
- [Pull and check](reference/api/pull.md), [Push](reference/api/push.md), [Row versions](reference/api/version.md): the HTTP API.
- [PostgreSQL](connectors/postgres.md): the change feed, the replication slot and the publication.
- [MongoDB](connectors/mongodb.md): the change stream, the role, what is supported, and a local replica set.
