---
title: Running it
parent: Server
nav_order: 5
description: "The Since commands, the files it writes, and what to back up when you run the server."
---

# Running the server

<span class="label label-green">Available</span>

The server reads its settings from a JSON file and its database connection from environment variables. The file holds no secrets.

## The commands

| Command | Purpose |
| --- | --- |
| `since serve --config since.json` | Run the server. `--listen` sets the address, default `:8080`. |
| `since check-config --config since.json` | Check the file and the database. `--offline` checks the file alone. |
| `since setup --config since.json --role NAME` | Print the SQL that prepares the database. It never connects. |
| `since schema` | Print the config file's JSON Schema, for editors. |
| `since purge --config since.json` | Remove old delete markers from `since_changes` once, by hand. The server also does this on its own schedule. |
| `since rebuild --config since.json` | Rebuild `since_changes` from the tables. Devices keep their positions. Use it when the log says a rebuild is needed and was interrupted. |
| `since version` | Print the build version. |

## Set up the database

Apply the output of `since setup` as a database administrator. Pipe it with `pipefail` so a failure stops the pipe:

```sh
set -o pipefail
since setup -config since.json -role since | psql -v ON_ERROR_STOP=1 -U postgres -d mydb
```

To have a DBA review it first, write it to a file: `since setup -config since.json -role since > since-setup.sql`. Running it again is safe, because it only adds.

## Docker

No image is published yet. Build it from the repository:

```sh
docker build -t since --build-arg VERSION=$(git describe --tags --always) .
docker volume create since-data
docker run -d --name since \
  -v since-data:/var/lib/since \
  -v "$PWD/since.json:/etc/since/since.json:ro" \
  -e SYNC_DB_TYPE=postgres -e SYNC_DB_HOST=db.internal -e SYNC_DB_NAME=app \
  -e SYNC_DB_USER=since -e SYNC_DB_PASSWORD="$SINCE_DB_PASSWORD" \
  -p 8080:8080 \
  since
```

The local journal lives in the volume. It is a copy that the server rebuilds if it is lost, so losing it costs speed, not data.

## systemd

```ini
# /etc/systemd/system/since.service
[Service]
User=since
StateDirectory=since
StateDirectoryMode=0700
WorkingDirectory=/var/lib/since
EnvironmentFile=/etc/since/env
ExecStart=/usr/local/bin/since serve --config /etc/since/since.json
Restart=on-failure
```

To stop the server, send it `SIGTERM` with `kill -TERM`. Kubernetes and Compose examples are in the repository's `docs/deployment.md`.

## Backups

Back up the config, the secrets and the database, including `since.since_changes`. Do not back up the local journal: it is rebuilt from the database.

## Restarting

Clients keep their cursors across restarts. A new process checks the config and the database before it serves anything. Restart after you change the config, then run `since check-config` first.
