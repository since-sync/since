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

Use the published image, `ghcr.io/since-sync/since`, as described in [Install]({% link server/install.md %}#container-image). To build it yourself from the repository instead:

```sh
docker build -t since --build-arg VERSION=$(git describe --tags --always) .
```

Then run it, with the image name `since` for your own build:

```sh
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

```sh
docker logs -f since
docker stop since
docker start since
```

You should see: the log lines of the server, one per pull and push.

## As a service on Linux (systemd)

This runs the binary as its own user and starts it again if it stops. The file names below are suggestions. Use your own if you like.

Make the user, put the binary and the config in place, and write the secrets file:

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin since
sudo install -m 0755 since /usr/local/bin/since
sudo install -d /etc/since
sudo install -m 0644 since.json /etc/since/since.json
sudo install -m 0600 /dev/null /etc/since/env
```

You should see: nothing printed. `/etc/since/since.json` is your config file. It holds no secrets. `/etc/since/env` is empty and only root can read it. Put the database connection and any secret your config refers to in it, one `NAME=value` per line, with no quotes and no `export`:

```
SYNC_DB_TYPE=postgres
SYNC_DB_HOST=db.example.com
SYNC_DB_NAME=app
SYNC_DB_USER=since
SYNC_DB_PASSWORD=...
SINCE_JWT_SECRET=...
```

`SINCE_JWT_SECRET` is needed only if your config reads it, as the quickstart's `since.json` does with `"jwks": "secret:${SINCE_JWT_SECRET}"`. The other variables are the `SYNC_DB_*` ones from [Install]({% link server/install.md %}#container-image).

Now the unit file:

```ini
# /etc/systemd/system/since.service
[Unit]
Description=Since sync server
After=network-online.target
Wants=network-online.target

[Service]
User=since
StateDirectory=since
StateDirectoryMode=0700
WorkingDirectory=/var/lib/since
EnvironmentFile=/etc/since/env
ExecStart=/usr/local/bin/since serve --config /etc/since/since.json
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

`StateDirectory` makes `/var/lib/since` on the first start, owned by the `since` user. The working directory is there, so the local journal, `since-changes.db`, lands in it. Start it and check that it answers:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now since
curl -i localhost:8080/healthz
```

You should see: output starting with `HTTP/1.1 204 No Content`. If you do not, the log below says why.

Daily use:

```sh
sudo systemctl status since
sudo systemctl restart since
sudo systemctl stop since
journalctl -u since -f
```

You should see: the log lines of the server, one per pull and push. `systemctl stop` sends `SIGTERM`, which makes the server shut down cleanly. To keep a log file of its own on the box, see [Small boxes and routers]({% link server/small-boxes.md %}).

## As a service on macOS (launchd)

{: .note }
Not tested yet. The steps below use the macOS tools as documented by Apple. They have not been run against Since.

launchd has no setting for an environment file. A small script reads the file and starts Since, so the secrets stay out of the plist. Use a folder you own. This example uses `~/since`:

```sh
mkdir -p ~/since
cp since since.json ~/since/
touch ~/since/env && chmod 600 ~/since/env
```

Put the same `NAME=value` lines as in the Linux section into `~/since/env`. Then write `~/since/run.sh`, and make it runnable with `chmod 700 ~/since/run.sh`:

```sh
#!/bin/sh
set -a
. "$HOME/since/env"
set +a
cd "$HOME/since"
exec ./since serve --config since.json
```

Then write the plist as `~/Library/LaunchAgents/com.example.since.plist`. Replace `YOU` with your user name, because a plist does not expand `$HOME`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.example.since</string>
  <key>ProgramArguments</key>
  <array><string>/Users/YOU/since/run.sh</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardErrorPath</key><string>/Users/YOU/since/since.log</string>
  <key>StandardOutPath</key><string>/Users/YOU/since/since.log</string>
</dict>
</plist>
```

Start, stop and read the log:

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.example.since.plist
launchctl bootout gui/$(id -u)/com.example.since
tail -f ~/since/since.log
```

The first line starts it. It then runs while you are logged in. The second line stops it. The third shows the log, which holds one line per pull and push. The local journal, `since-changes.db`, is written to `~/since`, because the script changes into that folder.

Kubernetes and Compose examples are in the repository's `docs/deployment.md`.

## Backups

Back up the config, the secrets and the database, including `since.since_changes`. Do not back up the local journal: it is rebuilt from the database.

## Restarting

Clients keep their cursors across restarts. A new process checks the config and the database before it serves anything. Restart after you change the config, then run `since check-config` first.
