---
title: Quick start
parent: Server
nav_order: 1
---

# Quick start with Postgres

<span class="label label-green">Available</span> for Postgres 16 and 17.

In about ten minutes you run Since against a Postgres database and pull a team's rows with `curl`.

{: .note }
You need Go 1.24 or later (higher is fine), a C compiler, `git`, `psql`, `curl`, `openssl`, `python3`, and a Postgres with `wal_level = logical`. Check the level with `SHOW wal_level;`. Changing it needs a restart. On a Mac, Step 0 of [Try it all on one Mac]({% link examples/try-on-mac.md %}) shows how to check each tool and install only the ones that are missing. If `psql` is missing and you do not want to install it, Step 0 below has a way to use `psql` inside Docker.

{: .note }
**Ports:** this page uses 5432 (Postgres) and 8080 (the Since server). Check each is free with `lsof -nP -iTCP:5432 -sTCP:LISTEN` and `lsof -nP -iTCP:8080 -sTCP:LISTEN`. Nothing printed means the port is free. If 5432 is busy, see Step 0. If 8080 is busy, start the server with `--listen :8081` in Step 6 and use `localhost:8081` in the `curl` commands.

## Step 0: A Postgres to use

Skip this step if you already have a Postgres 16 or 17 with `wal_level = logical` and a superuser. Otherwise start one in Docker (Docker Desktop must be running; `docker ps` should print a header line and no error):

```sh
docker run -d --name since-pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres \
  postgres:16 -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8
export PGHOST=localhost PGPORT=5432 PGUSER=postgres PGPASSWORD=postgres
```

If `psql --version` prints `command not found`, you have two choices. Option A: install it (on a Mac, `brew install postgresql@16`; see Step 0 of [Try it all on one Mac]({% link examples/try-on-mac.md %})). Option B: install nothing, and paste this block once in every terminal you use for this page. It runs `psql` inside the `since-pg` container, so every `psql` command below works as written. Files are sent through the keyboard input because the container cannot see your folders, and `-h` and `-p` flags are dropped. This option is not tested on a Mac.

```sh
_since_pg() { docker exec -i -e PGPASSWORD=postgres since-pg "$@"; }
psql() {
  local file="" ; local -a keep ; keep=()
  while [ $# -gt 0 ]; do
    case "$1" in
      -f|--file) file="$2"; shift 2 ;;
      --file=*) file="${1#--file=}"; shift ;;
      -f?*) file="${1#-f}"; shift ;;
      -h|-p|--host|--port) shift 2 ;;
      -h?*|-p?*|--host=*|--port=*) shift ;;
      *) keep+=("$1"); shift ;;
    esac
  done
  if [ -n "$file" ]; then
    _since_pg psql -U postgres "${keep[@]}" -f - < "$file"
  else
    _since_pg psql -U postgres "${keep[@]}"
  fi
}
```

You should see: nothing printed.

Wait a few seconds, then run `psql -d postgres -c "SHOW wal_level;"`. You should see a row with the value `logical`. If port 5432 is already in use (for example by a Postgres you installed with Homebrew), stop that one, or use `-p 5433:5432` and set `PGPORT=5433` and, in Step 3, `SYNC_DB_PORT=5433`. To remove the container later: `docker rm -f since-pg`.

{: .note }
This page uses the `todo` example from the repository's `examples/todo` folder. Words used here are explained on the [Words page]({% link words.md %}).

## Step 1: Build the server

The repository is private. Check your access first:

```sh
git ls-remote https://github.com/since-sync/since
```

You should see: a list of branches. If you see `repository not found` or a password prompt, sign in with `gh auth login` (install the GitHub CLI with `brew install gh`), or use the SSH address `git@github.com:since-sync/since.git` in the `git clone` line below.

Then:

```sh
git clone https://github.com/since-sync/since
cd since
git checkout feature/sqlserver
make build
```

You should see: the command ends with no error text, and a file named `since` appears in the folder. The build takes about a minute the first time, because it downloads the Go libraries.

{: .note }
The branch `feature/sqlserver` is used because it is simply the newest development branch and holds the latest logging and fixes. The `main` branch does not yet have the pull, push and token log lines or the log file, and the pages here describe `feature/sqlserver`. Nothing about SQL Server is needed for this page.

## Step 2: Create the example database

```sh
psql -c "CREATE DATABASE todo"
psql -d todo -f examples/todo/setup.sql
```

You should see: `psql` prints the statements it ran and no line that starts with `ERROR`. The script creates a `tasks` table with three rows and a role named `since`.

## Step 3: Set the connection and the secret

```sh
export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_NAME=todo \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=since SYNC_DB_TLS=false
export SINCE_JWT_SECRET=$(openssl rand -hex 32)
```

You should see: nothing. Run `echo $SINCE_JWT_SECRET` and you see a long line of hex characters.

If your Postgres is not on port 5432, also run `export SYNC_DB_PORT=5433`, with your own port.

{: .warning }
`SYNC_DB_TLS=false` is for a local database without TLS. Leave it out anywhere else.

## Step 4: Set up the database

Since adds one table and a publication. `since setup` prints the SQL and never connects, so you pipe its output into `psql`:

```sh
set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
```

You should see: `psql` runs the script with no `ERROR` line. The `set -o pipefail` line makes the whole command fail if `since setup` fails.

## Step 5: Check the config

```sh
./since check-config --config examples/todo/since.json
```

You should see a first line that says `config examples/todo/since.json: ok`, then a `catalog` line that says `ok, 1 warning(s)`. The warning is expected: the first start fills the change table from your existing rows, so devices receive nothing for a moment.

## Step 6: Start the server

```sh
./since serve --config examples/todo/since.json
```

You should see JSON log lines, including one that says `since listening` with `"addr":"0.0.0.0:8080"`. Leave this terminal running and open a second terminal.

## Step 7: Get a token

In the second terminal, with the same `SINCE_JWT_SECRET`:

```sh
TOKEN=$(python3 examples/todo/token.py red)
```

You should see: nothing. `echo $TOKEN` prints a long string with two dots in it.

## Step 8: Pull the rows

```sh
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

You should see JSON with a `changes` list of two rows, `Buy milk` and `Fix the gate`. The `blue` row is missing because the token is for team `red`. The answer also has a `cursor` string. Keep it, but do not build or read it yourself.

## Next

- Send changes from a device: [Client SDK, first sync]({% link client/first-sync.md %}).
- Run the same steps with two clients on a Mac: [Try it all on one Mac]({% link examples/try-on-mac.md %}).
