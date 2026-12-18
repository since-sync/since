# Quickstart: Since and Postgres in one command

This brings up a Postgres database with a small to-do table and a Since server in front of it. You need Docker and nothing else: no Go, no Postgres, no compiler.

Everything here is for trying Since on your own machine. The passwords and the token secret are fixed and public.

## Start it

```sh
git clone https://github.com/since-sync/since
cd since/quickstart
docker compose up -d --build
```

The first run builds the server inside Docker and takes a few minutes. You should see `postgres` become healthy and `since` start. The server is then at `http://localhost:8080`.

If port 8080 is already in use, start it on another one, `SINCE_PORT=8082 docker compose up -d --build`, and use that port in place of 8080 in the commands below.

The server's first log lines include two warnings (`max_slot_wal_keep_size` and `auth.audience`) and a line saying `since_changes` needs a rebuild. All three are expected on a first start of this example. Because it is built from the source on your machine, this server reports its version as `dev`.

## Make a first pull

The example has two teams, `red` and `blue`. A token says which team a device belongs to. Make one for `red` and pull:

```sh
TOKEN=$(docker compose run --rm token red)
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

The first time, the token line downloads a small image and prints its progress; the token still ends up in `TOKEN`.

You should see JSON with two tasks, "Buy milk" and "Fix the gate". The third task in the table belongs to team `blue` and is not sent.

A token lasts one hour. Run the first line again for a new one.

## Change something in the database

```sh
docker compose exec postgres psql -U postgres -d todo \
  -c "INSERT INTO tasks (team_id, title) VALUES ('red', 'Call the plumber')"
```

Pull again with the `cursor` value from the last answer, whole, and only the new task comes back:

```sh
CUR='v2.eyJ...'    # the cursor from your first pull
curl -s "localhost:8080/sync/pull?cursor=$CUR" -H "Authorization: Bearer $TOKEN"
```
 [Getting started](../docs/getting-started.md) continues from here: pushing an edit, and what happens when two edits race. Use the commands there from step 7 on.

## Connect an app

Point the client SDK at `http://localhost:8080` and give it the token:

```sh
npm install @since-sync/client better-sqlite3
```

The [guide](https://since-sync.github.io/since/client/first-sync.html) shows the few lines of code. From a phone on your Wi-Fi, start the quickstart with `SINCE_BIND=0.0.0.0 docker compose up -d` and use your computer's address in place of `localhost`.

## Settings

| Variable | Default | What it does |
| --- | --- | --- |
| `SINCE_PORT` | `8080` | The port the server is published on. |
| `SINCE_BIND` | `127.0.0.1` | The address it is published on. `0.0.0.0` opens it to your network. |
| `PG_PORT` | `54330` | The port Postgres is published on, for your own `psql`. |
| `SINCE_JWT_SECRET` | a fixed value | The secret that tokens are signed with. |

Set them in front of the command, for example `SINCE_PORT=8082 docker compose up -d`.

## Look inside, stop, and remove

```sh
docker compose logs -f since        # one line per pull and push; Ctrl-C to leave
```

```sh
docker compose down                 # stop; the data is kept
docker compose down -v              # stop and delete the data
```

After `docker compose down`, `docker compose up -d` starts it again with the same data. `--build` is needed again only after the source changes.

## What it runs

- `postgres`: Postgres 16 with `wal_level=logical`. On first start it applies `examples/todo/setup.sql` (the table, three rows and the role Since connects as) and `since-setup.sql` (what `since setup` prints for this example: Since's own table and the publication).
- `since`: the server, built from this repository, with `examples/todo/since.json` as its config.
- `token`: a small script that prints a development token. It runs only when you ask for it.

For your own database, start from [Getting started](../docs/getting-started.md) or the [guide](https://since-sync.github.io/since/).
