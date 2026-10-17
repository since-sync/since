# Getting started

In about ten minutes you will run Since against a Postgres database, pull a team's rows over HTTP, push an edit and a new row back, and watch the server decide an edit that raced with the database. Every request below is plain `curl`, so you see exactly what a client sends and gets.

The files used here are in [`examples/todo`](../examples/todo).

## What you need

- Go 1.24 or later, to build the binary.
- PostgreSQL with `wal_level = logical` (Since is tested on 16 and 17). Check with `SHOW wal_level;`; changing it needs a restart. On a managed service it is a setting: `rds.logical_replication = 1` on RDS and Aurora, `cloudsql.logical_decoding = on` on Cloud SQL, "logical replication" in Neon's project settings. Supabase has it on.
- `curl`, and `python3` for minting a test token.

## 1. Build

```sh
git clone https://github.com/since-sync/since
cd since
make build
```

The build needs Go 1.24 or later and a C compiler (`gcc` or `clang`): the journal's SQLite driver uses cgo, so `CGO_ENABLED=0` produces a binary that cannot open its journal. `check-config` says so if that happens.

## 2. Prepare the database

Create a database and run the example setup as a superuser:

```sh
createdb todo
psql -d todo -f examples/todo/setup.sql
```

That script is short and is the whole list of what Since needs from Postgres:

```sql
CREATE TABLE tasks (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  team_id    text NOT NULL,
  title      text NOT NULL,
  done       boolean NOT NULL DEFAULT false,
  notes      text NOT NULL DEFAULT '',
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tasks_team_id_idx ON tasks (team_id);

CREATE ROLE since LOGIN PASSWORD 'since' REPLICATION;
GRANT USAGE ON SCHEMA public TO since;
GRANT SELECT, INSERT, UPDATE ON tasks TO since;

CREATE PUBLICATION since_pub FOR ALL TABLES;
ALTER TABLE tasks REPLICA IDENTITY FULL;
```

| Line | Why |
| --- | --- |
| `id uuid PRIMARY KEY` | Every table devices write needs a single-column UUID key. Devices create rows offline and mint the key themselves. See [Concepts](concepts.md#keys-are-uuids). |
| `team_id` | The scope column. A token for team `red` sees only `red` rows. |
| `REPLICATION`, `SELECT` | Since reads the change feed and fetches rows. On RDS and Aurora use `GRANT rds_replication TO since` instead of the attribute. |
| `INSERT, UPDATE` | Only for tables devices write to. Since never deletes. |
| `since_pub` | The publication the change feed reads. On a Postgres something else already uses (another Since, a Supabase project with its own publications), pick your own names and set `feed.publication` and `feed.slot` in the config to match. |
| `REPLICA IDENTITY FULL` | Lets Since know which team a deleted row belonged to. |

## 3. Configure

`examples/todo/since.json`:

```json
{
  "mode": "pull-push",
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "secret:${SINCE_JWT_SECRET}"
  },
  "defaults": {
    "scopes": { "team_id": true },
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": {
    "tasks": {}
  }
}
```

- `mode: pull-push` accepts writes from devices. The default, `pull`, is read-only.
- `auth` says how to verify tokens. Here it is a shared secret so you can mint tokens locally. In production you point `jwks` at your auth provider's key set URL and Since verifies the tokens your app already has. Since never issues tokens.
- `defaults.scopes` is inherited by every table. `tasks: {}` means "sync this table with the defaults".
- `defaults.conflictResolution` says what happens when a device pushes a row that already exists: with `latest`, the row whose `updated_at` is later wins. Every table devices write needs a strategy. See [Conflicts](concepts.md#conflicts).

The database connection comes from the environment, never from the file:

```sh
export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_NAME=todo \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=since SYNC_DB_TLS=false
export SINCE_JWT_SECRET=$(openssl rand -hex 32)
```

`SYNC_DB_TLS=false` is for a local database without TLS. Leave it out anywhere else.

## 4. Check the setup

```sh
./since check-config --config examples/todo/since.json
```

```
config examples/todo/since.json: ok
  mode: pull-push
  auth: issuer https://auth.example.com, scope claim "scope", any audience (set auth.audience if this issuer serves other applications)
  journal: retention 168h, deleted keys 365d
  feed: publication since_pub, slot since
  tables (1):
    tasks: scopes team_id (latest by updated_at)
database: type=postgres host=localhost port=5432 name=todo user=since schema=public tls=false
catalog: ok
```

`check-config` reads the file, then connects and checks the database against it: the table exists, the key is a UUID, the role has its privileges, the publication covers the table, replica identity is full. Anything wrong is reported with the statement that fixes it. Run it in CI with `--offline` to check the file alone.

## 5. Start the server

```sh
./since serve --config examples/todo/since.json
```

```
{"level":"WARN","msg":"auth.audience is not set: tokens this issuer mints for other applications are accepted; ..."}
{"level":"INFO","msg":"since listening","addr":":8080","mode":"pull-push","tables":1,"journal":"since.db",...}
{"level":"INFO","msg":"created replication slot","slot":"since","at":"0/2751258"}
{"level":"INFO","msg":"feed streaming","slot":"since","publication":"since_pub","from":"0/2751258"}
```

It listens on port 8080; `--listen :9000` picks another. The server created a replication slot and is following the database's changes. It keeps one file, `since.db`, the journal of which rows changed. Leave it running and open a second terminal (with the same `SINCE_JWT_SECRET`).

## 6. Get a token

```sh
TOKEN=$(python3 examples/todo/token.py red)
```

The token is an ordinary JWT. The part Since cares about is the scope claim:

```json
{ "iss": "https://auth.example.com", "sub": "dev-user", "exp": 1792000000, "scope": ["team_id:red"] }
```

## 7. First pull

A device with nothing stored pulls with no cursor:

```sh
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

```json
{
  "cursor": "c:e861fd3f.5be2c1d0:0",
  "more": false,
  "bootstrap": true,
  "changes": [
    {
      "table": "tasks",
      "key": { "id": "61a376ab-e093-466c-a285-e444ecb566c3" },
      "op": "upsert",
      "version": "h:ae2f2f52eae315ce4033196364ff2753",
      "row": { "id": "61a376ab-...", "team_id": "red", "title": "Buy milk", "done": false, "notes": "", "updated_at": "..." }
    },
    {
      "table": "tasks",
      "key": { "id": "9d8fa6d1-0f93-4714-8dce-e954c7a258e7" },
      "op": "upsert",
      "version": "h:86dc3219f904698da1f0edbb038f851c",
      "row": { "id": "9d8fa6d1-...", "team_id": "red", "title": "Fix the gate", "done": false, "notes": "", "updated_at": "..." }
    }
  ]
}
```

Two rows, not three: the `blue` task is outside the token's scope. The device stores each row, then stores the `cursor`. Your ids and versions will differ.

## 8. First push

Mark "Buy milk" done, and create a task. The device sends each row whole, as it holds it, with `updated_at` set to the time of the edit; it mints the new row's UUID itself. Replace the ids and cursor below with the ones your pull returned, and the rows' other values with what your pull returned:

```sh
NEW=$(python3 -c "import uuid; print(uuid.uuid4())")
NOW=$(python3 -c "import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat())")

curl -s localhost:8080/sync/push -H "Authorization: Bearer $TOKEN" -d '{
  "cursor": "c:e861fd3f.5be2c1d0:0",
  "changes": [
    { "table": "tasks", "key": { "id": "61a376ab-e093-466c-a285-e444ecb566c3" },
      "values": { "id": "61a376ab-e093-466c-a285-e444ecb566c3", "team_id": "red", "title": "Buy milk",
                  "done": true, "notes": "", "updated_at": "'$NOW'" } },
    { "table": "tasks", "key": { "id": "'$NEW'" },
      "values": { "id": "'$NEW'", "team_id": "red", "title": "Call the plumber",
                  "done": false, "notes": "", "updated_at": "'$NOW'" } }
  ]
}'
```

```json
{
  "results": [
    { "table": "tasks", "key": { "id": "61a376ab-..." }, "status": "applied",
      "version": "h:eb218fe0b83a50741ac7cebe9eda6fd4",
      "row": { "id": "61a376ab-...", "team_id": "red", "title": "Buy milk", "done": true, "notes": "", "updated_at": "..." },
      "applied": ["done", "updated_at"] },
    { "table": "tasks", "key": { "id": "a66e3288-..." }, "status": "applied",
      "version": "h:6f130d5f07a98070997c2e2ac9c14520",
      "row": { "id": "a66e3288-...", "team_id": "red", "title": "Call the plumber", "done": false, "notes": "", "updated_at": "..." },
      "applied": ["done", "notes", "team_id", "title", "updated_at"] }
  ],
  "cursor": "c:e861fd3f.5be2c1d0:0"
}
```

There is no "insert" or "update" in the request, and no version. The first key is in the database, so the table's strategy decides: the pushed `updated_at` is later than the database's, so the row is written, and only the columns that differ (`applied`). The second key is not in the database, so it is a new row. Each result carries the row as it now stands; the device stores it.

## 9. Pull again

```sh
curl -s "localhost:8080/sync/check?cursor=c:e861fd3f.5be2c1d0:0" -H "Authorization: Bearer $TOKEN"
```

```json
{"hasChanges":true,"cursor":"c:e861fd3f.5be2c1d0:2"}
```

```sh
curl -s "localhost:8080/sync/pull?cursor=c:e861fd3f.5be2c1d0:0" -H "Authorization: Bearer $TOKEN"
```

The two rows you pushed come back, with the same versions push returned. A device that already holds a row at that version may skip it. Every write reaches every device through the same path, whether it came from a device, your web app, or `psql`.

## 10. A race with the database

Change a row and delete another directly in the database, as your web app would. A back-office write that should win over devices sets `updated_at` too:

```sql
UPDATE tasks SET title = 'Fix the back gate', updated_at = now() WHERE title = 'Fix the gate';
DELETE FROM tasks WHERE title = 'Call the plumber';
```

Now the device, which has not pulled, pushes both rows as it edited them offline, earlier in the day (the `updated_at` below stands for that earlier edit):

```sh
curl -s localhost:8080/sync/push -H "Authorization: Bearer $TOKEN" -d '{
  "cursor": "c:e861fd3f.5be2c1d0:2",
  "changes": [
    { "table": "tasks", "key": { "id": "9d8fa6d1-0f93-4714-8dce-e954c7a258e7" },
      "values": { "id": "9d8fa6d1-0f93-4714-8dce-e954c7a258e7", "team_id": "red", "title": "Fix the gate latch",
                  "done": false, "notes": "bring a screwdriver", "updated_at": "2026-01-01T09:00:00.000Z" } },
    { "table": "tasks", "key": { "id": "'$NEW'" },
      "values": { "id": "'$NEW'", "team_id": "red", "title": "Call the plumber",
                  "done": true, "notes": "", "updated_at": "2026-01-01T09:00:00.000Z" } }
  ]
}'
```

```json
{
  "results": [
    { "table": "tasks", "key": { "id": "9d8fa6d1-..." }, "status": "conflict",
      "version": "h:0fc0bebf9ab4c5b6ea458255c28a4410",
      "current": { "id": "9d8fa6d1-...", "team_id": "red", "title": "Fix the back gate", "done": false, "notes": "", "updated_at": "..." },
      "missed": [3] },
    { "table": "tasks", "key": { "id": "a66e3288-..." }, "status": "gone", "missed": [4] }
  ],
  "cursor": "c:e861fd3f.5be2c1d0:2"
}
```

- **`conflict`.** The database's `updated_at` is later than the device's, so `latest` kept the database's row and wrote nothing. `current` is that row; the device replaces its copy with it and may show the user what they had. `latest` decides whole rows, so the device's `notes` were not written either: data that must survive alongside other edits belongs in rows of its own. See [Conflicts](concepts.md#conflicts).
- **`gone`.** The row was deleted on the server. The delete stands and the device drops its copy.

The server log has a line for the conflict, with who sent it:

```
{"level":"INFO","msg":"push conflict","table":"tasks","key":"9d8fa6d1-...","status":"conflict","subject":"dev-user"}
```

## Next

- [Concepts](concepts.md): scopes, cursors, versions, conflicts and deletes, in one read.
- [Client guide](client-guide.md): the sync loop a real app runs, in TypeScript.
- [Configuration](reference/configuration.md): every field.
- [Deployment](deployment.md): Docker, Kubernetes, systemd, monitoring.
