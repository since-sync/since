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

The build needs Go 1.24 or later and a C compiler (`gcc` or `clang`): the local journal's SQLite driver uses cgo, so a binary built with `CGO_ENABLED=0` (`make build-nocgo`, no C compiler needed) has no local journal: pull and check read `since_changes` in your database instead. That lacks nothing else, and is only slower and a heavier read load on the database.

## 2. Prepare the database

Create a database and run the example setup as a superuser:

```sh
createdb todo
psql -d todo -f examples/todo/setup.sql
```

That script creates the example table and the role Since connects as. Since's own table and the publication come from `since setup` in step 4, so the script is short:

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

INSERT INTO tasks (team_id, title) VALUES
  ('red',  'Buy milk'),
  ('red',  'Fix the gate'),
  ('blue', 'Not yours');

CREATE ROLE since LOGIN PASSWORD 'since' REPLICATION;
GRANT USAGE ON SCHEMA public TO since;
GRANT SELECT, INSERT, UPDATE ON tasks TO since;
```

| Line | Why |
| --- | --- |
| `id uuid PRIMARY KEY` | Every table devices write needs a single-column UUID key. Devices create rows offline and mint the key themselves. See [Concepts](concepts.md#keys-are-uuids). |
| `team_id` | The scope column. A token for team `red` sees only `red` rows. |
| `REPLICATION`, `SELECT` | Since reads the change feed and fetches rows. On RDS and Aurora use `GRANT rds_replication TO since` instead of the attribute. |
| the three `INSERT` rows | Seed data for the steps below: two `red` tasks and one `blue` one. Step 7 relies on them. |
| `INSERT, UPDATE` | Only for tables devices write to. Since never deletes. |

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

## 4. Set up the database, then check it

Since adds exactly one table to the database, `since.since_changes`, in a `since` schema, and nothing to your tables. It reads changes through a publication that lists your synced tables. `since setup` prints the SQL that creates both. It never connects to anything: you read the SQL and apply it as a database administrator. It needs no secrets either, so it runs anywhere the config file is, even where `SINCE_JWT_SECRET` is not set.

```sh
set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
```

`set -o pipefail` makes the pipeline fail when `since setup` fails (an unreadable config, say), so `psql` is never left to run an empty script and report success.

`--role` is the role Since connects as (it defaults to `SYNC_DB_USER`). On a database you do not administer, write the SQL to a file and give it to your DBA instead:

```sh
./since setup --config examples/todo/since.json --role since > since-setup.sql
```

For the todo example the script is:

```sql
-- Generated by `since setup`. Review it, then apply it as a database
-- administrator. Running it again is safe: it only adds what is missing
-- and never drops, alters or re-creates anything already there. Since
-- itself updates the rows of this table constantly once it runs; the
-- script does not. Apply it with `psql -v ON_ERROR_STOP=1`.
-- It runs as two transactions: the schema first, then the publication.

BEGIN;

-- The schema and table Since owns. Nothing is added to your tables.
CREATE SCHEMA IF NOT EXISTS since;

CREATE TABLE IF NOT EXISTS since.since_changes (
  source_table text      NOT NULL,   -- '~since' for Since's own bookkeeping rows
  doc_id     text        NOT NULL,   -- canonical key text; its sort order is never relied on
  scope      text        NOT NULL,   -- canonical scope key; '*' for scopes:false tables; '' when in no scope
  version    text,                   -- h:<32 hex>; NULL when unknown
  edits      integer,                -- how many times it changed; server-internal
  position   bigint,                 -- the cursor
  txn        bigint,                 -- position of the first change of the same source transaction
  changed_at timestamptz,            -- source commit time
  parent     text,                   -- scopeFk parent key, for children
  deleted    boolean     NOT NULL DEFAULT false,
  data       jsonb,                  -- bookkeeping values on '~since' rows
  PRIMARY KEY (source_table, doc_id, scope)
);

CREATE UNIQUE INDEX IF NOT EXISTS since_changes_live_idx ON since.since_changes (source_table, doc_id) WHERE NOT deleted;
CREATE INDEX IF NOT EXISTS since_changes_scope_position_idx ON since.since_changes (scope, position);
CREATE INDEX IF NOT EXISTS since_changes_position_idx ON since.since_changes (position);
CREATE INDEX IF NOT EXISTS since_changes_parent_idx ON since.since_changes (source_table, parent) WHERE parent IS NOT NULL;

-- Every change updates an indexed column, so rows are rewritten often:
-- vacuum early and without throttling.
ALTER TABLE since.since_changes SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.02, autovacuum_vacuum_cost_delay = 0);

-- What the role Since connects as may do with it.
GRANT USAGE ON SCHEMA since TO "since";
GRANT SELECT, INSERT, UPDATE, DELETE ON since.since_changes TO "since";

-- Bookkeeping rows, inserted only if missing: a re-run never resets
-- the live counters of a running Since.
INSERT INTO since.since_changes (source_table, doc_id, scope, data) VALUES
  ('~since', 'lease', '', '{}'::jsonb),
  ('~since', 'position', '', '{"n": 0}'::jsonb),
  ('~since', 'applied_through', '', '{"n": 0}'::jsonb),
  ('~since', 'purge_horizon', '', '{"n": 0}'::jsonb)
ON CONFLICT DO NOTHING;

COMMIT;

-- The change feed reads this publication. It lists the synced tables
-- explicitly and never since.since_changes. A publication that exists is only
-- added to: missing tables are added, nothing is removed or changed. One
-- created FOR ALL TABLES is refused below, because it would publish
-- since.since_changes; follow the steps in the message. ADD TABLE takes a brief
-- ShareUpdateExclusive lock on each table (it blocks DDL and VACUUM on
-- that table for a moment, never the application's writes).
BEGIN;

DO $since$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'since_pub') THEN
    CREATE PUBLICATION "since_pub" FOR TABLE "public"."tasks" WITH (publish = 'insert, update, delete, truncate');
  ELSIF (SELECT puballtables FROM pg_publication WHERE pubname = 'since_pub') THEN
    RAISE EXCEPTION 'publication "since_pub" is FOR ALL TABLES, which this script never drops or narrows. Do this: (1) stop Since; (2) run DROP PUBLICATION "since_pub"; (3) run this script again.';
  ELSE
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."tasks";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
  END IF;
END
$since$;

COMMIT;
```

Three things to know about it:

- It only adds. It never drops, removes or narrows anything, so it is safe to run again after you add a table to the config: the new table is added to the publication and nothing else changes.
- It runs as two transactions. The first creates the schema, the table, the grants and the bookkeeping rows. The second creates the publication, or adds the configured tables to one that already exists with its options untouched. A publication created `FOR ALL TABLES` is refused with the exact steps to replace it (stop Since, `DROP PUBLICATION`, run the script again), because it would publish `since.since_changes` too.
- `ALTER PUBLICATION ... ADD TABLE` takes a brief `ShareUpdateExclusive` lock on each table. It blocks DDL and `VACUUM` on that table for a moment and never blocks your application's reads or writes.

Now check the result:

```sh
./since check-config --config examples/todo/since.json
```

```
config examples/todo/since.json: ok
  mode: pull-push
  auth: issuer https://auth.example.com, scope claim "scope", any audience (set auth.audience if this issuer serves other applications)
  feed: publication since_pub, slot since
  changes: table since.since_changes, retention 90d, batches of 5000 rows, lease 15s renewed every 5s, local journal since-changes.db
  push: waits at most 5s for a locked row, 30s per transaction, 8 in flight at most (more are answered 503 busy)
  tables (1):
    tasks: scopes team_id (latest by updated_at)
database: type=postgres host=localhost port=5432 name=todo user=since schema=public tls=false
catalog: ok, 1 warning(s)
  changes: the first serve start fills since_changes from the synced tables (about 0 rows, a statistics estimate); devices receive no changes until that fill finishes
since_changes state: cluster identity 7703095898511212947, 0 generation(s) recorded (none yet), position counter 0, purge horizon 0
```

The warning is expected here: it is only a notice that the first `serve` fills `since.since_changes` from the existing rows before devices get anything. The row count is a Postgres statistics estimate, so it reads 0 until the new table has been analyzed. The last line is the state of `since.since_changes`: nothing recorded yet, because Since has not run. The cluster identity is yours and will differ.

`check-config` reads the file, then connects and checks the database against it: the table exists, the key is a UUID, the role has its privileges, `since.since_changes` and its four bookkeeping rows are in place, the publication covers the table. Anything wrong is reported with the statement that fixes it. Run it in CI with `--offline` to check the file alone.

## 5. Start the server

```sh
./since serve --config examples/todo/since.json
```

```
{"level":"INFO","msg":"since starting","pid":5323,"version":"dev"}
{"level":"WARN","msg":"auth.audience is not set: tokens this issuer mints for other applications are accepted; set it if the issuer serves more than this app"}
{"level":"INFO","msg":"since listening","addr":"0.0.0.0:8080","mode":"pull-push","tables":1,"db":"type=postgres host=localhost port=5432 name=todo user=since schema=public tls=false","slot":"since","publication":"since_pub"}
{"level":"INFO","msg":"created replication slot","slot":"since","at":"11/C164568"}
{"level":"INFO","msg":"since_changes rebuild finished","reason":"since_changes has never been fed; rows already in the synced tables are not in it","rows compared":3,"written":3,"first setup":true}
{"level":"INFO","msg":"feed streaming","slot":"since","publication":"since_pub","from":"11/C164568"}
```

(Real output, shortened: each line also carries a `time`, and a few other `INFO` lines are left out. The `auth.audience` warning is harmless for this walkthrough; set `auth.audience` in production.) By default it listens on every interface on port 8080 (`--listen`, default `:8080`); `--listen :9000` picks another, and then the `localhost:8080` in the commands below changes with it. The server created a replication slot and is following the database's changes. On this first start it also filled `since.since_changes` from the `tasks` table (the `rebuild finished` line: 3 rows), so devices receive nothing until that finishes (a moment here). The only file it keeps is `since-changes.db`, a local copy of that table used to answer faster (`changes.localJournal`). It is checked when the server opens it (`quick_check`, over the whole file up to 128 MiB and over its header above that) and replaced if it is damaged. It is never needed for correctness, so you can delete it at any time. Leave the server running and open a second terminal (with the same `SINCE_JWT_SECRET`).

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
  "cursor": "v2.eyJpIjoiNzcwMzA5NTg5ODUxMTIxMjk0NyIsImciOiI3NTRhOTJhODc5OTZkZjcyIiwicCI6MTMs…",
  "more": false,
  "bootstrap": false,
  "changes": [
    {
      "table": "tasks",
      "key": { "id": "94c697b7-f943-4886-958c-77465a5cf545" },
      "op": "upsert",
      "version": "h:b6a2bde63739b4d0e36a11af6400e728",
      "row": { "done": false, "id": "94c697b7-f943-4886-958c-77465a5cf545", "notes": "", "team_id": "red", "title": "Buy milk", "updated_at": "2026-11-02T03:06:38.46099Z" }
    },
    {
      "table": "tasks",
      "key": { "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199" },
      "op": "upsert",
      "version": "h:b6f2b212c22c00deeb058bb9bf86256a",
      "row": { "done": false, "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199", "notes": "", "team_id": "red", "title": "Fix the gate", "updated_at": "2026-11-02T03:06:38.46099Z" }
    }
  ],
  "openGroup": false
}
```

(Real output, reformatted; the server sends one line. The cursor is shortened here: a real one is a `v2.` followed by about 200 characters, and you send it back whole. Your ids, versions, times and cursor will differ.)

Two rows, not three: the `blue` task is outside the token's scope. The device stores each row, then stores the `cursor`. `more` is false, so this first sync took one page. `bootstrap` is `false` here and stays false on a first sync you pull from a running server: it is `true` only on pages whose cursor is still inside the very first fill of `since.since_changes` after the first `serve`. It is not a first-sync marker; a device knows it is on a first sync because it sent an empty cursor. See [Pull](reference/api/pull.md#first-sync).

Keep the cursor for the next steps, in full:

```sh
CUR='v2.eyJ…'    # the cursor from your pull, whole
```

## 8. First push

Mark "Buy milk" done, and create a task. The device sends each row whole, as it holds it, with `updated_at` set to the time of the edit; it mints the new row's UUID itself. Replace the ids below with the ones your pull returned, and the rows' other values with what your pull returned:

```sh
NEW=$(python3 -c "import uuid; print(uuid.uuid4())")
NOW=$(python3 -c "import datetime; print(datetime.datetime.now(datetime.timezone.utc).isoformat())")

curl -s localhost:8080/sync/push -H "Authorization: Bearer $TOKEN" -d '{
  "changes": [
    { "table": "tasks", "key": { "id": "94c697b7-f943-4886-958c-77465a5cf545" },
      "values": { "id": "94c697b7-f943-4886-958c-77465a5cf545", "team_id": "red", "title": "Buy milk",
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
    { "table": "tasks", "key": { "id": "94c697b7-f943-4886-958c-77465a5cf545" }, "status": "applied",
      "version": "h:3a3e43685e3d39b5d5a4a5358799529a",
      "row": { "done": true, "id": "94c697b7-f943-4886-958c-77465a5cf545", "notes": "", "team_id": "red", "title": "Buy milk", "updated_at": "2026-11-02T03:07:29.931023Z" },
      "applied": ["done", "updated_at"] },
    { "table": "tasks", "key": { "id": "825c75c8-ce96-4c29-9aa8-c5648df093e3" }, "status": "applied",
      "version": "h:3a225af3d1053cc1fd7ba5fbc804d4db",
      "row": { "done": false, "id": "825c75c8-ce96-4c29-9aa8-c5648df093e3", "notes": "", "team_id": "red", "title": "Call the plumber", "updated_at": "2026-11-02T03:07:29.931023Z" },
      "applied": ["done", "notes", "team_id", "title", "updated_at"] }
  ]
}
```

A push response has no `cursor`: a push does not move the device's pull position, and the request needs none. There is no "insert" or "update" in the request, and these rows carry no `version` because the device has never received one for them. The first key is in the database, so the table's strategy decides: the pushed `updated_at` is later than the database's, so the row is written, and only the columns that differ (`applied`). The second key is not in the database, so it is a new row. Each result carries the row as it now stands; the device stores it.

## 9. Pull again

```sh
curl -s "localhost:8080/sync/check?cursor=$CUR" -H "Authorization: Bearer $TOKEN"
```

```json
{"hasChanges":true,"cursor":"v2.eyJ…"}
```

```sh
curl -s "localhost:8080/sync/pull?cursor=$CUR" -H "Authorization: Bearer $TOKEN"
```

The two rows you pushed come back, with the same versions push returned, and a new `cursor`. A device that already holds a row at that version may skip it. Every write reaches every device through the same path, whether it came from a device, your web app, or `psql`.

## 10. A race with the database

Change a row and delete another directly in the database, as your web app would. A back-office write that should win over devices sets `updated_at` too:

```sql
UPDATE tasks SET title = 'Fix the back gate', updated_at = now() WHERE title = 'Fix the gate';
DELETE FROM tasks WHERE title = 'Call the plumber';
```

Now the device, which has not pulled, pushes both rows as it edited them offline, earlier in the day (the `updated_at` below stands for that earlier edit):

```sh
curl -s localhost:8080/sync/push -H "Authorization: Bearer $TOKEN" -d '{
  "changes": [
    { "table": "tasks", "key": { "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199" },
      "values": { "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199", "team_id": "red", "title": "Fix the gate latch",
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
    { "table": "tasks", "key": { "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199" }, "status": "conflict",
      "version": "h:c5368b1afd4adfd3347097f014663db9",
      "current": { "done": false, "id": "d781f2f3-5c80-45a3-9f3b-9fb72f7a0199", "notes": "", "team_id": "red", "title": "Fix the back gate", "updated_at": "2026-11-02T03:07:38.480266Z" } },
    { "table": "tasks", "key": { "id": "825c75c8-ce96-4c29-9aa8-c5648df093e3" }, "status": "gone" }
  ]
}
```

- **`conflict`.** The database's `updated_at` is later than the device's, so `latest` kept the database's row and wrote nothing. `current` is that row; the device replaces its copy with it and may show the user what they had. `latest` decides whole rows, so the device's `notes` were not written either: data that must survive alongside other edits belongs in rows of its own. See [Conflicts](concepts.md#conflicts).
- **`gone`.** The row was deleted on the server. The delete stands and the device drops its copy.

The server log has a line for the conflict, with who sent it:

```
{"level":"INFO","msg":"push conflict","table":"tasks","key":"d781f2f3-5c80-45a3-9f3b-9fb72f7a0199","status":"conflict","subject":"dev-user"}
```

## Next

- [Concepts](concepts.md): scopes, cursors, versions, conflicts and deletes, in one read.
- [Client guide](client-guide.md): the sync loop a real app runs, in TypeScript.
- [Configuration](reference/configuration.md): every field.
- [Deployment](deployment.md): Docker, Kubernetes, systemd, monitoring.
