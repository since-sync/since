---
title: To-do app, end to end
parent: Examples
nav_order: 2
---

# To-do app, end to end

<span class="label label-green">Available</span>

This example runs the whole sync path with the to-do example from the repository. You get a server config, the setup command, a token, and a client that syncs.

## What you need

- The [quick start]({% link server/quick-start.md %}) done: the `todo` database exists, and the server is built as `./since`.
- The [client SDK]({% link client/install.md %}) installed in `/tmp/since-app`.
- `psql` working in this terminal. If you use the Docker option (Option B in Step 0 of [Try it all on one Mac]({% link examples/try-on-mac.md %}), or the block in the [quick start]({% link server/quick-start.md %})), paste its block in this terminal first.

## Step 1: The server config

This is `examples/todo/since.json`. Save it as-is:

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

What each part means:

- `mode: pull-push` accepts writes from devices. `pull` is read-only.
- `auth` checks tokens with the shared secret. Real apps use their auth provider's key set instead.
- `scopes` says a token only sees rows whose `team_id` matches its claim.
- `conflictResolution` says the later `updated_at` wins.
- `tables` lists the synced tables. `tasks: {}` takes the defaults.

## Step 2: Set up the database

```sh
set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
```

You should see no `ERROR` line. Run `./since check-config --config examples/todo/since.json` and expect `ok`.

## Step 3: Start the server

```sh
./since serve --config examples/todo/since.json
```

You should see `since listening`. Leave it running.

## Step 4: Make a token

In a second terminal, with the same secret:

```sh
export TOKEN=$(python3 examples/todo/token.py red)
```

## Step 5: The client

Save this as `/tmp/since-app/app.ts`:

```ts
import Database from "better-sqlite3";
import { SinceClient } from "@since-sync/client";

const db = new Database("app.db");
db.pragma("journal_mode = WAL");

const since = new SinceClient({
  baseUrl: "http://localhost:8080",
  db,
  token: () => process.env.TOKEN!,
  onEvent: (e) => {
    if (e.kind === "tables-changed") console.log("changed:", e.tables);
    if (e.kind === "rejected") console.log("rejected:", e.reason, e.detail);
  },
});

await since.ready;
await since.syncOnce();
console.log("tasks:", db.prepare("SELECT title, done FROM tasks ORDER BY title").all());

// Mark "Buy milk" done on this device, then push it.
db.prepare("UPDATE tasks SET done = 1, updated_at = ? WHERE title = 'Buy milk'")
  .run(new Date().toISOString());
since.notifyChanged();

// Give the push time to leave, then stop.
await new Promise((r) => setTimeout(r, 3000));
since.stop();
```

## Step 6: Run it

```sh
cd /tmp/since-app
node --experimental-strip-types app.ts
```

You should see:

1. `changed: [ 'tasks' ]`.
2. `tasks:` followed by the `red` rows (on a fresh database, two: `Buy milk` and `Fix the gate`). `Buy milk` has `done` as `0`.
3. One or two more `changed: [ 'tasks' ]` lines, after the push.
4. The program ends with no error.

## Step 7: See it in the database

```sh
psql -d todo -c "select title, done from tasks where team_id = 'red'"
```

You should see `Buy milk` with `done` set to `t`.

## Step 8: See it in the server log

In the server's terminal, you should see a `push` line with `"applied":1` and a `pull` line from the first sync.

## Next

- Two devices, one script: [Node script]({% link examples/node-script.md %}).
- Conflicts: [Each conflict rule]({% link examples/conflict-rules.md %}).
