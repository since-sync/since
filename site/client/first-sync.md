---
title: First sync
parent: Client SDK
nav_order: 2
description: "Create a Since client, point it at your SQLite file and server, and get the first rows onto the device."
---

# First sync

<span class="label label-green">Available</span>

This page makes a device pull the rows of the `todo` example, change one of them, and push the change back. It uses the server from the [quick start]({% link server/quick-start.md %}), which must be running. If you use `psql` through Docker, paste its block in each terminal first (see the quick start, Step 0).

{: .note }
Words used here: a **row** is one record. The **key** is its id. A **push** sends your change to the server. A **pull** fetches changes from the server.

## Step 1: Install the SDK

Follow [Install]({% link client/install.md %}). You should have `/tmp/since-app` with `better-sqlite3` and the SDK in it.

## Step 2: Set the token

In the folder where you have the `since` repository, with the same `SINCE_JWT_SECRET` as the server:

```sh
export TOKEN=$(python3 examples/todo/token.py red)
```

## Step 3: Save this file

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
  onEvent: (e) => e.kind === "tables-changed" && console.log("changed:", e.tables),
});
await since.ready;
await since.syncOnce();                                  // first sync creates the tasks table
console.log(db.prepare("SELECT title, done FROM tasks").all());
db.prepare("UPDATE tasks SET done = 1, updated_at = ? WHERE title = 'Buy milk'").run(new Date().toISOString());
since.notifyChanged();                                   // better-sqlite3 has no change hook
await new Promise((r) => setTimeout(r, 3000));          // the push goes out after about two seconds
since.stop();
```

{: .warning }
Make one client for each database, and keep it for the life of the app. Two clients on the same database each push every change, so the server receives it twice. In React Native this happens by accident in development: when you save a file, Fast Refresh runs the file again, a `let client` at the top of it starts empty, and your code makes a second client while the first is still alive. Keep the client on `globalThis` (the Expo example does) or call `stop()` on the old one first.

## Step 4: Run it

```sh
cd /tmp/since-app
node --experimental-strip-types app.ts
```

You should see:

- a `changed: [ 'tasks' ]` line, the first time the pull writes rows;
- an array with the `red` rows, each with `done` set to `0`. On a fresh example database these are `Buy milk` and `Fix the gate`. If you ran the [two-device demo]({% link examples/node-script.md %}) first, its rows are in the list too;
- one or two more `changed: [ 'tasks' ]` lines after the array, when the push and the pull that follows it write the row again;
- the program ends with no error.

{: .warning }
If you see `CycleEndedError: sync cycle ended` and no rows, the server refused the token. Run `echo $TOKEN`. If it prints nothing, the secret was not set when you made the token: set `SINCE_JWT_SECRET` first, then run the `export TOKEN=...` line again.

## Step 5: Check the database

In the `since` folder, with the Postgres variables set for your database:

```sh
psql -d todo -c "select title, done from tasks"
```

You should see `Buy milk` with `done` set to `t`. Your device's edit reached the database.

## What happened

1. `syncOnce()` pulled the rows the token allows and created the `tasks` table in `app.db`.
2. Your `UPDATE` changed the row. The SDK noticed it through `notifyChanged()`.
3. About two seconds later the SDK pushed the row, and the server wrote it to Postgres.

## Keys are text

In SQL, match keys as text: `WHERE id = '42'`, not `WHERE id = 42`. The SDK finds rows by their text key. A key you insert as a number is not found.

## Next

[Writes and sync]({% link client/writes-and-sync.md %}) explains when the SDK runs by itself.
