---
title: Each conflict rule
parent: Examples
nav_order: 6
---

# Each conflict rule

<span class="label label-green">Available</span>

Two edits go in, one row comes out. The tables show what the database holds before, what the device pushes, and what it holds after. The rules come from the push reference.

## Try it yourself

You need the to-do setup from the [To-do app]({% link examples/todo-app.md %}) page: the server running, the `todo` database, and `/tmp/since-app` with the SDK. The to-do app must have run once, so that `/tmp/since-app/app.db` holds the rows.

Save this as `/tmp/since-app/edit.ts`. It syncs, runs one SQL statement that you give it, waits for the push, and prints what happened:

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
    if (e.kind === "conflict") console.log("conflict: the server kept its row for", e.row.key);
    if (e.kind === "rejected") console.log("rejected:", e.reason, e.detail);
  },
});
await since.ready;
await since.syncOnce();
db.prepare(process.argv[2]).run();
since.notifyChanged();
await new Promise((r) => setTimeout(r, 3500));
console.log(db.prepare("SELECT title, notes, updated_at FROM tasks WHERE title = 'Fix the gate'").all());
since.stop();
```

To change the rule, copy the to-do config, change `conflictResolution`, run `check-config` on the copy, stop the server with Control-C, and start it again with the copy. With `sed` (the folder is your `since` folder):

```sh
sed 's|{ "strategy": "latest", "timestamp": "updated_at" }|"client"|' examples/todo/since.json > since-client.json
sed 's|{ "strategy": "latest", "timestamp": "updated_at" }|"create-only"|' examples/todo/since.json > since-create-only.json
./since check-config --config since-client.json
```

You should see: the first line of each `check-config` is `config since-client.json: ok`, and the `tasks:` line near the end names the rule: `(client wins)` or `(create-only)`.

Each try below sends an edit for the row `Fix the gate` with a time in the past (`2020`) or the future (`2030`). Run it in a second terminal, in `/tmp/since-app`, with `TOKEN` set as in the to-do example:

```sh
node --experimental-strip-types edit.ts "UPDATE tasks SET notes = 'my note', updated_at = '2020-01-01T00:00:00.000Z' WHERE title = 'Fix the gate'"
```

Then look at the database row: `psql -d todo -c "select title, notes, updated_at from tasks where title = 'Fix the gate'"`.

| Server rule | What you should see from `edit.ts` | What the database row holds afterwards |
| --- | --- | --- |
| `latest` (the to-do config) | `conflict: the server kept its row for` and the row's key | The old `notes`. The 2020 edit is older than the row's time, so it lost. |
| `client` | No `conflict` line | `notes` is `my note` and `updated_at` is 2020. The edit won even though it is older. |
| `create-only` (use `2030` and a different note) | `conflict: the server kept its row for` and the row's key | The `notes` from the run before. A row that exists is never changed by a device, even with a later time. |

{: .note }
Go back to the normal `examples/todo/since.json` when you finish, so the other examples behave as written.

## Rule 1: `latest`

Config: `"conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }`

The database row was edited at 10:05. A device edited the same row at 10:00 and pushes it.

| Step | Database row | Pushed row | Result |
| --- | --- | --- | --- |
| Before | `title: Red`, `updated_at: 10:05` | | |
| Device pushes | | `title: Blue`, `updated_at: 10:00` | The pushed time is earlier, so it is not written. The device gets `conflict` and the database row. |
| After | `title: Red`, `updated_at: 10:05` | | One row. The later edit wins. |

If the device had pushed `updated_at: 10:10`, the pushed row would be written: `title: Blue`.

## Rule 2: `client`

Config: `"conflictResolution": "client"`

| Step | Database row | Pushed row | Result |
| --- | --- | --- | --- |
| Before | `title: Red`, `updated_at: 10:05` | | |
| Device pushes | | `title: Blue`, `updated_at: 10:00` | Always written. No time is compared. |
| After | `title: Blue`, `updated_at: 10:00` | | One row. The last write that arrives wins. |

## Rule 3: `create-only`

Config: `"conflictResolution": "create-only"`

| Step | Database row | Pushed row | Result |
| --- | --- | --- | --- |
| Before | `title: Reading 12`, existing key | | |
| Device pushes a new row with a new key | none | `title: Reading 13` | Inserted. |
| Device pushes a change to an existing key | `title: Reading 12` | `title: Reading 99` | Never written. The device gets `conflict` with the database row. |

## Choosing

- Rows people edit: `latest`.
- Rows that are only ever created: `create-only`.
- Rows with no timestamp where the last write is right: `client`.

Background on each rule is on the [Conflicts page]({% link server/conflicts.md %}).
