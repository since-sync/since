---
title: Node script that prints rows
parent: Examples
nav_order: 3
---

# Node script that prints rows

<span class="label label-green">Available</span>

This is the two-device demo that ships with the client repository, in `examples/node-demo/demo.ts`. It syncs the `tasks` table on two devices and prints the rows. Each device is one SQLite file.

{: .note }
The demo needs the since-js `main` branch, which has `examples/node-demo`. The SDK is the repository root, so build the root, as shown below. (An older copy of the demo's README told you to build from a `sdk/typescript` folder. That folder does not exist.)

## Run it

Follow the steps in [Try it all on one Mac]({% link examples/try-on-mac.md %}), Steps 11 to 12. In short, with the server running and `SINCE_JWT_SECRET` set:

```sh
cd since-js && npm ci && npm run build
cd examples/node-demo && npm install
SINCE_JWT_SECRET=$SINCE_JWT_SECRET npm run demo
```

## The script

```ts
import Database from "better-sqlite3";
import { SinceClient } from "@since-sync/client";
import { createHmac, randomUUID } from "node:crypto";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const url = process.env.SINCE_URL ?? "http://localhost:8080";

// Development only: a real app gets its token from its own auth provider.
function devToken(team: string): string {
  const b64 = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const body =
    b64({ alg: "HS256", typ: "JWT" }) + "." +
    b64({ iss: "https://auth.example.com", sub: "demo", exp: Math.floor(Date.now() / 1000) + 3600, scope: [`team_id:${team}`] });
  return body + "." + createHmac("sha256", process.env.SINCE_JWT_SECRET!).update(body).digest("base64url");
}

async function until(what: string, ok: () => boolean): Promise<void> {
  for (let i = 0; i < 100 && !ok(); i++) await new Promise((r) => setTimeout(r, 100));
  if (!ok()) throw new Error(`timed out waiting for ${what}`);
}

async function device(name: string) {
  const db = new Database(join(mkdtempSync(join(tmpdir(), "since-demo-")), `${name}.db`));
  db.pragma("journal_mode = WAL");
  const since = new SinceClient({
    baseUrl: url,
    db,
    token: () => devToken("red"),
    intervalSeconds: 1,
    debounceMillis: 200,
    onEvent(e) {
      if (e.kind === "conflict") console.log(`${name}: the server kept its row for ${e.row.key.id}`);
      if (e.kind === "rejected") console.log(`${name}: rejected, ${e.reason}`);
    },
  });
  await since.ready;
  await until(`${name} first sync`, () => since.synced);
  return { db, since };
}

const titles = (d: Database.Database) =>
  (d.prepare("SELECT title FROM tasks ORDER BY title").all() as { title: string }[]).map((r) => r.title);

const phone = await device("phone");
const tablet = await device("tablet");
console.log("phone starts with", titles(phone.db));

// The phone adds a task with plain SQL. Keys are text; the app mints them.
const id = randomUUID();
phone.db
  .prepare("INSERT INTO tasks (id, team_id, title, done, notes, updated_at) VALUES (?, 'red', ?, 0, '', ?)")
  .run(id, "Order paint", new Date().toISOString());
phone.since.notifyChanged(); // better-sqlite3 has no change hook, so say so
await until("the tablet to receive it", () => titles(tablet.db).includes("Order paint"));
console.log("tablet received it:", titles(tablet.db));

// Both edit the same task. The edit with the later updated_at wins on both devices.
const edit = (d: Database.Database, title: string) =>
  d.prepare("UPDATE tasks SET title = ?, updated_at = ? WHERE id = ?").run(title, new Date().toISOString(), id);
edit(phone.db, "Order blue paint");
await new Promise((r) => setTimeout(r, 50));
edit(tablet.db, "Order green paint");
phone.since.notifyChanged();
tablet.since.notifyChanged();
await until("both to agree", () => {
  const a = titles(phone.db).join(), b = titles(tablet.db).join();
  return a === b && a.includes("paint") && !a.includes("Order paint");
});
console.log("both devices now hold", titles(phone.db));

phone.since.stop();
tablet.since.stop();
phone.db.close();
tablet.db.close();
```

## What it shows

1. Two devices start with the same rows, from team `red`.
2. A row added on the phone reaches the tablet through the server.
3. Two edits to the same row meet on the server. The later `updated_at` wins on both devices.

## Next

The [React Native example]({% link examples/react-native.md %}) shows the same calls in an app.
