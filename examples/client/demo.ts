// Two devices on the same team edit the same task while one is offline.
// Run against the server from docs/getting-started.md:
//
//   SINCE_JWT_SECRET=... node demo.ts
//
// (Node 22.6 or later runs TypeScript directly; on 22.x before 23.6 add
// --experimental-strip-types.)

import { createHmac } from "node:crypto";
import { SinceClient, type Hooks } from "./since-client.ts";

const url = process.env.SINCE_URL ?? "http://localhost:8080";

// Development only: production tokens come from your auth provider.
function devToken(team: string): string {
  const b64 = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const body = b64({ alg: "HS256", typ: "JWT" }) + "." + b64({
    iss: "https://auth.example.com",
    sub: "demo",
    exp: Math.floor(Date.now() / 1000) + 3600,
    scope: [`team_id:${team}`],
  });
  const sig = createHmac("sha256", process.env.SINCE_JWT_SECRET!).update(body).digest("base64url");
  return body + "." + sig;
}

function device(name: string): SinceClient {
  const hooks: Hooks = {
    token: async () => devToken("red"),
    onOverridden: (table, key, cols) =>
      cols.forEach((c) => console.log(`${name}: ${table} ${key.id} kept server ${c.field}=${JSON.stringify(c.current)}, mine was ${JSON.stringify(c.yours)}`)),
    onConflict: (table, key, diff) => {
      console.log(`${name}: conflict on ${table} ${key.id}: ${diff.map((d) => d.field).join(", ")}`);
      return "discard";
    },
    onRejected: (table, key, reason, detail) => console.log(`${name}: rejected ${table} ${key.id}: ${reason} ${detail ?? ""}`),
  };
  return new SinceClient(url, name, hooks);
}

const show = (name: string, c: SinceClient) =>
  console.log(name, c.list("tasks").map((r) => `${r.title}${r.done ? " (done)" : ""}${r.notes ? ` [${r.notes}]` : ""}`));

const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

const phone = device("phone");
const tablet = device("tablet");
await phone.sync();
await tablet.sync();
show("phone ", phone);

// The phone creates a task and syncs.
const id = phone.create("tasks", "id", { team_id: "red", title: "Order paint" });
await phone.sync();
await wait(300); // the change feed is asynchronous; give it a moment
await tablet.sync();
show("tablet", tablet);

// The phone goes offline and edits the task. Meanwhile the tablet edits it too.
phone.edit("tasks", { id }, { title: "Order blue paint", notes: "two litres" });
tablet.edit("tasks", { id }, { title: "Order green paint" });
await tablet.sync();
await wait(300);

// The phone comes back. Its pull brings the tablet's title first; its push
// still carries the version it edited, so the server sees both edits.
await phone.sync();
await wait(300);
await tablet.sync();
show("phone ", phone);
show("tablet", tablet);
