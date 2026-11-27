// Tests of the SQLite host on better-sqlite3: exact values, adopt mode,
// echo suppression, capture of plain SQL writes, the pending-child rule and
// a restart in the middle of a first sync.

import { test } from "node:test";
import assert from "node:assert/strict";
import Database from "better-sqlite3";
import { AdoptError, KindCommit, SinceClient, SqliteHost, betterSqlite3Driver, type Change, type Local, type SyncEvent } from "../src/index.js";
import { parseExact } from "../src/transport.js";
import { tempFile } from "./sqlite-host.js";

const signal = new AbortController().signal;

function host(db: Database.Database, tables?: string[]): SqliteHost {
  return new SqliteHost(betterSqlite3Driver(db), { tables });
}

const up = (table: string, id: string, row: Record<string, unknown>, version = "h:" + id): Change => ({
  table,
  key: { id },
  op: "upsert",
  version,
  row: { id, ...row },
});

async function commit(h: SqliteHost, changes: Change[], cursor = "c1"): Promise<Local[]> {
  return h.apply(signal, { kind: KindCommit, changes, cursor, staged: false, sweep: false });
}

const logCount = (db: Database.Database): number => Number((db.prepare("SELECT count(*) AS n FROM since_changes_local").get() as { n: number }).n);

test("values read back exactly as they arrived", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  const wire = '{"id":"1","price":1.50,"big":12345678901234567890,"ok":true,"no":false,"tags":["a",{"b":1.0}],"none":null,"n":7,"s":"x"}';
  await commit(h, [{ table: "items", key: { id: "1" }, op: "upsert", version: "h:1", row: parseExact(wire) as Record<string, unknown> }]);
  db.prepare(`UPDATE items SET s = 'y' WHERE id = '1'`).run();
  const p = await h.pending(signal, "", 500);
  assert.equal(p.rows.length, 1);
  assert.equal(JSON.stringify(p.rows[0].values), wire.replace('"s":"x"', '"s":"y"'));
  assert.equal(p.rows[0].version, "h:1");
});

test("a column added after a row was stored is missing, not null, for that row", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("items", "1", { a: 1 })]);
  await commit(h, [up("items", "2", { a: 2, b: 3 })], "c2");
  // The app sees NULL; the marker says the server never sent it.
  assert.deepEqual(db.prepare("SELECT b FROM items WHERE id = '1'").get(), { b: null });
  assert.deepEqual(db.prepare("SELECT tbl, key, col FROM since_missing").all(), [{ tbl: "items", key: '{"id":"1"}', col: "b" }]);
  db.prepare(`UPDATE items SET a = 10 WHERE id = '1'`).run();
  let p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows[0].values, { id: "1", a: 10 });
  // Setting the column clears its marker, so it is pushed from then on.
  db.prepare(`UPDATE items SET b = 4 WHERE id = '1'`).run();
  p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows[0].values, { id: "1", a: 10, b: 4 });
  // A pulled row carrying the column clears the marker too.
  await commit(h, [up("items", "3", { a: 3 })], "c3");
  await commit(h, [up("items", "4", { a: 4, c: 1 })], "c4");
  await commit(h, [up("items", "3", { a: 3, c: 5 })], "c5");
  assert.deepEqual(db.prepare(`SELECT key, col FROM since_missing ORDER BY key, col`).all(), [
    { key: '{"id":"1"}', col: "c" },
    { key: '{"id":"2"}', col: "c" },
  ]);
});

test("a local insert leaves out the columns it left NULL until an update sets them", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("tasks", "1", { title: "a", notes: "n", done: false })]);
  db.prepare(`INSERT INTO tasks (id, title) VALUES ('2', 'new')`).run();
  let p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows[0].values, { id: "2", title: "new" });
  db.prepare(`UPDATE tasks SET notes = 'set later' WHERE id = '2'`).run();
  p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows[0].values, { id: "2", title: "new", notes: "set later" });
  // Pulled rows are never marked.
  assert.deepEqual(db.prepare(`SELECT key, col FROM since_missing ORDER BY col`).all(), [{ key: '{"id":"2"}', col: "done" }]);
});

test("an applied row produces no change-log entry (echo suppression)", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("tasks", "1", { title: "a" }), up("tasks", "2", { title: "b" })]);
  await commit(h, [up("tasks", "1", { title: "a2" }), { table: "tasks", key: { id: "2" }, op: "delete" }], "c2");
  assert.equal(logCount(db), 0);
  assert.equal((await h.pending(signal, "", 500)).rows.length, 0);
  assert.equal((db.prepare("SELECT suppress FROM since_state").get() as { suppress: number }).suppress, 0);
});

test("a local insert then delete cancels; a local delete is never pushed", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("tasks", "1", { title: "a" })]);
  db.prepare(`INSERT INTO tasks (id, title) VALUES ('9', 'new')`).run();
  db.prepare(`DELETE FROM tasks WHERE id = '9'`).run();
  db.prepare(`DELETE FROM tasks WHERE id = '1'`).run();
  assert.equal(logCount(db), 0);
});

// A fake server for one sync: records requests and answers push with
// applied and pull with an empty page.
function fakeServer(pulls: unknown[] = []): { fetch: typeof fetch; pushes: unknown[]; cursors: string[] } {
  const pushes: unknown[] = [];
  const cursors: string[] = [];
  const f: typeof fetch = async (input, init) => {
    const u = new URL(String(input));
    if (u.pathname === "/sync/push") {
      const body = JSON.parse(Buffer.from(init?.body as Uint8Array).toString("utf8")) as { changes: { table: string; key: unknown; values: unknown }[] };
      pushes.push(body);
      const results = body.changes.map((c) => ({ table: c.table, key: c.key, status: "applied", version: "h:new", row: c.values }));
      return new Response(JSON.stringify({ results }), { status: 200, headers: { "Content-Type": "application/json" } });
    }
    cursors.push(u.searchParams.get("cursor") ?? "");
    const page = pulls.shift() ?? { cursor: "c9", more: false, changes: [] };
    if (page === "abort") throw new Error("connection dropped");
    return new Response(JSON.stringify(page), { status: 200, headers: { "Content-Type": "application/json" } });
  };
  return { fetch: f, pushes, cursors };
}

test("a local UPDATE through plain SQL makes one entry and is pushed", async () => {
  const file = tempFile();
  const srv = fakeServer([{ cursor: "c1", more: false, changes: [up("tasks", "1", { title: "a", done: false })] }]);
  const since = new SinceClient({ baseUrl: "http://since.test", sqlite: { path: file }, token: () => "t", autoSync: false, fetch: srv.fetch, maxApplyRetries: 1 });
  await since.syncOnce();
  const db = since.db as Database.Database;
  db.prepare(`UPDATE tasks SET title = 'edited', done = 1 WHERE id = '1'`).run();
  db.prepare(`UPDATE tasks SET title = 'edited again' WHERE id = '1'`).run();
  assert.equal(logCount(db), 1);
  await since.syncOnce();
  assert.deepEqual(srv.pushes, [{ changes: [{ table: "tasks", key: { id: "1" }, values: { id: "1", title: "edited again", done: true }, version: "h:1" }] }]);
  assert.equal(logCount(db), 0);
  assert.equal((db.prepare("SELECT version FROM since_versions").get() as { version: string }).version, "h:new");
  since.stop();
});

test("a restart in the middle of a first sync resumes from since_state", async () => {
  const file = tempFile();
  const page1 = { cursor: "c1", more: true, bootstrap: true, totalPages: 2, changes: [up("tasks", "1", { title: "a" })] };
  const a = fakeServer([page1, "abort"]);
  const first = new SinceClient({ baseUrl: "http://since.test", sqlite: { path: file }, token: () => "t", autoSync: false, fetch: a.fetch, maxApplyRetries: 1, random: { int63n: () => 0 }, clock: { now: () => 0, sleep: async (s) => { if (s.aborted) throw s.reason; throw new Error("killed"); } } });
  await assert.rejects(first.syncOnce());
  first.stop();
  await new Promise((r) => setTimeout(r, 20));
  const raw = new Database(file);
  assert.deepEqual(raw.prepare("SELECT cursor, staged, staged_count FROM since_state").get(), { cursor: "", staged: "c1", staged_count: 1 });
  raw.close();

  const b = fakeServer([{ cursor: "c2", more: false, changes: [up("tasks", "2", { title: "b" })] }]);
  const second = new SinceClient({ baseUrl: "http://since.test", sqlite: { path: file }, token: () => "t", autoSync: false, fetch: b.fetch });
  await second.syncOnce();
  assert.deepEqual(b.cursors, ["c1"]);
  const db = second.db as Database.Database;
  assert.deepEqual(db.prepare("SELECT id, title FROM tasks ORDER BY id").all(), [{ id: "1", title: "a" }, { id: "2", title: "b" }]);
  assert.equal((db.prepare("SELECT cursor FROM since_state").get() as { cursor: string }).cursor, "c2");
  second.stop();
});

test("adopt mode attaches a matching table and completes its columns", async () => {
  const db = new Database(tempFile());
  db.exec(`CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT, local_note TEXT DEFAULT 'mine') WITHOUT ROWID`);
  db.exec(`INSERT INTO tasks (id, title) VALUES ('1', 'old')`);
  const h = host(db, ["tasks"]);
  await h.ready;
  // Adopted at start, so a write before the first pull is captured.
  db.exec(`INSERT INTO tasks (id, title) VALUES ('2', 'made offline')`);
  assert.equal(logCount(db), 1);
  await commit(h, [up("tasks", "1", { title: "new", done: false })]);
  assert.deepEqual(db.prepare("SELECT id, title, local_note, done FROM tasks WHERE id = '1'").get(), { id: "1", title: "new", local_note: "mine", done: 0 });
  // The table's own column stays local.
  const p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows[0].values, { id: "2", title: "made offline" });
});

const refusals: [string, string, RegExp][] = [
  ["no primary key", "CREATE TABLE tasks (id TEXT, title TEXT)", /no primary key/],
  ["integer key", "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT)", /INTEGER PRIMARY KEY/],
  ["autoincrement", "CREATE TABLE tasks (n INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT)", /INTEGER PRIMARY KEY|AUTOINCREMENT/],
  ["strict", "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT) STRICT", /STRICT/],
  ["nocase key", "CREATE TABLE tasks (id TEXT PRIMARY KEY COLLATE NOCASE, title TEXT)", /COLLATE NOCASE/],
  ["check", "CREATE TABLE tasks (id TEXT PRIMARY KEY, n, CHECK (n > 0))", /CHECK/],
  ["view", "CREATE TABLE other (id TEXT PRIMARY KEY); CREATE VIEW tasks AS SELECT * FROM other", /view/],
  ["rewriting trigger", "CREATE TABLE tasks (id TEXT PRIMARY KEY, t); CREATE TRIGGER touch AFTER INSERT ON tasks BEGIN UPDATE tasks SET t = 1 WHERE id = NEW.id; END", /trigger touch/],
];

for (const [name, ddl, re] of refusals) {
  test("adopt mode refuses at construction: " + name, async () => {
    const db = new Database(tempFile());
    db.exec(ddl);
    const since = new SinceClient({ baseUrl: "http://since.test", db, tables: ["tasks"], token: () => "t", autoSync: false });
    await assert.rejects(since.ready, (e: unknown) => {
      assert.ok(e instanceof AdoptError);
      assert.match(e.message, /table "tasks"/);
      assert.match(e.message, re);
      return true;
    });
    since.stop();
  });
}

test("adopt mode refuses a primary key that is not the row key at the first pull", async () => {
  const db = new Database(tempFile());
  db.exec(`CREATE TABLE tasks (uid TEXT PRIMARY KEY, id TEXT, title TEXT)`);
  const h = host(db);
  await assert.rejects(commit(h, [up("tasks", "1", { title: "a" })]), /table "tasks": its primary key is \(uid\) but the row key on the server is \(id\)/);
  assert.equal(db.prepare("SELECT count(*) AS n FROM since_tables").get() !== undefined, true);
  assert.deepEqual(db.prepare("SELECT count(*) AS n FROM since_tables").get(), { n: 0 });
});

test("adopt mode refuses a NOT NULL column the server does not send", async () => {
  const db = new Database(tempFile());
  db.exec(`CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT, owner TEXT NOT NULL)`);
  const h = host(db);
  await assert.rejects(commit(h, [up("tasks", "1", { title: "a" })]), /column owner is NOT NULL/);
});

test("reserved and case-clashing server names are refused", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await assert.rejects(commit(h, [up("since_x", "1", {})]), /reserved prefix/);
  await commit(h, [up("Tasks", "1", {})]);
  await assert.rejects(commit(h, [up("tasks", "2", {})], "c2"), /differ only in letter case/);
});

test("a pulled parent delete drops a pending child (local foreign key)", async () => {
  const db = new Database(tempFile());
  db.exec(`CREATE TABLE lists (id TEXT PRIMARY KEY, name TEXT)`);
  db.exec(`CREATE TABLE items (id TEXT PRIMARY KEY, list_id TEXT REFERENCES lists (id), title TEXT)`);
  const h = host(db, ["lists", "items"]);
  await commit(h, [up("lists", "L", { name: "l" }), up("items", "a", { list_id: "L", title: "x" }), up("items", "b", { list_id: "L", title: "y" })]);
  db.prepare(`UPDATE items SET title = 'edited' WHERE id = 'a'`).run();
  db.prepare(`INSERT INTO lists (id, name) VALUES ('M', 'new')`).run();
  db.prepare(`INSERT INTO items (id, list_id, title) VALUES ('c', 'M', 'child')`).run();
  // Parents first, whatever order the edits were made in.
  const p = await h.pending(signal, "", 500);
  assert.deepEqual(p.rows.map((r) => r.table + ":" + r.key.id), ["lists:M", "items:a", "items:c"]);
  const dropped = await commit(h, [{ table: "lists", key: { id: "L" }, op: "delete" }], "c2");
  assert.deepEqual(dropped.map((d) => d.key.id), ["a"]);
  assert.deepEqual(db.prepare("SELECT id FROM items ORDER BY id").all(), [{ id: "c" }]);
  assert.deepEqual(db.prepare("SELECT tbl, key, reason FROM since_rejected").all(), [{ tbl: "items", key: '{"id":"a"}', reason: "parent-deleted" }]);
});

test("a rejected edit is kept and the last received row restored", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("tasks", "1", { title: "server" })]);
  db.prepare(`UPDATE tasks SET title = 'bad' WHERE id = '1'`).run();
  const [row] = (await h.pending(signal, "", 500)).rows;
  const o = { sent: row, status: "rejected" as const, version: "", reason: "constraint", detail: "no" };
  await h.settle(signal, [o], "");
  await h.settle(signal, [o], "");
  assert.deepEqual(db.prepare("SELECT title FROM tasks").get(), { title: "server" });
  assert.deepEqual(db.prepare("SELECT reason, row_values FROM since_rejected").all(), [{ reason: "constraint", row_values: '{"id":"1","title":"bad"}' }]);
  assert.equal(logCount(db), 0);
});

test("resync marks, keeps pending rows and sweeps the rest; tables-changed is emitted", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  const seen: SyncEvent[] = [];
  h.emit = (e) => seen.push(e);
  await commit(h, [up("tasks", "1", {}), up("tasks", "2", {}), up("tasks", "3", {})]);
  db.prepare(`UPDATE tasks SET id = id WHERE id = '2'`).run();
  await h.apply(signal, { kind: "begin-resync", changes: [], cursor: "", staged: false, sweep: false });
  assert.equal((await h.load(signal)).resyncing, true);
  await h.apply(signal, { kind: KindCommit, changes: [up("tasks", "1", {})], cursor: "c5", staged: false, sweep: true });
  assert.deepEqual(db.prepare("SELECT id FROM tasks ORDER BY id").all(), [{ id: "1" }, { id: "2" }]);
  assert.deepEqual(db.prepare("SELECT count(*) AS n FROM since_marks").get(), { n: 0 });
  assert.equal((await h.load(signal)).resyncing, false);
  assert.ok(seen.some((e) => e.kind === "tables-changed" && e.tables.includes("tasks")));
});

test("triggers dropped by a migration are put back at the next cycle", async () => {
  const db = new Database(tempFile());
  const h = host(db);
  await commit(h, [up("tasks", "1", { title: "a" })]);
  db.exec(`CREATE TABLE tasks_new (id, title, PRIMARY KEY (id)); INSERT INTO tasks_new SELECT * FROM tasks; DROP TABLE tasks; ALTER TABLE tasks_new RENAME TO tasks`);
  await h.load(signal);
  db.prepare(`UPDATE tasks SET title = 'b'`).run();
  assert.equal(logCount(db), 1);
});

test("SinceClient without db or sqlite still needs every hook", () => {
  assert.throws(() => new SinceClient({ baseUrl: "http://since.test", host: { token: async () => "t" }, autoSync: false }), /host\.load is missing/);
});
