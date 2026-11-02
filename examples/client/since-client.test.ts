// Tests of the client's staging: run with
//   node --experimental-strip-types --test since-client.test.ts
// A scripted server keeps one entry per row, as since_changes does: a row
// written again leaves its earlier transaction's place and takes a new
// position at the end. Pages and openGroup are set the way Since sets them.

import { test } from "node:test";
import assert from "node:assert/strict";
import { SinceClient, type PulledChange, type Progress } from "./since-client.ts";

interface Tagged {
  pos: number;
  txn: number;
  change: PulledChange;
}

const idOf = (c: PulledChange) => c.table + "/" + Object.values(c.key)[0];

class FakeServer {
  stream: Tagged[] = [];
  // The source as it stands: what a caught-up device must hold.
  live = new Map<string, PulledChange>();
  pulls: string[] = [];
  protocols: string[] = [];
  private pos = 0;
  private txns = 0;
  // Called before each pull is answered, with the cursor asked for.
  beforePull?: (cursor: string) => void;
  // The estimate sent on the first page of a first sync (an empty cursor).
  estimate?: { totalPages: number; totalPagesCapped?: boolean };
  // The pull number (from 1) answered with 409.
  conflictAt?: number;
  failAt?: number; // the pull number (from 1) that fails with a network error

  // One source transaction. Each row it writes moves to the end.
  write(changes: PulledChange[]): number {
    const txn = ++this.txns;
    for (const change of changes) {
      const id = idOf(change);
      this.stream = this.stream.filter((t) => idOf(t.change) !== id);
      this.stream.push({ pos: ++this.pos, txn, change });
      if (change.op === "delete") this.live.delete(id);
      else this.live.set(id, change);
    }
    return txn;
  }

  fetch = async (url: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const u = new URL(String(url));
    const cursor = u.searchParams.get("cursor") ?? "";
    const at = cursor === "" ? 0 : Number(cursor);
    this.protocols.push(new Headers(init?.headers).get("Since-Protocol") ?? "");
    const after = this.stream.filter((t) => t.pos > at);
    if (u.pathname === "/sync/check") {
      return Response.json({ hasChanges: after.length > 0, cursor });
    }
    this.pulls.push(cursor);
    this.beforePull?.(cursor);
    if (this.failAt === this.pulls.length) throw new TypeError("network down");
    if (this.conflictAt === this.pulls.length) return Response.json({ error: "cursor-purged" }, { status: 409 });
    const limit = Number(u.searchParams.get("limit"));
    const page = after.slice(0, limit);
    const next = after[page.length];
    const openGroup = next !== undefined && page.length > 0 && next.txn === page[page.length - 1].txn;
    const end = page.length > 0 ? String(page[page.length - 1].pos) : cursor;
    return Response.json({ cursor: end, more: next !== undefined, bootstrap: false, openGroup, changes: page.map((t) => t.change), ...(cursor === "" ? this.estimate : {}) });
  };
}

function upsert(table: string, id: string, version: string, extra: Record<string, unknown> = {}): PulledChange {
  return { table, key: { id }, op: "upsert", version, row: { id, ...extra } };
}

// A parent with n children, entering (parent first) or leaving (children
// first), in one transaction, as Since orders them.
function move(s: FakeServer, n: number, entering: boolean): number {
  const kids = Array.from({ length: n }, (_, i) => `t${i + 1}`);
  const parent: PulledChange = entering ? upsert("employees", "e1", "h:1") : { table: "employees", key: { id: "e1" }, op: "delete" };
  const children: PulledChange[] = kids.map((id) =>
    entering ? upsert("training_records", id, "h:1", { employee_id: "e1" }) : { table: "training_records", key: { id }, op: "delete" },
  );
  return s.write(entering ? [parent, ...children] : [...children, parent]);
}

// A child never without its parent; with `exact`, the parent only with
// all n children.
function check(c: SinceClient, n: number, exact: boolean): void {
  const parent = c.list("employees").length;
  const kids = c.list("training_records").length;
  if (kids > 0) assert.equal(parent, 1, `${kids} children without their parent`);
  if (exact && parent === 1) assert.equal(kids, n, `parent with ${kids} of ${n} children`);
}

// The device holds exactly the source as it stands.
function converged(c: SinceClient, s: FakeServer): void {
  const want = new Map<string, unknown>();
  for (const ch of s.live.values()) want.set(idOf(ch), ch.row);
  const got = new Map<string, unknown>();
  for (const table of new Set([...s.live.values()].map((ch) => ch.table).concat(["employees", "training_records"]))) {
    for (const row of c.list(table)) got.set(table + "/" + String(row.id), row);
  }
  assert.deepEqual(got, want);
}

function setup(stagingLimit?: number): { s: FakeServer; c: SinceClient; states: boolean[] } {
  const s = new FakeServer();
  globalThis.fetch = s.fetch as typeof fetch;
  const states: boolean[] = [];
  const c = new SinceClient("http://since.test", "device-1", { token: async () => "t", onSyncState: (v) => states.push(v) }, {}, { stagingLimit });
  return { s, c, states };
}

test("live rows never show a partial group, entering and leaving, at page size 7", async () => {
  const { s, c } = setup();
  let checked = 0;
  s.beforePull = () => {
    check(c, 10, true);
    checked++;
  };
  move(s, 10, true);
  await c.pullAll(7);
  assert.equal(c.list("employees").length, 1);
  assert.equal(c.list("training_records").length, 10);
  move(s, 10, false);
  await c.pullAll(7);
  check(c, 10, true);
  assert.equal(c.list("employees").length, 0);
  assert.ok(checked >= 4, `checked after ${checked} pages`);
  assert.ok(s.protocols.every((p) => p === "3"), "Since-Protocol sent on every request");
});

for (const size of [1, 7]) {
  test(`a later transaction rewriting children mid-group never shows a partial set, page size ${size}`, async () => {
    const { s, c } = setup();
    move(s, 200, true);
    let written = false;
    s.beforePull = (cursor) => {
      // Stronger than the gate (synced and not overflowed): this pass
      // never overflows, so the live tables are exact at every page.
      check(c, 200, true);
      // T2 rewrites 100 children (t1 to t4, already received, and t105 to
      // t200) while the device is inside T1's group: those entries leave
      // T1's group. Written at 50 (56 for page size 7), T1's remaining
      // entries end on a page boundary, so a page closes T1 alone.
      if (!written && Number(cursor || 0) >= 50) {
        written = true;
        const ids = [1, 2, 3, 4, ...Array.from({ length: 96 }, (_, i) => 105 + i)];
        s.write(ids.map((n) => upsert("training_records", `t${n}`, "h:2", { employee_id: "e1" })));
      }
    };
    // The rule before this round, applying staging at every group close,
    // run on the same pages: it shows the parent with a subset.
    const old = new Map<string, PulledChange>();
    let oldStaging: PulledChange[] = [];
    let oldPartial = false;
    const real = s.fetch;
    s.fetch = async (url, init) => {
      const res = await real(url, init);
      const body = await res.clone().json();
      if (body.changes) {
        oldStaging.push(...body.changes);
        if (!body.openGroup) {
          for (const ch of oldStaging) old.set(idOf(ch), ch);
          oldStaging = [];
          const kids = [...old.values()].filter((ch) => ch.table === "training_records").length;
          if (old.has("employees/e1") && kids < 200) oldPartial = true;
        }
      }
      return res;
    };
    globalThis.fetch = s.fetch as typeof fetch;
    await c.pullAll(size);
    assert.ok(oldPartial, "the junction was exercised: the old rule shows a partial set");
    assert.ok(c.synced);
    assert.equal(c.stagingOverflows, 0);
    converged(c, s);
  });
}

test("staging past the limit falls back, reports not synced, and converges", async () => {
  const { s, c, states } = setup(5);
  move(s, 200, true);
  let sawSyncedFalse = false;
  let written = false;
  s.beforePull = (cursor) => {
    check(c, 200, false); // never a child without its parent
    if (c.stagingOverflows > 0 && !c.synced) sawSyncedFalse = true;
    if (!written && Number(cursor || 0) >= 50 && (written = true)) s.write(Array.from({ length: 100 }, (_, i) => upsert("training_records", `t${2 * i + 1}`, "h:2", { employee_id: "e1" })));
  };
  await c.pullAll(7);
  assert.equal(c.stagingOverflows, 1);
  assert.ok(sawSyncedFalse);
  assert.ok(c.synced, "synced again once caught up");
  assert.deepEqual(states, [true]);
  converged(c, s);
});

test("churn keeps more=true until staging overflows; the device falls back and converges", async () => {
  const { s, c } = setup(60);
  for (let i = 1; i <= 20; i++) s.write([upsert("employees", `e${i}`, "h:1")]);
  let n = 0;
  s.beforePull = () => {
    check(c, 0, false);
    // Two new writes for every page of one, for 100 pulls.
    if (++n <= 100) {
      s.write([upsert("employees", `e${(n % 30) + 1}`, `h:${n}`)]);
      s.write([upsert("orders", `o${n}`, "h:1")]);
    }
  };
  await c.pullAll(1);
  assert.equal(c.stagingOverflows, 1);
  assert.ok(c.synced);
  converged(c, s);
});

test("a crash mid-pass discards staging, even past a group close, and the resume converges", async () => {
  const { s, c } = setup();
  move(s, 10, true); // positions 1 to 11
  for (let i = 2; i <= 6; i++) s.write([upsert("employees", `e${i}`, "h:1")]);
  s.failAt = 3; // pages 1 and 2 staged (page 2 closes the move, more=true)
  await assert.rejects(c.pullAll(7), TypeError);
  assert.equal(c.list("employees").length, 0, "nothing of the pass is visible");
  assert.equal(c.list("training_records").length, 0);
  assert.equal(c.synced, false);
  s.failAt = undefined;
  await c.pullAll(7);
  assert.deepEqual(s.pulls, ["", "7", "14", "", "7", "14"], "the pass is pulled again from the stored cursor");
  assert.ok(c.synced);
  converged(c, s);
});

test("a single page is applied at once; several pages only at the end of the pass", async () => {
  const { s, c, states } = setup(5);
  for (let i = 1; i <= 9; i++) s.write([upsert("employees", `e${i}`, "h:1")]);
  await c.pullAll(50);
  assert.equal(s.pulls.length, 1);
  assert.equal(c.list("employees").length, 9);
  assert.ok(c.synced);
  assert.deepEqual(states, [true]);
  await c.pullAll(50);
  assert.equal(s.pulls.length, 1, "check said nothing new");

  const second = setup(50);
  for (let i = 1; i <= 9; i++) second.s.write([upsert("employees", `e${i}`, "h:1")]);
  let seen = 0;
  second.s.beforePull = () => {
    seen = Math.max(seen, second.c.list("employees").length);
  };
  await second.c.pullAll(4);
  assert.equal(second.c.list("employees").length, 9);
  assert.equal(seen, 0, "nothing applied before the pass caught up");
  assert.deepEqual(second.states, [true]);
});

function withProgress(): { s: FakeServer; c: SinceClient; seen: (Progress | undefined)[] } {
  const s = new FakeServer();
  globalThis.fetch = s.fetch as typeof fetch;
  const seen: (Progress | undefined)[] = [];
  const c = new SinceClient("http://since.test", "device-1", { token: async () => "t", onProgress: (p) => seen.push(p) });
  return { s, c, seen };
}

const fill = (s: FakeServer, n: number) => {
  for (let i = 1; i <= n; i++) s.write([upsert("employees", `e${i}`, "h:1")]);
};

test("progress counts pages against the first page's estimate, and is gone when synced", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 12);
  s.estimate = { totalPages: 3 };
  let during: Progress | undefined;
  s.beforePull = () => (during = c.progress);
  await c.pullAll(5);
  assert.deepEqual(seen, [
    { pagesDone: 0, pagesTotal: undefined, capped: false },
    { pagesDone: 1, pagesTotal: 3, capped: false },
    { pagesDone: 2, pagesTotal: 3, capped: false },
    { pagesDone: 3, pagesTotal: 3, capped: false },
    undefined,
  ]);
  assert.deepEqual(during, { pagesDone: 2, pagesTotal: 3, capped: false }, "before the third page");
  assert.equal(c.progress, undefined);
  assert.ok(c.synced);
});

test("an estimate that was too low never shows more than 100 percent", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 12);
  s.estimate = { totalPages: 2 };
  await c.pullAll(5);
  const shown = seen.filter((p): p is Progress => p !== undefined);
  for (const p of shown.slice(1)) assert.ok(p.pagesTotal! >= p.pagesDone);
  assert.deepEqual(shown[3], { pagesDone: 3, pagesTotal: 3, capped: false });
});

test("a capped estimate is reported as capped", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 12);
  s.estimate = { totalPages: 2, totalPagesCapped: true };
  await c.pullAll(5);
  assert.deepEqual(seen[1], { pagesDone: 1, pagesTotal: 2, capped: true });
  assert.deepEqual(seen[3], { pagesDone: 3, pagesTotal: 3, capped: true });
});

test("without the field (an older server) the total stays unknown", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 12);
  await c.pullAll(5);
  const shown = seen.filter((p): p is Progress => p !== undefined);
  assert.deepEqual(shown.map((p) => p.pagesTotal), [undefined, undefined, undefined, undefined]);
  assert.deepEqual(shown.map((p) => p.pagesDone), [0, 1, 2, 3]);
  assert.equal(c.progress, undefined);
});

test("a 409 resets progress, and the next pass counts from zero with its own estimate", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 12);
  s.estimate = { totalPages: 3 };
  s.conflictAt = 2;
  await assert.rejects(c.pullAll(5), { status: 409 });
  assert.equal(c.progress, undefined);
  assert.equal(seen[seen.length - 1], undefined);
  s.conflictAt = undefined;
  s.estimate = { totalPages: 4 };
  seen.length = 0;
  await c.pullAll(5);
  assert.deepEqual(seen[0], { pagesDone: 0, pagesTotal: undefined, capped: false });
  assert.deepEqual(seen[1], { pagesDone: 1, pagesTotal: 4, capped: false });
});

test("a pass from a stored cursor takes no total from a later page", async () => {
  const { s, c, seen } = withProgress();
  fill(s, 3);
  await c.pullAll(50);
  for (let i = 10; i < 20; i++) s.write([upsert("employees", `e${i}`, "h:1")]);
  s.estimate = { totalPages: 99 }; // only sent for an empty cursor
  seen.length = 0;
  await c.pullAll(4);
  assert.ok(seen.filter((p) => p !== undefined).every((p) => p!.pagesTotal === undefined));
});

test("a push sends the version last received for an existing row, and none for a new one", async () => {
  const { s, c } = setup(50);
  s.write([upsert("employees", "e1", "h:7")]);
  await c.pullAll(50);
  let body: { changes: { key: Record<string, string>; version?: string }[] } | undefined;
  const pull = globalThis.fetch;
  globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
    if (new URL(String(url)).pathname === "/sync/push") {
      body = JSON.parse(String(init?.body));
      return Response.json({ results: body!.changes.map((ch) => ({ status: "applied", version: "h:9", row: { id: ch.key.id } })) });
    }
    return pull(url, init);
  }) as typeof fetch;
  c.edit("employees", { id: "e1" }, { name: "changed" });
  const created = c.create("employees", "id", { name: "created" });
  await c.pushAll();
  const byId = new Map(body!.changes.map((ch) => [ch.key.id, ch]));
  assert.equal(byId.get("e1")!.version, "h:7");
  assert.equal("version" in byId.get(created)!, false);
});
