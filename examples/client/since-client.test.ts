// Tests of the client's staging: run with
//   node --experimental-strip-types --test since-client.test.ts
// A scripted server pages a list of changes, each tagged with its source
// transaction, and sets openGroup the way Since does.

import { test } from "node:test";
import assert from "node:assert/strict";
import { SinceClient, StagingLimitError, type PulledChange } from "./since-client.ts";

interface Tagged {
  txn: number;
  change: PulledChange;
}

class FakeServer {
  stream: Tagged[] = [];
  pulls: string[] = [];
  protocols: string[] = [];
  // Called before each pull is answered, with the cursor asked for.
  beforePull?: (cursor: string) => void;
  failAt?: number; // the pull number (from 1) that fails with a network error

  fetch = async (url: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const u = new URL(String(url));
    const cursor = u.searchParams.get("cursor") ?? "";
    const at = cursor === "" ? 0 : Number(cursor);
    this.protocols.push(new Headers(init?.headers).get("Since-Protocol") ?? "");
    if (u.pathname === "/sync/check") {
      return Response.json({ hasChanges: at < this.stream.length, cursor });
    }
    this.pulls.push(cursor);
    this.beforePull?.(cursor);
    if (this.failAt === this.pulls.length) throw new TypeError("network down");
    const limit = Number(u.searchParams.get("limit"));
    const end = Math.min(at + limit, this.stream.length);
    const page = this.stream.slice(at, end);
    const next = this.stream[end];
    const openGroup = next !== undefined && page.length > 0 && next.txn === page[page.length - 1].txn;
    return Response.json({ cursor: String(end), more: end < this.stream.length, bootstrap: false, openGroup, changes: page.map((t) => t.change) });
  };
}

const children = Array.from({ length: 10 }, (_, i) => `t${i + 1}`);

// One source transaction: the parent and its 10 children arrive (entering)
// or are deleted (leaving), children deleted before the parent and
// upserted after it, as Since orders them.
function move(s: FakeServer, txn: number, entering: boolean): void {
  const parent: PulledChange = entering
    ? { table: "employees", key: { id: "e1" }, op: "upsert", version: "h:1", row: { id: "e1" } }
    : { table: "employees", key: { id: "e1" }, op: "delete" };
  const kids: PulledChange[] = children.map((id) =>
    entering
      ? { table: "training_records", key: { id }, op: "upsert", version: "h:1", row: { id, employee_id: "e1" } }
      : { table: "training_records", key: { id }, op: "delete" },
  );
  const ordered = entering ? [parent, ...kids] : [...kids, parent];
  for (const change of ordered) s.stream.push({ txn, change });
}

// The parent with all its children, or neither.
function whole(c: SinceClient): boolean {
  const parent = c.list("employees").length;
  const kids = c.list("training_records").length;
  return parent === 1 ? kids === children.length : kids === 0;
}

function setup(stagingLimit?: number): { s: FakeServer; c: SinceClient } {
  const s = new FakeServer();
  globalThis.fetch = s.fetch as typeof fetch;
  const c = new SinceClient("http://since.test", "device-1", { token: async () => "t" }, {}, { stagingLimit });
  return { s, c };
}

test("live rows never show a partial group, entering and leaving, at page size 7", async () => {
  const { s, c } = setup();
  let checked = 0;
  s.beforePull = () => {
    assert.ok(whole(c), `partial group visible: ${JSON.stringify(c.list("training_records"))}`);
    checked++;
  };
  move(s, 1, true);
  await c.pullAll(7);
  assert.equal(c.list("employees").length, 1);
  assert.equal(c.list("training_records").length, 10);
  move(s, 2, false);
  await c.pullAll(7);
  assert.ok(whole(c));
  assert.equal(c.list("employees").length, 0);
  assert.ok(checked >= 4, `checked after ${checked} pages`);
  assert.ok(s.protocols.every((p) => p === "3"), "Since-Protocol sent on every request");
});

test("a crash mid-group discards staging and the resume converges", async () => {
  const { s, c } = setup();
  move(s, 1, true);
  s.failAt = 2; // the page that would close the group
  await assert.rejects(c.pullAll(7), TypeError);
  assert.ok(whole(c));
  assert.equal(c.list("employees").length, 0, "nothing of the open group is visible");
  s.failAt = undefined;
  await c.pullAll(7);
  assert.deepEqual(s.pulls, ["", "7", "", "7"], "the group is pulled again from the stored cursor");
  assert.equal(c.list("training_records").length, 10);
});

test("a group larger than the staging limit fails with a clear error and shows nothing", async () => {
  const { s, c } = setup(5);
  move(s, 1, true);
  await assert.rejects(c.pullAll(7), (err: unknown) => err instanceof StagingLimitError && /raise stagingLimit/.test(err.message));
  assert.equal(c.list("employees").length, 0);
  assert.equal(c.list("training_records").length, 0);
});

test("groups that fit in a page behave as before", async () => {
  const { s, c } = setup(5);
  for (let i = 1; i <= 9; i++) {
    s.stream.push({ txn: i, change: { table: "employees", key: { id: `e${i}` }, op: "upsert", version: "h:1", row: { id: `e${i}` } } });
  }
  let seen = 0;
  s.beforePull = () => {
    seen = Math.max(seen, c.list("employees").length);
  };
  await c.pullAll(4);
  assert.equal(c.list("employees").length, 9);
  assert.equal(seen, 8, "every page was visible as soon as it was applied");
});
