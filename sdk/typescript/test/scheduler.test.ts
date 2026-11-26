// Tests for the scheduler layer, with fake timers, a fake server and
// ManualConnectivity.

import { test } from "node:test";
import assert from "node:assert/strict";
import {
  ManualConnectivity,
  SinceClient,
  type Batch,
  type Clock,
  type EventKind,
  type Host,
  type Local,
  type Outcome,
  type PendingPage,
  type SinceClientOptions,
  type State,
  type SyncEvent,
  type Timers,
} from "../src/index.js";

// Waits for every promise callback queued so far, a few rounds deep.
async function flush(): Promise<void> {
  for (let i = 0; i < 30; i++) await new Promise<void>((r) => setImmediate(r));
}

// One fake time source that is both the core's clock and the scheduler's
// timers, moved forward only by advance.
class FakeTime implements Clock, Timers {
  private t = Date.UTC(2026, 0, 1);
  private seq = 0;
  private readonly q = new Map<number, { at: number; fn: () => void }>();

  now(): number {
    return this.t;
  }

  setTimeout(fn: () => void, ms: number): unknown {
    const id = ++this.seq;
    this.q.set(id, { at: this.t + Math.max(0, ms), fn });
    return id;
  }

  clearTimeout(h: unknown): void {
    this.q.delete(h as number);
  }

  sleep(signal: AbortSignal, ms: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (signal.aborted) {
        reject(signal.reason);
        return;
      }
      const onAbort = (): void => {
        this.clearTimeout(id);
        reject(signal.reason);
      };
      const id = this.setTimeout(() => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      }, ms);
      signal.addEventListener("abort", onAbort, { once: true });
    });
  }

  // Runs every timer due within ms, in time order, letting promises settle
  // after each.
  async advance(ms: number): Promise<void> {
    const end = this.t + ms;
    await flush();
    for (;;) {
      let next: [number, { at: number; fn: () => void }] | undefined;
      for (const [id, e] of this.q) {
        if (e.at > end) continue;
        if (next === undefined || e.at < next[1].at || (e.at === next[1].at && id < next[0])) next = [id, e];
      }
      if (next === undefined) break;
      this.q.delete(next[0]);
      this.t = Math.max(this.t, next[1].at);
      next[1].fn();
      await flush();
    }
    this.t = end;
    await flush();
  }
}

interface Answer {
  status: number;
  body: unknown;
  headers?: Record<string, string>;
}

// A fake server and a small in-memory host.
class World implements Host {
  readonly time = new FakeTime();
  readonly net: ManualConnectivity;
  cursor = "c1";
  pendingRows: Local[] = [];
  events: SyncEvent[] = [];
  requests: string[] = [];
  hasChanges = false;
  // Answers to give before the normal ones, per path.
  script = new Map<string, Answer[]>();
  // When set, every request waits for it.
  hold: Promise<void> | undefined;

  constructor(online = true, metered = false) {
    this.net = new ManualConnectivity({ online, metered });
  }

  client(extra: Partial<SinceClientOptions> = {}): SinceClient {
    return new SinceClient({
      baseUrl: "https://sync.test",
      host: this,
      clock: this.time,
      timers: this.time,
      random: { int63n: () => 0 },
      connectivity: this.net,
      fetch: (input, init) => this.fetch(String(input), init),
      ...extra,
    });
  }

  count(path: string): number {
    return this.requests.filter((p) => p === path).length;
  }

  kinds<K extends EventKind>(kind: K): Extract<SyncEvent, { kind: K }>[] {
    return this.events.filter((e): e is Extract<SyncEvent, { kind: K }> => e.kind === kind);
  }

  private async fetch(url: string, init?: RequestInit): Promise<Response> {
    const path = new URL(url).pathname;
    this.requests.push(path);
    const signal = init?.signal ?? undefined;
    if (this.hold !== undefined) {
      const h = this.hold;
      await new Promise<void>((resolve, reject) => {
        if (signal?.aborted) {
          reject(signal.reason);
          return;
        }
        signal?.addEventListener("abort", () => reject(signal.reason), { once: true });
        void h.then(resolve);
      });
    }
    const a = this.script.get(path)?.shift() ?? this.answer(path, init);
    return new Response(JSON.stringify(a.body), { status: a.status, headers: a.headers });
  }

  private answer(path: string, init?: RequestInit): Answer {
    if (path === "/sync/check") return { status: 200, body: { hasChanges: this.hasChanges, cursor: "c2" } };
    if (path === "/sync/pull") {
      this.hasChanges = false;
      return { status: 200, body: { cursor: "c2", more: false, changes: [] } };
    }
    const sent = JSON.parse(new TextDecoder().decode(init?.body as Uint8Array)) as {
      changes: { table: string; key: Record<string, string>; values: unknown }[];
    };
    const results = sent.changes.map((c) => ({ table: c.table, key: c.key, status: "applied", version: "v1", row: c.values }));
    return { status: 200, body: { results } };
  }

  // Host hooks.
  async token(): Promise<string> {
    return "t";
  }
  async load(): Promise<State> {
    return { cursor: this.cursor, resyncing: false, staged: "", stagedCount: 0 };
  }
  async apply(_s: AbortSignal, b: Batch): Promise<Local[]> {
    if (b.kind === "commit") this.cursor = b.cursor;
    return [];
  }
  async pending(_s: AbortSignal, after: string): Promise<PendingPage> {
    if (after !== "" || this.pendingRows.length === 0) return { rows: [], next: "" };
    return { rows: [...this.pendingRows], next: "end" };
  }
  async settle(_s: AbortSignal, outcomes: Outcome[]): Promise<void> {
    for (const o of outcomes) this.pendingRows = this.pendingRows.filter((r) => r.key.id !== o.sent.key.id);
  }
  event(e: SyncEvent): void {
    this.events.push(e);
  }
}

function row(id: string): Local {
  return { table: "notes", key: { id }, values: { id, text: "x" }, version: "", rev: "1" };
}

test("interval tick sends only a check when nothing changed", async () => {
  const w = new World();
  const c = w.client();
  await w.time.advance(0);
  assert.equal(w.count("/sync/check"), 1, "start cycle checks");
  w.requests = [];
  await w.time.advance(10_000);
  assert.deepEqual(w.requests, ["/sync/check"]);
  const fin = w.kinds("sync-finished").at(-1);
  assert.equal(fin?.trigger, "interval");
  assert.equal(fin?.checkOnly, true);

  // When the check finds changes, the tick pulls, with no second check.
  w.requests = [];
  w.hasChanges = true;
  await w.time.advance(10_000);
  assert.deepEqual(w.requests, ["/sync/check", "/sync/pull"]);
  c.stop();
});

test("notifyChanged debounces and pushes", async () => {
  const w = new World();
  const c = w.client();
  await w.time.advance(0);
  w.requests = [];
  w.pendingRows = [row("a")];
  c.notifyChanged();
  await w.time.advance(500);
  c.notifyChanged();
  await w.time.advance(500);
  c.notifyChanged();
  await w.time.advance(1_900);
  assert.equal(w.count("/sync/push"), 0, "nothing before the debounce ends");
  await w.time.advance(100);
  assert.equal(w.count("/sync/push"), 1);
  assert.equal(w.pendingRows.length, 0);
  assert.equal(w.kinds("sync-started").at(-1)?.trigger, "changed");
  c.stop();
});

test("reconnect runs a cycle but waits for not-before", async () => {
  const w = new World();
  // The first check answers 503 with Retry-After 30 seconds.
  w.script.set("/sync/check", [{ status: 503, body: { error: "unavailable" }, headers: { "Retry-After": "30" } }]);
  const c = w.client({ intervalSeconds: 3600 });
  await w.time.advance(0);
  assert.equal(w.count("/sync/check"), 1);
  const t0 = w.time.now();

  // Offline stops the cycle that waits to retry; online comes back at once.
  w.net.set({ online: false });
  await w.time.advance(0);
  w.net.set({ online: true });
  await w.time.advance(0);
  const skip = w.kinds("sync-skipped").at(-1);
  assert.equal(skip?.reason, "not-before");
  assert.equal(skip?.trigger, "connectivity");
  assert.equal(skip?.retryAt, t0 + 30_000);
  assert.equal(w.count("/sync/check"), 1, "no request before not-before");

  await w.time.advance(29_000);
  assert.equal(w.count("/sync/check"), 1);
  await w.time.advance(1_000);
  assert.equal(w.count("/sync/check"), 2);
  assert.equal(w.kinds("sync-finished").at(-1)?.error, undefined);
  assert.deepEqual(
    w.kinds("connectivity-changed").map((e) => e.online),
    [false, true],
  );
  c.stop();
});

test("a metered network skips every trigger", async () => {
  const w = new World(true, true);
  const c = w.client();
  w.pendingRows = [row("a")];
  c.notifyChanged();
  await w.time.advance(25_000);
  assert.deepEqual(w.requests, []);
  const reasons = new Set(w.kinds("sync-skipped").map((e) => e.reason));
  assert.deepEqual([...reasons], ["metered"]);
  const triggers = new Set(w.kinds("sync-skipped").map((e) => e.trigger));
  assert.ok(triggers.has("start") && triggers.has("changed") && triggers.has("interval"));

  // Off the metered network, the owed push goes out.
  w.net.set({ online: true, metered: false });
  await w.time.advance(0);
  assert.equal(w.count("/sync/push"), 1);
  c.stop();
});

test("low battery skips", async () => {
  const w = new World();
  const c = w.client({ battery: () => true });
  await w.time.advance(0);
  assert.deepEqual(w.requests, []);
  assert.equal(w.kinds("sync-skipped")[0]?.reason, "low-battery");
  c.stop();
});

test("triggers during a cycle queue exactly one more", async () => {
  const w = new World();
  let release!: () => void;
  w.hold = new Promise<void>((r) => (release = r));
  const c = w.client();
  await w.time.advance(0);
  assert.equal(w.kinds("sync-started").length, 1);

  w.pendingRows = [row("a")];
  c.notifyChanged();
  w.net.setForeground(false);
  w.net.setForeground(true);
  await w.time.advance(2_000);
  c.notifyChanged();
  await w.time.advance(2_000);
  assert.equal(w.kinds("sync-started").length, 1, "still one cycle running");

  w.hold = undefined;
  release();
  await w.time.advance(0);
  assert.equal(w.kinds("sync-started").length, 2);
  assert.equal(w.kinds("sync-finished").length, 2);
  assert.equal(w.count("/sync/push"), 1);
  c.stop();
});

test("notifyChanged while offline pushes once on reconnect", async () => {
  const w = new World(false);
  const c = w.client();
  w.pendingRows = [row("a")];
  assert.doesNotThrow(() => c.notifyChanged());
  await w.time.advance(30_000);
  assert.deepEqual(w.requests, []);
  assert.equal(c.online, false);

  w.net.set({ online: true });
  await w.time.advance(0);
  assert.equal(w.kinds("sync-started").length, 1);
  assert.equal(w.kinds("sync-started")[0].trigger, "connectivity");
  assert.equal(w.count("/sync/push"), 1);
  assert.equal(w.pendingRows.length, 0);
  c.stop();
});

test("stop cancels timers, watchers and the running cycle", async () => {
  const w = new World();
  let release!: () => void;
  w.hold = new Promise<void>((r) => (release = r));
  const c = w.client();
  await w.time.advance(0);
  c.notifyChanged();
  c.stop();
  await w.time.advance(0);
  const before = { requests: w.requests.length, events: w.events.length };

  w.hold = undefined;
  release();
  w.net.set({ online: false });
  w.net.set({ online: true });
  w.net.setForeground(false);
  w.net.setForeground(true);
  c.notifyChanged();
  await w.time.advance(120_000);
  assert.equal(w.requests.length, before.requests);
  assert.equal(w.events.length, before.events);
});

test("syncOnce runs a full cycle and honours the deadline", async () => {
  const w = new World();
  const c = w.client({ autoSync: false });
  await w.time.advance(30_000);
  assert.deepEqual(w.requests, [], "autoSync off runs nothing by itself");

  w.pendingRows = [row("a")];
  await c.syncOnce();
  assert.equal(w.count("/sync/push"), 1);
  assert.equal(c.lastError, null);

  w.hold = new Promise<void>(() => undefined);
  const ctl = new AbortController();
  const p = c.syncOnce(ctl.signal);
  await w.time.advance(0);
  ctl.abort(new Error("deadline"));
  await assert.rejects(p);
  assert.notEqual(c.lastError, null);
  c.stop();
});
