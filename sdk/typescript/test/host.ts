// An in-memory host for the conformance runner, with the same semantics as
// the Go RecordingHost (internal/client/clienttest/host.go): staging, resync
// marks, the pending-child rule, and a trace of every hook call that encodes
// to the same JSON as the Go trace.

import {
  KindBeginResync,
  KindCommit,
  KindDiscard,
  KindStage,
  EventProgress,
  StatusApplied,
  StatusConflict,
  StatusGone,
  type Batch,
  type Change,
  type Host,
  type Local,
  type Outcome,
  type PendingPage,
  type State,
  type SyncEvent,
  type Clock,
  type Random,
  type Recorder,
} from "../src/index.js";

// One foreign key: column of table holds the id of a parent row.
export interface Ref {
  table: string;
  column: string;
  parent: string;
}

export interface Rejection {
  row: Local;
  reason: string;
}

type Obj = Record<string, unknown>;

// set puts v under k unless it is a Go zero value that omitempty leaves out.
export function set(o: Obj, k: string, v: unknown): void {
  if (v === undefined || v === null || v === false || v === "" || v === 0) return;
  if (Array.isArray(v) && v.length === 0) return;
  if (typeof v === "object" && !Array.isArray(v) && Object.keys(v as Obj).length === 0) return;
  o[k] = v;
}

// The Go client.Change encoding.
export function changeJSON(c: Change): Obj {
  const o: Obj = { table: c.table, key: c.key ?? null, op: c.op };
  set(o, "version", c.version);
  set(o, "row", c.row);
  return o;
}

export class RecordingHost implements Host {
  tokenValue = "t0";
  state: State = { cursor: "", resyncing: false, staged: "", stagedCount: 0 };
  staging: Change[] = [];
  pendingRows: Local[] = [];
  rows: Map<string, Map<string, Record<string, unknown>>> = new Map();
  marked: Map<string, Set<string>> = new Map();
  refs: Ref[] = [];
  rejected: Rejection[] = [];
  failApply = 0;
  trace: Obj[] = [];
  private tokenRef = 0;

  private add(e: Obj): void {
    this.trace.push(e);
  }

  async token(_signal: AbortSignal, refresh: boolean): Promise<string> {
    const e: Obj = { hook: "token" };
    set(e, "refresh", refresh);
    this.add(e);
    if (refresh) {
      this.tokenRef++;
      this.tokenValue = "t" + this.tokenRef;
    }
    return this.tokenValue;
  }

  async load(_signal: AbortSignal): Promise<State> {
    this.add({ hook: "load" });
    return { ...this.state };
  }

  private table(t: string): Map<string, Record<string, unknown>> {
    let m = this.rows.get(t);
    if (!m) {
      m = new Map();
      this.rows.set(t, m);
    }
    return m;
  }

  async apply(_signal: AbortSignal, b: Batch): Promise<Local[]> {
    const e: Obj = { hook: "apply", kind: b.kind };
    set(e, "cursor", b.cursor);
    set(e, "staged", b.staged);
    set(e, "sweep", b.sweep);
    set(e, "changes", (b.changes ?? []).map(changeJSON));
    if (this.failApply > 0 && b.kind === KindCommit) {
      this.failApply--;
      e.failed = true;
      this.add(e);
      throw new Error("clienttest: apply failed on purpose");
    }
    const dropped: Local[] = [];
    switch (b.kind) {
      case KindDiscard:
        this.staging = [];
        this.state.staged = "";
        this.state.stagedCount = 0;
        break;
      case KindStage:
        this.staging.push(...b.changes);
        this.state.staged = b.cursor;
        this.state.stagedCount = this.staging.length;
        break;
      case KindBeginResync:
        this.staging = [];
        this.state.staged = "";
        this.state.stagedCount = 0;
        this.state.cursor = "";
        this.state.resyncing = true;
        this.marked = new Map();
        for (const [t, rows] of this.rows) for (const id of rows.keys()) this.mark(t, id, true);
        break;
      case KindCommit: {
        const all = b.staged ? [...this.staging, ...b.changes] : b.changes;
        for (const c of all) {
          const id = c.key["id"];
          this.mark(c.table, id, false);
          if (this.isPending(c.table, id)) continue;
          if (c.op === "delete") {
            dropped.push(...this.deleteRow(c.table, id));
            continue;
          }
          this.table(c.table).set(id, (c.row ?? {}) as Record<string, unknown>);
        }
        this.staging = [];
        this.state.staged = "";
        this.state.stagedCount = 0;
        this.state.cursor = b.cursor;
        if (b.sweep) {
          for (const [t, ids] of this.marked) {
            for (const id of [...ids]) {
              if (!this.isPending(t, id)) dropped.push(...this.deleteRow(t, id));
            }
          }
          this.marked = new Map();
          this.state.resyncing = false;
        }
        break;
      }
    }
    set(e, "dropped", dropped.map((d) => ({ table: d.table, key: d.key ?? null })));
    this.add(e);
    return dropped;
  }

  private mark(t: string, id: string, on: boolean): void {
    if (on) {
      let s = this.marked.get(t);
      if (!s) {
        s = new Set();
        this.marked.set(t, s);
      }
      s.add(id);
      return;
    }
    this.marked.get(t)?.delete(id);
  }

  // Deletes a stored row and, through refs, its children. A pending child
  // moves to the rejected list (parent-deleted), leaves the outbox, is
  // deleted and is returned as dropped.
  private deleteRow(t: string, id: string): Local[] {
    this.rows.get(t)?.delete(id);
    this.mark(t, id, false);
    const dropped: Local[] = [];
    for (const ref of this.refs) {
      if (ref.parent !== t) continue;
      const kept: Local[] = [];
      for (const l of this.pendingRows) {
        if (l.table === ref.table && l.values[ref.column] === id) {
          this.rejected.push({ row: l, reason: "parent-deleted" });
          dropped.push(l);
          dropped.push(...this.deleteRow(l.table, l.key["id"]));
          continue;
        }
        kept.push(l);
      }
      this.pendingRows = kept;
      const children = this.rows.get(ref.table);
      if (children) {
        for (const [cid, row] of [...children]) {
          if (row[ref.column] === id) dropped.push(...this.deleteRow(ref.table, cid));
        }
      }
    }
    return dropped;
  }

  private isPending(t: string, id: string): boolean {
    return this.pendingRows.some((l) => l.table === t && l.key["id"] === id);
  }

  async pending(_signal: AbortSignal, after: string, max: number): Promise<PendingPage> {
    const e: Obj = { hook: "pending" };
    set(e, "after", after);
    set(e, "max", max);
    this.add(e);
    const start = /^[0-9]+$/.test(after) ? Number(after) : 0;
    if (start >= this.pendingRows.length) return { rows: [], next: "" };
    const end = Math.min(start + max, this.pendingRows.length);
    return { rows: this.pendingRows.slice(start, end), next: String(end) };
  }

  async settle(_signal: AbortSignal, outcomes: Outcome[], next: string): Promise<void> {
    const e: Obj = { hook: "settle" };
    set(e, "next", next);
    const traced: Obj[] = [];
    for (const o of outcomes) {
      const t: Obj = { table: o.sent.table, key: o.sent.key ?? null, status: o.status };
      set(t, "version", o.version);
      set(t, "row", o.row);
      set(t, "reason", o.reason);
      traced.push(t);
      const id = o.sent.key["id"];
      if (o.status === StatusApplied || o.status === StatusConflict) {
        this.table(o.sent.table).set(id, (o.row ?? {}) as Record<string, unknown>);
      } else if (o.status === StatusGone) {
        this.rows.get(o.sent.table)?.delete(id);
      }
      const i = this.pendingRows.findIndex(
        (l) => l.table === o.sent.table && l.key["id"] === id && l.rev === o.sent.rev,
      );
      if (i >= 0) this.pendingRows.splice(i, 1);
    }
    set(e, "outcomes", traced);
    this.add(e);
  }

  event(ev: SyncEvent): void {
    // The same fields the Go recorder traces, read from whichever kinds
    // carry them.
    const f = ev as { synced?: boolean; reason?: string; detail?: string };
    const te: Obj = { kind: ev.kind };
    set(te, "synced", f.synced);
    set(te, "reason", f.reason);
    set(te, "detail", f.detail);
    const e: Obj = { hook: "event", event: te };
    if (ev.kind === EventProgress) {
      e.progress = { PagesDone: ev.page, PagesTotal: ev.totalPages, Capped: ev.capped };
    }
    this.add(e);
  }
}

// A clock that never sleeps: sleep moves the time on and records the wait.
export class FakeClock implements Clock {
  private t = Date.UTC(2026, 0, 1);
  waits: number[] = [];

  now(): number {
    return this.t;
  }

  async sleep(signal: AbortSignal, ms: number): Promise<void> {
    if (signal.aborted) throw signal.reason;
    this.waits.push(ms);
    if (ms > 0) this.t += ms;
  }
}

// Gives back recorded draws in order, as Go's Int63n does with the replay
// source: the value modulo the bound, and 0 past the end.
export class ReplayRandom implements Random {
  private next = 0;
  constructor(private readonly vals: number[]) {}

  int63n(n: number): number {
    if (this.next >= this.vals.length) return 0;
    return this.vals[this.next++] % n;
  }
}

export interface Draw {
  what: string;
  n: number;
  got: number;
}

export class DrawLog implements Recorder {
  draws: Draw[] = [];
  draw(what: string, n: number, got: number): void {
    this.draws.push({ what, n, got });
  }
}
