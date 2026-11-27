// The SQLite host prepared for the conformance runner: a fresh file seeded
// with a fixture's start state through the host itself and plain SQL, and a
// wrapper that traces hook calls in the same encoding as RecordingHost.

import Database from "better-sqlite3";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  EventProgress,
  KindCommit,
  SqliteHost,
  betterSqlite3Driver,
  q,
  type Batch,
  type Change,
  type Host,
  type Local,
  type Outcome,
  type PendingPage,
  type State,
  type SyncEvent,
} from "../src/index.js";
import { changeJSON, set } from "./host.js";
import type { Start, Traced } from "./runner.js";

type Obj = Record<string, unknown>;

export function tempFile(name = "since.db"): string {
  return join(mkdtempSync(join(tmpdir(), "since-sqlite-")), name);
}

// TracingHost passes every hook to inner and records it as the Go recorder
// does. failApply fails that many commits before they reach inner.
export class TracingHost implements Traced {
  trace: Obj[] = [];
  failApply = 0;
  private tokenRef = 0;
  private tokenValue = "t0";

  constructor(readonly inner: SqliteHost) {}

  async token(_s: AbortSignal, refresh: boolean): Promise<string> {
    const e: Obj = { hook: "token" };
    set(e, "refresh", refresh);
    this.trace.push(e);
    if (refresh) this.tokenValue = "t" + ++this.tokenRef;
    return this.tokenValue;
  }

  async load(s: AbortSignal): Promise<State> {
    this.trace.push({ hook: "load" });
    return this.inner.load(s);
  }

  async apply(s: AbortSignal, b: Batch): Promise<Local[]> {
    const e: Obj = { hook: "apply", kind: b.kind };
    set(e, "cursor", b.cursor);
    set(e, "staged", b.staged);
    set(e, "sweep", b.sweep);
    set(e, "changes", (b.changes ?? []).map(changeJSON));
    if (this.failApply > 0 && b.kind === KindCommit) {
      this.failApply--;
      e.failed = true;
      this.trace.push(e);
      throw new Error("clienttest: apply failed on purpose");
    }
    const dropped = await this.inner.apply(s, b);
    set(e, "dropped", dropped.map((d) => ({ table: d.table, key: d.key ?? null })));
    this.trace.push(e);
    return dropped;
  }

  async pending(s: AbortSignal, after: string, max: number): Promise<PendingPage> {
    const e: Obj = { hook: "pending" };
    set(e, "after", after);
    set(e, "max", max);
    this.trace.push(e);
    return this.inner.pending(s, after, max);
  }

  async settle(s: AbortSignal, outcomes: Outcome[], next: string): Promise<void> {
    const e: Obj = { hook: "settle" };
    set(e, "next", next);
    set(
      e,
      "outcomes",
      outcomes.map((o) => {
        const t: Obj = { table: o.sent.table, key: o.sent.key ?? null, status: o.status };
        set(t, "version", o.version);
        set(t, "row", o.row);
        set(t, "reason", o.reason);
        return t;
      }),
    );
    await this.inner.settle(s, outcomes, next);
    this.trace.push(e);
  }

  event(ev: SyncEvent): void {
    const f = ev as { synced?: boolean; reason?: string; detail?: string };
    const te: Obj = { kind: ev.kind };
    set(te, "synced", f.synced);
    set(te, "reason", f.reason);
    set(te, "detail", f.detail);
    const e: Obj = { hook: "event", event: te };
    if (ev.kind === EventProgress) e.progress = { PagesDone: ev.page, PagesTotal: ev.totalPages, Capped: ev.capped };
    this.trace.push(e);
  }
}

// seeded opens a fresh file and puts the fixture's start state in it: rows
// through a commit, pending rows as plain SQL edits (so the triggers record
// them), staging through a stage batch.
export async function seeded(s: Start, file = tempFile()): Promise<{ host: TracingHost; db: Database.Database }> {
  const db = new Database(file);
  const sq = new SqliteHost(betterSqlite3Driver(db));
  await sq.ready;
  const signal = new AbortController().signal;
  const tables = new Set<string>([...s.rows.keys(), ...s.pending.map((p) => p.table)]);
  const changes: Change[] = [];
  for (const t of tables) {
    const rows = s.rows.get(t) ?? new Map<string, Record<string, unknown>>();
    for (const [id, row] of rows) {
      const p = s.pending.find((x) => x.table === t && x.key["id"] === id);
      changes.push({ table: t, key: { id }, op: "upsert", version: p?.version || "h:seed", row: p ? { ...p.values } : row });
    }
  }
  if (changes.length > 0 || s.state.cursor !== "") {
    await sq.apply(signal, { kind: KindCommit, changes, cursor: s.state.cursor, staged: false, sweep: false });
  }
  for (const p of s.pending) {
    const cols = Object.keys(p.values);
    const vals = cols.map((c) => {
      const v = p.values[c];
      return typeof v === "boolean" ? (v ? 1 : 0) : (v as string | number | null);
    });
    const exists = db.prepare(`SELECT 1 FROM ${q(p.table)} WHERE "id" = ?`).get(p.key["id"]);
    if (exists) {
      db.prepare(`UPDATE ${q(p.table)} SET ${cols.map((c) => `${q(c)} = ?`).join(", ")} WHERE "id" = ?`).run(...vals, p.key["id"]);
    } else {
      db.prepare(`INSERT INTO ${q(p.table)} (${cols.map(q).join(", ")}) VALUES (${cols.map(() => "?").join(", ")})`).run(...vals);
    }
  }
  if (s.staging.length > 0) {
    await sq.apply(signal, { kind: "stage", changes: s.staging, cursor: s.state.staged, staged: false, sweep: false });
  }
  const host = new TracingHost(sq);
  host.failApply = s.failApply;
  return { host, db };
}

export type { Host };
