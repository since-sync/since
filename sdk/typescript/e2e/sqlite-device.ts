// A device for the end-to-end run backed by the SQLite host: a real SQLite
// file (better-sqlite3), the SDK's tables and triggers on it, and local
// edits written with plain SQL, as an app would. It offers the same view as
// the in-memory DeviceHost so the steps can check either.

import Database from "better-sqlite3";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SinceClient, type Batch, type Outcome, type Row, type SinceClientOptions, type State, type SyncEvent } from "../src/index.js";
import type { Stored } from "./host.js";

export class SqliteDevice {
  readonly db: Database.Database;
  settled: Outcome[] = [];
  applied: Batch[] = [];
  afterStage: (() => void) | undefined;
  sink: (e: SyncEvent) => void = () => {};

  constructor(
    readonly file: string = join(mkdtempSync(join(tmpdir(), "since-e2e-sqlite-")), "app.db"),
    private readonly tokenFn: () => string,
  ) {
    this.db = new Database(file);
    this.db.pragma("journal_mode = WAL");
  }

  // The same file opened again, as after an app restart.
  restarted(): SqliteDevice {
    this.db.close();
    return new SqliteDevice(this.file, this.tokenFn);
  }

  // A client attached to the open handle. apply and settle are wrapped only
  // to record what the steps check.
  client(o: Omit<SinceClientOptions, "db" | "host" | "token" | "onEvent">): SinceClient {
    let since: SinceClient | undefined = undefined;
    const sq = () => since!.sqliteHost!;
    since = new SinceClient({
      ...o,
      db: this.db,
      token: () => this.tokenFn(),
      onEvent: (e) => this.sink(e),
      host: {
        apply: async (s, b) => {
          const out = await sq().apply(s, b);
          this.applied.push({ ...b, changes: [] });
          if (b.kind === "stage" && this.afterStage) this.afterStage();
          return out;
        },
        settle: async (s, outcomes, next) => {
          await sq().settle(s, outcomes, next);
          this.settled.push(...outcomes);
        },
      },
    });
    return since;
  }

  get state(): State {
    const s = this.db.prepare("SELECT cursor, staged, staged_count, resyncing FROM since_state").get() as Record<string, unknown> | undefined;
    if (!s) return { cursor: "", staged: "", stagedCount: 0, resyncing: false };
    return { cursor: String(s.cursor), staged: String(s.staged), stagedCount: Number(s.staged_count), resyncing: Number(s.resyncing) === 1 };
  }

  // The synced rows as the app reads them, with their versions. done is
  // read back as a boolean, as the push sends it.
  get rows(): Map<string, Stored> {
    const m = new Map<string, Stored>();
    const has = this.db.prepare("SELECT 1 FROM sqlite_master WHERE name = 'tasks'").get();
    if (!has) return m;
    const rows = this.db
      .prepare(`SELECT t.*, v.version AS since_v FROM tasks t LEFT JOIN since_versions v ON v.tbl = 'tasks' AND v.key = json_object('id', t.id)`)
      .all() as Record<string, unknown>[];
    for (const r of rows) {
      const version = String(r["since_v"] ?? "");
      delete r["since_v"];
      r["done"] = Number(r["done"]) !== 0;
      m.set(String(r["id"]), { row: r as Row, version });
    }
    return m;
  }

  get outbox(): { length: number } {
    const r = this.db.prepare("SELECT count(*) AS n FROM since_changes_local").get() as { n: number };
    return { length: Number(r.n) };
  }

  // A local edit with plain SQL; the triggers record it for the next push.
  edit(_table: string, id: string, values: Row): void {
    const cols = Object.keys(values);
    const vals = cols.map((c) => {
      const v = values[c];
      return typeof v === "boolean" ? (v ? 1 : 0) : (v as string | number | null);
    });
    const set = cols.filter((c) => c !== "id").map((c) => `"${c}" = excluded."${c}"`);
    this.db
      .prepare(`INSERT INTO tasks (${cols.map((c) => `"${c}"`).join(", ")}) VALUES (${cols.map(() => "?").join(", ")}) ON CONFLICT (id) DO UPDATE SET ${set.join(", ")}`)
      .run(...vals);
    void id;
  }
}
