// The better-sqlite3 driver (Node; used by the tests and the end-to-end run).
// Written against better-sqlite3 12. Its calls are synchronous; the driver
// wraps them in promises. It has no change hook, so with it the app calls
// notifyChanged after its writes.

import type { SqlDriver, SqlParam, SqlRow, SqlRunner } from "./driver.js";
import { Queue, savepoint } from "./tx.js";

// The parts of a better-sqlite3 Database the driver uses.
export interface BetterSqlite3Statement {
  readonly reader: boolean;
  run(...params: unknown[]): unknown;
  all(...params: unknown[]): unknown[];
  safeIntegers(on?: boolean): this;
}
export interface BetterSqlite3Database {
  prepare(sql: string): BetterSqlite3Statement;
  exec(sql: string): unknown;
  pragma(sql: string, options?: { simple?: boolean }): unknown;
  close(): unknown;
  readonly inTransaction: boolean;
}

export function isBetterSqlite3(h: unknown): h is BetterSqlite3Database {
  const d = h as Partial<BetterSqlite3Database>;
  return typeof d === "object" && d !== null && typeof d.prepare === "function" && typeof d.pragma === "function";
}

export function betterSqlite3Driver(db: BetterSqlite3Database): SqlDriver {
  const cache = new Map<string, BetterSqlite3Statement>();
  const stmt = (sql: string): BetterSqlite3Statement => {
    let s = cache.get(sql);
    if (!s) {
      s = db.prepare(sql);
      // Integers come back as bigint, so large ones keep every digit.
      if (s.reader) s.safeIntegers(true);
      if (cache.size > 200) cache.clear();
      cache.set(sql, s);
    }
    return s;
  };
  const runner: SqlRunner = {
    async exec(sql: string, params: SqlParam[] = []): Promise<void> {
      if (params.length === 0 && /^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\b/i.test(sql)) {
        db.exec(sql);
        return;
      }
      stmt(sql).run(...params);
    },
    async query(sql: string, params: SqlParam[] = []): Promise<SqlRow[]> {
      return stmt(sql).all(...params) as SqlRow[];
    },
  };
  const queue = new Queue();
  return {
    raw: db,
    ...runner,
    transaction<T>(fn: (tx: SqlRunner) => Promise<T>): Promise<T> {
      return queue.run(async () => {
        if (db.inTransaction) return savepoint(runner, fn);
        db.exec("BEGIN IMMEDIATE");
        try {
          const out = await fn(runner);
          db.exec("COMMIT");
          return out;
        } catch (e) {
          if (db.inTransaction) db.exec("ROLLBACK");
          throw e;
        }
      });
    },
    close: () => void db.close(),
  };
}
