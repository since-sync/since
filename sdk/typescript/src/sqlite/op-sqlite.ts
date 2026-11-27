// The op-sqlite driver (React Native). Written against
// @op-engineering/op-sqlite 15: execute returning { rows }, transaction,
// updateHook and close on the DB that open() returns. Compile-checked only.
//
// op-sqlite has one update hook per database. The driver takes it to start
// a push after local writes; an app that uses updateHook itself passes
// { updateHook: false } and calls notifyChanged instead.

import type { SqlDriver, SqlParam, SqlRow, SqlRunner } from "./driver.js";
import { Queue, savepoint } from "./tx.js";

type OpScalar = string | number | boolean | null | ArrayBuffer | ArrayBufferView;

// The parts of an op-sqlite DB (and of its Transaction) the driver uses.
export interface OpSqliteRunner {
  execute(query: string, params?: OpScalar[]): Promise<{ rows: Record<string, OpScalar>[] }>;
}
export interface OpSqliteDatabase extends OpSqliteRunner {
  transaction(fn: (tx: OpSqliteRunner) => Promise<void>): Promise<void>;
  updateHook(
    callback?: ((params: { table: string; operation: "INSERT" | "DELETE" | "UPDATE"; rowId: number }) => void) | null,
  ): void;
  close(): void;
}

export interface OpDriverOptions {
  // Use op-sqlite's update hook to notice local writes; default true.
  updateHook?: boolean;
}

export function isOpSqlite(h: unknown): h is OpSqliteDatabase {
  const d = h as Partial<OpSqliteDatabase>;
  return typeof d === "object" && d !== null && typeof d.execute === "function" && typeof d.updateHook === "function";
}

function wrap(r: OpSqliteRunner): SqlRunner {
  return {
    async exec(sql: string, params: SqlParam[] = []): Promise<void> {
      await r.execute(sql, params);
    },
    async query(sql: string, params: SqlParam[] = []): Promise<SqlRow[]> {
      const res = await r.execute(sql, params);
      return (res.rows ?? []) as SqlRow[];
    },
  };
}

export function opSqliteDriver(db: OpSqliteDatabase, o: OpDriverOptions = {}): SqlDriver {
  const runner = wrap(db);
  const queue = new Queue();
  const driver: SqlDriver = {
    raw: db,
    ...runner,
    transaction<T>(fn: (tx: SqlRunner) => Promise<T>): Promise<T> {
      return queue.run(async () => {
        let out: T | undefined;
        let started = false;
        try {
          await db.transaction(async (tx) => {
            started = true;
            out = await fn(wrap(tx));
          });
        } catch (e) {
          // op-sqlite has no way to ask whether a transaction is open; BEGIN
          // failing before fn ran means the app holds one.
          if (!started && /within a transaction/i.test(String(e))) return savepoint(runner, fn);
          throw e;
        }
        return out as T;
      });
    },
    close: () => db.close(),
  };
  if (o.updateHook !== false) {
    const listeners = new Map<string, Set<() => void>>();
    db.updateHook(({ table, operation }) => {
      if (operation === "DELETE") return;
      for (const l of listeners.get(table) ?? []) l();
    });
    driver.watch = (table: string, listener: () => void) => {
      let s = listeners.get(table);
      if (!s) listeners.set(table, (s = new Set()));
      s.add(listener);
      return () => s.delete(listener);
    };
  }
  return driver;
}
