// The expo-sqlite driver (React Native with Expo). Written against
// expo-sqlite 16 (Expo SDK 54): execAsync, runAsync, getAllAsync,
// isInTransactionAsync and withExclusiveTransactionAsync on SQLiteDatabase,
// and the module function addDatabaseChangeListener. Compile-checked only.
//
// Transactions run through withExclusiveTransactionAsync, which gives them
// their own connection, so no other write on the database lands inside
// one. When the app already has a transaction open on the handle, a
// SAVEPOINT on the handle is used instead.

import type { SqlDriver, SqlParam, SqlRow, SqlRunner } from "./driver.js";
import { Queue, savepoint } from "./tx.js";

// The parts of an expo-sqlite SQLiteDatabase (and of the Transaction it
// hands to withExclusiveTransactionAsync) the driver uses.
export interface ExpoSqliteRunner {
  execAsync(source: string): Promise<void>;
  runAsync(source: string, params: (string | number | null)[]): Promise<unknown>;
  getAllAsync<T>(source: string, params: (string | number | null)[]): Promise<T[]>;
}
export interface ExpoSqliteDatabase extends ExpoSqliteRunner {
  readonly databasePath: string;
  isInTransactionAsync(): Promise<boolean>;
  withExclusiveTransactionAsync(task: (txn: ExpoSqliteRunner) => Promise<void>): Promise<void>;
  closeSync(): void;
}

// expo-sqlite's addDatabaseChangeListener. It reports changes only when the
// database was opened with enableChangeListener: true.
export type ExpoAddDatabaseChangeListener = (
  listener: (event: { databaseFilePath: string; tableName: string }) => void,
) => { remove(): void };

export interface ExpoDriverOptions {
  // Pass expo-sqlite's addDatabaseChangeListener so local writes start a
  // push on their own (open the database with enableChangeListener: true).
  // Without it the app calls notifyChanged after its writes.
  addDatabaseChangeListener?: ExpoAddDatabaseChangeListener;
}

export function isExpoSqlite(h: unknown): h is ExpoSqliteDatabase {
  const d = h as Partial<ExpoSqliteDatabase>;
  return typeof d === "object" && d !== null && typeof d.getAllAsync === "function" && typeof d.withExclusiveTransactionAsync === "function";
}

function wrap(r: ExpoSqliteRunner): SqlRunner {
  return {
    async exec(sql: string, params: SqlParam[] = []): Promise<void> {
      if (params.length === 0) await r.execAsync(sql);
      else await r.runAsync(sql, params);
    },
    query: (sql: string, params: SqlParam[] = []) => r.getAllAsync<SqlRow>(sql, params),
  };
}

export function expoSqliteDriver(db: ExpoSqliteDatabase, o: ExpoDriverOptions = {}): SqlDriver {
  const runner = wrap(db);
  const queue = new Queue();
  const add = o.addDatabaseChangeListener;
  const driver: SqlDriver = {
    raw: db,
    ...runner,
    transaction<T>(fn: (tx: SqlRunner) => Promise<T>): Promise<T> {
      return queue.run(async () => {
        if (await db.isInTransactionAsync()) return savepoint(runner, fn);
        let out: T | undefined;
        await db.withExclusiveTransactionAsync(async (txn) => {
          out = await fn(wrap(txn));
        });
        return out as T;
      });
    },
    close: () => db.closeSync(),
  };
  if (add) {
    driver.watch = (table: string, listener: () => void) => {
      const sub = add((e) => {
        if (e.tableName === table && e.databaseFilePath === db.databasePath) listener();
      });
      return () => sub.remove();
    };
  }
  return driver;
}
