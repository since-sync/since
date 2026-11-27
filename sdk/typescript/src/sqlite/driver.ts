// The small driver interface the SQLite host talks to, and a function that
// wraps whichever SQLite handle the app already has. Each platform driver
// lives in its own file and imports nothing from its library: it is written
// against the shape of the library's handle, so this package never pulls a
// React Native module into Node or the other way round.

import { betterSqlite3Driver, isBetterSqlite3, type BetterSqlite3Database } from "./better-sqlite3.js";
import { expoSqliteDriver, isExpoSqlite, type ExpoSqliteDatabase } from "./expo.js";
import { isOpSqlite, opSqliteDriver, type OpSqliteDatabase } from "./op-sqlite.js";

// A value bound to a statement.
export type SqlParam = string | number | null;

// A value read from a row. Integers may come back as bigint (better-sqlite3
// reads them that way so large ones keep every digit) and blobs as bytes.
export type SqlValue = string | number | bigint | null | Uint8Array | ArrayBuffer;

export type SqlRow = Record<string, SqlValue>;

// Runs statements, one per call.
export interface SqlRunner {
  // Runs one statement and ignores any rows.
  exec(sql: string, params?: SqlParam[]): Promise<void>;
  // Runs one statement and returns its rows.
  query(sql: string, params?: SqlParam[]): Promise<SqlRow[]>;
}

export interface SqlDriver extends SqlRunner {
  // The library's own handle, for the app's tools.
  readonly raw: unknown;
  // Runs fn in one transaction: committed when fn resolves, rolled back when
  // it throws. When the app already has a transaction open on the same
  // handle, a driver uses a SAVEPOINT inside it instead of BEGIN.
  transaction<T>(fn: (tx: SqlRunner) => Promise<T>): Promise<T>;
  // Calls listener after a write to the named table by anyone on this
  // connection. Drivers whose library has no change hook leave it out.
  watch?(table: string, listener: () => void): () => void;
  close(): void;
}

// Anything the app can pass as `db`: a driver, or a handle of one of the
// three libraries.
export type SqliteHandle = SqlDriver | BetterSqlite3Database | ExpoSqliteDatabase | OpSqliteDatabase;

export function isDriver(h: unknown): h is SqlDriver {
  const d = h as Partial<SqlDriver>;
  return typeof d === "object" && d !== null && typeof d.transaction === "function" && typeof d.query === "function" && typeof d.exec === "function" && "raw" in d;
}

// driverFor wraps a handle of a known library, or returns a driver as is.
export function driverFor(h: SqliteHandle): SqlDriver {
  if (isDriver(h)) return h;
  if (isBetterSqlite3(h)) return betterSqlite3Driver(h);
  if (isExpoSqlite(h)) return expoSqliteDriver(h);
  if (isOpSqlite(h)) return opSqliteDriver(h);
  throw new Error("since: db is not a better-sqlite3, expo-sqlite or op-sqlite handle, nor a SqlDriver");
}
