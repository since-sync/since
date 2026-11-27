// The SQLite host: the default storage of the SDK (design section 4.2). It
// keeps the synced tables in the app's own SQLite file, one table per source
// table, named as on the server, and answers every storage hook from them.
// The app reads and writes those tables with plain SQL; triggers notice its
// writes and the next push sends them.
//
// What lives where:
//   - The synced tables themselves: the row key as primary key, one column
//     per key seen in rows, declared with no type so SQLite keeps each value
//     as it is given. Columns are added when a new key appears, never
//     dropped or renamed.
//   - since_state: cursor, staged cursor, staged count, the resync flag and
//     the flag that switches capture off while the SDK writes.
//   - since_counter: the edit counter. Only the capture triggers write it,
//     so a change hook on it means "the app wrote something".
//   - since_changes_local: one entry per row edited and not yet pushed
//     (table, key, kind, rev), plus the row as it was before the first edit,
//     so a refused edit can be undone.
//   - since_versions: the version last received for each row.
//   - since_missing: (table, key, column) for each column a row never
//     received because the column was added after the row was stored. The
//     column holds NULL for the app; a push leaves it out.
//   - since_marks: rows marked by begin-resync and not yet seen again. A
//     side table rather than a column, so the app's tables hold only the
//     server's columns, SELECT * stays clean, an adopted table needs no
//     extra column, and the whole mark is one INSERT ... SELECT per table.
//   - since_staging: staged changes of a pass that has not caught up.
//   - since_rejected: refused and conflicting edits, for the app to show.
//   - since_tables, since_columns: the tables and columns seen from the
//     server, with each column's wire type, so values read back exactly as
//     they arrived (1.50 stays 1.50, true stays true).

import {
  EventTablesChanged,
  KindBeginResync,
  KindCommit,
  KindDiscard,
  KindStage,
  StatusApplied,
  StatusConflict,
  StatusGone,
  StatusRejected,
  type Batch,
  type Change,
  type Key,
  type Local,
  type Outcome,
  type PendingPage,
  type Row,
  type State,
  type SyncEvent,
  type Value,
} from "../host.js";
import { parseExact } from "../transport.js";
import type { SqlDriver, SqlParam, SqlRow, SqlRunner, SqlValue } from "./driver.js";

const J = JSON as unknown as { rawJSON?: (text: string) => unknown; isRawJSON?: (v: unknown) => boolean };

// Wire types of a column, from the first value that was not null.
type Wire = "" | "string" | "number" | "bool" | "json";

interface Column {
  name: string; // as in the table
  generated: boolean;
}

interface Relation {
  child: Table;
  from: string[]; // child columns
  to: string[]; // parent columns
}

interface Table {
  name: string; // as on the server
  ord: number;
  key: string[]; // key columns, sorted, as on the server
  columns: Map<string, Column>; // lower-case name to column
  wires: Map<string, { name: string; wire: Wire }>; // server columns, lower-case
  parents: string[]; // lower-case names of registered tables it references
  children: Relation[];
}

export interface SqliteHostOptions {
  // The table dependency order, parents first. Tables named here that
  // already exist in the file are adopted at start, so local writes made
  // before the first pull are captured. Without it the order is the order
  // tables first arrive in pulls, then local foreign keys.
  tables?: string[];
  // Open the database in WAL mode with a busy timeout (for a database the
  // SDK opened itself).
  owned?: boolean;
}

// q quotes an identifier.
export const q = (name: string): string => '"' + name.replace(/"/g, '""') + '"';
// lit quotes a string literal.
const lit = (s: string): string => "'" + s.replace(/'/g, "''") + "'";
const lower = (s: string): string => s.toLowerCase();

// canonKey is the text form of a key used in the SDK's own tables: a JSON
// object with the key columns in sorted order and their canonical values.
export function canonKey(key: Key): string {
  const o: Record<string, string> = {};
  for (const k of Object.keys(key).sort()) o[k] = String(key[k]);
  return JSON.stringify(o);
}

// The same text, built in SQL from a row (NEW or OLD in a trigger, or a
// table alias).
function keyExpr(key: string[], cols: Map<string, Column>, row: string): string {
  const parts = key.map((k) => `${lit(JSON.stringify(k))} || ':' || json_quote(CAST(${row}.${q(colName(cols, k))} AS TEXT))`);
  return `'{' || ${parts.join(" || ',' || ")} || '}'`;
}

function colName(cols: Map<string, Column>, name: string): string {
  return cols.get(lower(name))?.name ?? name;
}

function wireOf(v: Value): Wire {
  if (v === null || v === undefined) return "";
  if (typeof v === "boolean") return "bool";
  if (typeof v === "number" || typeof v === "bigint") return "number";
  if (typeof v === "string") return "string";
  if (J.isRawJSON?.(v)) return "number";
  return "json";
}

// toSql turns a wire value into what is stored.
function toSql(v: Value): SqlParam {
  if (v === null || v === undefined) return null;
  if (typeof v === "boolean") return v ? 1 : 0;
  if (typeof v === "number") return v;
  if (typeof v === "bigint") return v.toString();
  if (typeof v === "string") return v;
  // A number kept exact (stored as its text) or a nested value (as JSON).
  return JSON.stringify(v);
}

// fromSql turns a stored value back into the wire value, by the column's
// wire type.
function fromSql(wire: Wire, v: SqlValue): Value {
  if (v === null) return null;
  // JSON values never become blobs; one written by the app reads as null.
  if (v instanceof Uint8Array || v instanceof ArrayBuffer) return null;
  const exactNum = (text: string): Value => (J.rawJSON ? J.rawJSON(text) : text);
  switch (wire) {
    case "bool":
      if (typeof v === "number" || typeof v === "bigint") return Number(v) !== 0;
      if (v === "true" || v === "false") return v === "true";
      return v;
    case "json":
      if (typeof v === "string") {
        try {
          return parseExact(v) as Value;
        } catch {
          return v;
        }
      }
      break;
    case "number":
      if (typeof v === "string" && /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(v)) {
        return String(Number(v)) === v ? Number(v) : exactNum(v);
      }
      break;
  }
  if (typeof v === "bigint") return Number.isSafeInteger(Number(v)) ? Number(v) : exactNum(v.toString());
  return v;
}

const str = (v: SqlValue | undefined): string => (v === null || v === undefined ? "" : String(v));
const num = (v: SqlValue | undefined): number => (v === null || v === undefined ? 0 : Number(v));

// The SDK's own tables. since_ names are reserved for the SDK.
const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS since_state (id INTEGER PRIMARY KEY CHECK (id = 1), cursor TEXT NOT NULL DEFAULT '', staged TEXT NOT NULL DEFAULT '', staged_count INTEGER NOT NULL DEFAULT 0, resyncing INTEGER NOT NULL DEFAULT 0, suppress INTEGER NOT NULL DEFAULT 0)`,
  `INSERT INTO since_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING`,
  `CREATE TABLE IF NOT EXISTS since_counter (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL DEFAULT 0)`,
  `INSERT INTO since_counter (id) VALUES (1) ON CONFLICT (id) DO NOTHING`,
  `CREATE TABLE IF NOT EXISTS since_changes_local (seq INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, key TEXT NOT NULL, kind TEXT NOT NULL, rev INTEGER NOT NULL, base TEXT, UNIQUE (tbl, key))`,
  `CREATE TABLE IF NOT EXISTS since_versions (tbl TEXT NOT NULL, key TEXT NOT NULL, version TEXT NOT NULL, PRIMARY KEY (tbl, key)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS since_missing (tbl TEXT NOT NULL, key TEXT NOT NULL, col TEXT NOT NULL, PRIMARY KEY (tbl, key, col)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS since_marks (tbl TEXT NOT NULL, key TEXT NOT NULL, PRIMARY KEY (tbl, key)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS since_staging (seq INTEGER PRIMARY KEY, change TEXT NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS since_rejected (tbl TEXT NOT NULL, key TEXT NOT NULL, rev TEXT NOT NULL, reason TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', row_values TEXT, server_row TEXT, at INTEGER NOT NULL, PRIMARY KEY (tbl, key, rev))`,
  `CREATE TABLE IF NOT EXISTS since_tables (name TEXT PRIMARY KEY, ord INTEGER NOT NULL, key_cols TEXT NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS since_columns (tbl TEXT NOT NULL, col TEXT NOT NULL, wire TEXT NOT NULL DEFAULT '', PRIMARY KEY (tbl, col)) WITHOUT ROWID`,
];

// AdoptError is the refusal to use an existing table.
export class AdoptError extends Error {
  constructor(table: string, why: string) {
    super(`since: cannot use the existing table "${table}": ${why}. Rename or drop it, or change it to match, then start again.`);
    this.name = "AdoptError";
  }
}

export class SqliteHost {
  readonly driver: SqlDriver;
  // Resolves once the SDK's tables exist and every known table passed its
  // checks; rejects with the reason otherwise.
  readonly ready: Promise<void>;
  // Receives tables-changed events.
  emit: (e: SyncEvent) => void = () => {};

  private readonly opts: SqliteHostOptions;
  private tables = new Map<string, Table>(); // lower-case name

  constructor(driver: SqlDriver, opts: SqliteHostOptions = {}) {
    this.driver = driver;
    this.opts = opts;
    this.ready = this.init();
    this.ready.catch(() => undefined);
  }

  // ---- start and introspection -----------------------------------------

  private async init(): Promise<void> {
    if (this.opts.owned) {
      await this.driver.query("PRAGMA journal_mode = WAL");
      await this.driver.query("PRAGMA busy_timeout = 5000");
    }
    await this.driver.transaction(async (tx) => {
      for (const s of SCHEMA) await tx.exec(s);
      // A crash can never leave capture off (the flag is set and cleared in
      // one transaction), but a copy of the file taken mid-write could.
      await tx.exec("UPDATE since_state SET suppress = 0 WHERE id = 1");
      const order = this.opts.tables ?? [];
      for (const [i, name] of order.entries()) {
        await tx.exec("UPDATE since_tables SET ord = ? WHERE name = ?", [i, name]);
      }
      await this.reload(tx);
      // Tables the app named that exist but were never seen from the server:
      // adopt them now with their own primary key as the row key.
      for (const [i, name] of order.entries()) {
        if (this.tables.has(lower(name))) continue;
        if (!(await this.exists(tx, name))) continue;
        const pk = await this.primaryKey(tx, name);
        await this.checkAdopt(tx, name, undefined, undefined);
        await this.register(tx, name, pk.sort(), i);
      }
      await this.reload(tx);
      for (const t of this.tables.values()) await this.ensureTriggers(tx, t, false);
    });
  }

  // reload reads the registry and the tables' shapes, and checks them.
  private async reload(r: SqlRunner): Promise<void> {
    const next = new Map<string, Table>();
    for (const row of await r.query("SELECT name, ord, key_cols FROM since_tables ORDER BY ord, name")) {
      const name = str(row.name);
      next.set(lower(name), {
        name,
        ord: num(row.ord),
        key: JSON.parse(str(row.key_cols)) as string[],
        columns: new Map(),
        wires: new Map(),
        parents: [],
        children: [],
      });
    }
    for (const row of await r.query("SELECT tbl, col, wire FROM since_columns")) {
      const t = next.get(lower(str(row.tbl)));
      if (t) t.wires.set(lower(str(row.col)), { name: str(row.col), wire: str(row.wire) as Wire });
    }
    for (const t of next.values()) {
      if (!(await this.exists(r, t.name))) {
        t.columns = new Map();
        continue;
      }
      await this.checkAdopt(r, t.name, t.key, new Set(t.wires.keys()));
      t.columns = await this.columns(r, t.name);
    }
    // Local foreign keys between synced tables.
    for (const t of next.values()) {
      if (t.columns.size === 0) continue;
      const fks = new Map<number, { parent: string; from: string[]; to: (string | null)[] }>();
      for (const fk of await r.query(`PRAGMA foreign_key_list(${q(t.name)})`)) {
        const id = num(fk.id);
        let e = fks.get(id);
        if (!e) fks.set(id, (e = { parent: str(fk.table), from: [], to: [] }));
        e.from.push(str(fk.from));
        e.to.push(fk.to === null ? null : str(fk.to));
      }
      for (const e of fks.values()) {
        const p = next.get(lower(e.parent));
        if (!p) continue;
        const to = e.to.every((x) => x !== null) ? (e.to as string[]) : p.key.map((k) => colName(p.columns, k));
        if (p !== t) t.parents.push(lower(p.name));
        p.children.push({ child: t, from: e.from, to });
      }
    }
    this.tables = next;
  }

  private async exists(r: SqlRunner, name: string): Promise<boolean> {
    const rows = await r.query("SELECT type FROM sqlite_master WHERE type IN ('table', 'view') AND name = ? COLLATE NOCASE", [name]);
    return rows.length > 0;
  }

  private async columns(r: SqlRunner, name: string): Promise<Map<string, Column>> {
    const m = new Map<string, Column>();
    for (const c of await r.query(`PRAGMA table_xinfo(${q(name)})`)) {
      const hidden = num(c.hidden);
      if (hidden === 1) continue;
      m.set(lower(str(c.name)), { name: str(c.name), generated: hidden === 2 || hidden === 3 });
    }
    return m;
  }

  private async primaryKey(r: SqlRunner, name: string): Promise<string[]> {
    const cols = await r.query(`PRAGMA table_xinfo(${q(name)})`);
    return cols.filter((c) => num(c.pk) > 0).sort((a, b) => num(a.pk) - num(b.pk)).map((c) => str(c.name));
  }

  // checkAdopt refuses a table the SDK cannot keep in step with the server.
  // key and serverCols are checked when known.
  private async checkAdopt(r: SqlRunner, name: string, key: string[] | undefined, serverCols: Set<string> | undefined): Promise<void> {
    const master = await r.query("SELECT type, sql FROM sqlite_master WHERE name = ? COLLATE NOCASE AND type IN ('table', 'view')", [name]);
    if (master.length === 0) return;
    if (str(master[0].type) === "view") throw new AdoptError(name, "it is a view, and synced rows need a table");
    const sql = str(master[0].sql);
    // Strip quoted names and strings so a column called "check" is no match.
    const bare = sql.replace(/"(?:[^"]|"")*"|'(?:[^']|'')*'|`[^`]*`|\[[^\]]*\]/g, "x");
    try {
      const tl = await r.query(`PRAGMA table_list(${q(name)})`);
      if (tl.length > 0 && num(tl[0].strict) === 1) throw new AdoptError(name, "it is a STRICT table, which refuses values whose type differs from the declared one");
    } catch (e) {
      if (e instanceof AdoptError) throw e;
      // table_list needs SQLite 3.37; older versions cannot make STRICT tables.
    }
    const info = await r.query(`PRAGMA table_xinfo(${q(name)})`);
    const pk = info.filter((c) => num(c.pk) > 0).sort((a, b) => num(a.pk) - num(b.pk));
    if (pk.length === 0) throw new AdoptError(name, `it has no primary key; its primary key must be the row key${key ? " (" + key.join(", ") + ")" : ""}`);
    const pkNames = pk.map((c) => str(c.name));
    if (key) {
      const a = pkNames.map(lower).sort().join(",");
      const b = key.map(lower).sort().join(",");
      if (a !== b) throw new AdoptError(name, `its primary key is (${pkNames.join(", ")}) but the row key on the server is (${key.join(", ")})`);
    }
    const withoutRowid = /\bWITHOUT\s+ROWID\b/i.test(bare);
    if (pk.length === 1 && str(pk[0].type).toUpperCase() === "INTEGER" && !withoutRowid) {
      throw new AdoptError(name, `its key ${pkNames[0]} is INTEGER PRIMARY KEY, which SQLite fills in itself; keys must come from the server or be made by the app as text`);
    }
    if (/\bAUTOINCREMENT\b/i.test(bare)) throw new AdoptError(name, "it uses AUTOINCREMENT, so its keys are assigned locally");
    if (/\bCHECK\s*\(/i.test(bare)) throw new AdoptError(name, "it has a CHECK constraint, which could refuse a row the server sends");
    for (const idx of await r.query(`PRAGMA index_list(${q(name)})`)) {
      if (str(idx.origin) !== "pk") continue;
      for (const c of await r.query(`PRAGMA index_xinfo(${q(str(idx.name))})`)) {
        if (num(c.key) !== 1 || c.name === null) continue;
        const coll = str(c.coll).toUpperCase();
        if (coll !== "" && coll !== "BINARY") {
          throw new AdoptError(name, `its key column ${str(c.name)} uses COLLATE ${coll}; keys must compare exactly (BINARY)`);
        }
      }
    }
    if (serverCols && serverCols.size > 0) {
      for (const c of info) {
        const n = lower(str(c.name));
        if (num(c.hidden) !== 0 || num(c.pk) > 0 || serverCols.has(n)) continue;
        if (num(c.notnull) === 1 && c.dflt_value === null) {
          throw new AdoptError(name, `its column ${str(c.name)} is NOT NULL with no default, and the server does not send it`);
        }
      }
    }
    const trig = await r.query("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE AND name NOT LIKE 'since\\_%' ESCAPE '\\'", [name]);
    const target = new RegExp(`\\b(UPDATE|INSERT\\s+(OR\\s+\\w+\\s+)?INTO|REPLACE\\s+INTO)\\s+(["\`\\[]?)${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\3(\\s|$|\\()`, "i");
    for (const t of trig) {
      if (target.test(str(t.sql))) throw new AdoptError(name, `its trigger ${str(t.name)} rewrites rows of the same table, which would turn every pulled row into a local edit`);
    }
  }

  private checkName(name: string, what: string, others: Iterable<string>): void {
    if (/^(sqlite_|since_)/i.test(name)) throw new Error(`since: the server's ${what} "${name}" starts with a reserved prefix (sqlite_ or since_)`);
    for (const o of others) {
      if (o !== name && lower(o) === lower(name)) {
        throw new Error(`since: the server's ${what}s "${o}" and "${name}" differ only in letter case, which SQLite treats as the same name`);
      }
    }
  }

  private async register(r: SqlRunner, name: string, key: string[], ord: number): Promise<Table> {
    await r.exec("INSERT INTO since_tables (name, ord, key_cols) VALUES (?, ?, ?) ON CONFLICT (name) DO UPDATE SET key_cols = excluded.key_cols", [name, ord, JSON.stringify(key)]);
    const t: Table = { name, ord, key, columns: await this.columns(r, name), wires: new Map(), parents: [], children: [] };
    this.tables.set(lower(name), t);
    return t;
  }

  // ensureTriggers creates the capture triggers that are missing (a copy and
  // rename migration drops them). With rebuild, the update trigger is made
  // again because the column list changed.
  private async ensureTriggers(r: SqlRunner, t: Table, rebuild: boolean): Promise<void> {
    if (t.columns.size === 0) return;
    const names = { ins: `since_ins_${t.name}`, upd: `since_upd_${t.name}`, del: `since_del_${t.name}` };
    const have = new Set(
      (await r.query("SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE", [t.name])).map((x) => str(x.name)),
    );
    const off = "(SELECT suppress FROM since_state WHERE id = 1) = 0";
    const bump = "UPDATE since_counter SET n = n + 1 WHERE id = 1;";
    const rev = "(SELECT n FROM since_counter WHERE id = 1)";
    const tn = lit(t.name);
    if (rebuild) {
      for (const n of [names.ins, names.upd]) {
        if (!have.has(n)) continue;
        await r.exec(`DROP TRIGGER ${q(n)}`);
        have.delete(n);
      }
    }
    const keyLower = new Set(t.key.map(lower));
    if (!have.has(names.ins)) {
      // A column a local insert leaves NULL is marked missing, so the push
      // leaves it out and the server's default applies. An UPDATE that sets
      // it later clears the mark.
      const nulls = [...t.columns.values()]
        .filter((c) => !c.generated && !keyLower.has(lower(c.name)))
        .map((c) => `SELECT ${lit(c.name)} AS col WHERE NEW.${q(c.name)} IS NULL`);
      const mark = nulls.length === 0 ? "" :
        `INSERT INTO since_missing (tbl, key, col) SELECT ${tn}, ${keyExpr(t.key, t.columns, "NEW")}, col FROM (${nulls.join(" UNION ALL ")}) WHERE true ON CONFLICT DO NOTHING; `;
      await r.exec(
        `CREATE TRIGGER ${q(names.ins)} AFTER INSERT ON ${q(t.name)} WHEN ${off} BEGIN ${bump} ` +
          `INSERT INTO since_changes_local (tbl, key, kind, rev, base) VALUES (${tn}, ${keyExpr(t.key, t.columns, "NEW")}, 'insert', ${rev}, NULL) ` +
          `ON CONFLICT (tbl, key) DO UPDATE SET rev = excluded.rev; ${mark}END`,
      );
    }
    if (!have.has(names.upd)) {
      // The row as it was before its first edit, column by column as SQL
      // literals (quote() keeps every type, blobs included).
      const cols = [...t.columns.values()].filter((c) => !c.generated);
      const base = cols.map((c) => `json_quote(${lit(c.name)}) || ':' || json_quote(quote(OLD.${q(c.name)}))`).join(" || ',' || ");
      // SQLite does not tell a trigger which columns an UPDATE named, so a
      // missing marker is cleared for each column whose value changed.
      const changed = cols.map((c) => `(col = ${lit(c.name)} AND NEW.${q(c.name)} IS NOT OLD.${q(c.name)})`).join(" OR ");
      await r.exec(
        `CREATE TRIGGER ${q(names.upd)} AFTER UPDATE ON ${q(t.name)} WHEN ${off} BEGIN ${bump} ` +
          `INSERT INTO since_changes_local (tbl, key, kind, rev, base) VALUES (${tn}, ${keyExpr(t.key, t.columns, "NEW")}, 'update', ${rev}, '{' || ${base} || '}') ` +
          `ON CONFLICT (tbl, key) DO UPDATE SET rev = excluded.rev; ` +
          `DELETE FROM since_missing WHERE tbl = ${tn} AND key = ${keyExpr(t.key, t.columns, "NEW")} AND (${changed}); END`,
      );
    }
    if (!have.has(names.del)) {
      // A local delete is the device forgetting the row; it is never pushed
      // (client guide, "Create, edit, delete"). It cancels any edit not yet
      // pushed, so an insert followed by a delete sends nothing.
      await r.exec(
        `CREATE TRIGGER ${q(names.del)} AFTER DELETE ON ${q(t.name)} WHEN ${off} BEGIN ` +
          `DELETE FROM since_changes_local WHERE tbl = ${tn} AND key = ${keyExpr(t.key, t.columns, "OLD")}; ` +
          `DELETE FROM since_missing WHERE tbl = ${tn} AND key = ${keyExpr(t.key, t.columns, "OLD")}; END`,
      );
    }
  }

  // ---- helpers for writes ------------------------------------------------

  // write runs fn in one transaction with capture switched off, and with
  // foreign keys checked only at commit.
  private async write<T>(fn: (tx: SqlRunner) => Promise<T>): Promise<T> {
    try {
      return await this.driver.transaction(async (tx) => {
        await tx.exec("PRAGMA defer_foreign_keys = ON");
        await tx.exec("UPDATE since_state SET suppress = 1 WHERE id = 1");
        const out = await fn(tx);
        await tx.exec("UPDATE since_state SET suppress = 0 WHERE id = 1");
        return out;
      });
    } catch (e) {
      // Tables or columns made in the rolled-back transaction are gone too.
      await this.driver.transaction((tx) => this.reload(tx)).catch(() => undefined);
      throw e;
    }
  }

  private table(name: string): Table | undefined {
    const t = this.tables.get(lower(name));
    return t && t.columns.size > 0 ? t : undefined;
  }

  // tableFor returns the table for a pulled upsert, creating or adopting it
  // on first sight.
  private async tableFor(r: SqlRunner, c: Change): Promise<Table> {
    const key = Object.keys(c.key).sort();
    const known = this.tables.get(lower(c.table));
    if (known && known.columns.size > 0) {
      if (known.key.map(lower).join(",") !== key.map(lower).join(",")) {
        throw new AdoptError(c.table, `its row key was (${known.key.join(", ")}) and the server now sends (${key.join(", ")})`);
      }
      return known;
    }
    this.checkName(c.table, "table", [...this.tables.values()].map((t) => t.name));
    for (const k of key) this.checkName(k, "column", key);
    const ord = known?.ord ?? Math.max(-1, ...[...this.tables.values()].map((t) => t.ord)) + 1;
    if (await this.exists(r, c.table)) {
      const cols = new Set(Object.keys(c.row ?? {}).map(lower));
      await this.checkAdopt(r, c.table, key, cols);
    } else {
      const others = Object.keys(c.row ?? {}).filter((k) => !key.includes(k));
      const defs = [...key, ...others].map((k) => q(k));
      await r.exec(`CREATE TABLE ${q(c.table)} (${defs.join(", ")}, PRIMARY KEY (${key.map(q).join(", ")}))`);
    }
    await this.register(r, c.table, key, ord);
    // Read it back with its foreign keys, and those of tables pointing at it.
    await this.reload(r);
    const t = this.tables.get(lower(c.table))!;
    await this.ensureTriggers(r, t, false);
    return t;
  }

  // ensureColumns adds columns for new keys and records wire types.
  private async ensureColumns(r: SqlRunner, t: Table, row: Row): Promise<void> {
    let added = false;
    for (const [k, v] of Object.entries(row)) {
      const lk = lower(k);
      const w = t.wires.get(lk);
      if (w && w.name !== k) this.checkName(k, "column", [w.name]);
      if (!t.columns.has(lk)) {
        this.checkName(k, "column", []);
        await r.exec(`ALTER TABLE ${q(t.name)} ADD COLUMN ${q(k)}`);
        t.columns.set(lk, { name: k, generated: false });
        // Rows already stored never received this column: mark it missing
        // for each of them, so a push leaves it out instead of sending NULL.
        await r.exec(
          `INSERT INTO since_missing (tbl, key, col) SELECT ${lit(t.name)}, ${keyExpr(t.key, t.columns, "x")}, ${lit(k)} FROM ${q(t.name)} AS x WHERE true ON CONFLICT DO NOTHING`,
        );
        added = true;
      }
      const wire = wireOf(v);
      if (!w) {
        await r.exec("INSERT INTO since_columns (tbl, col, wire) VALUES (?, ?, ?) ON CONFLICT (tbl, col) DO NOTHING", [t.name, k, wire]);
        t.wires.set(lk, { name: k, wire });
      } else if (w.wire === "" && wire !== "") {
        await r.exec("UPDATE since_columns SET wire = ? WHERE tbl = ? AND col = ?", [wire, t.name, w.name]);
        w.wire = wire;
      }
    }
    if (added) await this.ensureTriggers(r, t, true);
  }

  private keyWhere(t: Table, key: Key): { sql: string; params: SqlParam[] } {
    const sql = t.key.map((k) => `${q(colName(t.columns, k))} = ?`).join(" AND ");
    // The server's key names; an adopted table's own may differ in case.
    const value = (k: string): string => {
      if (k in key) return String(key[k]);
      const other = Object.keys(key).find((x) => lower(x) === lower(k));
      return other === undefined ? "" : String(key[other]);
    };
    return { sql, params: t.key.map(value) };
  }

  // storeRow writes a row as the server sent it: key columns as canonical
  // text, every other value as it arrived. Generated columns are left out.
  private async storeRow(r: SqlRunner, t: Table, key: Key, row: Row): Promise<void> {
    await this.ensureColumns(r, t, row);
    const keyLower = new Set(t.key.map(lower));
    const cols = t.key.map((k) => colName(t.columns, k));
    const vals: SqlParam[] = this.keyWhere(t, key).params;
    for (const [k, v] of Object.entries(row)) {
      const c = t.columns.get(lower(k));
      if (!c || c.generated || keyLower.has(lower(k))) continue;
      cols.push(c.name);
      vals.push(toSql(v));
    }
    const rest = cols.slice(t.key.length);
    const conflict = rest.length === 0 ? "DO NOTHING" : "DO UPDATE SET " + rest.map((c) => `${q(c)} = excluded.${q(c)}`).join(", ");
    await r.exec(
      `INSERT INTO ${q(t.name)} (${cols.map(q).join(", ")}) VALUES (${cols.map(() => "?").join(", ")}) ON CONFLICT (${t.key.map((k) => q(colName(t.columns, k))).join(", ")}) ${conflict}`,
      vals,
    );
    // The row now carries these columns, so they are no longer missing.
    const carried = Object.keys(row).filter((c) => t.columns.has(lower(c)));
    if (carried.length > 0) {
      await r.exec(
        `DELETE FROM since_missing WHERE tbl = ? AND key = ? AND col IN (${carried.map(() => "?").join(", ")})`,
        [t.name, canonKey(key), ...carried.map((c) => t.columns.get(lower(c))!.name)],
      );
    }
  }

  private async setVersion(r: SqlRunner, t: Table, k: string, version: string): Promise<void> {
    await r.exec("INSERT INTO since_versions (tbl, key, version) VALUES (?, ?, ?) ON CONFLICT (tbl, key) DO UPDATE SET version = excluded.version", [t.name, k, version]);
  }

  private async entry(r: SqlRunner, t: Table, k: string): Promise<SqlRow | undefined> {
    return (await r.query("SELECT seq, rev, base FROM since_changes_local WHERE tbl = ? AND key = ?", [t.name, k]))[0];
  }

  private async forget(r: SqlRunner, t: Table, k: string): Promise<void> {
    await r.exec("DELETE FROM since_missing WHERE tbl = ? AND key = ?", [t.name, k]);
    await r.exec("DELETE FROM since_changes_local WHERE tbl = ? AND key = ?", [t.name, k]);
    await r.exec("DELETE FROM since_versions WHERE tbl = ? AND key = ?", [t.name, k]);
    await r.exec("DELETE FROM since_marks WHERE tbl = ? AND key = ?", [t.name, k]);
  }

  private async reject(r: SqlRunner, t: Table, l: Local, reason: string, detail: string, server: Row | undefined): Promise<void> {
    await r.exec(
      "INSERT INTO since_rejected (tbl, key, rev, reason, detail, row_values, server_row, at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT (tbl, key, rev) DO UPDATE SET reason = excluded.reason, detail = excluded.detail, row_values = excluded.row_values, server_row = excluded.server_row",
      [t.name, canonKey(l.key), l.rev, reason, detail, JSON.stringify(l.values), server ? JSON.stringify(server) : null, Date.now()],
    );
  }

  // deleteRow deletes a row and the rows that reference it through local
  // foreign keys. A child with an edit not yet pushed cannot stay (its
  // parent is gone on the server): it moves to since_rejected with reason
  // parent-deleted, is deleted, and is returned in dropped.
  private async deleteRow(r: SqlRunner, t: Table, key: Key, dropped: Local[], touched: Set<string>): Promise<void> {
    const w = this.keyWhere(t, key);
    for (const rel of t.children) {
      const parent = await r.query(`SELECT ${rel.to.map(q).join(", ")} FROM ${q(t.name)} WHERE ${w.sql}`, w.params);
      if (parent.length === 0) continue;
      const pv = rel.to.map((c) => parent[0][c] as SqlParam);
      const c = rel.child;
      const kids = await r.query(
        `SELECT ${c.key.map((k) => q(colName(c.columns, k))).join(", ")} FROM ${q(c.name)} WHERE ${rel.from.map((f) => `${q(f)} = ?`).join(" AND ")}`,
        pv,
      );
      for (const kid of kids) {
        const ck: Key = {};
        for (const k of c.key) ck[k] = str(kid[colName(c.columns, k)]);
        if (c === t && canonKey(ck) === canonKey(key)) continue;
        const e = await this.entry(r, c, canonKey(ck));
        if (e) {
          const l = await this.readLocal(r, c, canonKey(ck), str(e.rev));
          if (l) {
            await this.reject(r, c, l, "parent-deleted", "", undefined);
            dropped.push(l);
          }
        }
        await this.deleteRow(r, c, ck, dropped, touched);
      }
    }
    await r.exec(`DELETE FROM ${q(t.name)} WHERE ${w.sql}`, w.params);
    await this.forget(r, t, canonKey(key));
    touched.add(t.name);
  }

  // readLocal reads a row as the push sends it.
  private async readLocal(r: SqlRunner, t: Table, k: string, rev: string): Promise<Local | undefined> {
    const key = JSON.parse(k) as Key;
    const w = this.keyWhere(t, key);
    const rows = await r.query(`SELECT * FROM ${q(t.name)} WHERE ${w.sql}`, w.params);
    if (rows.length === 0) return undefined;
    const keyLower = new Set(t.key.map(lower));
    // Columns the server never sent (an adopted table's own columns) stay
    // local, unless the server has sent no rows of this table yet.
    const onlyServer = t.wires.size > 0;
    // Columns the server never sent for this row read as missing, not null.
    const missing = new Set((await r.query("SELECT col FROM since_missing WHERE tbl = ? AND key = ?", [t.name, k])).map((m) => lower(str(m.col))));
    const values: Row = {};
    for (const [col, v] of Object.entries(rows[0])) {
      const lc = lower(col);
      const c = t.columns.get(lc);
      if (c?.generated) continue;
      const w2 = t.wires.get(lc);
      if (onlyServer && !w2 && !keyLower.has(lc)) continue;
      if (missing.has(lc)) continue;
      values[w2?.name ?? col] = fromSql(w2?.wire ?? "", v);
    }
    const ver = await r.query("SELECT version FROM since_versions WHERE tbl = ? AND key = ?", [t.name, k]);
    return { table: t.name, key, values, version: ver.length ? str(ver[0].version) : "", rev };
  }

  // order is the table dependency order, parents first: the configured or
  // first-seen order, with local foreign keys moving parents ahead.
  private order(): Table[] {
    const ts = [...this.tables.values()].filter((t) => t.columns.size > 0).sort((a, b) => a.ord - b.ord || a.name.localeCompare(b.name));
    const out: Table[] = [];
    const seen = new Set<string>();
    const visit = (t: Table, path: Set<string>): void => {
      const n = lower(t.name);
      if (seen.has(n) || path.has(n)) return;
      path.add(n);
      for (const p of t.parents) {
        const pt = this.tables.get(p);
        if (pt && pt.columns.size > 0) visit(pt, path);
      }
      seen.add(n);
      out.push(t);
    };
    for (const t of ts) visit(t, new Set());
    return out;
  }

  // ---- the hooks ---------------------------------------------------------

  async load(_signal?: AbortSignal): Promise<State> {
    await this.ready;
    // Recheck the tables and put back triggers a migration dropped.
    await this.driver.transaction(async (tx) => {
      await this.reload(tx);
      for (const t of this.tables.values()) await this.ensureTriggers(tx, t, false);
    });
    const s = (await this.driver.query("SELECT cursor, staged, staged_count, resyncing FROM since_state WHERE id = 1"))[0];
    return { cursor: str(s.cursor), resyncing: num(s.resyncing) === 1, staged: str(s.staged), stagedCount: num(s.staged_count) };
  }

  async apply(_signal: AbortSignal | undefined, b: Batch): Promise<Local[]> {
    await this.ready;
    const touched = new Set<string>();
    const dropped = await this.write(async (tx) => {
      const dropped: Local[] = [];
      switch (b.kind) {
        case KindDiscard:
          await tx.exec("DELETE FROM since_staging");
          await tx.exec("UPDATE since_state SET staged = '', staged_count = 0 WHERE id = 1");
          break;
        case KindStage: {
          for (const c of b.changes) await tx.exec("INSERT INTO since_staging (change) VALUES (?)", [JSON.stringify(c)]);
          const n = num((await tx.query("SELECT count(*) AS n FROM since_staging"))[0].n);
          await tx.exec("UPDATE since_state SET staged = ?, staged_count = ? WHERE id = 1", [b.cursor, n]);
          break;
        }
        case KindBeginResync:
          await tx.exec("DELETE FROM since_marks");
          for (const t of this.tables.values()) {
            if (t.columns.size === 0) continue;
            await tx.exec(`INSERT INTO since_marks (tbl, key) SELECT ${lit(t.name)}, ${keyExpr(t.key, t.columns, "x")} FROM ${q(t.name)} AS x WHERE true ON CONFLICT DO NOTHING`);
          }
          await tx.exec("DELETE FROM since_staging");
          await tx.exec("UPDATE since_state SET cursor = '', resyncing = 1, staged = '', staged_count = 0 WHERE id = 1");
          break;
        case KindCommit: {
          let all = b.changes;
          if (b.staged) {
            const st = await tx.query("SELECT change FROM since_staging ORDER BY seq");
            all = [...st.map((x) => parseExact(str(x.change)) as Change), ...b.changes];
          }
          for (const c of all) {
            const k = canonKey(c.key);
            const known = this.table(c.table);
            if (known && known.name !== c.table) this.checkName(c.table, "table", [known.name]);
            if (!known && c.op === "delete") continue;
            const t = known ?? (await this.tableFor(tx, c));
            await tx.exec("DELETE FROM since_marks WHERE tbl = ? AND key = ?", [t.name, k]);
            if (await this.entry(tx, t, k)) continue;
            if (c.op === "delete") {
              await this.deleteRow(tx, t, c.key, dropped, touched);
              continue;
            }
            await this.storeRow(tx, t, c.key, c.row ?? {});
            await this.setVersion(tx, t, k, c.version ?? "");
            touched.add(t.name);
          }
          await tx.exec("DELETE FROM since_staging");
          await tx.exec("UPDATE since_state SET cursor = ?, staged = '', staged_count = 0 WHERE id = 1", [b.cursor]);
          if (b.sweep) {
            for (const m of await tx.query("SELECT tbl, key FROM since_marks")) {
              const t = this.table(str(m.tbl));
              if (!t || (await this.entry(tx, t, str(m.key)))) continue;
              await this.deleteRow(tx, t, JSON.parse(str(m.key)) as Key, dropped, touched);
            }
            await tx.exec("DELETE FROM since_marks");
            await tx.exec("UPDATE since_state SET resyncing = 0 WHERE id = 1");
          }
          break;
        }
      }
      return dropped;
    });
    this.changed(touched);
    return dropped;
  }

  async pending(_signal: AbortSignal | undefined, after: string, max: number): Promise<PendingPage> {
    await this.ready;
    const order = this.order();
    const m = /^(\d+):(\d+)$/.exec(after);
    let ti = m ? Number(m[1]) : 0;
    let seq = m ? Number(m[2]) : 0;
    const rows: Local[] = [];
    let next = "";
    for (; ti < order.length && rows.length < max; ti++, seq = 0) {
      const t = order[ti];
      const es = await this.driver.query("SELECT seq, key, rev FROM since_changes_local WHERE tbl = ? AND seq > ? ORDER BY seq LIMIT ?", [t.name, seq, max - rows.length]);
      for (const e of es) {
        const l = await this.readLocal(this.driver, t, str(e.key), str(e.rev));
        if (l) rows.push(l);
        next = `${ti}:${str(e.seq)}`;
      }
      if (rows.length >= max) break;
    }
    if (rows.length === 0) return { rows: [], next: "" };
    return { rows, next };
  }

  async settle(_signal: AbortSignal | undefined, outcomes: Outcome[], _next: string): Promise<void> {
    await this.ready;
    if (outcomes.length === 0) return;
    const touched = new Set<string>();
    await this.write(async (tx) => {
      for (const o of outcomes) {
        const t = this.table(o.sent.table);
        if (!t) continue;
        const k = canonKey(o.sent.key);
        const e = await this.entry(tx, t, k);
        // No entry left: this answer was settled before; settling it again
        // must change nothing more.
        const same = e === undefined || str(e.rev) === o.sent.rev;
        await tx.exec("DELETE FROM since_marks WHERE tbl = ? AND key = ?", [t.name, k]);
        switch (o.status) {
          case StatusApplied:
          case StatusConflict:
            if (o.status === StatusConflict) await this.reject(tx, t, o.sent, "conflict", "", o.row);
            if (same) {
              if (o.row) await this.storeRow(tx, t, o.sent.key, o.row);
              await tx.exec("DELETE FROM since_changes_local WHERE tbl = ? AND key = ?", [t.name, k]);
              touched.add(t.name);
            }
            await this.setVersion(tx, t, k, o.version);
            break;
          case StatusGone:
            await this.deleteRow(tx, t, o.sent.key, [], touched);
            break;
          case StatusRejected:
            await this.reject(tx, t, o.sent, o.reason, o.detail, undefined);
            if (!same || e === undefined) break;
            await this.restore(tx, t, o.sent.key, str(e.base));
            await tx.exec("DELETE FROM since_changes_local WHERE tbl = ? AND key = ?", [t.name, k]);
            touched.add(t.name);
            break;
        }
      }
    });
    this.changed(touched);
  }

  // restore puts back the row as last received, from the copy the update
  // trigger kept, or deletes a row the server never acknowledged.
  private async restore(r: SqlRunner, t: Table, key: Key, base: string): Promise<void> {
    const w = this.keyWhere(t, key);
    if (base !== "") {
      const old = JSON.parse(base) as Record<string, string>;
      const keyLower = new Set(t.key.map(lower));
      const sets = Object.entries(old)
        .filter(([c]) => t.columns.has(lower(c)) && !keyLower.has(lower(c)) && !t.columns.get(lower(c))?.generated)
        // The values are SQL literals made by SQLite's quote().
        .map(([c, v]) => `${q(c)} = ${v}`);
      if (sets.length > 0) await r.exec(`UPDATE ${q(t.name)} SET ${sets.join(", ")} WHERE ${w.sql}`, w.params);
      return;
    }
    const k = canonKey(key);
    const ver = await r.query("SELECT version FROM since_versions WHERE tbl = ? AND key = ?", [t.name, k]);
    // A row with a version but no copy was replaced whole by the app
    // (INSERT OR REPLACE); there is nothing to put back, so it stays.
    if (ver.length > 0 && str(ver[0].version) !== "") return;
    await r.exec(`DELETE FROM ${q(t.name)} WHERE ${w.sql}`, w.params);
    await this.forget(r, t, k);
  }

  private changed(touched: Set<string>): void {
    if (touched.size === 0) return;
    try {
      this.emit({ kind: EventTablesChanged, tables: [...touched].sort() });
    } catch {
      // A listener's failure must not fail the sync.
    }
  }
}
