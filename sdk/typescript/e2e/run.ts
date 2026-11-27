// End-to-end test: the TypeScript client core against a real `since serve`
// and a real Postgres. Run with `npm run e2e` (builds first). It needs a
// Postgres superuser reachable with PGHOST/PGPORT/PGUSER/PGPASSWORD (default
// localhost:5432, postgres/postgres), psql and python3 on the PATH, and the
// server binary at SINCE_BIN (default /tmp/since).

import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { ManualConnectivity, SinceClient, type Row, type SyncEvent } from "../src/index.js";
import { DeviceHost } from "./host.js";
import { SqliteDevice } from "./sqlite-device.js";

// The device under test: the SQLite host (the default), or the in-memory
// hooks host with E2E_HOST=memory.
const useMemory = process.env["E2E_HOST"] === "memory";
type Device = DeviceHost | SqliteDevice;
function newDevice(): Device {
  return useMemory ? new DeviceHost(tokenSrc) : new SqliteDevice(undefined, tokenSrc);
}
// The same storage, opened again as after an app restart.
function restarted(d: Device): Device {
  if (d instanceof SqliteDevice) return d.restarted();
  const h = new DeviceHost(tokenSrc);
  h.restore(d.snapshot());
  return h;
}

const DB = "since_e2e_ts";
const SLOT = "since_e2e_ts";
const PUB = "since_e2e_ts_pub";
const SINCE_BIN = process.env["SINCE_BIN"] ?? "/tmp/since";
const here = fileURLToPath(new URL(".", import.meta.url));
const repo = resolve(here, "../../../..");
const todo = join(repo, "examples/todo");
const work = mkdtempSync(join(tmpdir(), "since-e2e-"));
const cfgPath = join(work, "since.json");
const secret = randomBytes(32).toString("hex");

const pgEnv = {
  ...process.env,
  PGHOST: process.env["PGHOST"] ?? "localhost",
  PGPORT: process.env["PGPORT"] ?? "5432",
  PGUSER: process.env["PGUSER"] ?? "postgres",
  PGPASSWORD: process.env["PGPASSWORD"] ?? "postgres",
};
const serverEnv = {
  ...process.env,
  SYNC_DB_TYPE: "postgres",
  SYNC_DB_HOST: pgEnv.PGHOST,
  SYNC_DB_PORT: pgEnv.PGPORT,
  SYNC_DB_NAME: DB,
  SYNC_DB_USER: "since",
  SYNC_DB_PASSWORD: "since",
  SYNC_DB_TLS: "false",
  SINCE_JWT_SECRET: secret,
};

// ---- small helpers ---------------------------------------------------------

function psql(db: string, sql: string): string {
  return execFileSync("psql", ["-X", "-v", "ON_ERROR_STOP=1", "-At", "-d", db, "-c", sql], {
    env: pgEnv,
    encoding: "utf8",
    maxBuffer: 64 << 20,
  }).trim();
}
function q(sql: string): string {
  return psql(DB, sql);
}
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function waitFor(what: string, fn: () => boolean | Promise<boolean>, ms = 60_000): Promise<void> {
  const end = Date.now() + ms;
  for (;;) {
    if (await fn()) return;
    if (Date.now() > end) throw new Error("timed out waiting for " + what);
    await sleep(100);
  }
}

class Failure extends Error {}
function check(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Failure(msg);
}

async function freePort(): Promise<number> {
  return new Promise((res, rej) => {
    const s = createServer();
    s.once("error", rej);
    s.listen(0, "127.0.0.1", () => {
      const p = (s.address() as { port: number }).port;
      s.close(() => res(p));
    });
  });
}

// ---- wire and event logs ----------------------------------------------------

const wire: string[] = [];
const serverLog: string[] = [];
let events: SyncEvent[] = [];
const eventWaiters: (() => void)[] = [];

function describeEvent(e: SyncEvent): string {
  const o: Record<string, unknown> = { ...e };
  for (const k of ["row", "outcome", "batch", "error"]) if (k in o) o[k] = k === "row" ? (o[k] as { key: unknown }).key : "...";
  return JSON.stringify(o);
}

function summarize(text: string): string {
  try {
    const j = JSON.parse(text) as Record<string, unknown>;
    if (Array.isArray(j["changes"]) && "more" in j) {
      const cur = String(j["cursor"] ?? "");
      return `changes=${j["changes"].length} more=${j["more"]} openGroup=${j["openGroup"]} totalPages=${j["totalPages"] ?? "-"} cursor=${cur.slice(0, 14)}..(${cur.length})`;
    }
  } catch {
    // not JSON: fall through
  }
  return text.slice(0, 400);
}

interface Req {
  method: string;
  path: string;
  cursor: string;
  status: number;
}

function wireFetch(base: string, reqs: Req[]): typeof fetch {
  return async (input, init) => {
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : (input as Request).url);
    const method = init?.method ?? "GET";
    const body = init?.body;
    const reqBody = typeof body === "string" ? " body=" + body.slice(0, 600) : body ? ` body=[${(body as Uint8Array).byteLength} bytes]` : "";
    const res = await fetch(input, init);
    const text = await res.clone().text().catch(() => "");
    const cursor = url.searchParams.get("cursor") ?? "";
    reqs.push({ method, path: url.pathname, cursor, status: res.status });
    const ra = res.headers.get("Retry-After");
    wire.push(
      `${method} ${url.pathname}${url.search.slice(0, 40)}${cursor ? "(cursor " + cursor.length + ")" : ""}${reqBody} -> ${res.status}${ra ? " Retry-After=" + ra : ""} ${summarize(text)}`,
    );
    if (process.env["E2E_TRACE"]) console.log("    wire: " + wire[wire.length - 1].slice(0, 260));
    void base;
    return res;
  };
}

// ---- the server -----------------------------------------------------------

let port = 0;
let baseUrl = "";
let server: ChildProcess | undefined;

function writeConfig(): void {
  const cfg = JSON.parse(readFileSync(join(todo, "since.json"), "utf8")) as Record<string, unknown>;
  cfg["feed"] = { slot: SLOT, publication: PUB };
  cfg["changes"] = { retentionDays: 1, localJournal: join(work, "journal.db") };
  writeFileSync(cfgPath, JSON.stringify(cfg, null, 2));
}

async function startServer(): Promise<void> {
  const mark = serverLog.length;
  const p = spawn(SINCE_BIN, ["serve", "--config", cfgPath, "--listen", `127.0.0.1:${port}`], { cwd: work, env: serverEnv });
  server = p;
  for (const s of [p.stdout, p.stderr]) {
    let buf = "";
    s.on("data", (d: Buffer) => {
      buf += d.toString();
      let i: number;
      while ((i = buf.indexOf("\n")) >= 0) {
        serverLog.push(buf.slice(0, i));
        if (process.env["E2E_TRACE"]) console.log("    server: " + buf.slice(0, i).slice(0, 400));
        buf = buf.slice(i + 1);
      }
    });
  }
  let exited = false;
  p.once("exit", () => (exited = true));
  await waitFor(
    "server to answer and stream",
    async () => {
      if (exited) throw new Error("server exited early: " + serverLog.slice(mark).slice(-5).join("\n"));
      if (!serverLog.slice(mark).some((l) => l.includes("feed streaming"))) return false;
      try {
        return (await fetch(baseUrl + "/healthz")).status === 204;
      } catch {
        return false;
      }
    },
    90_000,
  );
}

async function stopServer(): Promise<void> {
  const p = server;
  server = undefined;
  if (!p || p.exitCode !== null) return;
  await new Promise<void>((res) => {
    const t = setTimeout(() => p.kill("SIGKILL"), 15_000);
    p.once("exit", () => {
      clearTimeout(t);
      res();
    });
    p.kill("SIGTERM");
  });
}

// Waits until the feed has recorded at least n changes of the tasks table
// past position `before`, and made them visible to devices.
async function waitFeed(before: number, n: number): Promise<void> {
  await waitFor(`feed to record ${n} change(s) past position ${before}`, () => {
    const r = q(
      `select (select count(*) from since.since_changes where source_table='tasks' and position > ${before}) >= ${n}
         and coalesce((select (data->>'n')::bigint from since.since_changes where source_table='~since' and doc_id='applied_through'),0)
             >= coalesce((select max(position) from since.since_changes where source_table='tasks'),0)`,
    );
    return r === "t";
  });
}
const maxPos = (): number => Number(q("select coalesce(max(position),0) from since.since_changes where source_table='tasks'"));

// ---- server rows vs device rows -------------------------------------------

const norm = (ts: string): string => ts.replace(/(\.\d*?)0*Z$/, "$1Z").replace(/\.Z$/, "Z");
const line = (r: Row): string =>
  `${r["id"]}|${r["team_id"]}|${r["title"]}|${r["done"]}|${r["notes"]}|${norm(String(r["updated_at"]))}`;

function serverRows(team = "red"): Map<string, string> {
  const out = q(
    `select id||'|'||team_id||'|'||title||'|'||done||'|'||notes||'|'||to_char(updated_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US')||'Z' from tasks where team_id='${team}'`,
  );
  const m = new Map<string, string>();
  for (const l of out.split("\n")) if (l) m.set(l.split("|")[0], norm(l));
  return m;
}

function assertEqualToServer(host: Device, label: string): void {
  const srv = serverRows();
  const dev = new Map<string, string>();
  const rows = host.rows;
  for (const [id, s] of rows) dev.set(id, line(s.row));
  const missing = [...srv.keys()].filter((k) => !dev.has(k));
  const extra = [...dev.keys()].filter((k) => !srv.has(k));
  const differ = [...srv.keys()].filter((k) => dev.has(k) && dev.get(k) !== srv.get(k));
  if (missing.length || extra.length || differ.length) {
    const d = differ.slice(0, 3).map((k) => `\n    server ${srv.get(k)}\n    device ${dev.get(k)}`);
    throw new Failure(
      `${label}: device (${dev.size} rows) differs from server (${srv.size} rows): ${missing.length} missing, ${extra.length} extra, ${differ.length} different${d.join("")}`,
    );
  }
  const blue = [...rows.values()].filter((s) => s.row["team_id"] !== "red").length;
  check(blue === 0, `${label}: device holds ${blue} rows outside its scope`);
}

// ---- clients -----------------------------------------------------------------

function token(): string {
  return execFileSync("python3", [join(todo, "token.py"), "red"], { env: { ...process.env, SINCE_JWT_SECRET: secret }, encoding: "utf8" }).trim();
}

interface Made {
  client: SinceClient;
  conn: ManualConnectivity;
  reqs: Req[];
}

function mkClient(host: Device, o: { autoSync: boolean; limit?: number }): Made {
  const conn = new ManualConnectivity({ online: true });
  const reqs: Req[] = [];
  host.sink = (e) => {
    events.push(e);
    for (const w of eventWaiters.splice(0)) w();
  };
  const common = {
    baseUrl,
    deviceId: "e2e-device",
    limit: o.limit ?? 500,
    autoSync: o.autoSync,
    connectivity: conn,
    intervalSeconds: 3600,
    debounceMillis: 100,
    fetch: wireFetch(baseUrl, reqs),
  };
  const client = host instanceof SqliteDevice ? host.client(common) : new SinceClient({ ...common, host });
  return { client, conn, reqs };
}

async function waitEvent(from: number, pred: (e: SyncEvent) => boolean, what: string, ms = 30_000): Promise<SyncEvent> {
  const end = Date.now() + ms;
  for (;;) {
    const hit = events.slice(from).find(pred);
    if (hit) return hit;
    const left = end - Date.now();
    if (left <= 0) throw new Failure("timed out waiting for event: " + what);
    await new Promise<void>((r) => {
      eventWaiters.push(r);
      setTimeout(r, Math.min(left, 500));
    });
  }
}

const tokenSrc = (): string => token();
const upsert = (id: string, title: string, updated: string): Row => ({
  id,
  team_id: "red",
  title,
  done: false,
  notes: "",
  updated_at: updated,
});

// ---- steps ----------------------------------------------------------------------

interface Result {
  name: string;
  ok: boolean;
  err?: string;
  wire?: string[];
  events?: string[];
  notes: string[];
}
const results: Result[] = [];
let notes: string[] = [];

async function step(name: string, fn: () => Promise<void>): Promise<void> {
  const w0 = wire.length;
  const s0 = serverLog.length;
  events = [];
  notes = [];
  process.stdout.write(`> ${name}\n`);
  try {
    await fn();
    results.push({ name, ok: true, notes });
    console.log("  ok" + (notes.length ? ": " + notes.join("; ") : ""));
  } catch (e) {
    const msg = e instanceof Error ? (e instanceof Failure ? e.message : e.stack ?? e.message) : String(e);
    results.push({ name, ok: false, err: msg, wire: wire.slice(w0), events: events.map(describeEvent), notes });
    console.log("  FAIL: " + msg);
    console.log("  wire:\n    " + wire.slice(w0).slice(-40).join("\n    "));
    console.log("  events:\n    " + events.map(describeEvent).slice(-30).join("\n    "));
    console.log("  server log:\n    " + serverLog.slice(s0).slice(-25).join("\n    "));
  }
}

async function main(): Promise<void> {
  // Database: drop and recreate.
  psql("postgres", `select pg_drop_replication_slot('${SLOT}') from pg_replication_slots where slot_name='${SLOT}'`);
  psql("postgres", `drop database if exists ${DB} with (force)`);
  psql("postgres", `create database ${DB}`);
  execFileSync("psql", ["-X", "-q", "-d", DB, "-f", join(todo, "setup.sql")], { env: pgEnv, stdio: ["ignore", "ignore", "inherit"] });
  q("truncate tasks");
  writeConfig();
  const setupSql = execFileSync(SINCE_BIN, ["setup", "--config", cfgPath, "--role", "since"], { env: serverEnv, encoding: "utf8" });
  execFileSync("psql", ["-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", DB], { env: pgEnv, input: setupSql, stdio: ["pipe", "ignore", "inherit"] });

  port = await freePort();
  baseUrl = `http://127.0.0.1:${port}`;
  await startServer();
  console.log(`server up on ${baseUrl}, database ${DB}, work dir ${work}`);

  console.log(`device storage: ${useMemory ? "in-memory hooks host (E2E_HOST=memory)" : "SQLite host (better-sqlite3)"}`);
  let host = newDevice();
  let redIds: string[] = [];

  await step("2 seed 2,500 in-scope rows and 300 outside", async () => {
    const before = maxPos();
    q(`insert into tasks(team_id,title) select 'red','red task '||g from generate_series(1,2500) g;
       insert into tasks(team_id,title) select 'blue','blue task '||g from generate_series(1,300) g`);
    await waitFeed(before, 2800);
    redIds = [...serverRows().keys()];
    check(redIds.length === 2500, `expected 2500 red rows, found ${redIds.length}`);
  });

  await step("3 first sync (limit 500, autoSync off)", async () => {
    const { client, reqs } = mkClient(host, { autoSync: false });
    await client.syncOnce();
    assertEqualToServer(host, "after first sync");
    check(host.rows.size === 2500, `device holds ${host.rows.size} rows, want 2500`);
    check(client.synced, "client.synced is false");
    const prog = events.filter((e) => e.kind === "progress");
    check(prog.length > 0, "no progress event");
    const first = prog[0] as Extract<SyncEvent, { kind: "progress" }>;
    check(first.totalPages > 0, `first progress event had totalPages ${first.totalPages}`);
    notes.push(`progress events ${prog.length}, totalPages ${first.totalPages}, pulls ${reqs.filter((r) => r.path === "/sync/pull").length}`);
    client.stop();
  });

  await step("4 server edit, insert and delete, then sync", async () => {
    const ids = [...host.rows.keys()];
    const [a, c] = [ids[10], ids[20]];
    const nid = randomUUID();
    const before = maxPos();
    q(`update tasks set title='edited on server', updated_at=now() where id='${a}';
       insert into tasks(id,team_id,title) values ('${nid}','red','inserted on server');
       delete from tasks where id='${c}'`);
    await waitFeed(before, 3);
    const { client } = mkClient(host, { autoSync: false });
    await client.syncOnce();
    assertEqualToServer(host, "after server changes");
    check(host.rows.get(a)?.row["title"] === "edited on server", "edited row not updated on device");
    check(host.rows.has(nid), "inserted row missing on device");
    check(!host.rows.has(c), "deleted row still on device");
    check(client.synced, "client.synced is false");
    client.stop();
  });

  await step("5 outbox push with autoSync and notifyChanged", async () => {
    const { client } = mkClient(host, { autoSync: true });
    await waitEvent(0, (e) => e.kind === "sync-finished" && e.trigger === "start", "start cycle finished");
    const ids = [...host.rows.keys()];
    const eid = ids[30];
    const nid = randomUUID();
    const now = new Date().toISOString();
    const base = host.rows.get(eid);
    check(base !== undefined && base.version !== "", "edit target has no version");
    host.edit("tasks", eid, { ...base.row, title: "edited on device", updated_at: now });
    host.edit("tasks", nid, upsert(nid, "new on device", now));
    const from = events.length;
    const s0 = host.settled.length;
    client.notifyChanged();
    await waitEvent(from, (e) => e.kind === "sync-finished" && e.trigger === "changed", "sync-finished after notifyChanged");
    const fin = events.slice(from).find((e) => e.kind === "sync-finished") as Extract<SyncEvent, { kind: "sync-finished" }>;
    check(fin.error === undefined, "cycle ended with an error: " + String(fin.error));
    const srv = q(`select id||'|'||title from tasks where id in ('${eid}','${nid}') order by title`);
    check(srv === `${eid}|edited on device\n${nid}|new on device`, "server rows after push: " + srv);
    const settled = host.settled.slice(s0);
    check(settled.length === 2 && settled.every((o) => o.status === "applied"), "settle: " + JSON.stringify(settled.map((o) => o.status)));
    check(host.outbox.length === 0, "outbox not empty after settle");
    client.stop();
    // Let the feed carry the two pushed rows, then confirm a plain sync agrees.
    await waitFeed(0, 1);
    const m = mkClient(host, { autoSync: false });
    await m.client.syncOnce();
    m.client.stop();
    assertEqualToServer(host, "after push");
  });

  await step("6 same row edited on both sides: conflict", async () => {
    const x = [...host.rows.keys()][40];
    const before = maxPos();
    q(`update tasks set title='server wins', updated_at=now() where id='${x}'`);
    await waitFeed(before, 1);
    const base = host.rows.get(x);
    check(base !== undefined, "target row missing");
    const old = new Date(Date.now() - 3_600_000).toISOString();
    host.edit("tasks", x, { ...base.row, title: "device loses", updated_at: old });
    const s0 = host.settled.length;
    const { client } = mkClient(host, { autoSync: false });
    await client.syncOnce();
    client.stop();
    const ev = events.find((e) => e.kind === "conflict");
    check(ev !== undefined, "no conflict event; settled: " + JSON.stringify(host.settled.slice(s0).map((o) => o.status)));
    check(host.outbox.length === 0, "outbox not empty");
    assertEqualToServer(host, "after conflict");
    check(host.rows.get(x)?.row["title"] === "server wins", "device did not take the server row");
  });

  await step("7 restart mid first sync from stored state", async () => {
    const h1 = newDevice();
    const ctl = new AbortController();
    h1.afterStage = () => {
      if (h1.applied.filter((b) => b.kind === "stage").length === 1) ctl.abort(new Error("killed after page 1"));
    };
    const a = mkClient(h1, { autoSync: false });
    let ended: unknown;
    try {
      await a.client.syncOnce(ctl.signal);
    } catch (e) {
      ended = e;
    }
    a.client.stop();
    check(ended !== undefined, "first run was not interrupted");
    check(h1.state.staged !== "" && h1.state.cursor === "", `stored state after abort: cursor ${h1.state.cursor.length} chars, staged ${h1.state.staged.length} chars`);
    notes.push(`stopped with ${h1.state.stagedCount} staged, ${h1.rows.size} rows applied`);
    const h2 = restarted(h1);
    const stagedCursor = h2.state.staged;
    const b = mkClient(h2, { autoSync: false });
    await b.client.syncOnce();
    b.client.stop();
    const pulls = b.reqs.filter((r) => r.path === "/sync/pull");
    check(pulls.length > 0, "restarted client made no pull");
    check(pulls[0].cursor === stagedCursor, `first pull after restart used cursor of ${pulls[0].cursor.length} chars, want the staged cursor (${stagedCursor.length} chars)`);
    check(!pulls.some((r) => r.cursor === ""), "restarted client pulled from an empty cursor");
    assertEqualToServer(h2, "after resumed first sync");
    check(b.client.synced, "client.synced is false after resume");
    notes.push(`pulls after restart ${pulls.length}`);
    // Keep this device for step 8.
    host = h2;
  });

  if (process.env["E2E_ISOLATE"]) {
    // Diagnostic only: a restart without any purge, then a bare first sync.
    await step("diag restart without purge, then a fresh first sync", async () => {
      await stopServer();
      await startServer();
      const h = newDevice();
      const guard = new AbortController();
      const timer = setTimeout(() => guard.abort(new Error("first sync did not finish in 30s")), 30_000);
      try {
        await mkClient(h, { autoSync: false }).client.syncOnce(guard.signal);
      } finally {
        clearTimeout(timer);
      }
      assertEqualToServer(h, "fresh first sync after restart");
    });
  }

  await step("8 cursor below the purge horizon: resync-required purged", async () => {
    const d = [...host.rows.keys()][50];
    const before = maxPos();
    q(`delete from tasks where id='${d}'`);
    await waitFeed(before, 1);
    const n = q(`update since.since_changes set changed_at = now() - interval '100 days' where source_table='tasks' and deleted and doc_id like '%${d}%'; select count(*) from since.since_changes where source_table='tasks' and deleted and changed_at < now() - interval '99 days'`);
    notes.push("aged deleted entries: " + n.split("\n").pop());
    await stopServer();
    const purgeOut = execFileSync(SINCE_BIN, ["purge", "--config", cfgPath], { cwd: work, env: serverEnv, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    serverLog.push(...purgeOut.split("\n").filter(Boolean));
    const horizon = q("select data->>'n' from since.since_changes where source_table='~since' and doc_id='purge_horizon'");
    check(Number(horizon) > 0, "purge horizon is still " + horizon);
    notes.push("purge horizon " + horizon);
    await startServer();
    const { client } = mkClient(host, { autoSync: false });
    const guard = new AbortController();
    const timer = setTimeout(() => guard.abort(new Error("resync did not finish in 30s")), 30_000);
    try {
      await client.syncOnce(guard.signal);
    } catch (e) {
      await probe();
      throw e;
    } finally {
      clearTimeout(timer);
      client.stop();
    }
    const rr = events.find((e) => e.kind === "resync-required") as Extract<SyncEvent, { kind: "resync-required" }> | undefined;
    check(rr !== undefined, "no resync-required event");
    check(rr.reason === "purged", `resync-required reason ${JSON.stringify(rr.reason)}, want "purged" (detail: ${rr.detail})`);
    check(!host.rows.has(d), "purged-away deleted row still on device after resync");
    assertEqualToServer(host, "after resync");
    check(client.synced && !host.state.resyncing, "not synced or still resyncing");
  });
}

// Logs what a bare first pull and the page after it answer, for a stuck run.
async function probe(): Promise<void> {
  const get = async (qs: string): Promise<{ cursor: string }> => {
    const r = await fetch(`${baseUrl}/sync/pull${qs}`, { headers: { Authorization: "Bearer " + token(), "Since-Device": "e2e-probe" } });
    const t = await r.text();
    wire.push(`PROBE GET /sync/pull${qs.slice(0, 30)} -> ${r.status} retry-after=${r.headers.get("Retry-After")} ${summarize(t)}`);
    const j = JSON.parse(t) as { cursor: string };
    const part = j.cursor.split(".")[1] ?? "";
    wire.push("PROBE cursor payload " + Buffer.from(part, "base64url").toString("utf8").slice(0, 300));
    return j;
  };
  const a = await get("?limit=500");
  await get("?limit=500&cursor=" + encodeURIComponent(a.cursor));
  await get("?limit=2000");
}

async function cleanup(): Promise<void> {
  await stopServer();
  try {
    psql("postgres", `select pg_drop_replication_slot('${SLOT}') from pg_replication_slots where slot_name='${SLOT}'`);
  } catch (e) {
    console.log("slot cleanup failed: " + String(e));
  }
}

main()
  .catch((e) => {
    console.log("setup failed: " + (e instanceof Error ? e.stack : String(e)));
    console.log("server log:\n  " + serverLog.slice(-30).join("\n  "));
    results.push({ name: "setup", ok: false, err: String(e), notes: [] });
  })
  .finally(cleanup)
  .finally(() => {
    const bad = results.filter((r) => !r.ok);
    console.log(`\n${results.length - bad.length}/${results.length} steps passed`);
    if (bad.length) process.exitCode = 1;
  });
