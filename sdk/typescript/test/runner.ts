// The conformance runner: replays a Go-recorded fixture against the
// TypeScript cycle and compares what it did, under the rules of design
// section 4.5 (internal/client/clienttest/runner.go is the reference).

import * as zlib from "node:zlib";

// zstd is in node:zlib from Node 22.15; the pinned types predate it.
const z = zlib as unknown as {
  gunzipSync(b: Uint8Array): Buffer;
  zstdCompressSync(b: Uint8Array): Buffer;
  zstdDecompressSync(b: Uint8Array): Buffer;
};
import { Client, type Change, type Host, type Local, type Zstd } from "../src/index.js";
import { DrawLog, FakeClock, RecordingHost, ReplayRandom, type Draw, type Ref } from "./host.js";
import { Num, parseKeep, sameJSON, stringifyKeep, toKeep, type JValue } from "./json.js";

export const ComparedHeaders = [
  "Authorization",
  "Since-Protocol",
  "Since-Device",
  "Since-Replica",
  "Accept-Encoding",
  "Content-Encoding",
];

type JObj = { [k: string]: JValue };

export interface FixtureRequest {
  method: string;
  path: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
  body?: JValue;
}

export interface FixtureResponse {
  status: number;
  headers?: Record<string, string>;
  body?: JValue;
}

export interface Exchange {
  request: FixtureRequest;
  response: FixtureResponse;
}

export interface Fixture {
  name: string;
  start?: JValue;
  random?: Draw[];
  waits?: number[];
  exchanges: Exchange[];
  hooks?: JValue[];
  events?: JValue[];
}

function str(v: JValue | undefined): string {
  return typeof v === "string" ? v : "";
}

function num(v: JValue | undefined): number {
  return v instanceof Num ? Number(v.text) : 0;
}

function strMap(v: JValue | undefined): Record<string, string> | undefined {
  if (v === undefined || v === null || typeof v !== "object" || Array.isArray(v) || v instanceof Num) return undefined;
  const out: Record<string, string> = {};
  for (const [k, x] of Object.entries(v)) out[k] = str(x);
  return out;
}

// plain turns a kept tree into the values the core sees, as the core's own
// parseExact would give them.
function plain(v: JValue): unknown {
  return JSON.parse(stringifyKeep(v));
}

// readFixture loads a fixture from its JSON text.
export function readFixture(text: string): Fixture {
  const o = parseKeep(text) as JObj;
  const exchanges = ((o.exchanges as JValue[]) ?? []).map((x) => {
    const e = x as JObj;
    const rq = e.request as JObj;
    const rs = e.response as JObj;
    return {
      request: {
        method: str(rq.method),
        path: str(rq.path),
        query: strMap(rq.query),
        headers: strMap(rq.headers),
        body: rq.body,
      },
      response: { status: num(rs.status), headers: strMap(rs.headers), body: rs.body },
    };
  });
  return {
    name: str(o.name),
    start: o.start,
    random: o.random === undefined ? undefined : (o.random as JObj[]).map((d) => ({ what: str(d.what), n: num(d.n), got: num(d.got) })),
    waits: o.waits === undefined ? undefined : (o.waits as JValue[]).map(num),
    exchanges,
    hooks: o.hooks as JValue[] | undefined,
    events: o.events as JValue[] | undefined,
  };
}

// A zstd codec from node:zlib, so the client asks for "zstd, gzip" as the Go
// core does.
const nodeZstd: Zstd = {
  compress: (d) => new Uint8Array(z.zstdCompressSync(d)),
  decompress: (d) => new Uint8Array(z.zstdDecompressSync(d)),
};

// fakeFetch serves the recorded answers per path, in order, and records
// every request it is sent.
function fakeFetch(script: Map<string, FixtureResponse[]>, got: Exchange[]): typeof fetch {
  return async (input, init) => {
    const u = new URL(String(input));
    const h = new Headers(init?.headers);
    const headers: Record<string, string> = {};
    for (const k of ComparedHeaders) {
      const v = h.get(k);
      if (v !== null) headers[k] = v;
    }
    const query: Record<string, string> = {};
    for (const k of new Set(u.searchParams.keys())) query[k] = u.searchParams.getAll(k).join(",");
    let body: JValue | undefined;
    if (init?.body !== undefined && init.body !== null) {
      let raw: Buffer = Buffer.from(init.body as Uint8Array);
      const enc = (h.get("Content-Encoding") ?? "").toLowerCase();
      if (enc === "gzip") raw = z.gunzipSync(raw);
      if (enc === "zstd") raw = z.zstdDecompressSync(raw);
      if (raw.length > 0) body = parseKeep(raw.toString("utf8"));
    }
    const req: FixtureRequest = { method: init?.method ?? "GET", path: u.pathname, headers, body };
    if (Object.keys(query).length > 0) req.query = query;
    const q = script.get(u.pathname) ?? [];
    const r: FixtureResponse = q.shift() ?? {
      status: 599,
      body: toKeep({ error: "unscripted", detail: "no scripted answer left for " + u.pathname }),
    };
    got.push({ request: req, response: r });
    const rh = new Headers(r.headers ?? {});
    const text = r.body === undefined ? "" : stringifyKeep(r.body);
    if (text !== "") rh.set("Content-Type", "application/json");
    return new Response(text === "" ? null : text, { status: r.status === 0 ? 200 : r.status, headers: rh });
  };
}

function local(v: JValue): Local {
  const o = v as JObj;
  return {
    table: str(o.Table),
    key: strMap(o.Key) ?? {},
    values: (o.Values ? plain(o.Values) : {}) as Local["values"],
    version: str(o.Version),
    rev: str(o.Rev),
  };
}

// replay runs one sync of the TypeScript core from the fixture's start state,
// fed its recorded answers and random draws, and returns what it did.
export async function replay(want: Fixture, makeHost?: (start: Start) => Promise<Traced>): Promise<Fixture> {
  const start = (want.start ?? {}) as JObj;
  const host = makeHost ? await makeHost(readStart(want)) : recordingHost(readStart(want));
  return run(want, host, start);
}

// The start state of a fixture, as the core sees values.
export interface Start {
  state: { cursor: string; resyncing: boolean; staged: string; stagedCount: number };
  pending: Local[];
  staging: Change[];
  refs: Ref[];
  failApply: number;
  rows: Map<string, Map<string, Record<string, unknown>>>;
}

// A host that keeps a trace of its hook calls in the Go encoding.
export type Traced = Host & { trace: object[] };

export function readStart(want: Fixture): Start {
  const start = (want.start ?? {}) as JObj;
  const st = (start.state ?? {}) as JObj;
  const rows = new Map<string, Map<string, Record<string, unknown>>>();
  for (const [t, rs] of Object.entries((start.rows ?? {}) as JObj)) {
    const m = new Map<string, Record<string, unknown>>();
    for (const [id, raw] of Object.entries(rs as JObj)) m.set(id, plain(raw) as Record<string, unknown>);
    rows.set(t, m);
  }
  return {
    state: { cursor: str(st.Cursor), resyncing: st.Resyncing === true, staged: str(st.Staged), stagedCount: num(st.StagedCount) },
    pending: ((start.pending as JValue[]) ?? []).map(local),
    staging: ((start.staging as JValue[]) ?? []).map((c) => plain(c) as Change),
    refs: ((start.refs as JValue[]) ?? []).map((r) => plain(r) as Ref),
    failApply: num(start.failApply),
    rows,
  };
}

function recordingHost(s: Start): Traced {
  const host = new RecordingHost();
  host.state = { ...s.state };
  host.pendingRows = s.pending;
  host.staging = s.staging;
  host.refs = s.refs;
  host.failApply = s.failApply;
  host.rows = s.rows;
  return host;
}

async function run(want: Fixture, host: Traced, start: JObj): Promise<Fixture> {
  const script = new Map<string, FixtureResponse[]>();
  for (const e of want.exchanges) {
    const q = script.get(e.request.path) ?? [];
    q.push(e.response);
    script.set(e.request.path, q);
  }
  const exchanges: Exchange[] = [];
  const clock = new FakeClock();
  const log = new DrawLog();
  const client = new Client({
    baseUrl: "http://since.test",
    host,
    deviceId: "device-1",
    limit: num(start.limit),
    fetch: fakeFetch(script, exchanges),
    clock,
    random: new ReplayRandom((want.random ?? []).map((d) => d.got)),
    recorder: log,
    zstd: nodeZstd,
  });
  try {
    await client.sync();
  } catch {
    // Some fixtures end with an error; the trace is what is compared.
  }
  return {
    name: want.name,
    start: want.start,
    random: log.draws,
    // Go records time.Duration.Milliseconds(), which truncates.
    waits: clock.waits.map((w) => Math.trunc(w)),
    exchanges,
    hooks: host.trace.map((e) => toKeep(e as never)),
  };
}

function sameCodings(a: string, b: string): boolean {
  const set = (s: string): string =>
    s
      .split(",")
      .map((p) => p.trim().toLowerCase())
      .filter((p) => p !== "")
      .sort()
      .join(",");
  return set(a) === set(b);
}

function sameStrings(a: Record<string, string> = {}, b: Record<string, string> = {}): boolean {
  const ka = Object.keys(a);
  return ka.length === Object.keys(b).length && ka.every((k) => b[k] === a[k]);
}

const show = (v: JValue | undefined): string => (v === undefined ? "" : stringifyKeep(v));

function compareList(what: string, want: JValue[] = [], got: JValue[] = []): string[] {
  const diffs: string[] = [];
  if (want.length !== got.length) diffs.push(`${what}s: want ${want.length}, got ${got.length}`);
  for (let i = 0; i < want.length && i < got.length; i++) {
    if (!sameJSON(want[i], got[i])) diffs.push(`${what} ${i}: want ${show(want[i])}, got ${show(got[i])}`);
  }
  return diffs;
}

// compare lists every way got differs from want. Empty means they match.
export function compare(want: Fixture, got: Fixture): string[] {
  const diffs: string[] = [];
  if (want.exchanges.length !== got.exchanges.length) {
    diffs.push(`exchanges: want ${want.exchanges.length}, got ${got.exchanges.length}`);
  }
  for (let i = 0; i < want.exchanges.length && i < got.exchanges.length; i++) {
    const w = want.exchanges[i].request;
    const g = got.exchanges[i].request;
    const at = `exchange ${i}`;
    if (w.method !== g.method || w.path !== g.path) {
      diffs.push(`${at}: want ${w.method} ${w.path}, got ${g.method} ${g.path}`);
    }
    if (!sameStrings(w.query, g.query)) {
      diffs.push(`${at}: query want ${JSON.stringify(w.query)}, got ${JSON.stringify(g.query)}`);
    }
    for (const h of ComparedHeaders) {
      const wv = w.headers?.[h] ?? "";
      const gv = g.headers?.[h] ?? "";
      let same = wv === gv;
      if (h === "Accept-Encoding") same = sameCodings(wv, gv);
      // Any allowed coding passes; only its presence is compared.
      if (h === "Content-Encoding") same = (wv === "") === (gv === "");
      if (!same) diffs.push(`${at}: header ${h} want "${wv}", got "${gv}"`);
    }
    if (!sameJSON(w.body, g.body)) diffs.push(`${at}: body want ${show(w.body)}, got ${show(g.body)}`);
  }
  diffs.push(...compareList("hook", want.hooks, got.hooks));
  diffs.push(...compareList("event", want.events, got.events));
  const wr = want.random ?? [];
  const gr = got.random ?? [];
  if (wr.length !== gr.length) {
    diffs.push(`random draws: want ${JSON.stringify(wr)}, got ${JSON.stringify(gr)}`);
  } else {
    wr.forEach((d, i) => {
      const g = gr[i];
      if (d.what !== g.what || d.n !== g.n || d.got !== g.got) {
        diffs.push(`random draw ${i}: want ${JSON.stringify(d)}, got ${JSON.stringify(g)}`);
      }
    });
  }
  const ww = want.waits ?? [];
  const gw = got.waits ?? [];
  if (ww.length !== gw.length || ww.some((w, i) => w !== gw[i])) {
    diffs.push(`waits: want ${JSON.stringify(ww)}, got ${JSON.stringify(gw)}`);
  }
  return diffs;
}
