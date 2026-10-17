// A complete Since client in one file: the sync loop, local bookkeeping,
// and handling for every push outcome. Storage is in memory so the file
// runs on its own; docs/client-guide.md shows how each piece maps onto
// SQLite or IndexedDB.

export type Values = Record<string, unknown>;
export type Key = Record<string, string>;

export interface PulledChange {
  table: string;
  key: Key;
  op: "upsert" | "delete";
  version?: string;
  row?: Values;
}

export interface PullPage {
  cursor: string;
  more: boolean;
  bootstrap: boolean;
  changes: PulledChange[];
}

export interface PushChange {
  table: string;
  key: Key;
  values: Values;
  base?: string;
  prev?: Values;
}

export interface ColumnOutcome {
  field: string;
  yours: unknown;
  current: unknown;
  rule?: string;
}

export interface PushResult {
  table: string;
  key: Key;
  status: "applied" | "merged" | "conflict" | "rejected" | "gone";
  version?: string;
  row?: Values;
  applied?: string[];
  overridden?: ColumnOutcome[];
  current?: Values;
  diff?: ColumnOutcome[];
  reason?: string;
  detail?: string;
  missed?: number[];
}

interface Snapshot {
  version: string;
  values: Values;
}

// What the device keeps for one row.
//   server:  the row as the server last sent it. Pulls keep it current.
//   base:    the server row as it was when the device started editing.
//            Push sends it as `base` and `prev`. It is frozen while edits
//            are pending, so a pull that lands in between cannot make the
//            device claim it saw a value it never saw.
//   pending: columns edited on the device and not yet acknowledged.
// The row the app shows is server values with pending values on top.
interface Entry {
  table: string;
  key: Key;
  server?: Snapshot;
  base?: Snapshot;
  pending?: Values;
}

// A push request as built, kept until its response arrives.
interface InFlight {
  batch: Entry[];
  body: { cursor: string; changes: PushChange[] };
}

export interface Hooks {
  // Fresh token for each request. Return a cached one until it nears expiry.
  token(): Promise<string>;
  // Columns where the server kept its own value. Show them or log them.
  onOverridden?(table: string, key: Key, columns: ColumnOutcome[]): void;
  // Nothing was written; the row is now `current`. Return "keep" to push
  // the device's values again on top of it, "discard" to drop them.
  onConflict?(table: string, key: Key, diff: ColumnOutcome[], current: Values): "keep" | "discard";
  // The change can never apply as sent. The device's values are dropped.
  onRejected?(table: string, key: Key, reason: string, detail?: string): void;
}

export class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryAfter?: number;

  constructor(status: number, code: string, retryAfter?: number) {
    super(`since: ${status} ${code}`);
    this.status = status;
    this.code = code;
    this.retryAfter = retryAfter;
  }
}

const PUSH_LIMIT = 500;

export class SinceClient {
  private cursor = "";
  private rows = new Map<string, Entry>();
  private inflight?: InFlight;
  private readonly baseUrl: string;
  private readonly deviceId: string;
  private readonly hooks: Hooks;

  // deviceId: a random id the app generates on first launch and keeps.
  // It only labels this device in the server's logs and alerts.
  constructor(baseUrl: string, deviceId: string, hooks: Hooks) {
    this.baseUrl = baseUrl;
    this.deviceId = deviceId;
    this.hooks = hooks;
  }

  // ---- what the app calls -------------------------------------------------

  // Every row of a table as the app should show it.
  list(table: string): Values[] {
    const out: Values[] = [];
    for (const e of this.rows.values()) {
      if (e.table === table && (e.server || e.pending)) {
        out.push({ ...e.server?.values, ...e.pending });
      }
    }
    return out;
  }

  // Create a row. The device mints the key; it is the row's identity forever.
  create(table: string, keyColumn: string, values: Values): string {
    const id = crypto.randomUUID();
    const key = { [keyColumn]: id };
    this.rows.set(rowId(table, key), { table, key, pending: { ...values, [keyColumn]: id } });
    return id;
  }

  // Edit a row. Only the edited columns are recorded.
  edit(table: string, key: Key, values: Values): void {
    const e = this.rows.get(rowId(table, key));
    if (!e) throw new Error(`no such row ${rowId(table, key)}`);
    if (!e.pending) e.base = e.server;
    e.pending = { ...e.pending, ...values };
  }

  // One full round: pull everything waiting, push local edits, pull again
  // so the device sees what its push produced.
  async sync(): Promise<void> {
    await this.pullAll();
    if (await this.pushAll()) await this.pullAll();
  }

  // ---- pull -----------------------------------------------------------------

  async pullAll(): Promise<void> {
    if (this.cursor !== "") {
      const check = await this.request<{ hasChanges: boolean }>("GET", `/sync/check?cursor=${encodeURIComponent(this.cursor)}`);
      if (!check.hasChanges) return;
    }
    for (;;) {
      const page = await this.request<PullPage>("GET", `/sync/pull?cursor=${encodeURIComponent(this.cursor)}&limit=500`);
      this.applyPage(page);
      if (!page.more) return;
    }
  }

  // Apply a page and store its cursor together. With SQLite this is one
  // transaction: if the app dies halfway, neither the rows nor the cursor
  // moved, and the same page is pulled again.
  private applyPage(page: PullPage): void {
    for (const c of page.changes) {
      const id = rowId(c.table, c.key);
      if (c.op === "delete") {
        this.rows.delete(id);
        continue;
      }
      const e = this.rows.get(id) ?? { table: c.table, key: c.key };
      e.server = { version: c.version!, values: c.row! };
      this.rows.set(id, e);
    }
    this.cursor = page.cursor;
  }

  // ---- push -----------------------------------------------------------------

  // Returns whether anything was pushed.
  async pushAll(): Promise<boolean> {
    // A push whose response never arrived goes out again exactly as it
    // was sent, so the server can recognize it. Edits made since wait for
    // the next request.
    let pushed = false;
    if (this.inflight) {
      await this.send(this.inflight);
      pushed = true;
    }
    const outbox = [...this.rows.values()].filter((e) => e.pending);
    for (let i = 0; i < outbox.length; i += PUSH_LIMIT) {
      const batch = outbox.slice(i, i + PUSH_LIMIT);
      await this.send({ batch, body: { cursor: this.cursor, changes: batch.map((e) => toPush(e)) } });
      pushed = true;
    }
    return pushed;
  }

  private async send(req: InFlight): Promise<void> {
    this.inflight = req;
    const res = await this.request<{ results: PushResult[] }>("POST", "/sync/push", req.body);
    this.inflight = undefined;
    res.results.forEach((r, n) => this.settle(req.batch[n], req.body.changes[n], r));
  }

  // Record what the server did with one change.
  private settle(e: Entry, sent: PushChange, r: PushResult): void {
    const id = rowId(e.table, e.key);
    switch (r.status) {
      case "applied":
      case "merged": {
        // The row as the server now holds it, every synced column.
        e.server = { version: r.version!, values: r.row! };
        if (r.overridden?.length) this.hooks.onOverridden?.(e.table, e.key, r.overridden);
        e.pending = unsent(e.pending, sent.values);
        break;
      }
      case "conflict": {
        e.server = { version: r.version!, values: r.current! };
        const choice = this.hooks.onConflict?.(e.table, e.key, r.diff ?? [], r.current!) ?? "discard";
        // "keep": the edit stays pending on top of the current row and is
        // pushed again on the next sync, so it goes through. The user saw
        // the conflict and chose; that is the only way a device overrides.
        if (choice === "discard") e.pending = unsent(e.pending, sent.values);
        break;
      }
      case "rejected":
        this.hooks.onRejected?.(e.table, e.key, r.reason ?? "", r.detail);
        e.pending = unsent(e.pending, sent.values);
        if (!e.server && !e.pending) this.rows.delete(id);
        break;
      case "gone":
        this.rows.delete(id);
        break;
    }
    // Edits made while the push was in flight sit on top of the row the
    // server now holds, so that becomes their base.
    e.base = e.pending ? e.server : undefined;
  }

  // ---- HTTP -----------------------------------------------------------------

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(this.baseUrl + path, {
      method,
      headers: {
        Authorization: `Bearer ${await this.hooks.token()}`,
        "Since-Device": this.deviceId,
        ...(body ? { "Content-Type": "application/json" } : {}),
      },
      body: body ? JSON.stringify(body) : undefined,
    });
    if (res.ok) return parseExact(await res.text()) as T;

    const err = (await res.json().catch(() => ({}))) as { error?: string };
    if (res.status === 409) {
      // The cursor expired or the server's journal was replaced. Start
      // over: the next pull is a bootstrap. Rows with pending edits keep
      // them and their base, and are pushed after the bootstrap.
      this.cursor = "";
      for (const [id, e] of this.rows) {
        if (!e.pending) this.rows.delete(id);
      }
    }
    const retry = Number(res.headers.get("Retry-After") ?? "") || undefined;
    throw new HttpError(res.status, err.error ?? res.statusText, retry);
  }
}

// parseExact is JSON.parse that keeps every digit: a number a double
// cannot hold exactly (a bigint past 2^53, a numeric with many digits) is
// kept as its source text. Pushed back, the server reads the string as the
// same number, so values and prev round-trip exactly. Needs a runtime with
// JSON.parse source text access (Node 22, current browsers).
function parseExact(text: string): unknown {
  return JSON.parse(text, function (this: unknown, _key: string, value: unknown, ctx?: { source?: string }) {
    if (typeof value === "number" && ctx?.source !== undefined && String(value) !== ctx.source) {
      return ctx.source;
    }
    return value;
  } as (this: unknown, key: string, value: unknown) => unknown);
}

function rowId(table: string, key: Key): string {
  return table + "/" + Object.values(key)[0].toLowerCase();
}

function toPush(e: Entry): PushChange {
  const change: PushChange = { table: e.table, key: e.key, values: { ...e.pending } };
  if (e.base) {
    change.base = e.base.version;
    change.prev = {};
    for (const col of Object.keys(change.values)) change.prev[col] = e.base.values[col];
  }
  return change;
}

// Pending columns the user changed again while the push was in flight stay
// pending; the rest were settled by the push.
function unsent(pending: Values | undefined, sent: Values): Values | undefined {
  if (!pending) return undefined;
  const left: Values = {};
  for (const [col, v] of Object.entries(pending)) {
    if (!(col in sent) || sent[col] !== v) left[col] = v;
  }
  return Object.keys(left).length ? left : undefined;
}
