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
  // True when the page ends inside a group (one source transaction's
  // changes, such as a parent moved with all its children). Absent from
  // servers before protocol 3.
  openGroup?: boolean;
  changes: PulledChange[];
}

export interface Options {
  // The most changes kept in staging while a group is open. A group past
  // it fails the pull with StagingLimitError. Default 5,000,000.
  stagingLimit?: number;
}

// The wire protocol this client speaks, sent as Since-Protocol.
export const PROTOCOL = 3;

export const DEFAULT_STAGING_LIMIT = 5_000_000;

// A pushed change is the row whole, as the device holds it.
export interface PushChange {
  table: string;
  key: Key;
  values: Values;
}

export interface PushResult {
  table: string;
  key: Key;
  status: "applied" | "conflict" | "rejected" | "gone";
  version?: string;
  row?: Values;
  current?: Values;
  reason?: string;
  detail?: string;
  missed?: number[];
}

// What the device keeps for one row.
//   server: the row as the server last sent it. Pulls keep it current.
//   local:  the row as edited on the device and not yet acknowledged.
//           Push sends it whole.
// The row the app shows is local if there is one, otherwise server.
interface Entry {
  table: string;
  key: Key;
  server?: Values;
  version?: string;
  local?: Values;
}

// A push request as built, kept until its response arrives.
interface InFlight {
  batch: Entry[];
  body: { cursor: string; changes: PushChange[] };
}

export interface Hooks {
  // Fresh token for each request. Return a cached one until it nears expiry.
  token(): Promise<string>;
  // The database's row was kept and is now the local copy. `mine` is what
  // the device had; show it to the user or send it again as a new edit.
  onConflict?(table: string, key: Key, mine: Values, current: Values): void;
  // The change can never apply as sent. The device's values are dropped.
  onRejected?(table: string, key: Key, reason: string, detail?: string): void;
}

// A group was larger than the staging limit. Nothing of it was applied;
// raise Options.stagingLimit (and make room on disk) and pull again.
export class StagingLimitError extends Error {
  readonly limit: number;

  constructor(limit: number) {
    super(`since: a group of changes is larger than the staging limit of ${limit}; raise stagingLimit and pull again`);
    this.limit = limit;
  }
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
  // The cursor stored with the rows: always at a group boundary.
  private cursor = "";
  private rows = new Map<string, Entry>();
  // Pages of a group not complete yet, and the cursor to pull the rest
  // with. Never shown by list(). With SQLite, a staging table emptied
  // when the app starts.
  private staging: PulledChange[] = [];
  private stagedCursor = "";
  private readonly stagingLimit: number;
  private inflight?: InFlight;
  private readonly baseUrl: string;
  private readonly deviceId: string;
  private readonly hooks: Hooks;
  private readonly timestamps: Record<string, string>;

  // deviceId: a random id the app generates on first launch and keeps.
  // It only labels this device in the server's logs and alerts.
  // timestamps: for each `latest` table, its timestamp column, which every
  // local write sets (see stamp).
  constructor(baseUrl: string, deviceId: string, hooks: Hooks, timestamps: Record<string, string> = {}, options: Options = {}) {
    this.stagingLimit = options.stagingLimit ?? DEFAULT_STAGING_LIMIT;
    this.baseUrl = baseUrl;
    this.deviceId = deviceId;
    this.hooks = hooks;
    this.timestamps = timestamps;
  }

  // ---- what the app calls -------------------------------------------------

  // Every row of a table as the app should show it.
  list(table: string): Values[] {
    const out: Values[] = [];
    for (const e of this.rows.values()) {
      const row = e.local ?? e.server;
      if (e.table === table && row) out.push({ ...row });
    }
    return out;
  }

  // Create a row. The device mints the key; it is the row's identity forever.
  create(table: string, keyColumn: string, values: Values): string {
    const id = crypto.randomUUID();
    const key = { [keyColumn]: id };
    this.rows.set(rowId(table, key), { table, key, local: this.stamp(table, { ...values, [keyColumn]: id }) });
    return id;
  }

  // Edit a row. The whole row is kept and will be pushed whole.
  edit(table: string, key: Key, values: Values): void {
    const e = this.rows.get(rowId(table, key));
    if (!e) throw new Error(`no such row ${rowId(table, key)}`);
    e.local = this.stamp(table, { ...(e.local ?? e.server), ...values });
  }

  // One full round: pull everything waiting, push local edits, pull again
  // so the device sees what its push produced.
  async sync(): Promise<void> {
    await this.pullAll();
    if (await this.pushAll()) await this.pullAll();
  }

  // The one place that sets the timestamp column, on every local write.
  // Since compares it and never sets it.
  private stamp(table: string, row: Values): Values {
    const col = this.timestamps[table];
    if (col) row[col] = new Date().toISOString();
    return row;
  }

  // ---- pull -----------------------------------------------------------------

  async pullAll(limit = 500): Promise<void> {
    // Staging left by an interrupted pull is discarded, as at a restart:
    // the group is pulled again from the stored cursor.
    this.discardStaging();
    if (this.cursor !== "") {
      const check = await this.request<{ hasChanges: boolean }>("GET", `/sync/check?cursor=${encodeURIComponent(this.cursor)}`);
      if (!check.hasChanges) return;
    }
    for (;;) {
      const page = await this.request<PullPage>("GET", `/sync/pull?cursor=${encodeURIComponent(this.stagedCursor)}&limit=${limit}`);
      this.applyPage(page);
      if (!page.more) return;
    }
  }

  private discardStaging(): void {
    this.staging = [];
    this.stagedCursor = this.cursor;
  }

  // A page that ends inside a group goes to staging. The page that closes
  // the group is applied together with staging, and the cursor stored
  // with them. With SQLite this is one transaction with foreign keys
  // deferred: if the app dies halfway, neither the rows nor the cursor
  // moved, and the group is pulled again. A local edit not yet
  // acknowledged stays; the push decides it.
  private applyPage(page: PullPage): void {
    if (page.openGroup) {
      if (this.staging.length + page.changes.length > this.stagingLimit) {
        this.discardStaging();
        throw new StagingLimitError(this.stagingLimit);
      }
      this.staging.push(...page.changes);
      this.stagedCursor = page.cursor;
      return;
    }
    for (const c of [...this.staging, ...page.changes]) {
      const id = rowId(c.table, c.key);
      if (c.op === "delete") {
        this.rows.delete(id);
        continue;
      }
      const e = this.rows.get(id) ?? { table: c.table, key: c.key };
      e.server = c.row!;
      e.version = c.version;
      this.rows.set(id, e);
    }
    this.cursor = page.cursor;
    this.discardStaging();
  }

  // ---- push -----------------------------------------------------------------

  // Returns whether anything was pushed.
  async pushAll(): Promise<boolean> {
    // A push whose response never arrived goes out again exactly as it
    // was sent. Edits made since wait for the next request.
    let pushed = false;
    if (this.inflight) {
      await this.send(this.inflight);
      pushed = true;
    }
    const outbox = [...this.rows.values()].filter((e) => e.local);
    for (let i = 0; i < outbox.length; i += PUSH_LIMIT) {
      const batch = outbox.slice(i, i + PUSH_LIMIT);
      const changes = batch.map((e) => ({ table: e.table, key: e.key, values: e.local! }));
      await this.send({ batch, body: { cursor: this.cursor, changes } });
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
    // An edit made while the push was in flight replaced e.local; it stays
    // local and goes in the next push.
    const editedSince = e.local !== sent.values;
    switch (r.status) {
      case "applied":
        // The row as the server now holds it, every synced column.
        e.server = r.row!;
        e.version = r.version;
        if (!editedSince) e.local = undefined;
        break;
      case "conflict":
        // The database's row was kept. It replaces the local copy.
        e.server = r.current!;
        e.version = r.version;
        if (!editedSince) e.local = undefined;
        this.hooks.onConflict?.(e.table, e.key, sent.values, r.current!);
        break;
      case "rejected":
        this.hooks.onRejected?.(e.table, e.key, r.reason ?? "", r.detail);
        if (!editedSince) e.local = undefined;
        if (!e.server && !e.local) this.rows.delete(id);
        break;
      case "gone":
        this.rows.delete(id);
        break;
    }
  }

  // ---- HTTP -----------------------------------------------------------------

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(this.baseUrl + path, {
      method,
      headers: {
        Authorization: `Bearer ${await this.hooks.token()}`,
        "Since-Device": this.deviceId,
        "Since-Protocol": String(PROTOCOL),
        ...(body ? { "Content-Type": "application/json" } : {}),
      },
      body: body ? JSON.stringify(body) : undefined,
    });
    if (res.ok) return parseExact(await res.text()) as T;

    const err = (await res.json().catch(() => ({}))) as { error?: string };
    if (res.status === 409) {
      // The cursor expired or the server's journal was replaced. Start
      // over: the next pull is a bootstrap. Rows with local edits keep
      // them, and are pushed after the bootstrap.
      this.cursor = "";
      this.discardStaging();
      for (const [id, e] of this.rows) {
        if (!e.local) this.rows.delete(id);
      }
    }
    const retry = Number(res.headers.get("Retry-After") ?? "") || undefined;
    throw new HttpError(res.status, err.error ?? res.statusText, retry);
  }
}

// parseExact is JSON.parse that keeps every digit: a number a double
// cannot hold exactly (a bigint past 2^53, a numeric with many digits) is
// kept as its source text. Pushed back, the server reads the string as the
// same number, so a rounded value never overwrites the exact one. Needs a
// runtime with JSON.parse source text access (Node 22, current browsers).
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
