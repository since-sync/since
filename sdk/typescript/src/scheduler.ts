// The scheduler: the layer that decides when to sync (design section 4.4).
// The core (cycle.ts) has no timer and no network listener, so recorded
// fixtures replay it exactly; this layer wraps it and is on by default.
//
// It starts a cycle on construction, when the network comes back, when the
// app returns to the foreground, after notifyChanged (debounced), and on an
// interval tick. An interval tick sends one small check request and runs a
// full cycle only when the check finds changes (or a push is owed). One
// cycle runs at a time; a trigger during a cycle queues one more. No trigger
// sends before the core's "not before" time.

import { Client } from "./cycle.js";
import {
  EventApplyFailed,
  EventAuthFailed,
  EventConnectivityChanged,
  EventError,
  EventOffline,
  EventSyncFinished,
  EventSyncSkipped,
  EventSyncStarted,
  EventTierRefused,
  realClock,
  type Clock,
  type Host,
  type Options,
  type SkipReason,
  type SyncEvent,
  type Trigger,
} from "./host.js";
import type { ConnectivityState, ConnectivityWatcher } from "./connectivity/watcher.js";
import { driverFor, type SqlDriver, type SqliteHandle } from "./sqlite/driver.js";
import { SqliteHost } from "./sqlite/host.js";

// Timer functions; tests pass fake ones. Waits are in milliseconds.
export interface Timers {
  setTimeout(fn: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}

const realTimers: Timers = {
  setTimeout: (fn, ms) => globalThis.setTimeout(fn, ms),
  clearTimeout: (h) => globalThis.clearTimeout(h as ReturnType<typeof globalThis.setTimeout>),
};

export interface SchedulerOptions {
  // Sync on its own; default true. With false, nothing runs until the app
  // calls syncOnce, and notifyChanged does nothing.
  autoSync?: boolean;
  // Seconds between interval checks while online and in the foreground;
  // default 10.
  intervalSeconds?: number;
  // How long notifyChanged waits for more edits before pushing; default 2000.
  debounceMillis?: number;
  // Sync on a metered network too; default false.
  syncOnMetered?: boolean;
  // Start cycles on low battery too; default false.
  syncOnLowBattery?: boolean;
  // Tells the scheduler about the network and the foreground. Without one
  // the device counts as always online, unmetered and in the foreground.
  connectivity?: ConnectivityWatcher;
  // Returns true when the battery is below the platform's low threshold.
  // Without it the battery is never counted as low.
  battery?: () => boolean | Promise<boolean>;
  // Default: the platform's setTimeout and clearTimeout.
  timers?: Timers;
}

// Where the SQLite host keeps its tables: the app's open handle (db), or a
// file the SDK opens and owns (sqlite).
export interface SqliteOptions {
  // An open better-sqlite3, expo-sqlite or op-sqlite handle, or a SqlDriver.
  // The SDK creates its tables and triggers on it and shares it with the
  // app's own tools.
  db?: SqliteHandle;
  // A file the SDK opens. open returns the handle; on Node it defaults to
  // better-sqlite3. The handle is closed by stop.
  sqlite?: { path: string; open?: (path: string) => SqliteHandle };
  // The table dependency order, parents first (see SqliteHostOptions).
  tables?: string[];
  // The bearer token (refresh true after a 401: return a new one). Needed
  // with the SQLite host unless host.token is given.
  token?: (refresh: boolean, signal: AbortSignal) => string | Promise<string>;
  // Receives every event, unless host.event is given.
  onEvent?: (e: SyncEvent) => void;
}

// With db or sqlite set, the SQLite host is used and every hook in host is
// an optional override. Without them, host must give all six hooks.
export type SinceClientOptions = Omit<Options, "host"> & SchedulerOptions & SqliteOptions & { host?: Partial<Host> };

// openOnNode opens a file with better-sqlite3, found from the working
// directory, without a static import (which would break React Native
// bundles).
function openOnNode(path: string): SqliteHandle {
  const proc = (globalThis as { process?: { cwd(): string; getBuiltinModule?: (m: string) => unknown } }).process;
  const mod = proc?.getBuiltinModule?.("module") as { createRequire(p: string): (id: string) => unknown } | undefined;
  if (!proc || !mod) throw new Error("since: sqlite.open is required outside Node");
  const Database = mod.createRequire(proc.cwd() + "/")("better-sqlite3") as new (p: string) => SqliteHandle;
  return new Database(path);
}

// A failure that ended the last cycle.
export interface LastError {
  // The event kind that reported it (auth-failed, apply-failed, offline,
  // tier-refused, error), or "error" for a failure no event reported.
  kind: string;
  detail?: string;
  error?: unknown;
}

// What the scheduler still has to run.
interface Want {
  trigger: Trigger;
  // A full cycle (push and pull); false for an interval check.
  full: boolean;
}

// SinceClient is the sync client an app uses: the core plus the scheduler.
export class SinceClient {
  // The core, for an app that needs it directly.
  readonly core: Client;
  // The SQLite host when one is used.
  readonly sqliteHost: SqliteHost | undefined;
  // Resolves when the SQLite tables are ready and checked; rejects with the
  // reason (an adopt-mode refusal names the table and what does not match).
  // Resolves at once without the SQLite host.
  readonly ready: Promise<void>;

  private readonly appEvent: (e: SyncEvent) => void;
  private readonly driver: SqlDriver | undefined;
  private readonly ownsDriver: boolean;
  private readonly clock: Clock;
  private readonly timers: Timers;
  private readonly autoSync: boolean;
  private readonly intervalMs: number;
  private readonly debounceMs: number;
  private readonly syncOnMetered: boolean;
  private readonly syncOnLowBattery: boolean;
  private readonly battery: (() => boolean | Promise<boolean>) | undefined;

  private onlineValue = true;
  private metered = false;
  private foreground = true;
  private stopped = false;

  // A cycle (or check) the scheduler is running, or a gate being checked.
  private busy = false;
  // Cycles running now, from the scheduler or syncOnce.
  private active = 0;
  private want: Want | undefined;
  // A push the scheduler could not run yet (offline, metered, low battery,
  // or a failed cycle). The next cycle of any trigger is a full one. Only
  // this flag is kept: the rows wait in the app's database, and losing the
  // flag on a restart is harmless because the first cycle pushes anyway.
  private owedPush = false;
  private lastErrorValue: LastError | null = null;
  // The failure reported by an event during the running cycle.
  private cycleFailure: LastError | null = null;

  private intervalTimer: unknown;
  private debounceTimer: unknown;
  private notBeforeTimer: unknown;
  private cycleCtl: AbortController | undefined;
  private readonly unsubscribe: (() => void)[] = [];

  constructor(options: SinceClientOptions) {
    if (!options.baseUrl) throw new Error("client: baseUrl is required");
    const o = options.host ?? {};
    let base: Host;
    if (options.db !== undefined || options.sqlite !== undefined) {
      this.ownsDriver = options.db === undefined;
      const handle = options.db ?? (options.sqlite!.open ?? openOnNode)(options.sqlite!.path);
      this.driver = driverFor(handle);
      const sq = new SqliteHost(this.driver, { tables: options.tables, owned: this.ownsDriver });
      sq.emit = (e) => this.emit(e);
      this.sqliteHost = sq;
      this.ready = sq.ready;
      const tok = options.token;
      base = {
        token: async (s, r) => {
          if (!tok) throw new Error("client: token is required with the SQLite host");
          return tok(r, s);
        },
        load: (s) => sq.load(s),
        apply: (s, b) => sq.apply(s, b),
        pending: (s, a, m) => sq.pending(s, a, m),
        settle: (s, out, n) => sq.settle(s, out, n),
        event: options.onEvent ?? (() => {}),
      };
      if (!tok && !o.token) throw new Error("client: token (or host.token) is required");
    } else {
      this.ownsDriver = false;
      this.ready = Promise.resolve();
      for (const k of ["token", "load", "apply", "pending", "settle", "event"] as const) {
        if (typeof o[k] !== "function") throw new Error(`client: give db or sqlite for the SQLite host, or every hook; host.${k} is missing`);
      }
      base = o as Host;
    }
    // Hooks the app gave win; they are called on the app's object, which may
    // be a class instance.
    const pick = <K extends keyof Host>(k: K): Host[K] => {
      const f = o[k];
      return (typeof f === "function" ? (f as (...a: unknown[]) => unknown).bind(o) : base[k]) as Host[K];
    };
    const h: Host = {
      token: pick("token"),
      load: pick("load"),
      apply: pick("apply"),
      pending: pick("pending"),
      settle: pick("settle"),
      event: pick("event"),
    };
    this.appEvent = (e) => h.event(e);
    this.clock = options.clock ?? realClock;
    this.timers = options.timers ?? realTimers;
    this.autoSync = options.autoSync ?? true;
    this.intervalMs = (options.intervalSeconds !== undefined && options.intervalSeconds > 0 ? options.intervalSeconds : 10) * 1000;
    this.debounceMs = options.debounceMillis !== undefined && options.debounceMillis >= 0 ? options.debounceMillis : 2000;
    this.syncOnMetered = options.syncOnMetered ?? false;
    this.syncOnLowBattery = options.syncOnLowBattery ?? false;
    this.battery = options.battery;

    // The core talks to the app's hooks through this host, so every event
    // passes through emit.
    const host: Host = {
      token: (s, r) => h.token(s, r),
      load: (s) => h.load(s),
      apply: (s, b) => h.apply(s, b),
      pending: (s, a, m) => h.pending(s, a, m),
      settle: (s, o, n) => h.settle(s, o, n),
      event: (e) => this.emit(e),
    };
    this.core = new Client({ ...options, host, clock: this.clock });

    const w = options.connectivity;
    if (w !== undefined) {
      this.unsubscribe.push(w.subscribe((s) => this.onConnectivity(s)));
      if (w.subscribeForeground) {
        this.unsubscribe.push(w.subscribeForeground((fg) => this.onForeground(fg)));
      }
    }
    // A change hook on the edit counter (written only by the capture
    // triggers) stands in for notifyChanged where the driver has one.
    if (this.driver?.watch) this.unsubscribe.push(this.driver.watch("since_counter", () => this.notifyChanged()));
    this.request("start", true);
  }

  // The raw SQLite handle (better-sqlite3 Database, expo-sqlite
  // SQLiteDatabase or op-sqlite DB) when the SQLite host is used.
  get db(): unknown {
    return this.driver?.raw;
  }

  // Whether the last pass caught up.
  get synced(): boolean {
    return this.core.synced;
  }

  // First-sync progress while a cycle runs and the server gave a page count;
  // null otherwise.
  get progress(): { page: number; totalPages: number } | null {
    const p = this.core.progress;
    if (this.active === 0 || p.pagesTotal === 0) return null;
    return { page: p.pagesDone, totalPages: p.pagesTotal };
  }

  // Whether the connectivity watcher last reported the device online.
  get online(): boolean {
    return this.onlineValue;
  }

  // What ended the last cycle in failure; null after a cycle that succeeded.
  get lastError(): LastError | null {
    return this.lastErrorValue;
  }

  // Passes that fell back at the staging limit.
  get stagingOverflows(): number {
    return this.core.stagingOverflows;
  }

  // Call this after saving local edits. It returns at once and never
  // throws. The push runs after debounceMillis with no further call; if it
  // cannot run then (offline, metered, low battery, a cycle running), the
  // push is owed and runs with the next cycle.
  notifyChanged(): void {
    try {
      if (this.stopped || !this.autoSync) return;
      if (this.debounceTimer !== undefined) this.timers.clearTimeout(this.debounceTimer);
      this.debounceTimer = this.timers.setTimeout(() => {
        this.debounceTimer = undefined;
        this.request("changed", true);
      }, this.debounceMs);
    } catch {
      // A failure here must not reach the app's edit path; owe the push.
      this.owedPush = true;
    }
  }

  // Runs one full cycle now, for the app's background task (WorkManager,
  // BGTaskScheduler) or for an app with autoSync off. signal is the task's
  // deadline: aborting it stops the cycle at the next request or hook
  // boundary. It skips when offline, waits for the core's "not before" time,
  // and rejects when the cycle fails or is aborted.
  async syncOnce(signal: AbortSignal = new AbortController().signal): Promise<void> {
    if (this.stopped) return;
    if (!this.onlineValue) {
      this.emit({ kind: EventSyncSkipped, trigger: "background", reason: "offline" });
      return;
    }
    await this.runCycle("background", true, signal);
  }

  // Stops every timer and watcher and aborts the scheduler's running cycle.
  // The client does nothing after this.
  stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    for (const t of [this.intervalTimer, this.debounceTimer, this.notBeforeTimer]) {
      if (t !== undefined) this.timers.clearTimeout(t);
    }
    this.intervalTimer = this.debounceTimer = this.notBeforeTimer = undefined;
    for (const off of this.unsubscribe.splice(0)) off();
    this.want = undefined;
    this.cycleCtl?.abort(new Error("sync client stopped"));
    // A database the SDK opened is closed once the cycle has let go of it.
    if (this.ownsDriver && this.driver) {
      const d = this.driver;
      const close = (): void => {
        if (this.active > 0) {
          this.timers.setTimeout(close, 10);
          return;
        }
        try {
          d.close();
        } catch {
          // Closing twice or after a failure is harmless.
        }
      };
      close();
    }
  }

  // ---- triggers ---------------------------------------------------------

  private usable(): boolean {
    return this.onlineValue && (!this.metered || this.syncOnMetered);
  }

  private onConnectivity(s: ConnectivityState): void {
    if (this.stopped) return;
    const metered = s.metered === true;
    if (s.online === this.onlineValue && metered === this.metered) return;
    const wasUsable = this.usable();
    this.onlineValue = s.online;
    this.metered = metered;
    this.emit({ kind: EventConnectivityChanged, online: s.online, metered });
    if (!s.online) {
      // A cycle on a dead network would sit in retries; stop it now. It
      // resumes from where it stopped when the network comes back.
      this.cycleCtl?.abort(new Error("offline"));
      this.clearInterval();
      return;
    }
    if (!wasUsable && this.usable()) this.request("connectivity", true);
    else this.armInterval();
  }

  private onForeground(fg: boolean): void {
    if (this.stopped) return;
    const was = this.foreground;
    this.foreground = fg;
    if (!fg) {
      this.clearInterval();
      return;
    }
    if (!was) this.request("foreground", true);
    else this.armInterval();
  }

  // Asks for a cycle. Requests made while one is busy merge into one queued
  // want; a full request wins over an interval check.
  private request(trigger: Trigger, full: boolean): void {
    if (this.stopped || !this.autoSync) return;
    const w = this.want;
    if (w === undefined) this.want = { trigger, full };
    else if (full && !w.full) this.want = { trigger, full: true };
    void this.pump();
  }

  // Runs wants one at a time until none is left.
  private async pump(): Promise<void> {
    while (!this.busy && !this.stopped && this.want !== undefined) {
      this.busy = true;
      try {
        const w = this.want;
        const reason = await this.blocked();
        if (this.stopped) return;
        if (reason !== undefined) {
          this.want = undefined;
          if (w.full) this.owedPush = true;
          this.emit({ kind: EventSyncSkipped, trigger: w.trigger, reason });
        } else {
          const nb = this.core.notBefore;
          const now = this.clock.now();
          if (nb > now) {
            // Keep the want and try again at that time.
            this.emit({ kind: EventSyncSkipped, trigger: w.trigger, reason: "not-before", retryAt: nb });
            this.armNotBefore(nb - now);
            return;
          }
          this.want = undefined;
          const full = w.full || this.owedPush;
          this.owedPush = false;
          const ctl = new AbortController();
          this.cycleCtl = ctl;
          try {
            await this.runCycle(w.trigger, full, ctl.signal);
          } catch {
            // Reported through events and lastError; owe the push.
            if (full) this.owedPush = true;
          } finally {
            if (this.cycleCtl === ctl) this.cycleCtl = undefined;
          }
        }
      } finally {
        this.busy = false;
        this.armInterval();
      }
    }
  }

  // Why a cycle may not start now, or undefined when it may.
  private async blocked(): Promise<SkipReason | undefined> {
    if (!this.onlineValue) return "offline";
    if (this.metered && !this.syncOnMetered) return "metered";
    if (!this.syncOnLowBattery && this.battery !== undefined) {
      let low = false;
      try {
        low = await this.battery();
      } catch {
        // A battery reading that fails does not stop syncing.
      }
      if (low) return "low-battery";
    }
    return undefined;
  }

  // One cycle with its started and finished events. An interval check runs
  // a full cycle only when the check finds changes.
  private async runCycle(trigger: Trigger, full: boolean, signal: AbortSignal): Promise<void> {
    this.active++;
    this.cycleFailure = null;
    this.emit({ kind: EventSyncStarted, trigger });
    try {
      let checkOnly = false;
      if (!full) checkOnly = !(await this.core.check(signal));
      if (!checkOnly) await this.core.sync(signal);
      if (full) this.owedPush = false;
      this.lastErrorValue = null;
      this.emit({ kind: EventSyncFinished, trigger, checkOnly });
    } catch (e) {
      this.lastErrorValue = this.cycleFailure ?? { kind: EventError, detail: e instanceof Error ? e.message : String(e), error: e };
      if (!this.stopped) this.emit({ kind: EventSyncFinished, trigger, checkOnly: false, error: e });
      throw e;
    } finally {
      this.active--;
    }
  }

  // ---- timers -----------------------------------------------------------

  private clearInterval(): void {
    if (this.intervalTimer !== undefined) this.timers.clearTimeout(this.intervalTimer);
    this.intervalTimer = undefined;
  }

  // Starts the interval afresh, counted from now, while online and in the
  // foreground.
  private armInterval(): void {
    this.clearInterval();
    if (this.stopped || !this.autoSync || !this.onlineValue || !this.foreground) return;
    this.intervalTimer = this.timers.setTimeout(() => {
      this.intervalTimer = undefined;
      this.request("interval", false);
    }, this.intervalMs);
  }

  private armNotBefore(ms: number): void {
    if (this.notBeforeTimer !== undefined) this.timers.clearTimeout(this.notBeforeTimer);
    this.notBeforeTimer = this.timers.setTimeout(() => {
      this.notBeforeTimer = undefined;
      void this.pump();
    }, ms);
  }

  // ---- events -----------------------------------------------------------

  // Every event, the core's and the scheduler's, passes through here on its
  // way to the app, so a failure that ends a cycle is kept for lastError.
  private emit(e: SyncEvent): void {
    switch (e.kind) {
      case EventAuthFailed:
      case EventTierRefused:
        this.cycleFailure = { kind: e.kind, detail: e.detail };
        break;
      case EventApplyFailed:
      case EventError:
        this.cycleFailure = { kind: e.kind, detail: e.detail, error: e.error };
        break;
      case EventOffline:
        this.cycleFailure = { kind: e.kind, error: e.error };
        break;
    }
    this.appEvent(e);
  }
}
