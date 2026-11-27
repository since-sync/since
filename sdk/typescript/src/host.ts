// The sync client core speaks the wire protocol and drives the order of
// operations, and keeps no storage of its own. Everything it needs from
// storage it gets through the Host hooks. This file is the TypeScript form of
// internal/client/host.go; the two must say the same thing.

import type { Recorder } from "./retry.js";

// A column value exactly as it came off the wire. A number whose text a
// double does not give back unchanged arrives as a JSON.rawJSON value (or as
// its source text where the platform has no JSON.rawJSON); see parseExact in
// transport.ts.
// The core never reads or changes a value, so a row pulled and pushed back
// unchanged writes nothing.
export type Value = unknown;

// A row: column name to its value.
export type Row = Record<string, Value>;

// A primary key: key column to its canonical value.
export type Key = Record<string, string>;

// Host is what an app implements so the core can read and write its storage.
// Hooks are never called concurrently. Each one that does work receives the
// cycle's AbortSignal, which plays the part of the Go context.
export interface Host {
  // Returns a bearer token. With refresh true (after a 401) it must return a
  // new one.
  token(signal: AbortSignal, refresh: boolean): Promise<string>;
  // Returns the stored state, read at the start of every cycle.
  load(signal: AbortSignal): Promise<State>;
  // Runs one batch against the host's storage in one transaction. It returns
  // pending rows dropped because a parent was deleted.
  apply(signal: AbortSignal, batch: Batch): Promise<Local[]>;
  // Returns at most max pending rows following the resume point after.
  pending(signal: AbortSignal, after: string, max: number): Promise<PendingPage>;
  // Records one push response, in the order the rows were sent.
  settle(signal: AbortSignal, outcomes: Outcome[], next: string): Promise<void>;
  // Reports something that happened. It must return quickly and must not
  // call sync.
  event(e: SyncEvent): void;
}

// State is what the host has stored.
export interface State {
  // As stored by the last commit; "" for none.
  cursor: string;
  // Set by begin-resync, cleared by the sweep.
  resyncing: boolean;
  // The cursor stored with staging by the last stage batch, so a restart can
  // continue a pass from it. "" when staging is empty or the host does not
  // keep it; the core then discards staging and resumes from cursor.
  staged: string;
  // The number of entries held in staging, so the staging limit still counts
  // them after a restart. Read only when staged is set.
  stagedCount: number;
}

// A pulled change, as the server sent it.
export interface Change {
  table: string;
  key: Key;
  op: "upsert" | "delete";
  // Upserts only; opaque.
  version?: string;
  // Upserts only; every synced column.
  row?: Row;
}

// Batch kinds.
export const KindDiscard = "discard";
export const KindStage = "stage";
export const KindCommit = "commit";
export const KindBeginResync = "begin-resync";
export type BatchKind =
  | typeof KindDiscard
  | typeof KindStage
  | typeof KindCommit
  | typeof KindBeginResync;

// One call to apply.
export interface Batch {
  kind: BatchKind;
  // Stage and commit; in server order.
  changes: Change[];
  // On commit, the cursor to store. On stage, the staged cursor (the page's
  // cursor), stored with the staging in the same transaction so a restart
  // continues from it.
  cursor: string;
  // Commit: apply staged entries first.
  staged: boolean;
  // Commit: the resync download is complete.
  sweep: boolean;
}

// One pending row.
export interface Local {
  table: string;
  key: Key;
  // The row whole, as stored.
  values: Row;
  // Last received; "" for a row never acknowledged.
  version: string;
  // The host's edit marker for this row.
  rev: string;
}

// One answer of pending.
export interface PendingPage {
  rows: Local[];
  // The host's resume point after the last row; "" when rows is empty.
  next: string;
}

// Push statuses.
export const StatusApplied = "applied";
export const StatusConflict = "conflict";
export const StatusRejected = "rejected";
export const StatusGone = "gone";
export type PushStatus =
  | typeof StatusApplied
  | typeof StatusConflict
  | typeof StatusRejected
  | typeof StatusGone;

// The server's decision for one pushed row.
export interface Outcome {
  sent: Local;
  status: PushStatus;
  // Applied, conflict.
  version: string;
  // Applied: the row as stored; conflict: the current row.
  row?: Row;
  // Rejected.
  reason: string;
  // Rejected.
  detail: string;
}

// Event kinds.
export const EventSyncState = "sync-state";
export const EventProgress = "progress";
export const EventResyncRequired = "resync-required";
export const EventStagingOverflow = "staging-overflow";
export const EventConflict = "conflict";
export const EventRejected = "rejected";
export const EventGone = "gone";
export const EventAuthFailed = "auth-failed";
export const EventPushRefused = "push-refused";
export const EventPushTooLarge = "push-too-large";
export const EventApplyFailed = "apply-failed";
export const EventTierRefused = "tier-refused";
export const EventOffline = "offline";
export const EventError = "error";
// Scheduler events (scheduler.ts). The core never emits these; they have no
// counterpart in the Go core, which has no scheduler.
export const EventSyncStarted = "sync-started";
export const EventSyncFinished = "sync-finished";
export const EventSyncSkipped = "sync-skipped";
export const EventConnectivityChanged = "connectivity-changed";
// Emitted by the SQLite host (sqlite/host.ts) after it commits rows from a
// pull or a push result, so live queries can rerun.
export const EventTablesChanged = "tables-changed";
// What made the scheduler start a cycle.
export type Trigger = "start" | "connectivity" | "foreground" | "changed" | "interval" | "background";

// Why the scheduler did not start a cycle.
export type SkipReason = "offline" | "metered" | "low-battery" | "not-before";

// What the core and the scheduler report to the host: one type per kind, so
// a switch over kind gives each branch its own fields. Fields that mean the
// same thing share a name across kinds: row, reason, detail, error, page and
// totalPages. (Named SyncEvent so it does not clash with the DOM Event type.)
export type SyncEvent =
  | SyncStateEvent
  | ProgressEvent
  | ResyncRequiredEvent
  | StagingOverflowEvent
  | ConflictEvent
  | RejectedEvent
  | GoneEvent
  | AuthFailedEvent
  | PushRefusedEvent
  | PushTooLargeEvent
  | ApplyFailedEvent
  | TierRefusedEvent
  | OfflineEvent
  | ErrorEvent
  | SyncStartedEvent
  | SyncFinishedEvent
  | SyncSkippedEvent
  | ConnectivityChangedEvent
  | TablesChangedEvent;

export type EventKind = SyncEvent["kind"];

// Whether the last pass caught up changed.
export interface SyncStateEvent {
  kind: typeof EventSyncState;
  synced: boolean;
}

// One more pull page done. totalPages is 0 when unknown; capped means the
// server stopped counting, so the total is a lower bound.
export interface ProgressEvent {
  kind: typeof EventProgress;
  page: number;
  totalPages: number;
  capped: boolean;
}

// The server answered 409; the core runs the resync flow.
export interface ResyncRequiredEvent {
  kind: typeof EventResyncRequired;
  reason: string;
  detail: string;
}

// A pass fell back at the staging limit.
export interface StagingOverflowEvent {
  kind: typeof EventStagingOverflow;
  stagingOverflows: number;
}

// The server kept its own row; row is the one that was sent.
export interface ConflictEvent {
  kind: typeof EventConflict;
  row: Local;
  outcome: Outcome;
}

// The server refused a row, or a pull deleted the parent of a pending row
// (reason "parent-deleted", with no outcome).
export interface RejectedEvent {
  kind: typeof EventRejected;
  row: Local;
  reason: string;
  detail: string;
  outcome?: Outcome;
}

// The row no longer exists on the server.
export interface GoneEvent {
  kind: typeof EventGone;
  row: Local;
  outcome: Outcome;
}

// A refreshed token was refused too.
export interface AuthFailedEvent {
  kind: typeof EventAuthFailed;
  detail: string;
}

// The server refused the push (403); the cycle went on to pull.
export interface PushRefusedEvent {
  kind: typeof EventPushRefused;
  detail: string;
}

// One row is over the push size limit and was left out.
export interface PushTooLargeEvent {
  kind: typeof EventPushTooLarge;
  row: Local;
}

// The apply or settle hook kept failing; batch is set for apply.
export interface ApplyFailedEvent {
  kind: typeof EventApplyFailed;
  detail: string;
  error: unknown;
  batch?: Batch;
}

// Refused as a replicating child of a replicating parent.
export interface TierRefusedEvent {
  kind: typeof EventTierRefused;
  detail: string;
}

// Ten minutes passed in a cycle with no successful request.
export interface OfflineEvent {
  kind: typeof EventOffline;
  error: unknown;
}

// Any other final failure.
export interface ErrorEvent {
  kind: typeof EventError;
  detail: string;
  error: unknown;
}

// The scheduler started a cycle.
export interface SyncStartedEvent {
  kind: typeof EventSyncStarted;
  trigger: Trigger;
}

// A scheduler cycle ended. checkOnly: only the interval check ran, and it
// found nothing new. error is set when the cycle failed or was stopped.
export interface SyncFinishedEvent {
  kind: typeof EventSyncFinished;
  trigger: Trigger;
  checkOnly: boolean;
  error?: unknown;
}

// The scheduler did not start a cycle. For not-before, retryAt is when it
// tries again, in milliseconds on the clock.
export interface SyncSkippedEvent {
  kind: typeof EventSyncSkipped;
  trigger: Trigger;
  reason: SkipReason;
  retryAt?: number;
}

// The connectivity watcher reported a change.
export interface ConnectivityChangedEvent {
  kind: typeof EventConnectivityChanged;
  online: boolean;
  metered: boolean;
}

// The SQLite host committed rows to these tables (as named on the server).
export interface TablesChangedEvent {
  kind: typeof EventTablesChanged;
  tables: string[];
}

// First-sync progress. pagesTotal is 0 when unknown.
export interface Progress {
  pagesDone: number;
  pagesTotal: number;
  capped: boolean;
}

// Default values that are part of the contract.
export const DefaultLimit = 500;
export const DefaultStagingLimit = 5_000_000;
export const DefaultMaxApplyRetries = 3;
export const MaxPushRows = 500;
export const MaxPushBytes = 4 << 20;
export const CompressAbove = 4 << 10;
export const ProtocolVersion = "3";

// The time source; tests inject a fake one. Times and waits are in
// milliseconds.
export interface Clock {
  now(): number;
  // Waits ms or until signal aborts, rejecting with the abort reason then.
  sleep(signal: AbortSignal, ms: number): Promise<void>;
}

// The random source. int63n returns a whole number in [0, n). The core
// passes n in nanoseconds, the same bound the Go core passes to Int63n, so a
// recorded run replays exactly. Every bound the core uses stays far below
// 2^53, so a double holds it exactly.
export interface Random {
  int63n(n: number): number;
}

// Options configure a client. Only baseUrl and host are required.
export interface Options {
  // The server, for example https://sync.example.com
  baseUrl: string;
  host: Host;

  // Sent as Since-Device unless tokenHasDevice is true.
  deviceId?: string;
  tokenHasDevice?: boolean;

  // Pull page size; default 500.
  limit?: number;
  // Default 5,000,000; raise it, never lower it.
  stagingLimit?: number;
  // Default 3.
  maxApplyRetries?: number;

  // Default: the platform's fetch.
  fetch?: typeof fetch;
  // Default: the real clock.
  clock?: Clock;
  // Default: Math.random.
  random?: Random;
  // When set, told of every random draw the core makes, so a test can replay
  // a run exactly. Unset records nothing.
  recorder?: Recorder;
  // Optional zstd support. Without it the core sends bodies uncompressed and
  // asks only for gzip.
  zstd?: Zstd;
}

// A zstd codec the app can supply (for example from a WebAssembly build).
export interface Zstd {
  compress(data: Uint8Array): Uint8Array | Promise<Uint8Array>;
  decompress(data: Uint8Array): Uint8Array | Promise<Uint8Array>;
}

// Options with every default filled in.
export interface FilledOptions extends Options {
  deviceId: string;
  tokenHasDevice: boolean;
  limit: number;
  stagingLimit: number;
  maxApplyRetries: number;
  fetch: typeof fetch;
  clock: Clock;
  random: Random;
}

// The real clock.
export const realClock: Clock = {
  now: () => Date.now(),
  sleep(signal: AbortSignal, ms: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (signal.aborted) {
        reject(signal.reason);
        return;
      }
      if (ms <= 0) {
        resolve();
        return;
      }
      const onAbort = (): void => {
        clearTimeout(t);
        reject(signal.reason);
      };
      const t = setTimeout(() => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      }, ms);
      signal.addEventListener("abort", onAbort, { once: true });
    });
  },
};

// Math.random as a Random.
export const mathRandom: Random = {
  int63n: (n: number) => Math.floor(Math.random() * n),
};

// fillOptions applies the defaults, as Options.fill does in Go.
export function fillOptions(o: Options): FilledOptions {
  return {
    ...o,
    deviceId: o.deviceId ?? "",
    tokenHasDevice: o.tokenHasDevice ?? false,
    limit: o.limit !== undefined && o.limit > 0 ? o.limit : DefaultLimit,
    stagingLimit:
      o.stagingLimit !== undefined && o.stagingLimit > 0 ? o.stagingLimit : DefaultStagingLimit,
    maxApplyRetries:
      o.maxApplyRetries !== undefined && o.maxApplyRetries > 0
        ? o.maxApplyRetries
        : DefaultMaxApplyRetries,
    fetch: o.fetch ?? ((input, init) => fetch(input, init)),
    clock: o.clock ?? realClock,
    random: o.random ?? mathRandom,
  };
}
