// One sync core and its cycle: load, push, check, pull, and the 409 resync
// flow. This is the TypeScript form of internal/client/cycle.go, push.go,
// pull.go and resync.go.

import {
  EventApplyFailed,
  EventAuthFailed,
  EventConflict,
  EventError,
  EventGone,
  EventProgress,
  EventPushRefused,
  EventPushTooLarge,
  EventRejected,
  EventResyncRequired,
  EventStagingOverflow,
  EventSyncState,
  EventTierRefused,
  KindBeginResync,
  KindCommit,
  KindDiscard,
  KindStage,
  MaxPushBytes,
  MaxPushRows,
  StatusApplied,
  StatusConflict,
  StatusGone,
  StatusRejected,
  fillOptions,
  type Batch,
  type FilledOptions,
  type Host,
  type Local,
  type Options,
  type Outcome,
  type Progress,
  type PushStatus,
  type State,
} from "./host.js";
import { Backoff, CycleEndedError } from "./retry.js";
import { HttpError, Transport, TransportError, encodePush, type PullPage, type PushAnswer } from "./transport.js";

// Thrown once the server refused this client as a replicating child of a
// replicating parent, and by every sync after it until the process restarts.
// It is a CycleEndedError.
export class TierRefusedError extends CycleEndedError {
  constructor() {
    super("sync cycle ended: refused at this replication tier");
    this.name = "TierRefusedError";
  }
}

// How many 409 answers in a row one cycle follows before it gives up with an
// error event. A 409 during a resync restarts it.
const MaxResyncs = 3;

interface Run {
  // The signal of the call that started or first joined it.
  signal: AbortSignal;
  done: Promise<void>;
  finish: (err: unknown) => void;
  pastPush: boolean;
}

function newRun(signal: AbortSignal): Run {
  let finish!: (err: unknown) => void;
  const done = new Promise<void>((resolve, reject) => {
    finish = (err) => (err === undefined ? resolve() : reject(err));
  });
  // A run nobody waits on any more must not report an unhandled rejection.
  done.catch(() => undefined);
  return { signal, done, finish, pastPush: false };
}

// Settles when p does, or rejects when signal aborts, whichever comes first.
function raceAbort(p: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    p.then(
      () => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      },
      (e: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(e);
      },
    );
  });
}

function abortIfNeeded(signal: AbortSignal): void {
  if (signal.aborted) throw signal.reason;
}

// Client is one sync core. At most one cycle runs at a time.
export class Client {
  private readonly o: FilledOptions;
  private readonly host: Host;
  private readonly tr: Transport;
  private readonly backoff: Backoff;

  private running: Run | undefined;
  private queued: Run | undefined;

  // Set while check runs; a cycle started meanwhile waits for it, so hooks
  // are never called at the same time.
  private checking: Promise<void> | undefined;
  // The cursor a check just found changes past. The next cycle that loads
  // this same cursor pulls at once instead of asking again.
  private knownChanges: string | undefined;

  private syncedValue = false;
  private overflows = 0;
  private progressValue: Progress = { pagesDone: 0, pagesTotal: 0, capped: false };

  // Set by a replication-tier refusal; every later sync fails at once until
  // the process restarts.
  private tierRefused = false;

  // Builds a client. baseUrl and host are required.
  constructor(options: Options) {
    if (!options.host || !options.baseUrl) {
      throw new Error("client: baseUrl and host are required");
    }
    this.o = fillOptions(options);
    this.host = this.o.host;
    this.tr = new Transport(this.o);
    this.backoff = new Backoff(this.o.clock, this.o.random, this.host, this.o.recorder);
    // A process that starts waits a random 0 to 2 seconds before its first
    // request, so a fleet does not retry together.
    this.backoff.startDelay();
  }

  // Whether the last pass caught up.
  get synced(): boolean {
    return this.syncedValue;
  }

  // Passes that fell back at the staging limit.
  get stagingOverflows(): number {
    return this.overflows;
  }

  // The current first-sync progress.
  get progress(): Progress {
    return { ...this.progressValue };
  }

  // The time before which the core sends no request, in milliseconds on the
  // clock, kept from failures and Retry-After answers (and the random start
  // wait); 0 for none.
  get notBefore(): number {
    return this.backoff.notBeforeTime;
  }

  // Asks the server whether anything is waiting past the stored cursor,
  // without pushing or pulling. This is the scheduler's cheap interval poll:
  // one small request. It returns true when a full cycle is needed: the
  // server has changes, there is no cursor yet, a pass or a resync is
  // unfinished, or the server answered 409. When a cycle is already running
  // it waits for it and returns false, since that cycle has just pulled.
  // It waits for the "not before" time like a cycle does, and reports a
  // final failure through events as a cycle would.
  async check(signal: AbortSignal = new AbortController().signal): Promise<boolean> {
    if (this.tierRefused) throw new TierRefusedError();
    if (this.running !== undefined) {
      while (this.running !== undefined) {
        await raceAbort(this.running.done.catch(() => undefined), signal);
      }
      return false;
    }
    if (this.checking !== undefined) {
      await raceAbort(this.checking, signal);
      return false;
    }
    let release!: () => void;
    this.checking = new Promise<void>((resolve) => (release = resolve));
    try {
      this.backoff.newCycle();
      await this.backoff.waitNotBefore(signal);
      const st = await this.host.load(signal);
      if (st.cursor === "" || st.staged !== "" || st.resyncing) return true;
      let hasChanges: boolean;
      try {
        const a = await this.backoff.request(signal, (refresh) => this.tr.check(signal, st.cursor, refresh));
        hasChanges = a.hasChanges;
      } catch (e) {
        if (e instanceof HttpError && e.status === 409) return true;
        throw this.endOnHttp(e);
      }
      if (hasChanges) this.knownChanges = st.cursor;
      else this.setSynced(true);
      return hasChanges;
    } finally {
      this.checking = undefined;
      release();
    }
  }

  // Runs one cycle, or joins the running one. If the running cycle has
  // already passed its push step, the call joins one queued cycle that runs
  // after it, so an edit followed by sync is always pushed.
  sync(signal: AbortSignal = new AbortController().signal): Promise<void> {
    if (this.tierRefused) return Promise.reject(new TierRefusedError());
    let r: Run;
    if (this.running === undefined) {
      r = newRun(signal);
      this.running = r;
      void this.runLoop(r);
    } else if (!this.running.pastPush) {
      r = this.running;
    } else {
      if (this.queued === undefined) this.queued = newRun(signal);
      r = this.queued;
    }
    return raceAbort(r.done, signal);
  }

  // Runs r, then the queued cycle if any. Each cycle runs under the signal of
  // the call that started it or first joined it, so aborting one caller
  // never aborts a cycle queued by another.
  private async runLoop(first: Run): Promise<void> {
    let r: Run | undefined = first;
    while (r !== undefined) {
      if (this.checking !== undefined) await this.checking;
      let err: unknown = undefined;
      if (this.tierRefused) {
        err = new TierRefusedError();
      } else {
        try {
          await this.cycle(r);
        } catch (e) {
          err = e ?? new Error("sync cycle failed");
        }
      }
      r.finish(err);
      r = this.queued;
      this.queued = undefined;
      this.running = r;
    }
  }

  private setSynced(v: boolean): void {
    const changed = this.syncedValue !== v;
    this.syncedValue = v;
    if (changed) this.host.event({ kind: EventSyncState, synced: v });
  }

  private setProgress(p: Progress): void {
    this.progressValue = { ...p };
  }

  // One sync: load, push, check, pull (section 1.1).
  private async cycle(r: Run): Promise<void> {
    const signal = r.signal;
    // The retry budget is per cycle; the wait and "not before" carry over.
    this.backoff.newCycle();
    await this.backoff.waitNotBefore(signal);
    const st = await this.host.load(signal);
    // A check that just found changes past this cursor need not be repeated.
    const known = this.knownChanges !== undefined && this.knownChanges === st.cursor;
    this.knownChanges = undefined;
    let pushed: boolean;
    try {
      pushed = await this.pushStep(signal);
    } finally {
      r.pastPush = true;
    }
    try {
      await this.pullStep(signal, st, pushed || known);
    } catch (e) {
      if (e instanceof HttpError && e.status === 409) {
        await this.resync(signal, e);
        return;
      }
      throw e;
    }
  }

  // Checks, then pulls one pass when anything is waiting. skipCheck (a push
  // just happened, or a check just found changes) goes straight to the pull.
  private async pullStep(signal: AbortSignal, st: State, skipCheck: boolean): Promise<void> {
    // A resync in progress always pulls: a check that finds nothing would
    // leave the sweep undone.
    if (st.cursor !== "" && st.staged === "" && !skipCheck && !st.resyncing) {
      let hasChanges: boolean;
      try {
        const a = await this.backoff.request(signal, (refresh) => this.tr.check(signal, st.cursor, refresh));
        hasChanges = a.hasChanges;
      } catch (e) {
        throw this.endOnHttp(e);
      }
      if (!hasChanges) {
        this.setSynced(true);
        return;
      }
    }
    await this.pullPass(signal, st);
  }

  // Runs a batch, retrying a failed apply up to maxApplyRetries times, then
  // ends the cycle with apply-failed. After success it reports the dropped
  // rows through events.
  private async applyRetry(signal: AbortSignal, b: Batch): Promise<void> {
    let err: unknown = undefined;
    for (let i = 0; i < this.o.maxApplyRetries; i++) {
      abortIfNeeded(signal);
      let dropped: Local[];
      try {
        dropped = await this.host.apply(signal, b);
      } catch (e) {
        err = e;
        continue;
      }
      for (const row of dropped) {
        this.host.event({ kind: EventRejected, reason: "parent-deleted", detail: "", row });
      }
      return;
    }
    this.host.event({ kind: EventApplyFailed, batch: { ...b }, error: err, detail: errorText(err) });
    throw new CycleEndedError();
  }

  // Turns a final request error into events for the answers that end the
  // cycle with a report, and returns what to throw. 409 is passed through for
  // the resync flow.
  private endOnHttp(err: unknown): unknown {
    if (!(err instanceof HttpError)) return err;
    if (err.status === 409) return err;
    if (err.status === 401) {
      this.host.event({ kind: EventAuthFailed, detail: err.detail });
    } else if (err.status === 403 && err.detail === "replication-tier") {
      this.tierRefused = true;
      this.host.event({ kind: EventTierRefused, detail: err.detail });
      return new TierRefusedError();
    } else {
      this.host.event({ kind: EventError, detail: err.detail, error: err });
    }
    return new CycleEndedError();
  }

  // ---- push (push.go) -------------------------------------------------------

  // Sends every pending row, one pending page per request, settling each
  // response before asking for the next page (section 1.1, step 2). It
  // reports whether anything was pushed. A 403 that is not a tier refusal
  // ends the push step with push-refused and the cycle goes on to pull.
  private async pushStep(signal: AbortSignal): Promise<boolean> {
    let pushed = false;
    let after = "";
    for (;;) {
      abortIfNeeded(signal);
      const page = await this.host.pending(signal, after, MaxPushRows);
      if (page.rows.length === 0) {
        if (page.next !== "") await this.settleRetry(signal, [], page.next);
        return pushed;
      }
      const sent = await this.sendRows(signal, page.rows);
      if (sent.err !== undefined) {
        // A split push may have had some halves answered before another
        // failed: record those first, with no resume point, because rows of
        // this page are still unsent.
        if (sent.outcomes.length > 0) {
          pushed = true;
          await this.settleOutcomes(signal, sent.outcomes, "");
        }
        const e = sent.err;
        if (e instanceof HttpError && e.status === 403 && e.detail !== "replication-tier") {
          this.host.event({ kind: EventPushRefused, detail: e.detail });
          return pushed;
        }
        throw this.endOnHttp(e);
      }
      pushed = true;
      await this.settleOutcomes(signal, sent.outcomes, page.next);
      after = page.next;
    }
  }

  // Records one response and then emits an event for each outcome that needs
  // one, once, after settle returns without error.
  private async settleOutcomes(signal: AbortSignal, outcomes: Outcome[], next: string): Promise<void> {
    await this.settleRetry(signal, outcomes, next);
    for (const o of outcomes) {
      switch (o.status) {
        case StatusConflict:
          this.host.event({ kind: EventConflict, row: o.sent, outcome: o });
          break;
        case StatusRejected:
          this.host.event({ kind: EventRejected, row: o.sent, outcome: o, reason: o.reason, detail: o.detail });
          break;
        case StatusGone:
          this.host.event({ kind: EventGone, row: o.sent, outcome: o });
          break;
      }
    }
  }

  // Records a response, retrying a failed settle like apply.
  private async settleRetry(signal: AbortSignal, outcomes: Outcome[], next: string): Promise<void> {
    let err: unknown = undefined;
    for (let i = 0; i < this.o.maxApplyRetries; i++) {
      try {
        await this.host.settle(signal, outcomes, next);
        return;
      } catch (e) {
        err = e;
      }
      abortIfNeeded(signal);
    }
    this.host.event({ kind: EventApplyFailed, error: err, detail: errorText(err) });
    throw new CycleEndedError();
  }

  // Pushes rows, splitting in two on a body over the limit or a 413
  // too-large. A single row over the limit is reported with push-too-large
  // and left out of the outcomes for this cycle. On failure it returns the
  // outcomes of any half already answered together with the error, so the
  // caller settles them before reporting it.
  private async sendRows(signal: AbortSignal, rows: Local[]): Promise<{ outcomes: Outcome[]; err?: unknown }> {
    const body = encodePush(rows);
    let tooLarge = body.length > MaxPushBytes;
    let ans: PushAnswer | undefined;
    if (!tooLarge) {
      try {
        // The same body on every retry.
        ans = await this.backoff.request(signal, (refresh) => this.tr.push(signal, body, refresh));
      } catch (e) {
        if (e instanceof HttpError && e.status === 413 && e.code === "too-large") {
          tooLarge = true;
        } else {
          return { outcomes: [], err: e };
        }
      }
    }
    if (tooLarge) {
      if (rows.length === 1) {
        this.host.event({ kind: EventPushTooLarge, row: rows[0] });
        return { outcomes: [] };
      }
      const half = Math.floor(rows.length / 2);
      const a = await this.sendRows(signal, rows.slice(0, half));
      if (a.err !== undefined) return a;
      const b = await this.sendRows(signal, rows.slice(half));
      if (b.err !== undefined) return { outcomes: a.outcomes, err: b.err };
      return { outcomes: a.outcomes.concat(b.outcomes) };
    }
    const results = ans?.results ?? [];
    if (results.length !== rows.length) {
      return {
        outcomes: [],
        err: new TransportError(new Error("push answer has a different number of results than rows sent")),
      };
    }
    const out = results.map((res, i): Outcome => {
      const o: Outcome = {
        sent: rows[i],
        status: res.status as PushStatus,
        version: res.version ?? "",
        reason: res.reason ?? "",
        detail: res.detail ?? "",
      };
      if (res.status === StatusApplied) o.row = res.row;
      else if (res.status === StatusConflict) o.row = res.current;
      return o;
    });
    return { outcomes: out };
  }

  // ---- pull (pull.go) -------------------------------------------------------

  // Runs one pull pass from the stored cursor, or from the staged cursor when
  // the host kept staging across a restart (section 1.2).
  private async pullPass(signal: AbortSignal, st: State): Promise<void> {
    let cursor = st.cursor;
    let staged = false;
    // Staged entries this pass.
    let count = 0;
    if (st.staged !== "") {
      // Continue the interrupted pass from the stored staged cursor. The host
      // reports how many entries staging holds through load, so the staging
      // limit counts them as if this pass had staged them.
      cursor = st.staged;
      staged = true;
      count = st.stagedCount;
    } else {
      await this.applyRetry(signal, emptyBatch(KindDiscard));
    }
    const fromEmpty = cursor === "";
    let fallback = false;
    let first = true;
    let done = 0;
    this.setProgress({ pagesDone: 0, pagesTotal: 0, capped: false });

    for (;;) {
      abortIfNeeded(signal);
      const cur = cursor;
      let page: PullPage;
      try {
        page = await this.backoff.request(signal, (refresh) => this.tr.pull(signal, cur, this.o.limit, refresh));
      } catch (e) {
        throw this.endOnHttp(e);
      }
      // A waiting page: store nothing, wait, pull again with the same cursor.
      if (page.changes.length === 0 && page.more && page.retryAfter > 0) {
        await this.o.clock.sleep(signal, page.retryAfter);
        continue;
      }

      done++;
      const p: Progress = { pagesDone: done, pagesTotal: 0, capped: false };
      if (first && fromEmpty && page.totalPages > 0) {
        p.pagesTotal = page.totalPages;
        p.capped = page.totalPagesCapped;
      } else if (!first) {
        p.pagesTotal = this.progressValue.pagesTotal;
        p.capped = this.progressValue.capped;
      }
      if (p.pagesTotal > 0 && p.pagesTotal < p.pagesDone) p.pagesTotal = p.pagesDone;
      first = false;
      this.setProgress(p);
      this.host.event({ kind: EventProgress, page: p.pagesDone, totalPages: p.pagesTotal, capped: p.capped });

      const caughtUp = !page.openGroup && !page.more;
      if (!caughtUp) {
        // An empty page that is not a wait: move to its cursor at once.
        if (page.changes.length === 0) {
          cursor = page.cursor;
          continue;
        }
        if (!fallback && count + page.changes.length > this.o.stagingLimit) {
          fallback = true;
          this.overflows++;
          this.host.event({ kind: EventStagingOverflow, stagingOverflows: this.overflows });
        }
        if (!fallback || (page.openGroup && count + page.changes.length <= this.o.stagingLimit)) {
          // A stage is never retried: a failure interrupts the pass.
          await this.host.apply(signal, {
            kind: KindStage,
            changes: page.changes,
            cursor: page.cursor,
            staged: false,
            sweep: false,
          });
          count += page.changes.length;
          staged = true;
          cursor = page.cursor;
          this.setSynced(false);
          continue;
        }
      }
      // Caught up, or in fallback a page that closes its group (or one of a
      // group past the limit): apply staging and the page, store its cursor.
      await this.applyRetry(signal, {
        kind: KindCommit,
        changes: page.changes,
        cursor: page.cursor,
        staged,
        sweep: caughtUp && st.resyncing,
      });
      staged = false;
      count = 0;
      cursor = page.cursor;
      if (caughtUp) {
        this.setSynced(true);
        return;
      }
      this.setSynced(false);
    }
  }

  // ---- resync (resync.go) ---------------------------------------------------

  // Runs the 409 flow of design section 1.5, starting from the 409 answer he:
  //
  //  1. one resync-required event with the reason;
  //  2. push everything pending (the device contract's order): edits made
  //     since the cycle's push go out before any row is marked;
  //  3. apply begin-resync: the host marks every synced row, empties its
  //     cursor and staging, and stores the resync flag;
  //  4. pull from the empty cursor as an ordinary pass, whose caught-up
  //     commit carries sweep.
  //
  // The host stores the resync flag, so a resync interrupted at any step
  // resumes on the next cycle: load reports resyncing, the pass goes on from
  // the stored cursor, and the sweep happens once, when the download ends.
  private async resync(signal: AbortSignal, first: HttpError): Promise<void> {
    let he = first;
    for (let n = 0; ; n++) {
      if (n >= MaxResyncs) {
        this.host.event({ kind: EventError, detail: he.detail, error: he });
        throw new CycleEndedError();
      }
      this.setSynced(false);
      this.setProgress({ pagesDone: 0, pagesTotal: 0, capped: false });
      this.host.event({ kind: EventResyncRequired, reason: he.reason, detail: he.detail });
      await this.pushStep(signal);
      await this.applyRetry(signal, emptyBatch(KindBeginResync));
      // What begin-resync stored: no cursor, no staging, the flag set.
      try {
        await this.pullPass(signal, { cursor: "", resyncing: true, staged: "", stagedCount: 0 });
        return;
      } catch (e) {
        if (!(e instanceof HttpError) || e.status !== 409) throw e;
        he = e;
      }
    }
  }
}

function emptyBatch(kind: Batch["kind"]): Batch {
  return { kind, changes: [], cursor: "", staged: false, sweep: false };
}

function errorText(err: unknown): string {
  if (err instanceof Error) return err.message;
  return err === undefined ? "" : String(err);
}

// TODO(sdk-ts): tests. Port internal/client/cycle_test.go and retry_test.go.
// The conformance fixtures run from test/conformance.test.ts.
