// Retry rules from design section 1.4. This is the TypeScript form of
// internal/client/retry.go.
//
// Waits are worked out in nanoseconds, exactly as the Go core does, so the
// random draws (and their bounds) match a recorded Go run draw for draw.
// They are turned into milliseconds only to sleep or to compare with the
// clock.

import { EventOffline, type Clock, type Host, type Random } from "./host.js";
import { HttpError, TransportError } from "./transport.js";

const NS_PER_MS = 1_000_000;

export const FirstWaitNs = 1_000 * NS_PER_MS; // one second
export const MaxWaitNs = 5 * 60 * 1_000 * NS_PER_MS; // five minutes
export const RetryBudgetMs = 10 * 60 * 1_000; // ten minutes
export const StartSpreadNs = 2_000 * NS_PER_MS; // two seconds

// Draw purposes, as passed to Recorder.draw.
// The 0 to 2 second wait before a process's first request.
export const DrawStart = "start";
// The jittered part of a retry wait.
export const DrawBackoff = "backoff";

// A recorder is told of every random draw the core makes: what it was for,
// the bound n passed to int63n, and the value drawn. A conformance fixture
// records these and replays them, so a port can check its waits exactly.
export interface Recorder {
  draw(what: string, n: number, got: number): void;
}

// Returned (thrown) when a cycle ended for a reason already reported through
// an event (auth-failed, apply-failed, tier-refused, offline, error).
export class CycleEndedError extends Error {
  constructor(message = "sync cycle ended") {
    super(message);
    this.name = "CycleEndedError";
  }
}

// retryable tells whether a failed request is sent again, and the least wait
// the server asked for, in milliseconds. 5xx and failures with no answer are
// retried; any other answer (4xx) is final.
export function retryable(err: unknown): { retry: boolean; floorMs: number } {
  if (err instanceof HttpError) return { retry: err.status >= 500, floorMs: err.retryAfter };
  if (err instanceof TransportError) return { retry: true, floorMs: 0 };
  return { retry: false, floorMs: 0 };
}

// Backoff holds the retry state that carries across cycles: the wait reached,
// the "not before" time, the last success and the start of the current run
// of failures. A successful request resets it.
export class Backoff {
  // The wait reached, in nanoseconds; 0 after a success.
  private waitNs = 0;
  // Milliseconds on the clock; 0 for none.
  private notBefore = 0;
  // When the first failure since a success happened in this cycle; undefined
  // for none (a fake clock may well start at 0).
  private failSince: number | undefined = undefined;
  // When the last request succeeded; 0 for never.
  lastOK = 0;

  constructor(
    private readonly clock: Clock,
    private readonly random: Random,
    private readonly host: Host,
    private readonly recorder?: Recorder,
  ) {}

  // draw returns a random value in [0, n) and records it. n must be above 0.
  private draw(what: string, n: number): number {
    const v = this.random.int63n(n);
    this.recorder?.draw(what, n, v);
    return v;
  }

  // startDelay sets the random wait before a process's first request, so a
  // fleet that restarts together does not send together.
  startDelay(): void {
    const ns = this.draw(DrawStart, StartSpreadNs);
    this.notBefore = this.clock.now() + ns / NS_PER_MS;
  }

  // The "not before" time in milliseconds on the clock; 0 for none. The
  // scheduler reads it so no trigger sends before it.
  get notBeforeTime(): number {
    return this.notBefore;
  }

  // newCycle starts the retry budget afresh. The wait and the "not before"
  // time carry over.
  newCycle(): void {
    this.failSince = undefined;
  }

  // waitNotBefore waits until the "not before" time kept from earlier
  // failures (or from start), cancellable through signal.
  async waitNotBefore(signal: AbortSignal): Promise<void> {
    const d = this.notBefore - this.clock.now();
    if (d > 0) {
      await this.clock.sleep(signal, d);
      return;
    }
    if (signal.aborted) throw signal.reason;
  }

  // succeeded resets the backoff after a successful request.
  succeeded(): void {
    this.waitNs = 0;
    this.notBefore = 0;
    this.failSince = undefined;
    this.lastOK = this.clock.now();
  }

  // nextWait works out the wait before the next retry, in milliseconds, and
  // stores it as the "not before" time. The first retry waits Retry-After if
  // given, else one second. Each further retry doubles the wait reached, even
  // across cycles, capped at five minutes, and waits a random time between
  // half and all of it, never below Retry-After.
  nextWait(floorMs: number): number {
    const floorNs = floorMs * NS_PER_MS;
    let d: number;
    if (this.waitNs === 0) {
      const w = floorNs > 0 ? floorNs : FirstWaitNs;
      this.waitNs = w;
      d = w;
    } else {
      let w = this.waitNs * 2;
      if (w > MaxWaitNs) w = MaxWaitNs;
      this.waitNs = w;
      // Whole nanoseconds, as Go's integer division gives.
      const half = Math.floor(w / 2);
      d = half + this.draw(DrawBackoff, w - half + 1);
    }
    if (d < floorNs) d = floorNs;
    const ms = d / NS_PER_MS;
    this.notBefore = this.clock.now() + ms;
    return ms;
  }

  // request sends one request through fn, retrying the same request on 5xx,
  // timeouts and dropped connections, and asking for a fresh token once on
  // 401. fn must resend the identical request each time. When ten minutes
  // pass in this cycle with no successful request the cycle ends with an
  // offline event and a CycleEndedError.
  async request<T>(signal: AbortSignal, fn: (refresh: boolean) => Promise<T>): Promise<T> {
    let refresh = false;
    let refreshed = false;
    for (;;) {
      let err: unknown;
      try {
        const v = await fn(refresh);
        this.succeeded();
        return v;
      } catch (e) {
        err = e;
      }
      refresh = false;
      if (signal.aborted) throw signal.reason;
      if (err instanceof HttpError && err.status === 401 && !refreshed) {
        refresh = true;
        refreshed = true;
        continue;
      }
      const { retry, floorMs } = retryable(err);
      if (!retry) throw err;
      const now = this.clock.now();
      if (this.failSince === undefined) this.failSince = now;
      if (now - this.failSince >= RetryBudgetMs) {
        // Keep a wait for the next cycle, so a caller that retries at once
        // does not hit the server at once.
        this.nextWait(floorMs);
        this.host.event({ kind: EventOffline, error: err });
        throw new CycleEndedError();
      }
      await this.clock.sleep(signal, this.nextWait(floorMs));
    }
  }
}
