// A watcher the app or a test sets by hand. Use it in Node, in tests, or on
// a platform with no watcher of its own.

import type { ConnectivityState, ConnectivityWatcher } from "./watcher.js";

export class ManualConnectivity implements ConnectivityWatcher {
  private state: ConnectivityState;
  private fg: boolean;
  private readonly listeners = new Set<(s: ConnectivityState) => void>();
  private readonly fgListeners = new Set<(fg: boolean) => void>();

  constructor(state: ConnectivityState = { online: true }, foreground = true) {
    this.state = { ...state };
    this.fg = foreground;
  }

  // Reports a new network state to every subscriber.
  set(state: ConnectivityState): void {
    this.state = { ...state };
    for (const cb of [...this.listeners]) cb({ ...this.state });
  }

  // Reports the app entering (true) or leaving (false) the foreground.
  setForeground(foreground: boolean): void {
    this.fg = foreground;
    for (const cb of [...this.fgListeners]) cb(foreground);
  }

  subscribe(cb: (state: ConnectivityState) => void): () => void {
    this.listeners.add(cb);
    cb({ ...this.state });
    return () => this.listeners.delete(cb);
  }

  subscribeForeground(cb: (foreground: boolean) => void): () => void {
    this.fgListeners.add(cb);
    cb(this.fg);
    return () => this.fgListeners.delete(cb);
  }
}
