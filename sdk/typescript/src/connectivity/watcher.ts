// The small interface the scheduler uses to learn whether the device can
// reach the network, and whether the app is in the foreground. Each platform
// has its own implementation; an app may also write its own.

export interface ConnectivityState {
  online: boolean;
  // True on a network that costs money per byte (mobile data, a hotspot).
  // Unset means not metered.
  metered?: boolean;
}

export interface ConnectivityWatcher {
  // Calls cb with the current state (at once, or as soon as it is known) and
  // again whenever it changes. Returns a function that stops the calls.
  subscribe(cb: (state: ConnectivityState) => void): () => void;
  // Optional. Calls cb with true when the app comes to the foreground and
  // false when it leaves it. Without it the app counts as always in the
  // foreground.
  subscribeForeground?(cb: (foreground: boolean) => void): () => void;
}
