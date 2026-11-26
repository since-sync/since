// The React Native watcher. The app passes in the NetInfo module
// (@react-native-community/netinfo) and React Native's AppState, so this
// package depends on neither:
//
//   import NetInfo from "@react-native-community/netinfo";
//   import { AppState } from "react-native";
//   const connectivity = new ReactNativeConnectivity(NetInfo, AppState);

import type { ConnectivityState, ConnectivityWatcher } from "./watcher.js";

// The parts of a NetInfo state read here.
export interface NetInfoStateLike {
  isConnected: boolean | null;
  isInternetReachable?: boolean | null;
  details?: { isConnectionExpensive?: boolean } | null;
}

// The parts of the NetInfo module used here.
export interface NetInfoLike {
  addEventListener(cb: (state: NetInfoStateLike) => void): () => void;
  fetch?(): Promise<NetInfoStateLike>;
}

// The parts of React Native's AppState used here.
export interface AppStateLike {
  currentState: string;
  addEventListener(type: "change", cb: (state: string) => void): { remove(): void };
}

export class ReactNativeConnectivity implements ConnectivityWatcher {
  constructor(
    private readonly netInfo: NetInfoLike,
    private readonly appState?: AppStateLike,
  ) {}

  subscribe(cb: (state: ConnectivityState) => void): () => void {
    let live = true;
    // An unknown (null) answer counts as online: the core finds out soon
    // enough, and counting it as offline could stop syncing for good.
    const report = (s: NetInfoStateLike): void => {
      if (!live) return;
      cb({
        online: s.isConnected !== false && s.isInternetReachable !== false,
        metered: s.details?.isConnectionExpensive === true,
      });
    };
    const off = this.netInfo.addEventListener(report);
    this.netInfo.fetch?.().then(report, () => undefined);
    return () => {
      live = false;
      off();
    };
  }

  subscribeForeground(cb: (foreground: boolean) => void): () => void {
    if (this.appState === undefined) {
      cb(true);
      return () => undefined;
    }
    // "inactive" is a passing state on iOS (a call, the control centre), so
    // only "background" counts as leaving the foreground.
    const report = (s: string): void => cb(s !== "background");
    const sub = this.appState.addEventListener("change", report);
    report(this.appState.currentState);
    return () => sub.remove();
  }
}
