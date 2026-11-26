// The browser watcher: the online and offline events with navigator.onLine,
// and page visibility for the foreground. Where the browser has the Network
// Information API, mobile data or the data saver setting counts as metered.

import type { ConnectivityState, ConnectivityWatcher } from "./watcher.js";

// The parts of navigator.connection read here; most browsers lack it.
interface NetworkInformationLike {
  type?: string;
  saveData?: boolean;
  addEventListener?(type: "change", cb: () => void): void;
  removeEventListener?(type: "change", cb: () => void): void;
}

export class BrowserConnectivity implements ConnectivityWatcher {
  subscribe(cb: (state: ConnectivityState) => void): () => void {
    const nav = globalThis.navigator as (Navigator & { connection?: NetworkInformationLike }) | undefined;
    const conn = nav?.connection;
    const report = (): void => {
      const online = nav?.onLine !== false;
      const metered = conn !== undefined && (conn.saveData === true || conn.type === "cellular");
      cb({ online, metered });
    };
    globalThis.addEventListener?.("online", report);
    globalThis.addEventListener?.("offline", report);
    conn?.addEventListener?.("change", report);
    report();
    return () => {
      globalThis.removeEventListener?.("online", report);
      globalThis.removeEventListener?.("offline", report);
      conn?.removeEventListener?.("change", report);
    };
  }

  subscribeForeground(cb: (foreground: boolean) => void): () => void {
    const doc = globalThis.document as Document | undefined;
    if (doc === undefined) {
      cb(true);
      return () => undefined;
    }
    const report = (): void => cb(doc.visibilityState !== "hidden");
    doc.addEventListener("visibilitychange", report);
    report();
    return () => doc.removeEventListener("visibilitychange", report);
  }
}
