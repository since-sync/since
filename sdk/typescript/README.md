# @since/client-core

The Since sync client for React Native and the web. The SDK owns the network:
it decides when to sync, talks to the server, retries and backs off. Your app
owns the database.

## Your three obligations

1. **Save what the SDK hands you.** Implement `load` (return the stored
   cursor and flags) and `apply` (write a batch of pulled changes and the
   cursor in one transaction). See design section 2.2 for the four storage
   rules.
2. **Hand over what to send.** Implement `pending` (return rows edited
   locally and not yet pushed) and `settle` (record the server's answer for
   each row). Rows stay in your database until `pending` collects them; you
   never push anything yourself.
3. **Call `notifyChanged()` after you save a local edit.** It returns at
   once and never throws. The push goes out about two seconds later (edits in
   a burst share one push). If the device is offline, on a metered network,
   low on battery or in the middle of a sync, the SDK remembers that a push is
   owed and sends it with the next sync: when the network comes back, the app
   returns to the foreground, the next interval check, or the end of the
   running sync. Nothing is lost if the app is killed first: the first sync
   after start always pushes.

Also give a `token` hook (a bearer token; a fresh one when asked to refresh)
and an `event` function, which receives everything that happens.

## Example

```ts
import NetInfo from "@react-native-community/netinfo";
import { AppState } from "react-native";
import { SinceClient, ReactNativeConnectivity } from "@since/client-core";

const client = new SinceClient({
  baseUrl: "https://sync.example.com",
  connectivity: new ReactNativeConnectivity(NetInfo, AppState),
  host: {
    token: (signal, refresh) => auth.getToken(refresh),
    load: (signal) => db.loadSyncState(),
    apply: (signal, batch) => db.applyBatch(batch),
    pending: (signal, after, max) => db.pendingRows(after, max),
    settle: (signal, outcomes, next) => db.recordOutcomes(outcomes),
    event(e) {
      switch (e.kind) {
        case "connectivity-changed":
          ui.setOnline(e.online);
          break;
        case "progress":
          ui.setProgress(e.page, e.totalPages);
          break;
        case "sync-state":
          ui.setSynced(e.synced);
          break;
        case "rejected":
          ui.showRejected(e.row, e.reason);
          break;
        case "conflict":
          ui.showConflict(e.row);
          break;
        case "auth-failed":
          auth.signIn();
          break;
        case "apply-failed":
        case "error":
          log.warn(e.kind, e.detail, e.error);
          break;
      }
    },
  },
});

// After saving an edit:
await db.saveNote(note);
client.notifyChanged();
```

In a browser use `new BrowserConnectivity()`; in Node or tests use
`new ManualConnectivity()` and call `set({ online })` yourself.

## What the SDK does for you

- Syncs at start, when the network comes back, when the app returns to the
  foreground, after `notifyChanged()`, and every `intervalSeconds` (default
  10) while online and in the foreground. An interval tick is one small check
  request; it pulls only when the server has changes.
- One sync at a time. Anything asked for during a sync runs once after it.
- Waits out server back-off (`Retry-After`) on every trigger, reconnect
  included.
- Skips metered networks and low battery unless you set `syncOnMetered` or
  `syncOnLowBattery` (pass a `battery` function that returns true when low).
- Reports `sync-started`, `sync-finished` and `sync-skipped` (with a reason:
  `offline`, `metered`, `low-battery` or `not-before`) through `event`.
- Readable at any time: `client.synced`, `client.progress` (`{ page,
  totalPages }` during a first sync, else `null`), `client.online` and
  `client.lastError`.

Options: `autoSync` (default true; false means nothing runs until you call
`syncOnce()`), `intervalSeconds`, `debounceMillis` (default 2000),
`syncOnMetered`, `syncOnLowBattery`, `connectivity`, `battery`.

## Background work

The SDK registers no background task. To sync in the background, call
`client.syncOnce(signal)` from your WorkManager or BGTaskScheduler task, with
an `AbortSignal` that fires at the task's deadline. Call `client.stop()` when
you are done with the client.
