---
title: React Native, open and sync with status
parent: Examples
nav_order: 4
---

# React Native: open, sync, and show status

<span class="label label-green">Available</span> with op-sqlite (preview).

This example shows the app side: open the SQLite file, start the client with the connectivity watcher, and show sync status and progress with the events. It uses only calls in the client SDK's source and README.

{: .note }
Your navigation, your auth provider, and your data screens are yours. This file shows the sync part only. `auth` and `liveQueries` below are placeholders for your own code.

## Step 1: Install the packages

In your React Native app, add the client SDK (`npm install @since-sync/client`, see [Install]({% link client/install.md %})), and add `@op-engineering/op-sqlite`, `@react-native-community/netinfo`, and your own auth code. Install each package with your app's usual package manager.

## Step 2: Open the database and start the client

Save as `src/sync.ts`:

```ts
import { open } from "@op-engineering/op-sqlite";
import NetInfo from "@react-native-community/netinfo";
import { AppState } from "react-native";
import { SinceClient, ReactNativeConnectivity } from "@since-sync/client";
import { auth } from "./auth";            // your code
import { liveQueries } from "./queries";  // your code

export const db = open({ name: "app.db" });

export const since = new SinceClient({
  baseUrl: "https://sync.example.com",
  db,
  token: (refresh) => auth.getToken(refresh),
  connectivity: new ReactNativeConnectivity(NetInfo, AppState),
  onEvent(e) {
    if (e.kind === "tables-changed") liveQueries.refresh(e.tables);
    if (e.kind === "sync-state") status.set(e.synced ? "up to date" : "syncing");
    if (e.kind === "progress") status.setProgress(e.page, e.totalPages);
    if (e.kind === "offline") status.set("waiting for a connection");
    if (e.kind === "rejected") status.problem(e.row, e.reason);
  },
});
```

`status` is a small store in your app. Its three methods are `set`, `setProgress` and `problem`, and you write them.

## Step 3: Wait for the tables, then read

```ts
await since.ready;

export function readTasks() {
  return db.execute("SELECT title, done FROM tasks ORDER BY title");
}
```

{: .warning }
Until `since.synced` is true, an empty table does not mean "no data". Show "syncing" instead. See [Events]({% link client/events.md %}).

## Step 4: Write a change

```ts
export async function markDone(id: string) {
  await db.execute("UPDATE tasks SET done = ?, updated_at = ? WHERE id = ?", [1, new Date().toISOString(), id]);
}
```

With op-sqlite, the update hook starts the push on its own. You do not call `notifyChanged()`.

## What you should see

1. On first start, the status says "syncing" with progress.
2. When the first sync finishes, the status says "up to date" and the list fills.
3. Turn off Wi-Fi. The status says "waiting for a connection".
4. Mark a task done. Turn Wi-Fi on. The change reaches the server.

## Next

[Rejected row]({% link examples/rejected-row.md %}) shows how to handle a refused edit.
