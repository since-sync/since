---
title: Platforms
parent: Client SDK
nav_order: 7
---

# Platforms

## Who opens the file

You have two choices. Both give you the same SDK.

1. **Attach to your own handle.** Pass the handle your app already opened as `db`. The SDK uses your connection and creates its tables on it.
2. **Let the SDK open the file.** Pass `sqlite: { path }`. On Node the SDK opens the file with `better-sqlite3`. Elsewhere, add `open` to `sqlite`. The SDK turns on WAL with a busy timeout, closes the file on `stop()`, and gives you the handle as `since.db`.

The SDK gives you no ORM. You query your tables with your own tools, in plain SQL.

<span class="label label-green">Available</span> Node, React Native and Expo (preview). <span class="label label-blue">Planned</span> Kotlin for Android and Swift for iOS.

## Node

Open the file with `better-sqlite3` and pass the handle as `db`. See [First sync]({% link client/first-sync.md %}).

## React Native with op-sqlite

Pass the handle your app already opens. The call looks like this (`auth`, `ui` and `liveQueries` stand for your own code; [React Native]({% link examples/react-native.md %}) has a complete example):

```ts
import { open } from "@op-engineering/op-sqlite";
import NetInfo from "@react-native-community/netinfo";
import { AppState } from "react-native";
import { SinceClient, ReactNativeConnectivity } from "@since-sync/client";

const db = open({ name: "app.db" });

const since = new SinceClient({
  baseUrl: "https://sync.example.com",
  db,
  token: (refresh) => auth.getToken(refresh),
  connectivity: new ReactNativeConnectivity(NetInfo, AppState),
  onEvent(e) {
    if (e.kind === "tables-changed") liveQueries.refresh(e.tables);
    if (e.kind === "rejected" || e.kind === "conflict") ui.showProblem(e.row);
  },
});
await since.ready;
```

The `op-sqlite` update hook starts pushes on its own. You do not need `notifyChanged()` there.

## Expo with expo-sqlite

The SDK has a driver for expo-sqlite. Pass the database and the change listener, and open the database with the change listener turned on:

```ts
import { expoSqliteDriver } from "@since-sync/client";

const driver = expoSqliteDriver(db, { addDatabaseChangeListener });
```

The client guide says to open the database with `enableChangeListener: true`. The sources do not show how your app opens `db` and gets `addDatabaseChangeListener` from expo-sqlite. Use expo-sqlite's own documentation for that part.

## The browser

Use `BrowserConnectivity` as the connectivity watcher. In Node or tests, use `ManualConnectivity` and call `set({ online })` yourself.

## Planned: Kotlin and Swift

<span class="label label-blue">Planned</span>. The roadmap plans Kotlin Multiplatform for Android and iOS as ports of the same core. No Kotlin or Swift SDK exists in the repositories today.
