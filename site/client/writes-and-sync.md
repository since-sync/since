---
title: Writes and sync
parent: Client SDK
nav_order: 3
description: "How writes made in your own SQLite reach the server: what the SDK notices, when it pushes, and how often it checks."
---

# Writes and sync

<span class="label label-green">Available</span>

## The SDK syncs on its own

```mermaid
flowchart LR
  T[Trigger: start, network back, foreground, your write, timer] --> P[Push your edits]
  P --> L[Pull new rows]
  L --> A[Save rows and tell you]
```

Each sync pushes first, then pulls.

It syncs:

- when the client starts;
- when the network comes back;
- when the app returns to the foreground;
- after you call `notifyChanged()`;
- every `intervalSeconds` while online and in the foreground. The default is 10 seconds. An interval tick is one small check. It pulls only when the server has changes.

It always pushes first, then pulls, so a pull never overwrites a row with an edit that has not been sent yet.

It runs one sync at a time. A request made during a sync runs once after it.

## Tell the SDK about your writes

Each write sets the timestamp column of the row. Every local write must set it, for example through one helper that every create and edit goes through. The SDK does not set it for you.

- **With op-sqlite or expo-sqlite**, the SDK hears your writes by itself, so pushes start on their own. Expo needs the change listener, see [Platforms]({% link client/platforms.md %}).
- **With better-sqlite3**, call `notifyChanged()` after your writes. It returns at once and never throws. The push goes out about two seconds later (never more than four seconds after the first unsent write, even if the app keeps writing), and a burst of edits shares one push.

```ts
db.prepare("UPDATE tasks SET done = ?, updated_at = ? WHERE id = ?").run(1, new Date().toISOString(), id);
since.notifyChanged();
```

## Options

| Option | Default | What it does |
| --- | --- | --- |
| `autoSync` | `true` | `false` means nothing runs until you call `syncOnce()`. |
| `intervalSeconds` | `10` | Seconds between checks while online and in the foreground. |
| `debounceMillis` | `2000` | How long `notifyChanged()` waits for more edits before pushing. |
| `syncOnMetered` | `false` | Sync on a metered network too. |
| `syncOnLowBattery` | `false` | Sync on low battery too. Pass a `battery` function that returns true when the battery is low. |
| `limit` | `500` | Rows per pull page. The server caps it at its own `pull.maxRows`. |

## Calls

| Call | What it does |
| --- | --- |
| `since.ready` | A promise that resolves when the tables are ready. It rejects if an existing table cannot be used. |
| `since.notifyChanged()` | Tells the SDK about a local write. Returns at once. |
| `since.syncOnce(signal)` | Runs one full sync now. Use it from a background task, with an `AbortSignal` for the task's deadline. |
| `since.stop()` | Stops every timer and closes the database the SDK opened. |

Readable at any time: `since.synced`, `since.progress`, `since.online`, `since.lastError`.

{: .note }
The SDK registers no background task. To sync in the background, call `syncOnce` from your platform's background task.

## Words

- **Synced**: the last pass caught up with the server.
- **Progress**: during a first sync, the page the SDK is on and the total, when the server gave one.
