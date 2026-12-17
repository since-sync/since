---
title: Events
parent: Client SDK
nav_order: 4
description: "The events the Since client raises (sync status, conflicts, rejected rows, token problems) and what to do on each."
---

# Events

<span class="label label-green">Available</span>

Everything that happens reaches the `onEvent` function you pass to the client. The SDK has no separate events helper. You write one switch in `onEvent`.

{: .warning }
`onEvent` is called on the sync path. Return quickly, and do not start a sync from inside it.

## The switch

```ts
function onEvent(e: SyncEvent) {
  switch (e.kind) {
    case "tables-changed":              // a pull or a push wrote these tables
      liveQueries.refresh(e.tables);
      break;
    case "sync-state":                  // e.synced: caught up or not
      ui.setSynced(e.synced);
      break;
    case "progress":                    // first sync: e.page of about e.totalPages
      ui.setProgress(e.page, e.totalPages, e.capped);
      break;
    case "conflict":                    // the server kept its row; e.row is what the device sent
      ui.showConflict(e.row);
      break;
    case "rejected":                    // the server refused the edit; see Rejected rows
      ui.showRejected(e.row, e.reason, e.detail);
      break;
    case "gone":                        // the row was deleted on the server; the SDK removed it
      ui.showRemoved(e.row);
      break;
    case "auth-failed":                 // a refreshed token was refused too
      auth.signIn();
      break;
    case "push-refused":                // 403: the server is in pull mode
      ui.disableEditing(e.detail);
      break;
    case "push-too-large":              // one row is over the push size limit and was left out
      ui.showTooLarge(e.row);
      break;
    case "resync-required":             // a 409; the SDK is downloading again
    case "staging-overflow":
    case "apply-failed":
    case "tier-refused":
    case "offline":                     // ten minutes in a cycle with no successful request
    case "error":
      log.warn(e.kind, e);
      break;
    // "sync-started", "sync-finished", "sync-skipped" and "connectivity-changed"
    // are for status lines.
  }
}
```

## Every event kind

The SDK emits these kinds: `sync-state`, `progress`, `resync-required`, `staging-overflow`, `conflict`, `rejected`, `gone`, `auth-failed`, `push-refused`, `push-too-large`, `apply-failed`, `tier-refused`, `offline`, `error`, `sync-started`, `sync-finished`, `sync-skipped`, `connectivity-changed`, `tables-changed`.

`sync-skipped` has a `reason`: `offline`, `metered`, `low-battery` or `not-before`.

## A status line

For a status line, use `sync-state`, `progress` and `offline` together:

- `synced` false: show "Syncing" and the progress, if any.
- `synced` true: show "Up to date".
- `offline` (ten minutes in a cycle with no successful request): show "Waiting for a connection".

Do not treat an empty table as "no data" until `synced` is true. The [client guide](https://github.com/since-sync/since/blob/main/docs/client-guide.md#a-long-sync-in-the-app) explains why.
