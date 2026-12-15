---
title: Client SDK
nav_order: 5
has_children: true
---

# Client SDK

<span class="label label-green">Available</span> as a preview. The package is not on npm yet, so you build it from source.

The client SDK is `@since-sync/client`. It runs in your app and does the work of sync. You do three things:

1. **Open your SQLite file**, or pass the handle your app already uses.
2. **Construct the client** with your server address and a token function.
3. **Read and write your tables with SQL.** The SDK saves pulled rows, notices your writes, and pushes them.

```ts
const since = new SinceClient({
  baseUrl: "http://localhost:8080",
  db,
  token: () => process.env.TOKEN!,
});
await since.ready;
```

Pages in this section:

1. [Install]({% link client/install.md %}): get the package from source.
2. [First sync]({% link client/first-sync.md %}): your first rows, with a complete file.
3. [Writes and sync]({% link client/writes-and-sync.md %}): when the SDK syncs, and what you call.
4. [Events]({% link client/events.md %}): how your app learns what happened.
5. [Rejected rows]({% link client/rejected-rows.md %}): what to do when the server refuses an edit.
6. [Tokens and your tables]({% link client/tokens-and-tables.md %}): tokens, adopting tables, and the rules that keep data intact.
7. [Platforms]({% link client/platforms.md %}): Node, React Native, Expo, and what is Planned.
8. [Deleting rows]({% link client/deleting-rows.md %}): why a delete on a device is not sent, and how to delete for everyone.

{: .warning }
A delete made on a device is never sent to the server. To delete for everyone, set a soft-delete column. See [Deleting rows]({% link client/deleting-rows.md %}).

{: .warning }
Your migrations must never change the columns of a synced table or touch the `since_` tables. Adding indexes is fine.
