---
title: Home
nav_order: 1
permalink: /
---

# Since

<span class="label label-green">Available</span> for Postgres. MongoDB and SQL Server are in development.

Since is a transport, not a database. Your app keeps its own database on the server and its own SQLite file on each device, and Since moves the changes between them. It follows your database's change feed, so a row changed by your web app, a batch job or a person reaches every device that may see it.

Since is for apps that already have a database. It adds no tables, columns or triggers to your data.

## The three parts

| Part | What it does | Status | You need it when |
| --- | --- | --- | --- |
| **Server** (`since`) | Follows your database and answers devices over HTTP (check, pull, push). | Available for Postgres. MongoDB and SQL Server are in development. | Always, for sync. |
| **Client SDK** (`@since-sync/client`) | Keeps your app's SQLite file up to date and sends your edits back. | Available as a preview. Not on npm yet, so you build it from source. | Your app runs on a phone or in Node. |
| **Carrier SDK** (`@since-sync/carrier-sdk`) | A radio link for devices that pass each other with no network. | In development. Never run on a real phone. Peer carrying is Planned. | Only for peer carrying, which is Planned. |

{: .status }
Peer carrying is Planned. The carrier SDK is In development and has never run on a real phone.

## Things to know before you start

1. **Deletes go one way.** A delete made on a device is never sent to the server. To delete for everyone, set a soft-delete column and hide such rows in the app. A delete made in the database does reach devices. See [Deleting rows]({% link client/deleting-rows.md %}).
2. **Both repositories are private.** You need a GitHub account with access to `since-sync` before you clone. [Try it all on one Mac]({% link examples/try-on-mac.md %}) shows how to check.
3. **Not everything exists yet.** Peer carrying and the native Kotlin and Swift clients are Planned. See [Status and roadmap]({% link status.md %}).

## Pick your path

1. **Try it on one Mac.** Run the server and two clients on your own computer: [Try it all on one Mac]({% link examples/try-on-mac.md %}).
2. **Set up a server.** [Server]({% link server/index.md %}), starting with the [quick start]({% link server/quick-start.md %}).
3. **Add the client to your app.** [Client SDK]({% link client/index.md %}).
4. **Learn the words first.** [Words]({% link words.md %}) and [How it fits together]({% link how-it-fits.md %}).
5. **Something failed.** [Troubleshooting]({% link troubleshooting.md %}).
