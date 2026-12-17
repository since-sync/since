---
title: Status and roadmap
nav_order: 9
description: "What is available, experimental, in development and planned in Since, feature by feature."
---

# Status and roadmap

Every feature, with its status. The labels are:

- <span class="label label-green">Available</span> works today, for the scope stated.
- <span class="label label-yellow">In development</span> code exists, but it is experimental or not finished.
- <span class="label label-blue">Planned</span> designed or decided, not built.

| Feature | Status | Notes |
| --- | --- | --- |
| Server on Postgres: check, pull, push | <span class="label label-green">Available</span> | Tested on Postgres 16 and 17. |
| Server config checks (`check-config`, `--offline`) | <span class="label label-green">Available</span> | |
| Server logs, log file with rotation, `/metrics` | <span class="label label-green">Available</span> | |
| Response compression (zstd or gzip) | <span class="label label-green">Available</span> | |
| Client SDK for Node (better-sqlite3) | <span class="label label-green">Available</span> | Preview. Build from source. |
| Client SDK for React Native (op-sqlite), Expo (expo-sqlite) | <span class="label label-green">Available</span> | Drivers for op-sqlite and expo-sqlite. Tested in Expo Go (Expo SDK 58) on an iPhone and an Android emulator; op-sqlite has run in tests only. |
| Client SDK for the browser (`BrowserConnectivity`) | <span class="label label-green">Available</span> | |
| Server on MongoDB | <span class="label label-yellow">In development</span> | Experimental. Replica set, MongoDB 7.0 or later. |
| Server on SQL Server (Change Tracking) | <span class="label label-yellow">In development</span> | Experimental. SQL Server 2016 or later, Azure SQL. |
| SQL Server: text in `varchar` columns | <span class="label label-yellow">In development</span> | Text keeps its characters; a character the column cannot hold is rejected for that row. |
| Server on MySQL | <span class="label label-blue">Planned</span> | |
| Client SDK in Kotlin (Android) and Swift (iOS) | <span class="label label-blue">Planned</span> | Ports of the client core. |
| Large rows: paging by size | <span class="label label-blue">Planned</span> | Decided, not built. Pages are capped by row count only. |
| Disconnected serving (stale copy on a small box) | <span class="label label-blue">Planned</span> | Not built yet. |
| Database-to-database replication (hub and spoke) | <span class="label label-blue">Planned</span> | Milestone 6 in the roadmap. |
| Peer carrying: server side (`carry.enabled`, relay, certificates) | <span class="label label-blue">Planned</span> | Design only. |
| Peer carrying: client core (rules, receipts, provisional rows) | <span class="label label-blue">Planned</span> | Design only. |
| Carrier SDK: links, manager, test kit | <span class="label label-yellow">In development</span> | Tested on fakes and on one computer. Never run on a real phone. |
| Carrier SDK: iOS and Android radio adapters | <span class="label label-blue">Planned</span> | Not written. |
| Per-column delta push | <span class="label label-blue">Planned</span> | An add-on, later. |
| Resolver functions for conflicts | <span class="label label-blue">Planned</span> | Later. |

## Things a tester may expect that are not there

| What you may expect | Status | Notes |
| --- | --- | --- |
| Sending a delete made on a device to the server | Not available, by design | A device delete is never sent. Use a soft-delete column. See [Deleting rows]({% link client/deleting-rows.md %}). A delete made in the database does reach devices. |
| Changing a synced table later (adding or removing tables or columns) | Partly covered by the docs | Adding a table to `tables` and restarting rebuilds it, and every device receives its rows. Removing a table leaves the rows on devices unless `changes.removedTables` is `delete`, which sends deletes. A column added or removed in the database reaches devices only after you run `since check-config` and restart the server, and the app must be able to store it first. Your app's own migrations must never change the columns of the synced tables. See [Adding and removing tables](https://github.com/since-sync/since/blob/main/docs/reference/configuration.md#adding-and-removing-tables), [Changing the schema](https://github.com/since-sync/since/blob/main/docs/reference/configuration.md#changing-the-schema) and [the one migration rule](https://github.com/since-sync/since/blob/main/docs/client-guide.md#the-one-migration-rule). |
| Photos and files | Not available | The docs say there is no attachment path. A binary column travels inside its row as base64, a page is limited by row count and never by size, so wide rows make very large pages. Paging by size is Planned. The push reference suggests keeping photos in rows of their own (child rows). See [Large rows](https://github.com/since-sync/since/blob/main/docs/reference/api/pull.md#large-rows). |
| Encrypting the data stored on the device | Not covered by the docs | The docs describe encrypting the scope claim inside the token (`auth.scopeCipher`). They say nothing about encrypting the device's SQLite file. |
| Native clients in Kotlin (Android) and Swift (iOS) | <span class="label label-blue">Planned</span> | Ports of the client core. Not built. Today the SDK runs in Node, React Native, Expo and the browser. |

The roadmap in the repository has the full list: `design/roadmap.md` on the `main` branch.
