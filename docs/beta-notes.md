# Beta notes: v0.3.0-beta.1

Date: 2026-12-15. Server `since` v0.3.0-beta.1 with client `@since-sync/client` v0.3.0-beta.1 (repository `since-js`). The client is on npm (`npm install @since-sync/client`). The server comes as a container image (`ghcr.io/since-sync/since`), as ready-made binaries on the Releases page, and as source, from v0.3.0-beta.2 on.

Since is pre-release. Read "Before you put data on it" before you connect a database you care about.

## What is in this beta

- The sync server for PostgreSQL (supported), MongoDB and SQL Server (both experimental; the [README](../README.md) says what that means).
- Pull, push, checks, scopes from token claims, the three conflict rules (`latest`, `client`, `create-only`), purge, rebuild, and recovery after a database restore.
- Request logs (one line per pull and push), refused-token logs, log files with rotation, and `/metrics`.
- The TypeScript client for Node, React Native and Expo: a SQLite file the app reads and writes with plain SQL, automatic sync, and events.
- An Expo example app, in the client repository (`since-js`, folder `examples/expo-todo`).

## What it was tested with

All on 2026-12-15, on the commits this tag is made from (later commits are documentation only).

| Test | PostgreSQL 16 | MongoDB 7 | SQL Server 2022 |
| --- | --- | --- | --- |
| Server unit and integration tests, in Docker | Pass | Pass | Pass |
| Acceptance scenarios (16) | Pass | Pass | Pass |
| Client end to end (17 steps), server built without cgo | Pass | Pass | Pass |
| The same insert sent twice at once, 50 pairs | None rejected | None rejected | None rejected |
| Soak with restarts and kills, 20 devices | 45 minutes | 30 minutes | 30 minutes |

On devices (PostgreSQL): an iPhone 17 (iOS 27.2) and an Android 16 emulator, both in Expo Go, passed first sync, a write on the phone, a change in the database, airplane mode, a minute in the background, and a force-quit with the server stopped. 5,000 rows inserted in one statement reached the phone in about 6 seconds. Three devices stayed in step.

## Load

Measured on 2026-12-15 on one Apple M5 laptop that ran the server, the database and every client together, with default settings. The clients were the real SDK in Node, one SQLite file each. These numbers show how it behaves, not the most it can do. The guide's Benchmarks page (`site/server/benchmarks.md`) has the full tables and the method.

| 20 tables, half of the rows in every client's scope | PostgreSQL 16 | MongoDB 7 |
| --- | --- | --- |
| First sync, 10 clients at once, 10,000 rows in all | 3 to 4 s | 2 s |
| First sync, 10 clients at once, 200,000 rows in all (100,000 each) | 23 to 25 s | 22 s |
| The same with 50 clients | 133 to 163 s | 133 to 144 s |
| 5,000 rows pushed by 10 clients at once, until saved | 3 s | 3 s |
| Every client equal to the database after each step | Yes, every run | Yes, every run |
| Server memory, highest | 86 MB | 249 MB |

SQL Server passed the same checks, with every client equal to the database in every run. Its times are not given: it ran under emulation on this laptop.

With the defaults, a change made on a device was in the database after 2 seconds (median) and on every other device after about 7. A change made in the database reached every device in 4 to 5 seconds, 10 at most. Those are the client's timers, not load; `intervalSeconds` sets how often a device asks.

On small boxes (the client in Node, 10,000 rows in scope): an arm64 container with 512 MiB and an ARMv7 container with 256 MiB and half a CPU both synced correctly, through a kill, a slow link, a ten minute outage and a stalled connection. In a two hour run the client's own memory stayed flat.

## Known limits

**Not tested yet**

- Long runs. No soak has run longer than 45 minutes on any database, and no load step longer than 3 minutes.
- Deletes, large rows and weak networks under load.
- MongoDB failover (a primary step-down under load) outside the fault tests, which this beta's Docker run skips.
- An upgrade from v0.2.0. Treat this beta as a new install.
- A release build of an app. The phone test used Expo Go, which loads the app from a computer each time it opens, so a cold start with no network is not proven. No real Android phone was used.
- SQL Server 2016, Azure SQL Database and Managed Instance; MongoDB 8.0 beyond a non-blocking test job.
- Peer carrying (device to device) is a design only. The link helper `carrier-sdk` has never run on a phone.

**How it behaves today**

- **Plan for seconds, not instant updates.** About 7 seconds from one device to all the others with the defaults. See Load above.
- **Under a burst the server turns some uploads away** (`503`, `busy` or, on SQL Server, `locked`). The client sends them again and all arrive. With PostgreSQL and SQL Server ten clients uploading at once is enough; `push.maxConcurrent` (default 8) and `push.lockTimeoutSeconds` set it.
- **On PostgreSQL the feed saves one source transaction at a time.** If the database is slow to commit (tens of milliseconds each) and writes keep coming, devices fall behind: in one run by up to 48 seconds, and they caught up by themselves. Watch `since_changes_feed_lag_seconds` on `/metrics`.
- **The first copy of an existing database takes time** before devices can sync: about 8 s (PostgreSQL) and 15 s (MongoDB) for 200,000 rows; SQL Server takes longer. The server logs each table as it finishes.
- **A device's scope is held on the device.** Nothing stops a token from covering more rows than a small device can hold. About 65 to 70 MB of SQLite for 100,000 rows of this size.

- **Whole rows, not fields.** Under `latest`, the later edit of a row wins whole. If one person renames a task and another ticks it later while offline, the rename is lost, and neither device is told. Field-level edits are on the roadmap, after the beta.
- **A row deleted on a device is not deleted on the server.** Use a column such as `deleted_at` and set it.
- **The app is not told that the server cannot be reached** until ten minutes of failed tries have passed. Until then the client keeps trying quietly.
- **"Synced" means the last sync caught up.** It does not count changes waiting on the device, and the client has no count of waiting changes to show.
- **After a long outage the client may take minutes to reconnect by itself:** the pause between tries grows to five minutes. A change in connectivity, the app coming to the foreground, or a call to `syncOnce()` starts a try at once.
- **`latest` compares the row's own timestamp column**, which a device fills from its own clock. A phone with a wrong clock wins or loses wrongly.
- **One client per database in an app.** Two clients push every change twice. The server now accepts that, but it is wasted work. In React Native, keep the client on `globalThis` so a development reload does not make a second one.
- **Setup for your own database is by hand.** The `quickstart/` folder brings up a working example in one command; for your own tables the guide walks through the config and the setup SQL. A C compiler is optional (`make build-nocgo`).
- **A restore of `since_changes` under a running server on PostgreSQL may be logged under the wrong cause.** If the restore removes the lease row while the feed is renewing it, the log says `cause=lease_expired` where it should say `restore_detected`. The server still starts a new generation and rebuilds; only the label differs. A restore can also be refused by PostgreSQL as a deadlock with a feed write; stop the server before a restore, or run the restore again.
- **This beta was tested on a developer machine,** with `make test-docker` and `npm run e2e:all`. CI on GitHub runs on pushes to `main` and on pull requests from the day the repositories became public.

## Before you put data on it

1. **Back up your database before every Since upgrade and before running a new `since setup`.** Test that the backup restores. An upgrade may change Since's own tables.
2. **No downgrade.** To go back to an older Since, restore the backup taken before the upgrade and run the older version.
3. **What Since keeps, and where.** Since writes only to its own `since` schema (`since_changes`; a collection of that name on MongoDB) and, on Postgres, a replication slot and publication. Include `since_changes` in your backups: its bookkeeping rows cannot be rebuilt. The local journal on the server's disk is disposable.
4. **What a restore does.** Restoring the database to an earlier point is safe: Since notices it and rebuilds `since_changes`; devices that had synced past the restore point are told (`409 restored`), push their waiting edits and download their scope again. Edits the server accepted after the restore point are lost with the restore.
5. **This release:** run `since setup` for a new install. Devices from an earlier version download again. The server accepts client v0.3.0-beta.1.
6. **The device's file holds unsent edits.** The client's SQLite file is the outbox. An app upgrade must not delete it.
7. **Removing Since** leaves your tables as they were: drop the `since` schema, and on Postgres the replication slot and publication; on SQL Server turn Change Tracking off where Since turned it on. A replication slot left behind keeps WAL growing.

## Reporting a problem

Send the server's log lines around the time (`pull`, `push`, `push rejected`, `token refused`), the client's events, the database and its version, and the smallest steps that show it.
