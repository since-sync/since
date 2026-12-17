---
title: Benchmarks
parent: Server
nav_order: 8
description: "Measured load figures for Since: first sync for 10 to 50 devices, how long a change takes, bursts, memory and size."
---

# Benchmarks

These numbers show how Since behaves under load. They are not its capacity: everything ran on one laptop, and the laptop was the limit in the larger runs.

## How it was measured

- **Date and versions:** 2026-12-15, on the code that became `v0.3.0-beta.1` of the server and the client, with default settings everywhere.
- **Machine:** one Apple M5 laptop (10 cores, 32 GB) that ran the server, the database in Docker (8 CPUs, 7.75 GB) and every client at the same time.
- **Clients:** the real client SDK in Node with better-sqlite3, one process and one SQLite file per client.
- **Data:** 20 tables. Each has a UUID key, a `tenant_id`, an `updated_at` and five or six other columns of mixed types. Half of every table's rows are in the clients' scope, so each client receives 50% of the database.
- **Two sizes:** 10,000 rows in all (each client receives 5,000), and 200,000 rows in all (each client receives 100,000).
- **Check:** after every step each client was compared with the database, table by table, by content. Every client was equal in every run, on PostgreSQL, MongoDB and SQL Server.

SQL Server passed the same checks. Its times are left out: there is no SQL Server image for Apple chips, so it ran under emulation and its times say nothing about real hardware.

## First sync: many devices at once

All clients start at the same moment with an empty file.

| | PostgreSQL 16 | MongoDB 7 |
| --- | --- | --- |
| 10 clients, 5,000 rows each | 2.5 to 4.4 s | 2.1 to 2.2 s |
| 10 clients, 100,000 rows each | 23 to 25 s | 22 s |
| 25 clients, 100,000 rows each | 61 to 66 s | 59 to 60 s |
| 50 clients, 100,000 rows each | 133 to 163 s | 133 to 144 s |
| Rows delivered a second, all clients together | 33,000 to 44,000 | 37,000 to 45,000 |
| Rows a second for one client, 10 clients running | 4,300 to 4,700 | 4,700 to 4,800 |
| Download for 100,000 rows (compressed) | 8.2 MB in 201 requests | 7.4 MB in 201 requests |

From 10 to 50 clients the total stayed about the same: the laptop's CPU was 95 to 100% busy, mostly with the clients themselves. No request was turned away in any of these runs.

## Steady work: how long a change takes

For three minutes each of 10 clients writes one row a second, and a script writes 20 rows a second straight to the database. PostgreSQL, 10,000 rows:

| A change made... | Median | 95th | Slowest |
| --- | --- | --- | --- |
| on a device, until it is in the database | 2.0 s | 4.0 s | 4.0 s |
| in the database, until every device has it | 4.5 s | 5.1 s | 10.2 s |
| on one device, until every other device has it | 6.8 s | 9.0 s | 14.1 s |

These times come from the client's timers, not from load. A device pushes about two seconds after a write, and never more than four seconds after the first unsent write. A device that only reads asks the server every 10 seconds (`intervalSeconds`). The server used about 12% of one core and 40 MB of memory during this step.

On MongoDB the same step was measured only with the earlier client, which made a steadily writing device wait for the 10 second check: 5.0 s to the database and 6.0 to 6.7 s from the database to every device (median). It was not repeated with the current client.

## A burst: 10 devices push 500 rows each at once

| | PostgreSQL 16 | MongoDB 7 |
| --- | --- | --- |
| All 5,000 rows saved in the database | 3.2 s | 3.1 to 3.2 s |
| On every other device | 13 to 14 s | 14 to 15 s |
| Uploads the server turned away as busy (the client sent them again) | 2 | 0 |

PostgreSQL takes eight uploads at a time by default (`push.maxConcurrent`); MongoDB's default is 98. An upload that is turned away gets `503` with `busy`, and the client sends it again by itself.

## First copy of an existing database

When Since first meets a database that already holds rows, it copies their keys and versions into `since_changes` before devices can sync.

| | PostgreSQL 16 | MongoDB 7 |
| --- | --- | --- |
| 10,000 rows in 20 tables | 1.2 to 2.5 s | 1.2 to 1.4 s |
| 200,000 rows in 20 tables | 8 s | 15 s |

## Memory and size

| | PostgreSQL 16 | MongoDB 7 |
| --- | --- | --- |
| Server memory, steady work with 10 clients | about 40 MB | about 45 to 75 MB |
| Server memory, highest seen (50 clients in a first sync) | 86 MB | 249 MB |

On the device, 100,000 rows of this shape take about 65 to 70 MB of SQLite.

## Small boxes and a phone

- **An arm64 container with 2 CPUs and 512 MiB** (the size of a small industrial router), running the client in Node: first sync of 10,000 rows in 3.0 s with a peak of 82 MiB. In a two hour run with an edit every five seconds the client's own memory stayed flat (8.5 MB at the start, 11 MB at the end, measured after a forced clean-up) and the SQLite file did not grow.
- **An ARMv7 container with half a CPU and 256 MiB,** under emulation: first sync of 10,000 rows in 21 s. Both boxes ended exactly equal to the database after a kill in the middle of a sync, a slow link (500 ms each way, 50 kB/s), a ten minute outage and a stalled connection. The emulated memory figures are not given: the emulator itself used most of the limit.
- **An iPhone 17 in Expo Go:** 5,000 rows inserted in the database in one statement were on the phone about 6 seconds later.

## What was not measured

- Anything longer than three minutes of steady work, apart from the two hour small-box run.
- Deletes, large rows, weak networks under load, and more than one Since server.
- SQL Server on real hardware.
- A machine where the clients do not share the CPU with the server and the database. The first sync figures above are therefore the low end of what a server alone can do.

## What to take from it

- **Plan for seconds, not instant updates.** With the defaults a change takes about 7 seconds from one device to all the others. Lower `intervalSeconds` if you need it sooner; each device then asks more often.
- **A first sync is bounded by the device.** About 4,500 rows a second for one Node client here. A phone or a small box is slower.
- **The server is small.** Tens of MB in steady use.
- **Watch the feed.** `since_changes_feed_lag_seconds` on `/metrics` shows how far the server is behind the database. On PostgreSQL it can grow when the database is slow to commit and writes keep coming; in one early run devices were up to 48 seconds behind for two minutes and caught up by themselves.
