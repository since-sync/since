---
title: Server
nav_order: 4
has_children: true
---

# Server

<span class="label label-green">Available</span> for Postgres. <span class="label label-yellow">In development</span> for MongoDB and SQL Server.

The server is one program, `since`. It reads your database's change feed, answers three HTTP calls from devices (check, pull, push), and keeps its own state in one table in your database.

Read these in order:

1. [Quick start]({% link server/quick-start.md %}): run it against Postgres in about ten minutes.
2. [Databases]({% link server/databases.md %}): which databases work and what they need.
3. [Who sees what]({% link server/who-sees-what.md %}): scopes and tokens.
4. [Conflicts]({% link server/conflicts.md %}): the three rules.
5. [Running it]({% link server/running.md %}): Docker, systemd and checks.
6. [Logs and monitoring]({% link server/logs.md %}): what the lines mean.
7. [Small boxes and routers]({% link server/small-boxes.md %}): what runs on a device next to the clients.

{: .note }
Since is a preview. The protocol only adds fields and never changes the meaning of existing ones, but expect rough edges.
