---
title: Databases
parent: Server
nav_order: 2
description: "Which databases Since supports (Postgres, MongoDB, SQL Server), what each needs, and what is experimental."
---

# Databases

<span class="label label-green">Available</span> Postgres. <span class="label label-yellow">In development</span> MongoDB and SQL Server. <span class="label label-blue">Planned</span> MySQL.

| Database | Status | What it needs |
| --- | --- | --- |
| PostgreSQL | <span class="label label-green">Available</span> | Logical replication (`wal_level = logical`). Tested on 16 and 17. |
| MongoDB | <span class="label label-yellow">In development</span> | A replica set, a single node is enough, version 7.0 or later. Not standalone servers, sharded clusters, or views. |
| SQL Server | <span class="label label-yellow">In development</span> | SQL Server 2016 or later, Azure SQL Database, or Managed Instance, with Change Tracking. No CDC and no Enterprise edition. |
| MySQL | <span class="label label-blue">Planned</span> | Nothing yet. |

## Keys

Every table that devices write needs a single-column UUID primary key. Devices create rows offline and make their own keys, so the key must not depend on the server.

Tables that devices only read (`writable: false`) keep any single-column key. On SQL Server the same rule reads: a writable table needs a single `uniqueidentifier` key, other single keys are read-only, and composite keys are not supported.

## What Since adds to your database

On Postgres, Since adds one table, `since.since_changes`, in a schema named `since`, and one publication that lists your synced tables. It adds nothing to your tables.

{: .note }
For a SQL Server example, see [SQL Server example]({% link examples/sql-server.md %}).
