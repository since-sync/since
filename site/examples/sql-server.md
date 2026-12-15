---
title: SQL Server
parent: Examples
nav_order: 9
---

# SQL Server

<span class="label label-yellow">In development</span> Experimental. SQL Server 2016 or later, Azure SQL Database, or Managed Instance.

This example follows the connector page. It needs a database administrator, and a table you have prepared.

## Try it with Docker

If you have no SQL Server, run the image the project's own design notes name (`mcr.microsoft.com/mssql/server:2022-latest`, with `MSSQL_PID=Developer`, which is free for development and test). Docker Desktop must be running:

```sh
docker run -d --name since-mssql -p 1433:1433 \
  -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e 'MSSQL_SA_PASSWORD=YourStrong!Passw0rd' \
  mcr.microsoft.com/mssql/server:2022-latest
brew install sqlcmd
```

Wait about 30 seconds. Then `sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -Q "SELECT 1"` should print a table with `1`. Remove the container later with `docker rm -f since-mssql`.

{: .warning }
**Apple chips.** The image is built for x86-64. On a Mac with an Apple chip it may need Rosetta enabled in Docker Desktop (Settings, General, "Use Rosetta for x86_64/amd64 emulation on Apple Silicon"); the project's design notes say it then runs under x86 emulation, slower but correct. **Not tested.**

The sample table below is for trying the steps. It is not from the project's sources. Its shape (a `uniqueidentifier` key, a `team_id` scope column and an `updated_at` time) is what the config below needs. In the Docker case the commands are:

```sh
sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -b -Q "CREATE DATABASE app"
sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -b -d app -Q "
CREATE TABLE dbo.tasks (
  id uniqueidentifier NOT NULL PRIMARY KEY DEFAULT NEWID(),
  team_id nvarchar(50) NOT NULL,
  title nvarchar(200) NOT NULL,
  done bit NOT NULL DEFAULT 0,
  notes nvarchar(max) NOT NULL DEFAULT '',
  updated_at datetimeoffset NOT NULL DEFAULT SYSDATETIMEOFFSET());
INSERT INTO dbo.tasks (team_id, title) VALUES ('red', 'Buy milk'), ('red', 'Fix the gate'), ('blue', 'Not yours');"
```

You should see `(3 rows affected)`.

### The key rule

A table that devices write needs a single `uniqueidentifier` primary key. A table with any other single-column key (an `int`, a `varchar`, and so on) can be synced, but only read-only (`writable: false`). A composite key is not supported on any table.

## Step 1: The config

This shape follows the config reference. Save it as `since-sqlserver.json`:

```json
{
  "mode": "pull-push",
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "secret:${SINCE_JWT_SECRET}"
  },
  "defaults": {
    "scopes": { "team_id": true },
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": {
    "tasks": {}
  }
}
```

The connection does not go in the file. Set these variables:

```sh
export SYNC_DB_TYPE=sqlserver SYNC_DB_HOST=your-server SYNC_DB_PORT=1433 SYNC_DB_NAME=app \
       SYNC_DB_USER=since SYNC_DB_PASSWORD='your-password'
export SINCE_JWT_SECRET=$(openssl rand -hex 32)
```

The config reference gives the default port for SQL Server as 1433.

### Connecting

The connection is encrypted by default (`SYNC_DB_TLS` defaults to `true`), and Since checks the server's certificate. The Docker image uses a certificate that it made itself, so the first `check-config` stops with `x509: certificate ... not valid for any names`. The error message names the fixes. There are two:

- **Trust the server's certificate authority (use this for a real server).** Use a `DATABASE_URL` in place of the separate variables, with the authority's file in its query: `export DATABASE_URL='sqlserver://since:your-password@your-server:1433?database=app&certificate=/path/to/ca.pem'`. If the certificate names another host than the one you connect to, add `hostNameInCertificate=NAME`.
- **Turn the check off (labs only).** For the Docker try-out, add `TrustServerCertificate=true` to the query of `DATABASE_URL` (the connection stays encrypted but accepts any certificate), or set `SYNC_DB_TLS=false` (no encryption at all). Both are for a lab or a laptop. Never use either against a server with real data.

## Step 2: Create the login and user

Give this to your database administrator. It is from the connector page:

```sql
CREATE LOGIN since WITH PASSWORD = '...';
CREATE USER since FOR LOGIN since;
```

The user is created inside the application database, so run it with `-d app` (or `USE app;` first). For the Docker try-out, with a password that meets SQL Server's rules (for example `Since#Pass123`, then use the same one in `SYNC_DB_PASSWORD`):

```sh
sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -b -Q "CREATE LOGIN since WITH PASSWORD = 'Since#Pass123'"
sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -b -d app -Q "CREATE USER since FOR LOGIN since"
```

## Step 3: Print the setup script

```sh
./since setup -config since-sqlserver.json -role since > since-setup.sql
```

Review the file. `since setup` never connects.

## Step 4: Apply it as an administrator

```sh
sqlcmd -b -S "$SERVER" -d app -i since-setup.sql
```

`$SERVER` is your server's name. For the Docker try-out use `sqlcmd -b -S localhost -U sa -P 'YourStrong!Passw0rd' -C -d app -i since-setup.sql`. The setup script turns on snapshot isolation and Change Tracking, and creates the `since` schema. It adds nothing to your tables.

## Step 5: Check and start

```sh
./since check-config -config since-sqlserver.json
./since serve -config since-sqlserver.json
```

Each check that fails prints the answer to what your database administrator will ask. On the sample table, `check-config` ends with `catalog: ok` and a few warnings (for example, no index on `team_id`, and `READ_COMMITTED_SNAPSHOT` off). They are advice, not errors. Then pull with a token as on the [quick start]({% link server/quick-start.md %}): the `red` token should list `Buy milk` and `Fix the gate`.

## Money, purge and rebuild, and retention

- **Money.** A `money` or `smallmoney` column reaches devices as a number with four decimals, such as `1234.5600`, never as text like `"$1,234.56"`. Devices send amounts back the same way.
- **Purge and rebuild.** `since purge` and `since rebuild` work on SQL Server as on Postgres. They take the writer lease, so they wait until a running `serve` has stopped.
- **Retention.** The setup script keeps 2 days of Change Tracking history. If Since is down for longer than that, it rebuilds the affected tables when it starts again (devices do not download everything again). Raise it with `ALTER DATABASE CURRENT SET CHANGE_TRACKING (CHANGE_RETENTION = 7 DAYS)` if Since may be down over a long weekend.

## Limits

- No SQL Server 2014 or earlier, no readable secondary, no `xml`, `sql_variant`, `hierarchyid`, `geography` or `geometry` columns in a synced table, no composite keys, and no memory-optimized tables.
- `rowversion` and computed columns are read, not written.
