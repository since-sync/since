# Configuration

Since reads its configuration from two places: the database connection from the environment, and everything else from one JSON file. The file holds no secrets. The reference below is normative; the JSON Schema printed by `since schema` enforces the same rules in an editor, and `since check-config` enforces them from the command line.

## Database connection (environment)

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `SYNC_DB_TYPE` | yes | none | `postgres`, `mongodb`, `mysql`, `sqlserver` |
| `SYNC_DB_HOST` | yes | none | |
| `SYNC_DB_NAME` | yes | none | Database name |
| `SYNC_DB_USER` | yes | none | A least-privilege role |
| `SYNC_DB_PASSWORD` | yes | none | |
| `SYNC_DB_PORT` | no | 5432 / 27017 / 3306 / 1433 | By type |
| `SYNC_DB_SCHEMA` | no | `public` / `dbo` | Default namespace for every table; the config file's top-level `schema` overrides it. Postgres and SQL Server only; ignored elsewhere |
| `SYNC_DB_TLS` | no | `true` | `true` or `false` |
| `DATABASE_URL` | alternative | none | One connection URL instead of the above |

`DATABASE_URL` accepts `postgres://`, `postgresql://`, `mongodb://`, `mongodb+srv://`, `mysql://`, `mariadb://`, `sqlserver://`, and `mssql://`. The database name comes from the path, or from a `database=` query parameter for SQL Server. A query parameter of `sslmode`, `ssl`, `tls`, or `encrypt` set to `disable` or `false` turns TLS off. Any other query parameters are passed through to the driver untouched.

If both are set, every `SYNC_DB_*` variable that is present overrides the value parsed from `DATABASE_URL`. This lets a platform supply the URL while a secret store supplies the password.

Since never logs a password or a raw connection URL.

## Command line

| Command | Flags | Purpose |
| --- | --- | --- |
| `since serve` | `--config` (default `since.json`), `--listen` (default `:8080`) | Run the server. |
| `since check-config` | `--config`, `--offline` | Validate the file and the database, then exit. `--offline` checks the file alone and needs no database variables. |
| `since setup` | `--config`, `--role` | Print the SQL that prepares a Postgres database for Since (T-SQL for SQL Server, a mongosh script for MongoDB), then exit. It never connects. See [`since setup`](#since-setup). |
| `since alert-test` | `--config` | Send one sample report through `alerts.email`. |
| `since schema` | | Print the config file's JSON Schema. |
| `since version` | | Print the build version. `since --version` prints the same. |

## The config file

The file is JSON with `//` line comments allowed. Unknown fields are errors, so a typo cannot silently disable a table. Example:

```jsonc
{
  "mode": "pull",                          // "pull" | "pull-push"
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "https://auth.example.com/.well-known/jwks.json",
    "scopeClaim": "scope"
  },
  // Said once, inherited by every table below.
  "defaults": {
    "scopes": { "tenant_id": true, "site_id": true },
    "exclude": ["created_by", "updated_by"],
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": {
    "employees": { "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false }
  }
}
```

Three tables, three lines. `employees` takes the default scopes and conflict resolution and adds one exclusion; `training_records` reaches scope through its foreign key, so the default scopes do not apply; `shift_types` narrows its scope to tenant and refuses writes.

### Secret references

String values may reference the environment and the filesystem. References are resolved once, when the file is loaded.

| Form | Meaning |
| --- | --- |
| `${NAME}` | Replaced by the environment variable `NAME`. An unset variable is an error. Several references may appear in one value. |
| `file://path` | The whole value is replaced by the contents of `path`, with trailing whitespace removed. Relative paths resolve against the directory of the config file, so a deployment can move as a unit. `${NAME}` inside the path is expanded first. |

This works with Kubernetes secrets, Vault Agent, Infisical, and AWS Secrets Manager through their file or environment injectors, without a vendor SDK in the binary.

### Top level

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `mode` | `"pull"` or `"pull-push"` | `"pull"` | `pull` delivers changes and rejects every push. `pull-push` also accepts client writes on writable tables. |
| `schema` | string | `SYNC_DB_SCHEMA`, then `public` / `dbo` | The namespace every table lives in: a Postgres schema or a SQL Server schema. MongoDB ignores it, and `check-config` warns when it is set. A server-side detail like the host; clients see plain table names and never learn it. |
| `auth` | object | required | How client tokens are verified. |
| `defaults` | object | `{}` | Settings every table inherits unless it says otherwise. See [`defaults`](#defaults). |
| `tables` | object | required, at least one | The synced tables, by name. An entry may be `{}` when the defaults say everything. |
| `feed` | object | `{}` | How the change feed follows the source database: the Postgres publication and slot, the MongoDB stream's timing, the SQL Server poll. |
| `connections` | object | `{}` | Caps on connections to the source database. |
| `pull` | object | `{}` | Bounds on pull pages. |
| `changes` | object | `{}` | Tuning for Since's own change table. See [`changes`](#changes). |
| `disk` | object | `{}` | When the disk holding the local journal counts as nearly full. See [`disk`](#disk). |
| `log` | object | `{}` | What the server writes to its log. See [`log`](#log). |
| `alerts` | object | `{}` | Operator email. |

### `auth`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `issuer` | http(s) URL | required | The expected `iss` claim. |
| `jwks` | http(s) URL, JSON, or `secret:…` | required | Where to fetch the issuer's signing keys. A value that starts with `{` is taken as the key set itself, which is how a `file://` reference to a JWKS document is used. `secret:<at least 32 bytes>` verifies HS256 tokens with a shared secret, for internal issuers; use a `${ENV}` reference for the value. |
| `audience` | string | none | When set, the token's `aud` claim (a string or an array) must contain it. Set it whenever your issuer also issues tokens for other applications, so theirs are refused here. Left unset, `check-config` says "any audience" and the server logs a warning at startup. |
| `scopeClaim` | string | `"scope"` | The claim carrying the scope array, for example `["tenant:42", "site:7"]`. At most one value per dimension. A single string is accepted as a one-entry array. OIDC providers put their own space-separated `scope` string (`"openid profile"`) in a claim of that name; if yours does, name a different claim, such as `since_scope`. |
| `scopeCipher` | object | none | Optional. `{ "alg": "aes-256-gcm", "key": "${SCOPE_KEY}", "previousKeys": ["${SCOPE_KEY_OLD}"] }`. When set, the scope claim is ciphertext and is decrypted with this key (then each of `previousKeys`); see [Scope claim encryption](#scope-claim-encryption). |
| `deviceClaim` | claim name | none | Optional. A claim that identifies the device, such as `"did"`, so logs and alert reports can name the culprit. When the token carries it, it is used and the `Since-Device` header is ignored; otherwise the header is used, and logs mark which (`device_source`). It labels events only and never affects what a token may read or write. Device ids are cleaned to 64 characters of letters, digits and `- _ . :`. |

### Scope claim encryption

The JWT is yours: Since reads only the claims it is told to and never issues tokens of its own. A JWT is signed, not secret: anyone holding one can read its claims, and the signature is what stops them changing the scope. **We strongly recommend encrypting the scope claim's value** so that scope identifiers are never exposed in transit or in client storage; `scopeCipher` does this with no change to verification order: signature → issuer → expiry → decrypt the claim → parse the array. The plain array is accepted for teams that cannot change their issuer yet. The issuer encrypts the JSON array with AES-256-GCM under a shared 32-byte key and sets the claim to `base64url(nonce || ciphertext || tag)` with a 12-byte random nonce. A decryption failure rejects the token exactly like a bad signature, and a plain array is rejected when a cipher is configured, so there is no partial trust.

```jsonc
"auth": {
  "issuer": "https://auth.example.com",
  "jwks": "https://auth.example.com/.well-known/jwks.json",
  "scopeClaim": "scope",
  "scopeCipher": { "alg": "aes-256-gcm", "key": "${SCOPE_KEY}" }   // optional
}
```

#### Rotating the key

`previousKeys` is an optional list of keys in the same form as `key` (base64, 32 bytes, `${ENV}` and `file://` references work). Each is validated like `key`; an empty string, a key equal to the current key, or a key listed twice is refused. Old keys are only ever used to open things: a token's scope claim is decrypted with `key` first and then each previous key, and a cursor is opened the same way. New cursors are always sealed with `key`, never with a previous key. `previousKeys` does not affect the configuration hash.

To rotate:

1. Generate the new key and give it to your issuer.
2. In the configuration, set `key` to the new key and move the old one into `previousKeys`. Restart Since.
3. Tokens and cursors sealed with the old key keep working. Cursors are sealed again with the new key the next time a device's cursor moves.
4. Remove the old key from `previousKeys` once every token sealed with it has expired and any cursor still held under it is not worth keeping. A device whose cursor cannot be opened gets the 409 for a cursor that does not open, and downloads again. A token whose scope claim cannot be decrypted is refused like a bad signature.

Without `previousKeys`, rotating the key costs every device a new download.

`jwks` accepts three forms: an `https://` URL (fetched, cached for an hour, refreshed once on an unknown `kid`), an inline key set (typically `file://jwks.json`), or `secret:<value>` for HS256 tokens with a shared secret of at least 32 bytes. Shared secrets never verify RS/ES tokens and public keys never verify HS tokens.

### `defaults`

Most schemas use the same scope columns on every table and the same audit columns nobody wants synced. State them once:

| Field | Inherited when | Merge |
| --- | --- | --- |
| `scopes` | the table declares neither `scopes` nor `scopeFk` | Replaced, never merged: a table that names its own scopes names all of them. |
| `exclude` | always | Union. A default exclusion naming a column the table does not have is skipped, so `updated_by` can be excluded project-wide even if only half the tables carry it. A default exclusion that is a scope or foreign-key column on some table is an error naming that table. |
| `conflictResolution.strategy`, `.timestamp` | the table does not set them | Filled in. A table can change only the timestamp, for example when its edit time lives in `meta.modifiedAt`. |
| `writable` | the table does not set it | Filled in. |

`check-config` reports a mistake in `defaults` under `defaults.*`, and a mistake a table made itself under `tables.<name>.*`; an inherited setting is never reported as the table's error.

### `tables.<name>`

Each table reaches scope one of two ways: it has scope columns of its own (`scopes`), or it points at a table that does through a foreign key (`scopeFk`). Exactly one is set.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `scopes` | object of `column: true` | none | The columns that count as scope. A row is delivered only when every listed column matches the token. A table that lists only `tenant_id` matches on tenant and ignores site. A scope may be a one-level path into a json or jsonb column, written `column.key`, for example `"team._id": true`. The dimension clients carry in tokens is the full path (`team._id:<value>`). The column is delivered whole; only the key is compared. `false` delivers the whole table to every valid token, whatever its scope: for reference data such as statuses, units or a part catalog. Since does not judge what such a table holds; `check-config` and the server's startup print a red warning banner naming every table declared this way, and the log carries a warning for each. Such a table ignores `defaults.scopes`, cannot declare `scopeFk`, and is read-only to devices (`writable` defaults to `false`, and `true` is refused). Any key type is allowed. |
| `scopeFk` | one entry `{ column: table }` | none | Reach scope through a foreign key, one hop: the column on this table and the configured table it points at, for example `{ "employee_id": "employees" }`. The target must declare `scopes` itself. The file states the relationship so it reads on its own; the catalog check then confirms the database agrees. |
| `exclude` | array of column names | `[]` | Columns never delivered. All other columns sync. Scope columns, the `scopeFk` column, and the primary key cannot be excluded. |
| `conflictResolution` | object, or a strategy name | none; required for a writable table in `pull-push` mode | What happens to a pushed row whose key already exists. See [Conflict resolution](#conflict-resolution). Only consulted in `pull-push` mode. |
| `writable` | boolean | `true` | `false` marks reference data that never accepts client writes, whatever the mode. |

The `scopeFk` column carries the row's scope, so clients cannot change it on update; moving a child row to a parent in another site is a server-side operation.

### Conflict resolution

A device pushes each row whole. When a row with that key already exists and differs from the pushed row, the table's strategy decides whether the pushed row is written. A new key is inserted under every strategy, and a row identical to the database's is `applied` with nothing written under every strategy. The default strategy is `latest`, so every table devices write in `pull-push` mode names its timestamp column, in the table or in `defaults`, unless it sets `client` or `create-only`.

```jsonc
"conflictResolution": {
  "strategy": "latest",               // latest | client | create-only
  "timestamp": "updated_at"           // required for latest; a column or column.key
}
```

`"conflictResolution": "client"` and `"conflictResolution": "create-only"` are shorthand for a strategy with nothing else.

| Strategy | An incoming row for a key that already exists | Needs |
| --- | --- | --- |
| `latest` | Compares the incoming row's `timestamp` with the database row's at that moment, as instants (time zones respected). Incoming later or equal: written. Database later: not written, `conflict` with the database's row. RFC 3339 with or without a zone, a space instead of the `T`, and bare dates are all read; a time without a zone is UTC. An incoming row without a readable timestamp is `rejected` (`malformed`). | a timestamp column |
| `client` | Always written. No timestamp is compared. | nothing |
| `create-only` | Never written: devices create rows in this table but never change them (inspections, readings, signatures). `conflict` with the database's row. | nothing |

`latest` decides whole rows and trusts the timestamp as sent: Since never sets it, so the app sets it on every local write, and back-office writes that should win over devices set it too. Two people editing different columns of one row: the later timestamp wins the whole row and the other edit is lost. A device whose clock runs ahead wins until the clock is right. Times are compared at the precision each side carries: Postgres keeps microseconds and JavaScript milliseconds, so a row a device sends back unedited is a little older than the database's and loses, leaving the database's row in place. See [Push](api/push.md#strategies).

The `server` strategy and per-column rules (`"columns": { ... }`) were removed; `check-config` reports a file that still sets them, with a hint.

**Since picks a row; it never alters data.** Every strategy writes the device's row as it was sent, or nothing, and never judges what the values mean. Applying one twice gives the same row as applying it once, so a push retried after a lost response is always safe. Logic that depends on the data stays in your application: keeping the higher of two meter readings, or totalling parts consumed. Data that accumulates, or must survive alongside other edits, is not a column two devices edit: record each one as a row of its own (a `parts_used` row per use, a `work_order_notes` row per note). Rows created on different devices never conflict, and totals are a query, or reconciliation your server runs. Resolver functions you supply are on the [roadmap](../../design/roadmap.md).

On every table devices write that decides by `latest`, `check-config` verifies that the timestamp column exists, is a date or time column (or is a key in a json column), and is not a scope, foreign-key, or excluded column. A number column is an error. For a MongoDB collection whose fields declare no types, it warns that the type cannot be verified, and each pushed row's value is checked instead.

### `feed`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `publication` | identifier | `since_pub` | Postgres only. The publication the feed reads. It must include every configured table and publish insert, update, delete and truncate (the default for a new publication). MongoDB and SQL Server ignore it, and `check-config` warns when it is set. |
| `slot` | identifier | `since` | Postgres only. The replication slot Since owns. Created on first start; never share it between servers. MongoDB and SQL Server ignore it, and `check-config` warns when it is set. |
| `maxBackoffSeconds` | 1 to 3600 | `30` | The longest the feed waits between attempts to reconnect after the connection is lost. `0` or a negative number is an error that names the default. |
| `maxAwaitMillis` | 50 to 10000 | `500` | MongoDB only. How long an idle change stream waits for news before it answers, in milliseconds. It sets how late the last group before an idle period is applied. Postgres ignores it, and so does SQL Server (`check-config` warns). |
| `statusSeconds` | 1 to 3600 | `10` | How often the feed reports its position while the source is idle: the standby status interval on Postgres, and on MongoDB how often an idle stream's resume token is recorded. |
| `pollSeconds` | 1 to 60 | `1` | SQL Server only. The wait between polls of Change Tracking. When nothing changed, a poll is one small read of the current version and one of each table's minimum valid version, so the default costs an idle database almost nothing; it also sets how late a change reaches devices. Raise it to 2 to 5 on Azure SQL Database's serverless tier, where a poll every second keeps the database from auto-pausing. Postgres and MongoDB ignore it. |
| `pollSnapshotSeconds` | 1 to 3600 | `60` | SQL Server only. How long one poll may keep its snapshot open. A poll that reads longer (after an outage, say) reads the rest in short fresh snapshots, so `tempdb` does not hold row versions for long. Postgres and MongoDB ignore it. |
| `killHungWriter` | boolean | `false` | SQL Server only. Let a standby end the session of a writer that hangs inside a transaction holding the lease row. It needs the optional `VIEW SERVER STATE` and `ALTER ANY CONNECTION`. Off: Since logs the `KILL` line for a database administrator to run. Postgres and MongoDB ignore it. |

On a Postgres that other applications or other Since servers share, give each Since server its own `publication` and `slot` names.

### `connections`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `read` | 1 to 500 | `10` | Connections shared by pulls, checks and lookups. |
| `write` | 1 to 500 | `10` | Connections pushes write through, one per push in progress. |

Each is a cap. A push that finds every connection busy waits for one, and a pull waits at most 5 seconds and is then answered 503 `busy` with `Retry-After`, so a reconnect storm after a site outage cannot exhaust the database's `max_connections`. The replication connection is one more. Budget `read + write + 1` per Since server against `max_connections`.

### `push`

How long a push may wait on your database, and how many may run at once. Every field is optional; `0` or a negative number is an error that names the key and its default.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `lockTimeoutSeconds` | 1 to 3600 | `5` | The longest a push waits for a row another transaction holds (the office editing the same row, say). Set as `lock_timeout` on the push transaction (`SET LOCK_TIMEOUT` on SQL Server). MongoDB ignores it: a transaction does not wait for a document lock there, it conflicts at once. |
| `transactionSeconds` | 1 to 3600 | `30` | The longest one push transaction may run. Set as `statement_timeout` on the push transaction, and also as `transaction_timeout` on Postgres 17 and later. On SQL Server it is the deadline every statement of the push runs under (the server cancels the statement and the push rolls back). On MongoDB it is the deadline of every push operation and of the commit; keep it below the server's `transactionLifetimeLimitSeconds`. |
| `maxConcurrent` | 1 to 500 | `connections.write` minus 2, at least 1. On MongoDB the driver's `maxPoolSize` (100 unless the URL sets it) minus 2 | The most pushes in flight at once. A push that arrives when that many are running is not queued: it is answered `503` with `detail: busy` at once. |

```jsonc
"push": { "lockTimeoutSeconds": 3, "maxConcurrent": 6 }
```

A push that waits past `lockTimeoutSeconds`, or runs past `transactionSeconds`, is rolled back and answered `503` with `Retry-After` and `detail: locked`. A push that the database chooses to abort in a serialization failure or a deadlock (SQLSTATE `40001`, `40P01`) is run once more at once, as a new transaction that reads the rows again, after a short random delay; a second failure is answered `503` with `detail: contended`. In every case nothing of the push was written, the device sends the same request again after `Retry-After`, and none of them is the `source-unavailable` alert. They are counted in `since_push_contended_total` on `/metrics`, with a `reason` label (`contended`, `locked`, `busy`). Pulls and checks use their own connections and are not held up by a waiting push.

### `pull`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `maxRows` | positive integer | `2000` | The most rows one pull page carries, whatever `limit` a client asks for. |

```jsonc
"pull": { "maxRows": 5000 }
```

A larger page means fewer round trips on a first sync and a larger response to hold in memory, on the server and the device. Pages are capped by row count, not size; see [Large rows](api/pull.md#large-rows).

### `disk`

The local journal is a SQLite file that grows with the data. The `disk-low` warning fires when the free space on the disk holding it is under the smaller of two limits, so a small disk is judged by its share and a very large one by an absolute amount.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `lowPercent` | 1 to 100 | `5` | Free space, as a percent of the disk, under which it counts as nearly full. |
| `lowBytes` | positive integer | `1073741824` (1 GiB) | Free space, in bytes, under which it counts as nearly full. |

```jsonc
"disk": { "lowPercent": 10, "lowBytes": 5368709120 }   // under 10% or 5 GiB, whichever is smaller
```

`0` or a negative number is an error that names the key and its default. The check runs every 15 seconds, on the directory of `changes.localJournal`. `/metrics` carries `since_disk_free_bytes` and `since_disk_total_bytes` with a `path` label.

### `log`

Every pull and every push is one line in the server log at info level: who synced, when, and how much. A device also sends a check every few seconds; its line is logged at debug level, which the default log level hides, so a fleet does not flood the log.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `checks` | boolean | `false` | Log every check at info level instead of debug. |
| `file` | string | unset | Path of a log file. Unset keeps today's behaviour: stderr only. When set, every line also goes to this file, as JSON lines whatever stderr looks like. The directory is created (mode `0700`) if it is missing; a new file is created mode `0600`, and an existing file keeps its mode. A symbolic link at the path is refused on Linux and macOS. Use an absolute path. |
| `stderr` | boolean | `true` | With `file` set, `false` writes to the file only. It needs `file`. If the file cannot be written, lines go to stderr anyway until it can. |
| `maxSizeMB` | positive integer | `10` | Rotate when a line would take the file past this size. `0` or a negative number is refused with the default named. |
| `maxFiles` | positive integer | `5` | Rotated files kept (`since.log.1.gz` to `since.log.5.gz`, number 1 is the newest). The oldest is deleted when there are more. |
| `maxAgeDays` | non-negative integer | `0` | Delete rotated files last written more than this many days ago. `0` means no age limit. |
| `compress` | boolean | `true` | Gzip rotated files. With `false` they are named `since.log.1`, `since.log.2` and so on. |

```jsonc
"log": { "checks": true }   // one info line per check, as for pull and push

// An edge box that keeps its own logs: 4 files of 5 MB each at most, plus the current one
"log": { "file": "/var/lib/since/log/since.log", "maxSizeMB": 5, "maxFiles": 4 }
```

Logging to a file applies to `since serve` only. `/metrics` carries `since_log_write_errors_total` when `file` is set. SIGHUP reopens the file instead of stopping the server when `file` is set; without `file`, SIGHUP still stops it. `since check-config` refuses a log directory that is missing and cannot be created, or that the running user cannot write to, and warns when `maxSizeMB` times (`maxFiles` plus one) is more than the free space on that disk. How rotation, flushing and failures work is in [Keeping logs on the device](../deployment.md#keeping-logs-on-the-device).

See the Logs bullet under [Monitoring](../deployment.md#monitoring) for the fields of each line.

### `changes`

Tuning for `since.since_changes`, the table Since keeps in your database to record every change. Every field is optional. A field that is in the file must be a real value: `0` or a negative number (or `""` for `localJournal`) is an error that names the key and its default, for example `changes.retentionDays: 0 is not allowed; omit it for the default (90)`. Leave a key out to get its default.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `retentionDays` | positive integer | `90` | How long deleted entries are kept before they are purged. A device offline longer than this must download again. A tunable, not a limit: there is no maximum, and `0` or a negative number is refused with the default named. Live entries are never purged. |
| `purgeIntervalMinutes` | positive integer | `60` | How often the instance holding the writer lease purges. See [Housekeeping](#housekeeping-and-restores). |
| `purgeBatchPauseMillis` | non-negative integer | `0` | How long a purge pass sleeps between two batches, outside any transaction. `0` is no pause. A pause spreads the write-ahead log a large purge produces over more time; it does not reduce it. A negative number is refused with the default named. |
| `batchRows` | 1 to 1000000 | `5000` | The most rows one feed write transaction carries. A larger source transaction is applied in several batches. |
| `transactionSeconds` | 1 to 3600 | `30` | The longest any Since transaction on the table may stay open. Not shorter than `leaseRenewSeconds`. |
| `leaseSeconds` | 2 to 300 | `15` | How long the writer lease lasts without a renewal. Another instance takes over once it has expired. |
| `leaseRenewSeconds` | positive integer | `5`, or half of `leaseSeconds` when only the lease is set | How often the instance holding the lease renews it. Must be less than `leaseSeconds`, and at most half of it, so one missed renewal does not lose the lease. |
| `retryAfterSeconds` | 1 to 60 | `2` | The `Retry-After` a pull sends with an empty page. |
| `probeRows` | 1 to 100000 | `1000` | The keys one existence probe of a rebuild's delete phase asks the source about, in a single query. |
| `removedTables` | `"delete"` or `"keep"` | `"keep"` | What a rebuild does with the entries of a table that is no longer configured. `delete` marks its live entries deleted, so devices drop the rows; `keep` leaves them alone and logs the table names and counts. |
| `localJournal` | file path, or `false` | `"since-changes.db"` | The local copy of the change table, or `false` to turn it off. The file is readable by its owner alone (mode `0600`) and holds every scope's entries. The file is opened with an integrity check: a file up to 128 MiB is checked whole when the server starts (`PRAGMA quick_check`); a larger one is checked by its header alone, because the whole check reads the file (9.4 s for 1 GB with a cold cache, measured) and the server must start quickly. Every failed read of the file is followed by the whole check, whatever its size. A file that is corrupt, fails the check or is not a database is replaced like a missing one, at most once a second at first, then waiting twice as long after each replacement, up to five minutes, so a failing disk does not loop; meanwhile pulls read the database. Copy failures are logged once a minute with a count. `since_local_journal_behind_positions` on `/metrics` is how far the copy lags `applied_through`. |
| `localPollMillis` | 1 to 60000 | `250` | How often, in milliseconds, the local journal looks for `applied_through` having moved, to copy the new entries from `since_changes` into the local file. It is a poll interval for the copy only: it bounds how stale the local copy can be (`since_local_journal_behind_positions` on `/metrics` shows the lag), never what pulls return, because pulls read the database for anything the copy has not reached. Lower it for a fresher copy at the cost of more polling; raise it to poll less. Has no effect when `localJournal` is `false`. |

```jsonc
"changes": { "retentionDays": 30, "leaseSeconds": 20 }   // renew defaults to 10
```

The table itself is created by `since setup`, not by the server.

**The `journal` section was removed.** A file that still has a `journal` section is refused at start and by `check-config`, with one error per key, for example `journal.path: was removed with the old journal; remove it`. Delete the section: `changes.retentionDays` bounds how long deleted entries are kept, and `changes.localJournal` places the local copy. The old journal file can be deleted.

### `alerts`

Email for what devices cannot see. Optional; without it, the same events are in the log and on `/metrics` (see [deployment.md](../deployment.md#monitoring)).

```jsonc
"alerts": {
  "email": {
    "smtp": "smtp://since:${SMTP_PASSWORD}@smtp.example.com:587",
    "from": "Since <since@example.com>",
    "to": ["ops@example.com"],
    "digestMinutes": 60
  }
}
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `smtp` | URL | required | `smtp://host:587` upgrades with STARTTLS when the server offers it; `smtps://host:465` is TLS from the start. Credentials in the URL are sent only over an encrypted connection (or to localhost); a server that offers no AUTH is an error rather than a silent skip. |
| `from` | address | required | The sender, optionally with a display name. |
| `to` | array of addresses | required | Recipients. |
| `digestMinutes` | 60 to 1440 | `60` | How often the report goes out. |

**The report** goes out every `digestMinutes`, whether or not anything happened. Its arrival is the liveness signal: a server that is down cannot say so, so if reports stop, the server, its disk, or its mail path is broken. The subject says at a glance whether to open it: `report: all clear`, or `report: 4 push problems, 1 warnings`. Each report carries:

- **Server stats**: CPU peak and average over the window (sampled every 15 seconds, as a share of the cores the process may use, container limits respected), peak memory, and free space on the local journal's disk.
- **Push problems**: changes that were `rejected` or came back `conflict`, as counts by table, outcome and reason, the rows involved most often, and who sent them (the token's `sub`, and the `Since-Device` header when the app sends one).
- **Warnings**, such as a missing index.

No email ever contains row values. When the server shuts down with problems not yet reported, it sends a report then, so a restart loses nothing; a clean shutdown sends nothing extra. At the default interval that is 24 emails a day per server; set `1440` for one a day.

**Immediate notices**, one per event and at most one per kind every 15 minutes (repeats are counted into the next), each with the server stats attached:

| Event | When |
| --- | --- |
| `feed-down` | The change feed has made no progress for 2 minutes: disconnected, or failing on the same transaction at every reconnect. |
| `slot-at-risk` | The replication slot holds more WAL than `max_slot_wal_keep_size` allows (`unreserved`), or Postgres has invalidated it (`lost`). |
| `feed-stopped` | The feed hit an error it cannot retry and the server is exiting. |
| `schema-changed` | A configured table's columns changed under the running server; restart it. |
| `disk-low` | Not an immediate notice: a warning in the next report, and a log line, when the disk holding the local journal has free space under the smaller of `disk.lowPercent` and `disk.lowBytes` (5% or 1 GiB by default). A full disk stops the local journal. Repeated at most once an hour while the disk stays low. |

`check-config` validates the block without sending anything; `since alert-test --config since.json` sends a sample report with live stats, to prove the settings work and show what the report looks like.

### Compression

Nothing to configure. Pull and push responses are compressed when the device's `Accept-Encoding` allows it (zstd preferred, then gzip); see [Compression](api/pull.md#compression) and [Sizing](../deployment.md#sizing).

## Validation

Validation has two layers, and a configuration is valid only when both pass. The first needs no database and catches typos and broken references instantly. The second connects and confirms that everything the file names is true of the database.

**Layer 1: the file against itself.** Runs on every load.

- the file parses, with line and column on a syntax error;
- every field is known, with a suggestion for likely typos;
- every `${NAME}` and `file://` reference resolves;
- `mode`, `conflictResolution` strategies, and the auth URLs have valid values; in `pull-push` mode every writable table deciding by `latest` names a timestamp, itself or through `defaults` (a read-only or `create-only` table never reads it);
- every table has exactly one of `scopes` and `scopeFk`;
- every `scopeFk` target is a configured table that declares `scopes` (one hop);
- no scope column or `scopeFk` column is excluded;
- the timestamp column is not a scope, `scopeFk` or excluded column;
- `pull.maxRows` is not negative, and `connections.read` and `connections.write` are at most 500; a number left out or set to `0` takes its default;
- the `disk` values are not `0` or negative, and `lowPercent` is at most 100;
- the `changes` values are inside their bounds, a `changes` key that is present is not `0`, negative or (for `localJournal`) empty, `leaseRenewSeconds` is less than `leaseSeconds` (and at most half of it), and `transactionSeconds` is not shorter than `leaseRenewSeconds`;
- the database connection is complete and the type is supported (`check-config --offline` skips this when no connection variable is set).

**Layer 2: the file against the catalog.** Connects with the configured role and reads metadata only; it never reads rows.

- every configured table exists in the schema and has a single-column primary key; on a table devices write it must be a UUID (Postgres `uuid`, SQL Server `uniqueidentifier`, MongoDB `_id` as ObjectId or binary UUID), while a table devices only read (`writable: false`, or a `pull` server) may keep an integer or text key; a composite key is always an error;
- every `scopes` column and every `exclude` column exists (a misspelled exclusion would otherwise leak the column forever);
- every `scopeFk` column exists and, where the database declares foreign keys, its constraint points at the configured target table (a mismatch is an error; a schema with no declared foreign keys passes on the file's word);
- on a writable `latest` table, the timestamp column exists and is a date or time column (a key in a json column is checked at push time);
- the change feed is enabled and readable by the role: on SQL Server 2016 or later (compatibility level 130 or later), snapshot isolation and Change Tracking on the database and on every configured table (with a retention of at least an hour and ten polls), every table with a primary key, the connection on the primary; `wal_level=logical`, the `REPLICATION` attribute on the role, and the configured publication (`since_pub` by default) on Postgres; on MongoDB a replica set (not a standalone server and not `mongos`) running 7.0 or later, with `changeStream`, `find`, `listCollections` and `listIndexes` on the database; row-format binlog on MySQL; on Postgres the configured publication must also include every configured table, with every column and no row filter, and must publish insert, update, delete and truncate, and a replication slot of the configured name, if one exists, must belong to this database;
- the role can use the schema and read every configured table (`USAGE` and `SELECT`);
- on Postgres, `since.since_changes` exists with its columns, primary key and four indexes, the role has `USAGE` on the `since` schema and `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the table, and the four bookkeeping rows are present; anything missing names `since setup`;
- in `pull-push` mode the role can write to every writable table (on MongoDB, `insert` and `update` on the collection);
- on MongoDB, `since_changes` and `since_locks` exist with the simple collation, `since_changes` has its five indexes (name, keys, uniqueness, partial filter), the five bookkeeping documents and the 4,096 lock buckets are present, and the role holds the actions listed on [the connector page](../connectors/mongodb.md#the-role-and-its-privileges); every configured collection exists and is a collection (not a view or a time-series collection), a collection devices write is not capped, its `_id` has a supported type and no document has another (a time-bounded probe), no scope or `scopeFk` field is below the top level, `changes.transactionSeconds` and `push.transactionSeconds` are below the server's `transactionLifetimeLimitSeconds` when the role can read it, and the connection URL's `readPreference` is `primary`.

Layer 2 also produces warnings, which never block. On SQL Server they include: Change Tracking retention below a day, `AUTO_CLEANUP` off, whether `READ_COMMITTED_SNAPSHOT` is on, `rowversion` columns left out and computed columns that are read-only, a read-only table with a case-insensitive key, the edition (on Express, the database size against the 10 GB cap), configuration keys SQL Server ignores (`feed.publication`, `feed.slot`, `feed.maxAwaitMillis`), and the optional rights. Each check that fails prints the answer to the question a database administrator will ask about it. On MongoDB they include: configuration keys MongoDB ignores (`schema`, `feed.publication`, `feed.slot`, `push.lockTimeoutSeconds`), `readConcernLevel` or `w` in the URL, a missing `insert` on `since_locks`, missing optional privileges, the oplog window and `minSnapshotHistoryWindowInSeconds` (or that they are not readable with this role), and the count of `scopeFk` children whose parent document is missing (`check-config` only). In general: a scope column or `scopeFk` column without an index, reported with the `CREATE INDEX` statement for that database ready to paste, a timestamp column whose type cannot be verified (a MongoDB collection without declared types), and on Postgres a publication that is `FOR ALL TABLES`, that also publishes tables nobody configured, or that lacks `truncate` in its `publish` option (each with the statement that fixes it).

`check-config` also reads your configured tables for one more warning: for every declared foreign key between two configured tables it counts the rows that point at a row in another scope, because a device in one scope never receives the row it references. The count joins the two tables, and each join is limited to 30 seconds (a join that does not finish is reported as such). `since serve` never runs this scan, so a start is not slowed by large tables.

All problems from both layers are reported together, each with the path to the field that caused it.

**Where it runs**

| Command | Layer 1 | Layer 2 |
| --- | --- | --- |
| `since check-config` | yes | yes, including the cross-scope count; `--offline` skips it for CI without database access |
| `since serve` at startup | yes | yes, without the cross-scope count; the server refuses to start on any failure |

### Housekeeping and restores

The instance holding the writer lease purges `since_changes` on its own, once when it starts feeding and then every `changes.purgeIntervalMinutes`, between feed transactions. A pass deletes the entries marked deleted whose change is older than `changes.retentionDays`, lowest position first, in batches of `changes.batchRows`; each batch is one short transaction (cut off at `changes.transactionSeconds`; a batch that is cut off is retried at half the size), and the purge horizon moves to the highest position purged in the same transaction. Live entries are never purged, so the entries of a removed table stay under `removedTables: keep`. The oldest generation rows whose whole range lies below the horizon are purged too, and the newest is always kept; Since's other bookkeeping rows are never touched. The log carries `purge starting` and `purge finished` (rows, horizon, duration), and `/metrics` carries `since_changes_purge_horizon` and `since_changes_purged_total`. The local journal trims with the same rule: it drops a deleted entry only when it is at or below the horizon and its change is older than `changes.retentionDays`, so a young deleted entry below the horizon stays in the copy as it stays in the table.

A cursor below the horizon answers 409 `purged`. A cursor whose generation is unknown, or whose position lies beyond what its generation recorded, answers 409 `restored`: the database went back to an earlier point (a point-in-time restore or a disk snapshot). The lease holder records the position counter in its generation row on every renewal, and each new generation starts after the counter as the restored database holds it, so cursors from the lost stretch stay refused while the positions are handed out again. A failover that loses nothing keeps every generation and answers no 409. The change history was rebuilt and the cursor is past the rebuilt range: that is all `restored` says, whatever caused the rebuild. Each new generation is logged on the `writer lease acquired` line with `generation`, `previous generation` and, when the feed knows why, a `cause`: `restore_detected`, `token_lost`, `operator_rebuild` (`since rebuild`), `operator_purge` (`since purge`), `first_acquire` (the first lease of a new `since_changes`), `restart` (a new process took a free lease), `takeover` (a new process waited for another instance's lease and took it) or `lease_expired` (the lease ran out or was taken over, and is taken again). The `rebuild-needed` line carries the same `cause` for a lost slot or resume token. A 409 is joined to its bump by those numbers and the time. `since check-config` prints the cluster identity, the number of generations and the horizon.

`since purge [-config FILE]` runs one pass on demand. Like `since rebuild`, it takes the writer lease (waiting while a running serve holds it), and releases it when the pass ends.

## Changing the configuration

Edit the file and restart the server. The new process validates the file and the catalog before it serves anything, and refuses to start if either fails, so run `since check-config` against the edited file first. During a rolling restart the new process waits for the old one to give up the writer lease, then takes over. Clients keep their cursors across restarts.

### Adding and removing tables

Adding a table to `tables` and restarting rebuilds that table before the feed resumes: its rows are written to `since_changes` at new positions, so every device, whatever its cursor, receives them on its next pull. Removing a table does nothing to devices that already hold its rows unless `changes.removedTables` is `delete`: then the next start marks the table's live entries deleted, devices receive the deletes and drop the rows (a device ignores a delete for a table it does not have). That holds whenever the table has live entries and is not configured, however it came to be: it is checked at every start, not only at the start after the edit. With `keep` the entries stay and are not sent. Either way, adding the table to `tables` again rebuilds it like a new table: the first start that found the table removed forgot its stored hash (even if that start was stopped before its rebuild ended), so the scan runs and writes every live row at a new position, even where a kept entry still matches its row. Every device, whatever its cursor, then receives the table's current rows on its next pull, including a device installed while the table was not configured, and the rows that changed, were inserted or were deleted in between. The exception is an instance that serves devices without the table but never holds the writer lease, such as a standby during a rolling change: it never starts the feed, so nothing is forgotten, and a device installed through it misses the table's rows. Change every instance's configuration together, or start the lease holder with the new configuration first.

`since check-config` says what the next start will do, under `since_changes, at the next start of serve:`, for each added or changed table and each removed table with live entries, with the count.

### Changing the schema

Since reads each table's columns once, at startup, and names them in every query; it never selects `*`. A column added while the server runs is not sent to devices until the next restart. This is on purpose: Since is the barrier between your database and your apps, and a device should never receive a column its local schema does not expect, nor a sensitive column nobody has decided to `exclude` yet.

To add a column that devices should receive:

1. Ship an app version that can store it, or ignores columns it does not know.
2. Add the column in the database. Add it to `exclude` if devices should never see it.
3. Run `since check-config`, then restart the server.

Until the restart, the change is reported as `schema-changed` in the log and by email. Pull and push keep working on the columns read at startup, and versions stay consistent between them. Removing or renaming a synced column also needs a restart, and the app must stop relying on the old name first.

## `since setup`

For SQL Server, `since setup` prints T-SQL instead (see [the SQL Server connector](../connectors/sqlserver.md#setting-up)): snapshot isolation and Change Tracking on the database, Change Tracking on each synced table, the `since` schema with `since_changes`, its indexes and bookkeeping rows, and, with `-role`, the `since_sync` role granted to that user. It never connects, only adds, and prints the same bytes for the same inputs. Apply it with `sqlcmd -b -S server -d app -i since-setup.sql`.

For MongoDB, `since setup` prints a mongosh script instead (see [the MongoDB connector](../connectors/mongodb.md#setting-up)): the `since_changes` and `since_locks` collections, the indexes, the bookkeeping documents and lock buckets, and, with `-role`, the `since_sync` role granted to that user. It never connects, only adds, and prints the same bytes for the same inputs. Apply it with `mongosh "$ADMIN_URI" --file since-setup.js`. The rest of this section describes the Postgres script.

`since setup` prints the SQL that prepares a Postgres database for Since: the `since` schema and its `since_changes` table with indexes and autovacuum settings, the grants for the role Since connects as, the bookkeeping rows, and the publication over the configured tables. It never connects. A database administrator reads the output and applies it:

```sh
since setup -config since.json -role since | psql -v ON_ERROR_STOP=1 -U postgres -d mydb
since setup -config since.json -role since > since-setup.sql   # give the file to your DBA
```

`-role` defaults to `SYNC_DB_USER` (or the user in `DATABASE_URL`). Setup needs no secrets: it reads only the schema, the tables and the feed publication from the file, so a `${VAR}` or `file://` reference that cannot be resolved where you run it is left alone. A file that does not parse, or whose tables, feed or changes sections are wrong, still fails.

The script only adds. It runs as two transactions: the schema block first, then the publication block, which creates the publication when it does not exist and otherwise adds the configured tables that are missing from it. It never drops anything, never removes a table from a publication and never changes the `publish` option of a publication that exists (`check-config` warns when one lacks `truncate`). A publication created `FOR ALL TABLES` is refused with three steps: stop Since, run `DROP PUBLICATION "<name>";`, and run the script again. Running the script again after adding a table to the config adds that table and changes nothing else.

`ALTER PUBLICATION ... ADD TABLE` takes a `ShareUpdateExclusive` lock on the table. The lock is brief; it blocks DDL and `VACUUM` on that table while it is held and never blocks the application's reads or writes.

## PostgreSQL setup

What the database needs before `check-config` passes layer 2. Run as a superuser once. Since's own table, its grants and the publication come from [`since setup`](#since-setup); the rest is yours.

```sql
-- postgresql.conf, then restart:
--   wal_level = logical

CREATE ROLE since LOGIN PASSWORD '...' REPLICATION;
-- Amazon RDS and Aurora: CREATE ROLE since LOGIN PASSWORD '...'; GRANT rds_replication TO since;
GRANT USAGE ON SCHEMA public TO since;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO since;
-- pull-push mode only, and only the tables that accept client writes:
GRANT INSERT, UPDATE ON employees, training_records TO since;
```

Then run `since setup` (above) to create `since.since_changes` and the publication.

Layer 2 reads `pg_catalog`: `pg_class`, `pg_attribute`, `pg_constraint`, `pg_index`, `pg_publication`, `pg_roles`, and `has_table_privilege`; it reads the four bookkeeping rows of `since.since_changes`; and `check-config` alone also joins configured tables for the cross-scope count described under [Validation](#validation). Nothing else selects from a configured table. Index suggestions use `CREATE INDEX CONCURRENTLY` so they can be pasted against a live database.

Example output against a schema with two missing indexes:

```
catalog: ok, 2 warning(s)
  tables.shift_types: scope columns (tenant_id) have no covering index; bootstrap will scan the table
      CREATE INDEX CONCURRENTLY "shift_types_tenant_id_idx" ON "shift_types" ("tenant_id");
  tables.training_records: scopeFk column "employee_id" is not indexed; the scope lookup on every change and the bootstrap join will scan
      CREATE INDEX CONCURRENTLY "training_records_employee_id_idx" ON "training_records" ("employee_id");
```
