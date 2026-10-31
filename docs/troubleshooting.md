# Troubleshooting

Problems by where they show up: `check-config`, server startup, the server log, and the responses devices get. Messages are quoted as Since prints them, so you can search this page for the line in front of you.

## `check-config` and startup

`since serve` runs the same checks as `since check-config` and refuses to start if any fail. Every problem is reported at once with the path of the field that caused it, and database problems come with the statement that fixes them.

### Database connection

| Message | Fix |
| --- | --- |
| `database connection is not configured` | Set `SYNC_DB_TYPE`, `SYNC_DB_HOST`, `SYNC_DB_NAME`, `SYNC_DB_USER`, `SYNC_DB_PASSWORD`, or `DATABASE_URL`. The connection never comes from the config file. |
| `database connection is incomplete: missing ...` | Set the variable named. |
| `pq: SSL is not enabled on the server` | A local database without TLS: set `SYNC_DB_TLS=false`. Keep TLS on everywhere else. |
| `serve supports postgres today; ... is catalog-only` | Only PostgreSQL can be served yet. `check-config` can validate a MongoDB setup. |

### Tables and keys

| Message | Fix |
| --- | --- |
| `table does not exist in the configured schema` | Check the name, and the schema: top-level `schema` in the file, else `SYNC_DB_SCHEMA`, else `public`. |
| `primary key "id" is integer; Since requires a single-column UUID primary key on every table devices write` | Devices mint keys offline, so keys must be UUIDs where they create rows. If devices only read the table, set `writable: false` and keep the key. Otherwise see [Migrating to UUID keys](#migrating-to-uuid-keys). |
| `primary key is composite (...)` | Add a single `uuid` key column and make the old key a unique constraint. |
| `table has no primary key` | Add one: `ALTER TABLE t ADD COLUMN id uuid PRIMARY KEY DEFAULT gen_random_uuid();` |
| `exclude: column "..." does not exist; a misspelled exclusion would leak the column` | Fix the spelling. An exclusion that names nothing would let the real column sync. |
| `declare scope columns (scopes) or a one-hop foreign key to a scoped table (scopeFk), or set defaults.scopes` | Every table needs a way to know whose rows are whose. |
| `scopeFk.<col>: column has no foreign-key constraint` | Declare the foreign key in the database, or point `scopeFk` at a table that does. |
| `the database role cannot write to this table; grant INSERT, UPDATE or set writable: false` | Only in `pull-push` mode, only for writable tables. |
| `conflictResolution.timestamp: required: latest is the default strategy` | In `pull-push` mode a writable table uses `latest` unless it says otherwise, and `latest` compares a timestamp column. Name it (`"timestamp": "updated_at"`, in the table or in `defaults`), or set `"client"` or `"create-only"`. See [Conflict resolution](reference/configuration.md#conflict-resolution). |
| `conflictResolution.strategy: "server" was replaced` | The `server` strategy was removed. Use `latest` (the later timestamp wins), `client`, or `create-only` (devices never change existing rows). |
| `conflictResolution.columns: per-column rules were removed` | The table's strategy decides the whole row. Delete the setting. |
| `conflictResolution.timestamp: column "..." is ...; the edit time must be a date or time column` | The timestamp must be a date or time column, or a key in a json column. Number columns are not accepted. |

### Change feed (Postgres)

| Message | Fix |
| --- | --- |
| `wal_level is "replica"; set wal_level = logical in postgresql.conf and restart the server` | Managed services: `rds.logical_replication = 1` (RDS, Aurora), `cloudsql.logical_decoding = on` (Cloud SQL), logical replication in Neon's project settings. All need a restart. |
| `role "since" cannot open a replication connection` | `ALTER ROLE since REPLICATION;`. On RDS and Aurora: `GRANT rds_replication TO since;`. |
| `publication "since_pub" does not exist` | `CREATE PUBLICATION since_pub FOR ALL TABLES;`, or `FOR TABLE` with your synced tables. |
| `publication "since_pub" does not include ...` | `ALTER PUBLICATION since_pub ADD TABLE ...;` |
| `publication ... must publish insert, update, delete and truncate` | Without truncate, a `TRUNCATE` never reaches devices and they keep rows the table no longer has. | Run the `ALTER PUBLICATION` statement in the message. |
| `replication slot ... belongs to database ...` | Another database on the same server already has a slot of that name, often a second environment using the defaults. | Set `feed.slot` (and `feed.publication`) to names of their own. |
| `the database role cannot use schema ...` / `cannot read this table` | Since's role lacks `USAGE` on the schema or `SELECT` on the table; every pull of it would fail. | Run the `GRANT` statement in the message. |
| `publication ... filters rows of ...` / `does not publish every column of ...` | Since needs every row and column of a synced table. Remove the `WHERE` clause or column list. Use `exclude` to keep columns off devices. |
| `deletes and scope changes can only be stamped from the old row, which needs REPLICA IDENTITY FULL` | `ALTER TABLE ... REPLICA IDENTITY FULL;` for each synced table. |
| `partitioned table(s) ... are not supported by the feed yet` | Configure the partitions as tables, or wait for partitioned-table support. |

### Journal

| Message | Fix |
| --- | --- |
| `journal ... is accessible to group or others (mode 0644); run: chmod 600 ...` | Run the `chmod` shown. The journal holds keys and scopes and is private to the server. |
| `... SQLite locking is unreliable there and corrupts silently; put the journal on local or block storage` | The journal is on NFS, SMB or a cluster filesystem. Move it to a local disk or a block volume (EBS, Persistent Disk, Azure Disk, a Docker volume). |
| `journal is in use by another since server; waiting for it to stop` (warning) | Another server holds this journal. The lock covers the journal's whole directory, not just the file. Expected during a rolling update; otherwise stop the other process, or give each server its own journal **directory** and its own `feed.slot`. |
| `journal is on the container's own filesystem and is lost on every redeploy` (warning) | Mount a volume at the journal's directory (`/var/lib/since` in the image). See [Deployment](deployment.md#docker). |

### Auth

| Message | Fix |
| --- | --- |
| `auth.jwks: shared secret must be at least 32 bytes` | Use a longer secret: `openssl rand -hex 32`. |

The key set URL is fetched when the first token arrives, not at startup. If it is wrong, every request fails; see `token could not be verified` below.

## In the server log

| Log line | Meaning | Action |
| --- | --- | --- |
| `requests fail: the source database refused or did not answer` (`source-unavailable`) | Pulls or pushes get 503. The `err` names the SQLSTATE: `08xxx` the database is unreachable, `42501` a grant was revoked, `25006` the database or role is read-only, `57014` a statement timeout. | Fix the cause; devices retry on their own. Run `since check-config` for grants and read-only settings. |
| `feed disconnected; reconnecting` | The replication connection dropped, or the feed keeps failing on the same transaction (a revoked grant, for example). It reconnects with backoff; pulls keep working from the journal. | None unless it persists. After 2 minutes without progress, a `feed-down` alert fires, including when every reconnect starts streaming and fails again. |
| `feed cannot resume exactly; journal epoch rotated, every client will bootstrap` | The slot and journal disagreed: the slot was dropped, the journal was replaced, or WAL was removed. `why` says which. Only a server that does not write `since_changes` logs this; otherwise the line is `journal epoch rotated; devices are not affected`. | Without `since_changes`, every device downloads its scope again. Find out why (a dropped slot, a restored journal, a redeploy without a volume) so it does not repeat. |
| `the replication slot is held by an earlier Since walsender; ending it, because this instance holds the writer lease` | A walsender of an earlier Since process outlived it (a stopped container, a dropped network) and held the slot. This instance holds the writer lease, so the stale one was ended with `pg_terminate_backend` and replication starts. | None. |
| `the replication slot is held by a session that is not Since's; waiting for it to let go, not ending it` | Another tool (`application name` says which, with its `user` and `client`) is streaming from Since's slot. Since never ends a session that is not its own. | Stop the other tool, or give it its own slot; the feed retries until the slot is free. |
| `configured table truncated; every client will bootstrap` | Someone ran `TRUNCATE` on a synced table. | None; devices resync. |
| `table columns changed since startup; versions may differ from the reader until restart` | A synced table's columns changed while the server ran. | Restart the server. |
| `update carries no old row; set REPLICA IDENTITY FULL so a scope move can be stamped` | Replica identity was changed back after startup. | `ALTER TABLE ... REPLICA IDENTITY FULL;` |
| `journal failed its integrity check and was moved aside` | The journal file was damaged. A fresh one started; the old file is kept as `since.db.corrupt-<time>`. | Check the disk. Devices bootstrap. |
| `the change feed stopped with an error it cannot retry; the server is exiting` | Usually the journal could not be written: a full disk or a permissions change. | Fix the cause and restart. |
| `token could not be verified` (error) | Since could not check tokens at all, usually because the `auth.jwks` URL cannot be fetched. Every device gets `401`. | `auth.jwks` must be the URL of the key set itself, usually ending in `/.well-known/jwks.json`, reachable from the server. `err` has the detail. |
| `push rejected` / `push conflict` | One line per push change that was not applied, with table, key, reason, the token's `sub`, and the device. | See [the client guide](client-guide.md#every-push-result) for what each means for the app. |

## What devices see

### `401 unauthorized`

The response's `detail` says why the token was refused:

| `detail` | Cause | Fix |
| --- | --- | --- |
| `a bearer token is required` | No `Authorization: Bearer <token>` header. | Send it on every request. |
| `token key id is not in the key set` | The token's `kid` is not in the issuer's key set, even after a refresh. | Check `auth.jwks` points at the issuer that signed the token. |
| `token signature is invalid` | Signed with another key or secret. | With `secret:`, Since uses the secret byte for byte, never decoded from hex or base64: use the same string on both sides. With a URL, check it is your issuer's key set. |
| `token algorithm is not allowed` | An RS or ES token against a shared secret, or HS against a key set. | Match `auth.jwks` to how your issuer signs. |
| `token audience does not match` | `auth.audience` is set and the token's `aud` does not contain it: usually a token issued for another application. | Request a token for this audience from your issuer, or check the value of `auth.audience`. |
| `token issuer does not match` | `iss` differs from `auth.issuer`. | They must be equal byte for byte, trailing slash included. |
| `token has expired` | `exp` is in the past (60 seconds of clock skew are allowed). | Refresh the token before it expires. |
| `token has no scope claim` / `token scope claim is invalid`, or an empty pull with a valid token | The claim named by `auth.scopeClaim` is missing, is not an array of `dimension:value` strings, or has two values for one dimension. With the default name `scope`, an OIDC provider's own space-separated `scope` string (`"openid profile"`) can be read in its place. | Fix the claim in your issuer, or set `auth.scopeClaim` to a claim of your own such as `since_scope`. |
| `token scope dimension "x" is not a scope column of any table` | The token names a dimension none of the configured tables is scoped by, often a typo (`team:` for `team_id:`). The detail lists the server's dimensions. | Fix the claim in your issuer. |
| `token scope x:"..." is not a uuid` (or `not a number`) | The value cannot be one of that column's values. | Fix the claim in your issuer. |
| `token could not be verified` | The server could not check any token. | See the server log. |

Decode the token with any JWT debugger to compare its claims with the config.

### Everything else

| Device gets | Likely cause | Fix |
| --- | --- | --- |
| A pull with no rows | The token's scope matches no rows, or the table's scope columns are NULL for those rows. | Compare the token's `scope` with the scope columns. A token for `team_id:red` sees only rows whose `team_id` is `red`. |
| A table missing from pulls | The token lacks a dimension the table is scoped by. A table scoped by `tenant_id` and `site_id` needs both in the token. | Add the dimension to the token, or narrow the table's `scopes`. |
| `409` `cursor-too-old` | The device was offline longer than `journal.retentionHours`, or the journal epoch changed. | Normal: the device bootstraps. If it happens often, raise retention above your longest offline period, or find out why epochs rotate (see the log). |
| `415` `unsupported-encoding` on push | The body was compressed with something other than zstd or gzip. | Send `Content-Encoding: zstd`, `gzip`, or an uncompressed body. |
| `403` `pull-only` on push | The server runs in `mode: "pull"`. | Set `"mode": "pull-push"`. |
| Push `rejected`, reason `scope` | A new row without its scope columns, scope values outside the token, or a change to a scope column. | Include the scope columns in new rows; move rows between scopes on the server. |
| Push `rejected`, reason `scope`, `no such ... row in the token's scope` | A new row's `scopeFk` parent was deleted, or is outside the token (another site or tenant). The two read the same on purpose. | Push the parent first, in the same request or an earlier one; or the parent was deleted on the server and the child should go too. |
| Push `rejected`, reason `read-only`, `column "..." is read-only to devices` | A column-level grant leaves the column out of what Since's role may insert or update. | Working as configured. Stop the app from editing that column, or grant the column if devices should write it. |
| Push `rejected`, reason `malformed`, `column "..." is binary and takes base64` | A binary (`bytea`) value that is not standard base64. | Send binary columns back exactly as pull delivered them. |
| A child row `rejected`, reason `constraint`, with a foreign-key message, when it was pushed with its parent | The relation is not declared, so Since kept the order sent and wrote the child first. | Declare the foreign key in the database and restart, or send the parent first. See [How push works](how-push-works.md#when-the-relation-is-not-declared). |
| Push `rejected`, reason `constraint` | The database refused the write. `detail` has its message. | Fix the data. A not-null column the device does not send needs a database default. |
| `400` `bad-request`, `unknown field "base"` (or `"prev"`, `"version"`) | The app sends the earlier push format. | Send each row whole as `{ "table", "key", "values" }`; see [Push](reference/api/push.md). |
| Push `conflict` on a `create-only` table | The row already exists and differs; devices never change existing rows there. | Replace the local copy with `current`. |
| A device's edit keeps losing (`conflict` under `latest`) | The row it sends carries an older timestamp than the database's: the app did not set the timestamp column on that local write, the device's clock is behind, or the row was sent back unedited at millisecond precision against a microsecond database value. | Set the timestamp on every local write, from one helper; check the device clock. See [Strategies](reference/api/push.md#strategies). |
| `503` `unavailable` | Since cannot reach the database. | Retry after `Retry-After`; check the database. |

## Migrating to UUID keys

Since needs a UUID primary key on every synced table, and a child that reaches scope through its parent (`scopeFk`) must reference that UUID key. The integer keys can stay, and code that only knows them keeps working. For a parent `orders`, a synced child `order_items`, and an unsynced table `invoices` that also references `orders`:

```sql
BEGIN;
-- 1. UUID keys beside the integers. The integers stay unique.
ALTER TABLE orders      ADD COLUMN uid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE orders      ADD CONSTRAINT orders_id_key UNIQUE (id);
ALTER TABLE order_items ADD COLUMN uid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE order_items ADD CONSTRAINT order_items_id_key UNIQUE (id);

-- 2. The child's UUID link to its parent, filled from the integer.
ALTER TABLE order_items ADD COLUMN order_uid uuid;
UPDATE order_items c SET order_uid = p.uid FROM orders p WHERE p.id = c.order_id;

-- 3. Drop every foreign key that references the old primary keys, synced
--    table or not. Postgres ties them to the key's index, so they block step 4.
ALTER TABLE order_items DROP CONSTRAINT order_items_order_id_fkey;
ALTER TABLE invoices    DROP CONSTRAINT invoices_order_id_fkey;

-- 4. Swap the primary keys.
ALTER TABLE orders      DROP CONSTRAINT orders_pkey;
ALTER TABLE orders      ADD PRIMARY KEY (uid);
ALTER TABLE order_items DROP CONSTRAINT order_items_pkey;
ALTER TABLE order_items ADD PRIMARY KEY (uid);

-- 5. Re-create the foreign keys, keeping their original ON DELETE actions.
ALTER TABLE order_items ADD CONSTRAINT order_items_order_uid_fkey
  FOREIGN KEY (order_uid) REFERENCES orders (uid) ON DELETE CASCADE;
ALTER TABLE invoices ADD CONSTRAINT invoices_order_id_fkey
  FOREIGN KEY (order_id) REFERENCES orders (id);
CREATE INDEX order_items_order_uid_idx ON order_items (order_uid);

-- 6. Keep both links filled and in agreement, whichever one a writer sets:
--    devices send only the UUID, existing code may send only the integer.
ALTER TABLE order_items ALTER COLUMN order_id DROP NOT NULL;
CREATE FUNCTION order_items_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' AND NEW.order_uid IS DISTINCT FROM OLD.order_uid THEN
    SELECT id INTO NEW.order_id FROM orders WHERE uid = NEW.order_uid;
  ELSIF TG_OP = 'UPDATE' AND NEW.order_id IS DISTINCT FROM OLD.order_id THEN
    SELECT uid INTO NEW.order_uid FROM orders WHERE id = NEW.order_id;
  ELSIF NEW.order_uid IS NOT NULL THEN
    SELECT id INTO NEW.order_id FROM orders WHERE uid = NEW.order_uid;
  ELSIF NEW.order_id IS NOT NULL THEN
    SELECT uid INTO NEW.order_uid FROM orders WHERE id = NEW.order_id;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER order_items_link BEFORE INSERT OR UPDATE ON order_items
  FOR EACH ROW EXECUTE FUNCTION order_items_link();
ALTER TABLE order_items ALTER COLUMN order_uid SET NOT NULL;
COMMIT;

-- The integer columns still fill from their sequences when Since inserts:
GRANT USAGE ON SEQUENCE orders_id_seq, order_items_id_seq TO since;
```

Then configure the tables. Keep the integer columns away from devices: a device that could write `order_id` would move a line to another order, possibly another tenant's, behind the UUID link's back, and a device-chosen `id` would collide with the sequence later.

```json
"orders":      { "exclude": ["id"] },
"order_items": { "scopeFk": { "order_uid": "orders" }, "exclude": ["id", "order_id"] }
```

If devices need to show the integers (an order number on screen), sync them but make them read-only instead: grant Since's role `INSERT` and `UPDATE` on every column except `id` and `order_id`, and push refuses a change that sets them with `read-only`.

To find every foreign key step 3 must cover:

```sql
SELECT conrelid::regclass AS from_table, conname
FROM pg_constraint WHERE contype = 'f' AND confrelid = 'orders'::regclass;
```

- `check-config` refuses a `scopeFk` whose foreign key references anything but the parent's primary key: Since resolves scope by that key, and the children would silently stop syncing.
- Without the sequence grant, inserts fail with `permission denied for sequence`, reported to the device as `rejected`.
- Tested end to end: an integer-only insert and a UUID-only insert through the Since role both end with both links filled, changing either link moves the other with it, the cascade still deletes the children, and `invoices` still protects its orders.

## Still stuck

Run `since check-config` and include its output, the server version (`since version`), and the relevant log lines (they never contain row values) when you open an issue.
