# Concepts

Everything a developer needs to reason about Since, in one read. The [API reference](reference/api/) has the exact wire format; this page explains why it looks the way it does.

## The shape of it

```
Your database ──change feed──▶ Since ──check / pull / push──▶ devices
      ▲                          │
      └──── pushed writes ───────┘
```

Since sits beside your database. It follows the database's own change feed (logical replication on Postgres), records **which** rows changed in a small journal, and serves those rows to devices over HTTP. Devices send their edits back with push, and Since writes them to your database as ordinary SQL.

Three things Since does not do:

- **Store your data.** The journal holds table, key, scope, operation and a version hash. Row contents are always read live from your database. Delete the journal and Since rebuilds it; devices download their data again.
- **Own your schema.** No extra columns, triggers, or tables in your database. Your web app, jobs and `psql` keep writing as they always have, and those writes reach devices like any other.
- **Issue tokens.** Devices present the JWT your auth provider already issues. Since verifies it and reads one claim.

## Scopes

A scope decides which rows a device receives and may write. It is a column, not a query: you name the columns that identify a tenant, a site, a team, and the token says which values the device holds.

```json
"defaults": { "scopes": { "tenant_id": true, "site_id": true } }
```

```json
{ "sub": "user-17", "scope": ["tenant_id:42", "site_id:7"] }
```

- A row is delivered only when **every** scope column of its table matches the token. A table scoped by `tenant_id` alone is delivered to any token for tenant 42, whatever its site.
- A token carries at most one value per dimension. A user who works at two sites holds two tokens, or your app picks one site at a time.
- A table without scope columns of its own reaches scope through a foreign key, one hop: `"scopeFk": { "employee_id": "employees" }`. A training record belongs to whichever site its employee does.
- A row whose scope column is NULL is delivered to nobody.
- When a row's scope changes (your back office moves a task from team red to team blue), red devices receive a delete for it and blue devices receive the row. This is **access revocation**, and it covers the row's `scopeFk` children too: see below.
- Devices cannot change scope columns. Moving a row between scopes is a server-side operation.

### References between scopes

Since enforces scope and nothing else. A foreign key that is not `scopeFk` (a comment's `task_id`, an RCA's `downtime_id`) is the app's data: Since transports it as sent and does not check where it points. A red device that sends a comment with `team_id: red` on a blue task has written a red row, which red may do; that the reference crosses teams is an app bug, and keeping references inside a scope is the database's job.

The declarative way is a foreign key that includes the scope columns, backed by a matching unique constraint on the parent:

```sql
ALTER TABLE downtime_events ADD UNIQUE (id, site_id, tenant_id);
ALTER TABLE rcas ADD FOREIGN KEY (downtime_id, site_id, tenant_id)
  REFERENCES downtime_events (id, site_id, tenant_id);
```

The database then refuses a reference to another site's row with the same error as a reference to a row that does not exist, so a device cannot use the answer to learn which ids exist elsewhere. Where the child's scope columns differ from the parent's (a comment with `team_id` on a task scoped through its project), a `BEFORE INSERT OR UPDATE` trigger or a row-level security `WITH CHECK` policy does the same job; raise the same error for a missing parent and a foreign one.

### Access revocation

When a device loses access to a row, it is told to drop it, together with everything that reaches scope through it. When a device gains access, it receives them all.

| What happens in the database | Devices that lose access | Devices that gain access |
| --- | --- | --- |
| A work order moves from site 7 to site 8 | Site 7 receives deletes for the work order and every checklist item and part beneath it | Site 8 receives the work order and all of them |
| A work order is deleted, its children by `ON DELETE CASCADE` | Every device that had it receives deletes for the work order and all its children | |
| A work order is deleted and children remain (no cascade, no declared foreign key) | The orphaned children are deleted on every device that had them | |

"Beneath it" means the tables that declare `scopeFk` to it, the ones whose scope is the parent's. A child with scope columns of its own (its own `site_id`) is not moved with the parent: it is where its own columns say, and moving it is your application's update.

The child entries are written in the same journal transaction as the parent's, so no device ever sees a parent move without its children. The cost grows with the number of children of the row that moved, which is why `check-config` warns when a `scopeFk` column has no index.

We recommend encrypting the scope claim (`auth.scopeCipher`) so tenant and site ids are not readable in a token sitting on a device. See [configuration](reference/configuration.md#scope-claim-encryption).

## Cursors and bootstrap

A **cursor** is an opaque string that says "this device has everything up to here". The server issues it, the device stores it, and the device sends it back. Never build or parse one.

- **No cursor** means the device has nothing. The next pull is a **bootstrap**: a snapshot of every row the token can see, delivered in pages.
- Each page returns a new cursor. Store it **after** applying the page, in the same local transaction if you can. A bootstrap that is interrupted resumes from its last stored cursor rather than starting over.
- After the bootstrap, pulls are **incremental**: only rows that changed since the cursor, ten updates to one row collapsed into one.
- `check` answers "is anything waiting?" with one indexed lookup. Poll check; call pull when it says yes.

A cursor can expire. The journal keeps entries for `journal.retentionHours` (168, seven days, by default), and a new journal (lost, replaced, or reset after the database's change feed broke) starts a new **epoch**. Either way the server answers `409 cursor-too-old`, and the device clears its cursor and bootstraps. It is never told something false; it downloads its scope again.

## Versions

Every row a device receives carries a `version`:

```
h:ae2f2f52eae315ce4033196364ff2753
```

It is a hash of the row's synced columns, computed by the server from the row's contents. The same contents always give the same version, on any server, from any process. There is no clock in it, so no device clock can make an old edit look new.

The device stores the version beside the row and sends it back as `base` when it pushes an edit. That is how the server knows the change is an edit, which version of the row the device edited, and, if the row is no longer there, that it was deleted. Storing it is required to edit rows: without a `base`, an edit to an existing row comes back `conflict`.

## Push: rows, not operations

A device pushes rows: the key, the values, and the `base` it pulled. It never says "insert" or "update", and it never says "delete". The `base` says it: a change without one is a create, a change with one is an edit of the row the device pulled. The server works out the rest:

| On the server | The device sent | Result |
| --- | --- | --- |
| Row does not exist | `base` | `gone`: the device pulled it, so it was deleted. The device drops its copy. |
| Row does not exist, journal saw it deleted | no `base` | `gone`: a create retried after the server deleted it |
| Row does not exist | no `base` | Inserted: `applied` |
| Row already holds these values | anything | `applied`, nothing written. A retry is harmless. |
| Row exists, differs | no `base` | `conflict`: the device rebases on `current` |
| Row exists, `base` is its current version | `base` | Written: `applied` |
| Row exists, has moved past `base` | `base` | Merged column by column: `merged` or `conflict` |

Rows created offline that reference each other (a work order and its checklist, a downtime record and its root-cause analysis) can be pushed together in any order: the server writes parents before children, following `scopeFk` and the foreign keys your database declares. A relation with no declared foreign key is not known to Since, and those rows are written in the order sent. See [Transactions and ordering](reference/api/push.md#transactions-and-ordering).

Because a retried push finds the row already holding its values, a device that lost a response simply sends the same changes again. There are no request ids.

## Keys are UUIDs

Every table devices write needs a single-column UUID primary key. A device creates rows while offline and must give each one an identity that will never collide and never be renumbered. A UUID minted on the device is that identity, from the moment the row is created to every later edit. Integer and sequence keys cannot work offline, and `check-config` refuses them on writable tables. A table devices only read (`writable: false`: asset types, checklist templates) may keep its integer or text key, since no device ever creates a row there; devices receive the key as a string.

Mint version 4 or version 7 UUIDs on the device (`crypto.randomUUID()` in a browser or Node, `UUID()` in Swift, `UUID.randomUUID()` on Android). Any spelling is accepted on push; the server answers with the lowercase dashed form.

**One row per user (settings, preferences).** Two devices of the same user, each creating the row offline with a random key, make two rows, and a unique constraint on `user_id` rejects the second. Derive the key instead: a version 5 UUID of the user id, the same on every device. The second create then finds the first and merges or comes back `conflict`, like any concurrent edit.

**A table scoped by its own key (teams).** Scope columns are dimensions by name, so a `teams` table whose key is `id` would need tokens carrying `id:<team>`. Give it a `team_id` column holding the same value (a default or trigger that copies `id`; a generated column is not synced) and scope it by `team_id` like every other table.

## Conflicts

A conflict is a column that both the device and someone else changed since the device's `base`. Columns only one side changed are not conflicts:

- Send `prev`, the values the device last pulled, with each edit. A column whose server value still equals `prev` was changed only by the device and is written without contest.
- Without `prev`, every differing column counts as changed on both sides.

Colliding columns follow the table's `conflictResolution`, usually set once in `defaults`:

| Strategy | The colliding column takes |
| --- | --- |
| `server` (default) | The value already in the database. |
| `client` | The device's value. |
| `latest` | Whichever side has the later `timestamp` column, a column you name, such as `updated_at`. |

Per-column rules override the strategy: `server` and `client` pin one column to a side, and `reject` refuses the whole change and hands the decision to the user. See [conflict resolution](reference/configuration.md#conflict-resolution).

Conflict resolution picks a side; it never alters data or judges values (which meter reading is right, how many parts were used). That logic stays in your application. What accumulates, such as parts consumed or notes added, is recorded as rows of its own: one `parts_used` row per use. Rows created on different devices never conflict, and the totals are your server's to reconcile.

Whatever wins, the device's losing values come back in the result (`overridden`, or `diff` on a `conflict`). Nothing a device sends is dropped silently.

## Deletes

Deletes travel one way: from the database to devices.

- A row deleted in the database reaches devices as a `delete` on their next pull. A device that later pushes an edit to it gets `gone`, and so does a create it retries for that row (a push whose response was lost, say) while the journal remembers the deleted key: `journal.deletedKeyDays`, a year by default.
- A device never deletes through push. Removing a row from local storage is local eviction (clearing a cache, dropping a finished job) and is never sent.
- A row that should disappear for everyone is soft-deleted: set an `is_deleted` or `deleted_at` column, which is an ordinary edit. Your server-side code can hard-delete soft-deleted rows later, and that delete reaches every device.

This keeps one rule in place: a local `DELETE` on a device never destroys data on the server.

To stop devices undoing a soft delete, make the column read-only to Since's database role with column-level grants: grant `INSERT` and `UPDATE` on the columns devices may write and leave `deleted_at` out of both. `UPDATE` alone is not enough, because a device could then set the column when it creates a row. A change that sets it comes back `rejected` with reason `read-only`, naming the column; the other changes in the push still apply. A new row that sends the column empty leaves it to the database's default. The same protects approval, billing and audit columns such as `approved_by` or `updated_by`.

```sql
REVOKE INSERT, UPDATE ON work_orders FROM since;
GRANT INSERT (id, tenant_id, site_id, status, notes), UPDATE (status, notes) ON work_orders TO since;
```

## Who changed what

Since writes to your database as its own role, but every push transaction carries who sent it, for your triggers to record:

| Setting | Value |
| --- | --- |
| `current_setting('since.sub', true)` | The token's `sub` |
| `current_setting('since.device', true)` | The device id (signed `auth.deviceClaim`, else the `Since-Device` header), or empty |
| `current_setting('since.device_source', true)` | `token`, `header`, or empty |

```sql
CREATE FUNCTION stamp_editor() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- Only Since's own sessions set since.sub for a device; any other
  -- session could set it too, so trust it only from Since's role.
  IF current_user = 'since' AND nullif(current_setting('since.sub', true), '') IS NOT NULL THEN
    NEW.updated_by := current_setting('since.sub', true);
  ELSE
    NEW.updated_by := current_user;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER stamp_editor BEFORE INSERT OR UPDATE ON work_orders
  FOR EACH ROW EXECUTE FUNCTION stamp_editor();
```

The settings last for the push's transaction only. Writes from anything else (your web app, `psql`) see them empty or NULL, so the trigger falls back to its own rule. Exclude such columns from sync, or protect them with a column-level grant, so a device cannot write them itself.

## The journal

The journal is one SQLite file on the server, holding which rows changed and when. It is the only state Since keeps.

- It contains no row data: no values, nothing a breach would expose beyond keys and scopes.
- Losing it costs a download, never data. A new journal starts a new epoch: every device clears its cursor and downloads the rows in its scope again. No change is skipped, and edits a device was holding are pushed afterwards; an edit to a row deleted meanwhile comes back `gone`, because its `base` proves the row existed. What a new journal forgets is which keys were deleted, so a create a device retries for a row deleted before the loss would be written again.
- It grows with your change rate times the retention window, not with your table sizes.
- It belongs on persistent local or block storage. Network filesystems are refused. See [deployment](deployment.md#the-journal).

## Writes reach everyone the same way

A pushed write goes to your database. The database's change feed then reports it like any other change, the journal records it, and every device in scope receives it on its next pull, including the device that pushed it (with the same version push returned, so it can skip the row). A write from your web app takes the same path. There is one route for every change, so there is nothing to keep in step.
