# Spec: device contract

Status: for approval. What a device must do to stay correct. The SDK implements it; an app talking to Since directly must do the same. It replaces the corresponding parts of the client guide.

## What the device stores

| Item | Per |
| --- | --- |
| The row | synced row |
| `version` | synced row, as last received from a pull or a push result; none for a row created locally and not yet acknowledged |
| Pending flag (or an outbox) | row with a local change not yet decided by a push |
| Cursor | device and token scope, replaced only in the same local transaction that applies its page |
| Rejected list | changes the server refused, and pending rows a pull made impossible to push (reason `parent-deleted`), kept visible to the user or app, never silently dropped |
| Staging and the staged cursor | device: the changes of a pull pass not yet applied, hidden from the app, and the cursor of the last page staged, written together in one local transaction (protocol 3) |

## Sync cycle

Always push, then pull.

1. **Push** every pending row: the whole row, with its `version` if it has one.
2. **Apply each result** in a local transaction:

   | Result | Device does |
   | --- | --- |
   | `applied` | store the returned row and `version`; clear pending |
   | `conflict` | store `current` and its `version`; clear pending (the table's strategy decided) |
   | `gone` | delete the local row; clear pending; record it for the app |
   | `rejected` | move the change to the rejected list; restore the last received row |

   A change made while the push was in flight stays pending for the next push.
3. **Pull** until `more` is false, applying each page as below.

## Applying a page

In one local transaction, with foreign keys deferred to commit (SQLite: `PRAGMA defer_foreign_keys = ON` at the start; Room: `deferred = true` on each `@ForeignKey`):

1. For each change, in order (staged changes first, in the order they were staged, when the page ends a staged pass):
   - **upsert**: if the row is pending, skip it (the next push decides it). Otherwise store the row and its `version`.
   - **delete**: if the row is pending, skip it. Otherwise delete it, and delete the local rows that reference it (its children), unless they are pending. A delete for a table the device does not have is ignored (the table was removed from the server's configuration).
   - **A pending child of a deleted parent.** A pending row that still references a row this transaction deletes cannot stay: the deferred foreign key would fail the commit at every retry, and no push of it can succeed, because its parent is gone on the server. The device moves its values to the rejected list with reason `parent-deleted` and deletes it with the parent, in the same transaction, and tells the app as for a `rejected` push result. A local foreign key with `ON DELETE SET NULL` or `CASCADE` resolves itself and needs no rule.
2. Empty staging, if the page ended a staged pass.
3. Store the page's cursor.
4. Commit.

**Staging (protocol 3).** A page that is not caught up (`more: true`, or `openGroup: true`) is not applied: in one local transaction the device appends its changes to staging and stores its cursor as the staged cursor, beside the stored cursor, which does not move. The next pull uses the staged cursor. The page with `openGroup: false` and `more: false` is applied with staging as above, and the staged cursor is cleared with staging. Staging is bounded by `stagingLimit` (default 5,000,000 entries); past it the device falls back for the rest of the pass and applies staging each time a group closes, as the [pull reference](../reference/api/pull.md#groups) describes.

**Resuming after a restart.** Because staging and the staged cursor are written together, a device that restarts, or whose pull loop was interrupted, continues the pass from the staged cursor with staging as it is, so a long first sync does not start again. When it has no staged cursor it pulls from the stored cursor with staging empty. A device that instead empties staging and pulls from the stored cursor is still correct; it only repeats work. A 409 empties staging and the staged cursor with everything else (see below).

A waiting page (`changes: []` with `Retry-After`) is not an error: store nothing, wait the given time, pull again with the same cursor.

## On 409

Whatever the `reason`:

1. Push every pending row, as in the sync cycle.
2. Mark every synced row (a column or a side table), and empty staging and the staged cursor.
3. Pull from an empty cursor until `more` is false. Each row received is stored and unmarked; pending rows are left alone.
4. Delete every row still marked.

The app's data stays usable throughout; if the download is interrupted, the device resumes it with the cursor it has stored, and the sweep happens only once it completes.

## Fresh install

Pull from an empty cursor until `more` is false. No sweep is needed.

## What the device must not do

- Pull before pushing pending changes.
- Overwrite a pending row from a pull.
- Store a cursor before its page is committed, or store a staged cursor without the staging it belongs to.
- Keep a pending row whose parent a pull deleted (it goes to the rejected list).
- Build or parse cursors.
- Treat `version` as anything but an opaque string to store and send back.
