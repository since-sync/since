# Spec: device contract

Status: for approval. What a device must do to stay correct. The SDK implements it; an app talking to Since directly must do the same. It replaces the corresponding parts of the client guide.

## What the device stores

| Item | Per |
| --- | --- |
| The row | synced row |
| `version` | synced row, as last received from a pull or a push result; none for a row created locally and not yet acknowledged |
| Pending flag (or an outbox) | row with a local change not yet decided by a push |
| Cursor | device and token scope, replaced only in the same local transaction that applies its page |
| Rejected list | changes the server refused, kept visible to the user or app, never silently dropped |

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

1. For each change, in order:
   - **upsert**: if the row is pending, skip it (the next push decides it). Otherwise store the row and its `version`.
   - **delete**: if the row is pending, skip it. Otherwise delete it, and delete the local rows that reference it (its children), unless they are pending. A delete for a table the device does not have is ignored (the table was removed from the server's configuration).
2. Store the page's cursor.
3. Commit.

A waiting page (`changes: []` with `Retry-After`) is not an error: store nothing, wait the given time, pull again with the same cursor.

## On 409

Whatever the `reason`:

1. Push every pending row, as in the sync cycle.
2. Mark every synced row (a column or a side table).
3. Pull from an empty cursor until `more` is false. Each row received is stored and unmarked; pending rows are left alone.
4. Delete every row still marked.

The app's data stays usable throughout; if the download is interrupted, the device resumes it with the cursor it has stored, and the sweep happens only once it completes.

## Fresh install

Pull from an empty cursor until `more` is false. No sweep is needed.

## What the device must not do

- Pull before pushing pending changes.
- Overwrite a pending row from a pull.
- Store a cursor before its page is committed.
- Build or parse cursors.
- Treat `version` as anything but an opaque string to store and send back.
