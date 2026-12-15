---
title: Deleting rows
parent: Client SDK
nav_order: 8
---

# Deleting rows

<span class="label label-green">Available</span> One rule: deletes travel from the database to devices, never the other way.

## What happens

1. **A delete made on a device is never sent to the server.** Removing a row from the device's SQLite file only makes that device forget the row. The server and the other devices keep it. If the row had not been pushed yet, the delete simply cancels it. The next full download (a resync) brings the row back, if it is still in the device's scope.
2. **To delete a row for everyone, edit it.** Add a soft-delete column to your table, such as `deleted_at` or `is_deleted`. Set it on the device. That is an ordinary edit, so it is pushed like any other. Your app then hides every row where the column is set.
3. **A delete made in the database does reach devices.** The device receives a `delete` on its next pull, and the SDK removes the row. It also removes local rows that point at it, unless they have edits that were not sent yet. If a device later pushes a row that was deleted on the server, the answer is `gone`, and the SDK removes the row on the device and sends you a `gone` event.

## Do this in your app

1. Add the column to your table, for example `deleted_at`.
2. To delete, set it with an `UPDATE`, and set the timestamp column as you do for every write:

   ```ts
   db.prepare("UPDATE tasks SET deleted_at = ?, updated_at = ? WHERE id = ?")
     .run(new Date().toISOString(), new Date().toISOString(), id);
   since.notifyChanged();
   ```

3. In every query that lists rows, leave out the deleted ones: `SELECT * FROM tasks WHERE deleted_at IS NULL`.
4. Later, your server-side code can remove old soft-deleted rows from the database. That delete reaches every device.

You should see: after the next sync, the row is still in the database, with `deleted_at` filled in, and every device hides it.

{: .note }
A device can also undo a soft delete by editing the column back, unless you stop it. The repository's `docs/concepts.md` (section "Deletes") shows how to make the column read-only for Since with column grants. A change that sets such a column comes back `rejected` with the reason `read-only`.

See [Writes and sync]({% link client/writes-and-sync.md %}) for `notifyChanged()`, and [Events]({% link client/events.md %}) for the `gone` event.
