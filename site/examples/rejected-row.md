---
title: Handling a rejected row
parent: Examples
nav_order: 7
---

# Handling a rejected row in the app

<span class="label label-green">Available</span>

This example makes the server refuse one edit, then shows how the app is told and where the values are kept.

## How the refusal happens

The token is for team `red`. An edit that moves a row to team `blue` is outside the token's scope. The server refuses it with reason `scope`. The troubleshooting page lists this case: "a change to a scope column".

## Step 1: Clear the earlier entries

The device file keeps every refused edit and every conflict in the table `since_rejected`, and the SDK never removes them. If you ran other examples first, the table already holds entries (each `conflict:` line from [Each conflict rule]({% link examples/conflict-rules.md %}) left one), so the count in Step 4 would be wrong. In `/tmp/since-app`, clear the table:

```sh
cd /tmp/since-app
node -e 'const D=require("better-sqlite3"); new D("app.db").prepare("DELETE FROM since_rejected").run()'
```

You should see: no output and no error. The device file `app.db` must exist already, from the [To-do app]({% link examples/todo-app.md %}) run.

## Step 2: Run the app with a refusal

Start from the [To-do app]({% link examples/todo-app.md %}) client, and replace the `UPDATE` line with:

```ts
db.prepare("UPDATE tasks SET team_id = 'blue', updated_at = ? WHERE title = 'Buy milk'")
  .run(new Date().toISOString());
since.notifyChanged();
```

Keep the `onEvent` handler from the to-do example. It already prints a `rejected:` line. Add the lines below to it, so you get a `refused:` line as well.

## Step 3: Handle the event

Add this inside `onEvent`:

```ts
if (e.kind === "rejected") {
  console.log("refused:", e.row.table, e.row.key, "reason:", e.reason);
  console.log("detail:", e.detail);
}
```

You should see, after the push: `refused: tasks { id: ... } reason: scope`.

## Step 4: See where the values are kept

After the run, read the table the SDK keeps for refused edits:

```ts
console.log(db.prepare("SELECT tbl, reason, row_values FROM since_rejected").all());
```

You should see one row, for `tasks`, with reason `scope`. This is exactly one row because Step 1 cleared the table, and you ran the app once. Run the app a second time and you get a second row, because each edit is kept on its own. The `row_values` column holds the values the device sent, so the user can see what was refused.

## Step 5: Clear it when the user has seen it

```ts
// row is one result of the SELECT in Step 4; select tbl, key and rev there
db.prepare("DELETE FROM since_rejected WHERE tbl = ? AND key = ? AND rev = ?")
  .run(row.tbl, row.key, row.rev);
```

The SDK never deletes these rows itself.

## Step 6: Check the row is back

The SDK puts the device's copy back to the last row the server sent. Run `SELECT title, team_id FROM tasks` and you should see `Buy milk` with `team_id` `red`.

## What the app should do

1. Tell the user which edit was refused, and why.
2. For `scope`, ask the user to check their team or site.
3. Keep the values for support.

The reasons are on the [Rejected rows page]({% link client/rejected-rows.md %}).
