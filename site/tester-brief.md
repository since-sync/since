---
title: Tester brief
nav_exclude: true
nav_order: 99
---

# Tester brief: set up and test Since sync on one Mac

<span class="label label-green">Available</span> for sync. Peer carrying is not part of this test.

## Goal

Check that a new reader can set up Since sync from the docs alone, and that sync works as the docs say. Write down every step that fails, every place the docs are unclear or wrong, and how long it took.

## The use case

1. A supervisor's device syncs with the server at the office.
2. A machine's device has no network.
3. The two devices meet, and they exchange data and edits.
4. The server confirms the edits later.

This test covers steps 1 and 4 with two client devices on one Mac. Step 2 and 3 are Planned, and are not part of this test.

## What to set up

Follow [Try it all on one Mac]({% link examples/try-on-mac.md %}), from Step 0 (the tools) up to Step 12. Step 13 of that page (the logs) is check 11 below, and Steps 14 to 17 (the four test runs) are check 15 below. Do not install the carrier SDK.

Before you start, know these points. The Mac page explains each one in full:

1. **Your Mac may not be new.** Step 0 is "check first, install only what is missing". Run each check command, and install a tool only if you see `command not found`. Write down which tools you already had and which you installed. The Homebrew installer asks for the Mac's admin password, so a person must run it in the Terminal app. If Homebrew is already there, skip it.
2. **`psql` has two options.** Option A is `brew install postgresql@16`. Option B needs nothing installed: you paste one block at Step 4 (in every terminal) that runs `psql` inside the database's Docker container. Option B is not tested on a Mac. Write down which option you used, and whether any `psql` command on this brief behaved differently. With Option B, the client's end-to-end test (check 15, item 4) needs the extra step shown in Step 17 of the Mac page.
3. **Both repositories are private.** Before the first `git clone`, run `git ls-remote https://github.com/since-sync/since` and `git ls-remote https://github.com/since-sync/since-js`. You should see a list of branches. If you see `repository not found` or a password prompt, sign in with `gh auth login` (install it with `brew install gh`), or use the SSH addresses `git@github.com:since-sync/since.git` and `git@github.com:since-sync/since-js.git` in every clone command.
4. **The server branch is `feature/sqlserver`** because it is simply the newest development branch and holds the latest logging and fixes. Nothing about SQL Server is needed for this test.
5. **Ports 8080, 54329 and 27019 must be free.** The Mac page has a table with the check command for each and the exact file and value to change if one is busy. If you change a port, the commands in this brief that use `localhost:8080`, `54329` or `27019` change to match.

Then build the to-do app: do [Install]({% link client/install.md %}) and save the file from [First sync]({% link client/first-sync.md %}) as `/tmp/since-app/app.ts`. Keep two terminals open. Terminal 1 runs the server. Terminal 2 is for everything else, and needs the `export` lines from Steps 4 and 7 of the Mac page (and the Option B block from Step 4, if you use Option B), the folder of the `since` repository as its current folder, and `TOKEN` set with `export TOKEN=$(python3 examples/todo/token.py red)`. The checks below change the database and the device file, so do them in order.

## Checklist

Do the checks in order. Tick each box only when you see the result in the "you should see" line. If a check fails, write it down in the report and go on to the next one where you can.

**1. First sync of an empty device**
- [ ] Run `TOKEN_G=$(python3 examples/todo/token.py green)`, then `curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN_G"`.
- You should see: `"changes":[]` and `"more":false` (the server prints JSON without spaces). Team green has no rows.

**2. A change made in the database reaches a device**
- [ ] Run `psql -d todo -c "INSERT INTO tasks (team_id, title) VALUES ('red', 'Added in db')"`, wait two seconds, then `psql -d todo -c "UPDATE tasks SET title = 'Changed in db', updated_at = now() WHERE title = 'Added in db'"`.
- [ ] Wait two seconds, then run the two-device demo again: `cd examples/node-demo` in the `since-js` folder, then `SINCE_JWT_SECRET=$SINCE_JWT_SECRET npm run demo`.
- You should see: the line `phone starts with` lists `Changed in db`, and it does not list `Added in db`.

**3. A change made on a device reaches the database**
- [ ] Run the to-do app again: `cd /tmp/since-app`, then `node --experimental-strip-types app.ts`. Its `UPDATE` line marks `Buy milk` as done.
- [ ] Run `psql -d todo -c "select title, done from tasks where team_id = 'red'"`.
- You should see: `done` is `t` for `Buy milk`, the row the device changed.

**4. Two devices see each other's changes through the server**
- [ ] Run `SINCE_JWT_SECRET=$SINCE_JWT_SECRET npm run demo` in `examples/node-demo`.
- You should see: the line `tablet received it:` with `Order paint` in it, and the line `both devices now hold` with a list in which `Order paint` has become `Order green paint`. Both devices hold the same list.

**5. Going offline, editing, and coming back**
- [ ] In terminal 1, press Control-C to stop the server.
- [ ] With the server stopped, edit the device file: `cd /tmp/since-app && node -e 'const D=require("better-sqlite3"); new D("app.db").prepare("UPDATE tasks SET notes=?, updated_at=? WHERE title=?").run("offline note", new Date().toISOString(), "Fix the gate")'`.
- [ ] Check the device file: `node -e 'const D=require("better-sqlite3"); console.log(new D("app.db").prepare("SELECT notes FROM tasks WHERE title=?").get("Fix the gate"))'`.
- You should see: `{ notes: 'offline note' }`. The edit is saved on the device while the server is down.
- [ ] Restart the server: `./since serve --config examples/todo/since.json`.
- [ ] Run the to-do app again (`node --experimental-strip-types app.ts` in `/tmp/since-app`). Its first sync pushes before it pulls.
- You should see: `psql -d todo -c "select notes from tasks where title = 'Fix the gate'"` shows `offline note`. The first sync after a start pushes first.

**6. Conflicts under each rule**

Three rules can be set: `latest`, `client` and `create-only`. First save `/tmp/since-app/edit.ts` from [Each conflict rule]({% link examples/conflict-rules.md %}), and make the two config copies shown there. Each run of `edit.ts` pushes an edit to the row `Fix the gate`.
- [ ] `latest` (the normal config): run `node --experimental-strip-types edit.ts "UPDATE tasks SET notes = 'my note', updated_at = '2020-01-01T00:00:00.000Z' WHERE title = 'Fix the gate'"` in `/tmp/since-app`, then `psql -d todo -c "select notes from tasks where title = 'Fix the gate'"`.
- You should see: a `conflict:` line from the script, and the database `notes` still `offline note` (from check 5). The older edit lost.
- [ ] `client`: stop the server (Control-C in terminal 1) and start it with `./since serve --config since-client.json`. Run the same `edit.ts` line again, then the `psql` line.
- You should see: no `conflict:` line, and `notes` is `my note` in the database. The `push` line in terminal 1 has `"applied":1` and `"conflict":0`.
- [ ] `create-only`: stop the server and start it with `./since serve --config since-create-only.json`. Run `node --experimental-strip-types edit.ts "UPDATE tasks SET notes = 'create-only note', updated_at = '2030-01-01T00:00:00.000Z' WHERE title = 'Fix the gate'"`, then the `psql` line.
- You should see: a `conflict:` line, and `notes` still `my note`. A device never changes a row that already exists, even with a later time. The `push` line has `"conflict":1`.
- [ ] Stop the server and start it again with the normal `examples/todo/since.json`.
- Expected results are on [Each conflict rule]({% link examples/conflict-rules.md %}).

**7. Scopes: two tokens see different rows**
- [ ] Run the scopes check in [Scopes with two tokens]({% link examples/scopes.md %}), with `red` and `blue`.
- You should see: the `red` list has `Buy milk` and `Fix the gate`, plus any rows that earlier checks added, and never `Not yours`. The `blue` list is only `Not yours`.

**8. A rejected row, and the app being told**
- [ ] Run the rejected-row example from [Handling a rejected row]({% link examples/rejected-row.md %}), starting with its Step 1, which clears the earlier entries. Check 6 already put two `conflict` entries in `since_rejected` (the `latest` and `create-only` runs), so without the clear you would see three rows.
- You should see: a line `refused:` with reason `scope`, and exactly one row with reason `scope` in `since_rejected` for `tasks`.

**9. Deleting a row**
- [ ] Save the cursor of a red pull: `CUR=$(curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN" | python3 -c "import json,sys; print(json.load(sys.stdin)['cursor'])")`.
- [ ] In the database: `psql -d todo -c "DELETE FROM tasks WHERE title = 'Changed in db'"`. Wait two seconds.
- [ ] Ask the server what changed since then: `curl -s "localhost:8080/sync/pull?cursor=$CUR" -H "Authorization: Bearer $TOKEN"`.
- You should see: one change with `"op":"delete"` and the row's key.
- [ ] Sync the red device: `cd /tmp/since-app`, then `node --experimental-strip-types app.ts`, and look at the array it prints.
- You should see: `Changed in db` is not in the array.
- [ ] On the device, in `/tmp/since-app`: `node --experimental-strip-types edit.ts "DELETE FROM tasks WHERE title = 'Fix the gate'"`. The script is on [Each conflict rule]({% link examples/conflict-rules.md %}). Then run `psql -d todo -c "select title from tasks where title = 'Fix the gate'"`.
- You should see: the script prints `[]` (the device has forgotten the row), terminal 1 shows no new `push` line for it, and the database still has the row. A local delete is never sent. The row stays out of the device file until the next full download (a resync). To get it back now, run `rm -f app.db*` in `/tmp/since-app` and run the to-do app again.

**10. A refused token and its log line**
- [ ] Run `curl -i -s localhost:8080/sync/pull -H "Authorization: Bearer not-a-token"`.
- You should see: a `401` line and a `detail` that says `token is malformed`.
- [ ] Look in terminal 1.
- You should see: a line with `"msg":"token refused"` and `"reason":"malformed"`. The token itself is not in the line.

**11. The pull and push log lines**
- [ ] Look at terminal 1 after the checks above.
- You should see: a `pull` line with `"status":200`, and a `push` line with `"status":200`. Each has a `rows` or `applied` count. The [logs page]({% link server/logs.md %}) explains each field.

**12. Logging to a file with rotation**
- [ ] Follow [Log to a file with rotation]({% link examples/log-to-file.md %}), with `maxSizeMB` set to 1.
- [ ] Run the 8000 pulls in that example. It takes about a minute and a half.
- You should see: `since.log` in your folder, and at least one `since.log.1.gz`.

**13. `check-config` catches a wrong config**
- [ ] Copy `examples/todo/since.json` to `since-typo.json`, and change `"tables"` to `"tabels"`. Run `./since check-config --config since-typo.json`.
- You should see: `invalid configuration: unknown field "tabels" (did you mean "tables"?)`. The command does not end with `ok`, and its exit code is not 0 (`echo $?` prints `1`).

**14. The server restarts in the middle of sync, and devices recover**
- [ ] Save this as `/tmp/since-app/loop.ts`. It edits a row every three seconds for about 40 seconds, and syncs every second:

```ts
import Database from "better-sqlite3";
import { SinceClient } from "@since-sync/client";

const db = new Database("loop.db");
db.pragma("journal_mode = WAL");
const since = new SinceClient({
  baseUrl: "http://localhost:8080",
  db,
  token: () => process.env.TOKEN!,
  intervalSeconds: 1,
  onEvent: (e) => {
    if (e.kind === "error" || e.kind === "offline") console.log("event:", e.kind);
  },
});
await since.ready;
await since.syncOnce();
for (let i = 0; i < 12; i++) {
  db.prepare("UPDATE tasks SET notes = ?, updated_at = ? WHERE title = 'Fix the gate'").run("n" + i, new Date().toISOString());
  since.notifyChanged();
  await new Promise((r) => setTimeout(r, 3000));
}
await new Promise((r) => setTimeout(r, 3000));
console.log("last note on the device:", db.prepare("SELECT notes FROM tasks WHERE title = 'Fix the gate'").get());
since.stop();
```

- [ ] Run it in `/tmp/since-app` with `rm -f loop.db*; node --experimental-strip-types loop.ts`. About 12 seconds in, open a third terminal and stop the server with `kill -TERM $(pgrep -f "since serve")`. Wait about six seconds, then start it again in terminal 1 with `./since serve --config examples/todo/since.json`.
- You should see: the script finishes by itself with `last note on the device: { notes: 'n11' }`, and `psql -d todo -c "select notes from tasks where title = 'Fix the gate'"` shows `n11`. In terminal 1 the lines after the restart include `since starting` and `since listening`, then `push` lines with `"status":200`. The next `pull` line has `from_position` set to a number, not `start`. A `start` value would mean a first sync.

**15. The automated tests of both repositories**

Do these as separate steps, in this order. The page [Try it all on one Mac]({% link examples/try-on-mac.md %}) has the same commands as Steps 14 to 17.
1. [ ] In `since`: `go vet ./...` and `go test ./...`. The server may keep running for this one.
   - You should see: `ok` or `no test files` for each package, and no `FAIL`.
2. [ ] Integration tests, in `since`: stop the example server (Control-C in terminal 1), run `psql -d todo -c "SELECT pg_drop_replication_slot('since')"`, then `make test-integration`. Step 15 of the Mac page says why.
   - You should see: the tests finish with no `FAIL` for Postgres and MongoDB. This takes several minutes.
3. [ ] Client unit tests, in `since-js`: `npm ci`, `npm run check`, `npm test`.
   - You should see: `npm run check` ends with no error. `npm test` shows `# fail 0`. The count of tests grows over time, so do not compare it with a number. Write the count you saw in the report.
4. [ ] Client end-to-end test, in `since-js`: `SINCE_BIN=$PWD/../since/since PGHOST=localhost PGPORT=54329 PGUSER=postgres PGPASSWORD=postgres npm run e2e`.
   - You should see: the run ends with `7/7 steps passed`.

## Optional extras

Mark these as optional in your report. Do them only after the checklist.

- **MongoDB sync tests.** The compose file starts MongoDB. The CI workflow runs `go test -timeout 30m ./internal/connector/mongodb/... ./internal/changes/...` with `SINCE_TEST_MONGO=localhost:27019`. Your report should say whether it passed.
- **SQL Server in Docker.** Follow [SQL Server]({% link examples/sql-server.md %}). Its Docker command is the only way to get SQL Server on a Mac. On Apple chips the image may need Rosetta enabled in Docker Desktop. This is not tested. If you do not try it, write "not tried" in the report.

## Report back

Copy this template and fill it in.

```
Name:
Date:
Mac hardware and macOS version:
Tools that were already installed / tools you installed:
psql option used (A, B, or already had it):
Total time taken (hours):

What worked (check numbers):

The first step that failed, with the exact error text:
- Page and step:
- Command you ran:
- Exact error:

Anything in the docs that was unclear or wrong (page, step or line):
-
-

Optional extras run (MongoDB, SQL Server):

Anything else:
```

{: .note }
Send the report to the owner. Include the terminal output of any failed step.
