---
title: Try it all on one Mac
parent: Examples
nav_order: 1
---

# Try it all on one Mac

<span class="label label-green">Available</span> for sync. Peer carrying is not part of this test.

This page takes you from nothing to two devices syncing through a server, on one Mac. It covers sync only: the server and the client SDK.

## Step 0: Install the tools

Do this once. Each command is standard for macOS. Open the Terminal app and paste them one at a time.

1. Install the Xcode command line tools. They give you a C compiler, which the server build needs (it uses cgo), and `git`. A window opens: click Install and wait for it to finish.

   ```sh
   xcode-select --install
   ```

2. Install Homebrew, the macOS package manager. This is the install line from [brew.sh](https://brew.sh). At the end it prints two or three lines that start with `echo` and `eval`. Run them, or Homebrew will not be found in a new terminal.

   ```sh
   /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
   ```

3. Install Go, Node, git and the Postgres command line tools:

   ```sh
   brew install go node git postgresql@16
   ```

   `postgresql@16` is installed to get `psql`. Do not start its background service: the test database runs in Docker.

4. Put `psql` on your path (Homebrew does not do it for this package):

   ```sh
   echo 'export PATH="'$(brew --prefix postgresql@16)'/bin:$PATH"' >> ~/.zshrc
   source ~/.zshrc
   ```

5. Install Docker Desktop, then open it once from Applications and wait until its window says Docker is running:

   ```sh
   brew install --cask docker
   ```

6. Check each tool:

   | Command | You should see |
   | --- | --- |
   | `go version` | `go version go1.24` or a higher number (the server's `go.mod` says `go 1.24`) |
   | `node -v` | `v22.6.0` or higher (the demo runs TypeScript with `--experimental-strip-types`, which Node 22.6 added; the client's CI uses Node 22) |
   | `git --version` | a version number |
   | `clang --version` | a version line that starts with `Apple clang` |
   | `psql --version` | `psql (PostgreSQL) 16` |
   | `docker ps` | a header line (`CONTAINER ID   IMAGE ...`) and no error. If it says it cannot connect to the Docker daemon, Docker Desktop is not running yet |
   | `curl --version`, `openssl version`, `python3 --version` | a version each. macOS includes all three, and `python3` comes with the command line tools |

{: .note }
If a check fails, fix it before you go on. Every later step assumes these tools work.

## What you cannot test yet

{: .warning }
**What you cannot test yet**

- **Peer carrying between devices** is Planned. The server side and the client core's carrying logic are not built.
- **Bluetooth and direct Wi-Fi** between phones are not possible. The radio code for iOS and Android is not written.
- The carrier SDK repository is not part of this test.

## Step 1: Clone the server and check out its branch

```sh
git clone https://github.com/since-sync/since
cd since
git checkout feature/sqlserver
git branch --show-current
```

You should see: the last line prints `feature/sqlserver`.

## Step 2: Clone the client and check out its branch

```sh
cd ..
git clone https://github.com/since-sync/since-js
cd since-js
git checkout main
git branch --show-current
```

You should see: the last line prints `main`.

The since-js repository is private. If `git clone` asks for a password or fails with a permission error, your GitHub account needs access to `since-sync`.

## Step 3: Start Postgres with logical replication

```sh
cd ../since
make dev-up
docker compose ps
```

You should see: the command returns with no error. The first run downloads the images, so allow a few minutes. `docker compose ps` lists `postgres` and `mongo` as running (healthy). `make dev-up` also runs a one-time MongoDB setup container, which prints `mongo ready` and then exits. It does not appear in the list, and that is correct. You do not need MongoDB for sync, but the integration tests in Step 15 do.

{: .note }
Do not use `docker compose up -d --wait` on its own. The one-time setup container exits when it is done, and that command reports an exited container as a failure.

## Step 4: Check the Postgres setting

```sh
export PGHOST=localhost PGPORT=54329 PGUSER=postgres PGPASSWORD=postgres
psql -d app -c "SHOW wal_level;"
```

You should see a row with the value `logical`. If it says `replica`, stop and check `docker compose ps`.

## Step 5: Create the todo database

```sh
psql -c "CREATE DATABASE todo"
psql -d todo -v ON_ERROR_STOP=1 -f examples/todo/setup.sql
```

You should see: `CREATE DATABASE`, then the setup script runs with no line that starts with `ERROR`.

## Step 6: Build the server

```sh
make build
```

You should see: no error, and a file named `since` in the `since` folder. The build also runs a config check.

## Step 7: Set the connection and the secret

```sh
export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_PORT=54329 SYNC_DB_NAME=todo \
       SYNC_DB_USER=since SYNC_DB_PASSWORD=since SYNC_DB_TLS=false
export SINCE_JWT_SECRET=$(openssl rand -hex 32)
```

{: .note }
Run the same `export` lines (Step 4 and Step 7) in every terminal you open. The secret must be the same in every terminal. To see the secret again, run `echo $SINCE_JWT_SECRET` in the first one.

## Step 8: Set up the database and check the config

```sh
set -o pipefail
./since setup --config examples/todo/since.json --role since | psql -v ON_ERROR_STOP=1 -d todo
./since check-config --config examples/todo/since.json
```

You should see: `config examples/todo/since.json: ok`, and a `catalog` line.

## Step 9: Start the server in terminal 1

```sh
./since serve --config examples/todo/since.json
```

You should see JSON log lines, including `since listening` with `"addr":"0.0.0.0:8080"`. Leave this terminal open. Every pull and push appears here. The server also creates a file named `since-changes.db` in this folder. It is a local copy of the change log, and the server rebuilds it if you delete it while the server is stopped.

{: .note }
If your Mac's firewall is on, macOS may ask whether `since` may accept incoming network connections. Click Allow. To avoid the question, start the server with `./since serve --config examples/todo/since.json --listen 127.0.0.1:8080` instead. The `since listening` line then shows `127.0.0.1:8080`.

## Step 10: Pull as team red, in terminal 2

Open a second terminal. Run the `export` line from Step 4 and the two `export` lines from Step 7, then:

```sh
cd /path/to/since
TOKEN=$(python3 examples/todo/token.py red)
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

You should see JSON with two rows, `Buy milk` and `Fix the gate`. The `blue` row is not there.

## Step 11: Build the client SDK

In terminal 2:

```sh
cd /path/to/since-js
npm ci
npm run build
cd examples/node-demo
npm install
```

You should see: `npm run build` ends with no error, and a `dist` folder appears in `since-js`.

## Step 12: Run the two-device demo

In `examples/node-demo`, with the same secret:

```sh
SINCE_JWT_SECRET=$SINCE_JWT_SECRET npm run demo
```

You should see three lines. Each is followed by a list of titles, which Node may print over several lines:

1. `phone starts with` and a list that has `Buy milk` and `Fix the gate`.
2. `tablet received it:` and a list that has `Order paint`. This is the phone's change arriving on the tablet, through the server.
3. `both devices now hold` and a list in which `Order paint` has become `Order green paint`. Both devices hold the same list. The tablet's edit was made a moment after the phone's, so the later edit won.

You may also see `phone: the server kept its row for ...`. That is the server telling the phone that its older edit lost, which is the rule working.

{: .note }
The demo adds one row each time you run it. If you run it again, `phone starts with` lists the rows from the earlier runs too, and the lists get longer. That is normal.
The demo's own description is in `examples/node-demo/README.md`.

## Step 13: Read the logs

In terminal 1, the demo causes `pull` and `push` lines. A good pull line has `"msg":"pull"`, `"status":200` and a `rows` count. A good push line has `"msg":"push"`, `"status":200`, and `applied` at least 1. The [logs page]({% link server/logs.md %}) explains every field.

## Step 14: Run the server's unit tests

In the `since` folder:

```sh
go vet ./...
go test ./...
```

You should see: `ok` for each package, or `no test files`, and no `FAIL`. Tests that need a database are skipped without one.

## Step 15: Run the server's integration tests

These run against the Postgres and MongoDB containers from Step 3. They use the same Postgres as your example server, and a replication slot named `since` can belong to one database only. In terminal 1, stop the server (Control-C). Then, in the `since` folder:

1. Remove the example's slot:

   ```sh
   psql -d todo -c "SELECT pg_drop_replication_slot('since')"
   ```

   You should see: `psql` prints a table with one empty row. If you skip this, the tests fail with `replication slot "since" belongs to database "todo"`.

2. Run the tests:

   ```sh
   make test-integration
   ```

   You should see: the tests finish with no `FAIL` for Postgres and MongoDB. This needs the containers from Step 3, and it takes several minutes. The command starts the containers again if they are stopped.

## Step 16: Run the client's unit tests

In the `since-js` folder:

```sh
npm ci
npm run check
npm test
```

You should see: `npm run check` ends with no error. `npm test` prints a summary that ends with `# fail 0`. The number of tests grows as tests are added, so do not compare the count with this page. A `fail` count above 0 is the problem.

## Step 17: Run the client's end-to-end test

This runs the client against a real server and Postgres. It needs the server you built in Step 6, the containers from Step 3, and `psql` and `python3` on the `PATH`. In the `since-js` folder, with the `since` and `since-js` folders side by side as in Steps 1 and 2:

```sh
SINCE_BIN=$PWD/../since/since PGHOST=localhost PGPORT=54329 PGUSER=postgres PGPASSWORD=postgres npm run e2e
```

You should see: the run ends with `7/7 steps passed`. It makes its own database and slot, so the example server can keep running.

The commands for the test steps come from the repositories' `CONTRIBUTING.md`, `Makefile`, `package.json`, and their CI workflow files.

## Stop

In terminal 1, press Control-C. Stop the databases with `make dev-down` from the `since` folder. That deletes the test data.

## Next

Use the [tester brief]({% link tester-brief.md %}) to run each check in order.
