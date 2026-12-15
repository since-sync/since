---
title: Try it all on one Mac
parent: Examples
nav_order: 1
---

# Try it all on one Mac

<span class="label label-green">Available</span> for sync. Peer carrying is not part of this test.

This page takes you from nothing to two devices syncing through a server, on one Mac. It covers sync only: the server and the client SDK.

## Step 0: Check the tools, and install only what is missing

Your Mac may already have some of these tools. For each one below, run the check command first. If it shows what the page says you should see, skip the install and go to the next item. Install only the tools that print `command not found`. Open the Terminal app and run the commands one at a time.

Minimum versions are given for each tool. A higher version is fine.

1. **Xcode command line tools.** They give you a C compiler, which the server build needs (it uses cgo), and `git`.

   ```sh
   xcode-select -p
   ```

   You should see: a folder path, for example `/Library/Developer/CommandLineTools`. If you see a path, skip to the next item.

   If you see an error that says the tools are not installed, run this. A window opens: click Install and wait for it to finish.

   ```sh
   xcode-select --install
   ```

   It may print `already installed`. That is fine, and you do not need to do anything else.

2. **Homebrew**, the macOS package manager.

   ```sh
   brew --version
   ```

   You should see: `Homebrew` and a version number. If you see a version, skip to the next item.

   If you see `command not found` on a Mac that you know has Homebrew, its folder is not on your path. On an Apple chip Mac, run `eval "$(/opt/homebrew/bin/brew shellenv)"` and check again.

   If Homebrew is really missing, install it with the line from [brew.sh](https://brew.sh):

   ```sh
   /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
   ```

   {: .warning }
   This installer asks for your Mac's admin password. A person must run it in the Terminal app and type the password. Do not run it from a script or any other program that cannot type a password into the Terminal for you. It will stop and wait.

   At the end it prints two or three lines that start with `echo` and `eval`. Run them, or Homebrew will not be found in a new terminal. Then run `brew --version` again.

3. **Go**, version 1.24 or higher (the server's `go.mod` says `go 1.24`).

   ```sh
   go version
   ```

   You should see: `go version go1.24` or a higher number, such as `go1.27`. If so, skip to the next item. If you see `command not found`, run `brew install go`.

4. **Node**, version 22.6 or higher (the demo runs TypeScript with `--experimental-strip-types`, which Node 22.6 added).

   ```sh
   node -v
   ```

   You should see: `v22.6.0` or higher, for example `v22.12.0`. If so, skip to the next item. If you see `command not found`, run `brew install node`.

5. **git**.

   ```sh
   git --version
   ```

   You should see: a version number. If so, skip to the next item. If you see `command not found`, run `brew install git`.

6. **Docker Desktop.**

   ```sh
   docker ps
   ```

   You should see: a header line (`CONTAINER ID   IMAGE ...`) and no error. If so, skip to the next item. If it says it cannot connect to the Docker daemon, Docker Desktop is installed but not running: open it from Applications and wait until its window says Docker is running, then run `docker ps` again. If you see `command not found`, install it, then open it once from Applications and wait until its window says Docker is running. It may ask for your admin password the first time you open it.

   ```sh
   brew install --cask docker
   ```

7. **psql**, the Postgres command line tool. You only need it to run the `psql` commands on this page. The test database itself runs in Docker.

   ```sh
   psql --version
   ```

   You should see: `psql (PostgreSQL)` and a version number. If so, skip to the next item. If you see `command not found`, choose one option.

   **Option A: install it with Homebrew.** Do not start its background service.

   ```sh
   brew install postgresql@16
   echo 'export PATH="'$(brew --prefix postgresql@16)'/bin:$PATH"' >> ~/.zshrc
   source ~/.zshrc
   psql --version
   ```

   You should see: `psql (PostgreSQL) 16`. On a Mac whose Homebrew folders have old permissions, the `brew install` line can fail with a permission error. If it does, use Option B.

   **Option B: use psql inside the database's Docker container.** Nothing is installed. You paste a small block once in each terminal at Step 4, after the database is running, and every `psql` command on this page then works as written. Skip the rest of this item for now and go on. This option is not tested on a Mac.

8. **A final check.** These come with macOS:

   | Command | You should see |
   | --- | --- |
   | `clang --version` | a version line that starts with `Apple clang` |
   | `curl --version`, `openssl version`, `python3 --version` | a version each. `python3` comes with the command line tools |

{: .note }
If a check fails, fix it before you go on. Every later step assumes these tools work.

## Ports this walk-through uses

Three ports must be free on your Mac. Check them before Step 3. If a check prints nothing, the port is free.

| Port | Used for | Check | If it is busy |
| --- | --- | --- | --- |
| 8080 | The Since server (Step 9). Every `curl` command on this page uses `localhost:8080`. | `lsof -nP -iTCP:8080 -sTCP:LISTEN` | Easiest: stop the program that uses it (the check shows its name and `PID`). Or start the server with `--listen 127.0.0.1:8081` in Step 9 and use `localhost:8081` instead of `localhost:8080` in every `curl` command and in every `baseUrl` line in your app files. The two-device demo (Step 12) reads its server address from its own folder, which the docs do not cover: read `examples/node-demo/README.md` in `since-js`. |
| 54329 | Postgres, from `docker-compose.yml` (it listens on 5432 inside Docker). Used in Steps 4, 7 and 17. | `lsof -nP -iTCP:54329 -sTCP:LISTEN` | In `docker-compose.yml`, change the number on the left of `"54329:5432"`. In `Makefile`, change `SINCE_TEST_PG=localhost:54329` to the same number. Then use the new number for `PGPORT` in Steps 4 and 17 and for `SYNC_DB_PORT` in Step 7. |
| 27019 | MongoDB, from `docker-compose.yml`. `make dev-up` starts it. Used by the integration tests in Step 15. | `lsof -nP -iTCP:27019 -sTCP:LISTEN` | In `docker-compose.yml`, change the number on the left of `"27019:27017"`. In `Makefile`, change `SINCE_TEST_MONGO=localhost:27019` to the same number. |

You should see: nothing printed for each check before you start. After Step 3, the checks for 54329 and 27019 show `com.docke` (Docker), and that is correct.

## What you cannot test yet

{: .warning }
**What you cannot test yet**

- **Peer carrying between devices** is Planned. The server side and the client core's carrying logic are not built.
- **Bluetooth and direct Wi-Fi** between phones are not possible. The radio code for iOS and Android is not written.
- The carrier SDK repository is not part of this test.

## Step 1: Clone the server and check out its branch

Both repositories, `since` and `since-js`, are private. Check your access first.

1. Check that you can reach the server repository:

   ```sh
   git ls-remote https://github.com/since-sync/since
   ```

   You should see: a list of lines, each with a long code and a branch name such as `refs/heads/main`. If you see this, go to item 2.

   If you see `repository not found`, or a password prompt, sign in with the GitHub command line tool. Install it with `brew install gh`, run `gh auth login`, choose GitHub.com, choose HTTPS, answer Yes when it asks to authenticate Git, and follow the browser steps. Then run the `git ls-remote` line again.

   Another way is SSH. Add an SSH key to your GitHub account, and use the address `git@github.com:since-sync/since.git` in place of `https://github.com/since-sync/since` in every `git clone` command on this page. For since-js use `git@github.com:since-sync/since-js.git`.

   If it still fails, your GitHub account does not have access to `since-sync`. Ask the owner to add you.

2. Clone the server and check out its branch:

   ```sh
   git clone https://github.com/since-sync/since
   cd since
   git checkout feature/sqlserver
   git branch --show-current
   ```

   You should see: the last line prints `feature/sqlserver`.

   The server branch is `feature/sqlserver` because it is simply the newest development branch and holds the latest logging and fixes. Nothing about SQL Server is needed for this walk-through.

## Step 2: Clone the client and check out its branch

1. Check access to the client repository (the same sign-in as Step 1 covers it):

   ```sh
   git ls-remote https://github.com/since-sync/since-js
   ```

   You should see: a list of branches. If you see `repository not found` or a password prompt, sign in as in Step 1, or use `git@github.com:since-sync/since-js.git` in the clone command below.

2. Clone it:

   ```sh
   cd ..
   git clone https://github.com/since-sync/since-js
   cd since-js
   git checkout main
   git branch --show-current
   ```

   You should see: the last line prints `main`.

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

If you chose Option B for `psql` in Step 0, first paste this block. It tells `psql` to run inside the database's Docker container. It needs Step 3 to be done, and you must paste it in every terminal you open (it lasts until you close that terminal). It was read from `docker-compose.yml`: the service is `postgres`, the user is `postgres`, and the password is `postgres`. This option is not tested on a Mac.

```sh
cd /path/to/since
export SINCE_COMPOSE="$PWD/docker-compose.yml"
_since_pg() { docker compose -f "$SINCE_COMPOSE" exec -T -e PGPASSWORD=postgres postgres "$@"; }
psql() {
  local file="" ; local -a keep ; keep=()
  while [ $# -gt 0 ]; do
    case "$1" in
      -f|--file) file="$2"; shift 2 ;;
      --file=*) file="${1#--file=}"; shift ;;
      -f?*) file="${1#-f}"; shift ;;
      -h|-p|--host|--port) shift 2 ;;
      -h?*|-p?*|--host=*|--port=*) shift ;;
      *) keep+=("$1"); shift ;;
    esac
  done
  if [ -n "$file" ]; then
    _since_pg psql -U postgres "${keep[@]}" -f - < "$file"
  else
    _since_pg psql -U postgres "${keep[@]}"
  fi
}
```

You should see: nothing printed. Change `/path/to/since` to the real folder of the `since` repository.

What the block does, so nothing surprises you:

- `-f file` is turned into reading the file from the keyboard input, because the container cannot see the folders on your Mac. So `psql -f examples/todo/setup.sql`, `psql < file` and `command | psql` all work.
- `-h` and `-p` flags (such as `-h localhost`) are dropped, because inside the container Postgres is on its own default address and port.
- The `PGHOST`, `PGPORT`, `PGUSER` and `PGPASSWORD` variables on your Mac are not passed into the container, and the block does not need them. Setting them is harmless.
- One command cannot work through it: the client's end-to-end test in Step 17 starts its own `psql`. That step says what to do.

Then, in every case:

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
Run the same `export` lines (Step 4 and Step 7), and the Option B block from Step 4 if you use it, in every terminal you open. The secret must be the same in every terminal. To see the secret again, run `echo $SINCE_JWT_SECRET` in the first one.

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

Open a second terminal. Run the `export` line from Step 4 and the two `export` lines from Step 7. If you chose Option B for `psql`, paste the Step 4 block here too. Then:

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

{: .note }
This test starts its own `psql`, so the Option B block from Step 4 does not reach it (a shell function is not seen by other programs). Use Option A from Step 0 (`brew install postgresql@16`), or make a small `psql` program that does the same thing. This second way is not tested on a Mac, and the docs do not say which `psql` flags the test uses. First make the program, once:

```sh
mkdir -p ~/since-bin
cat > ~/since-bin/psql <<'EOF'
#!/bin/bash
file=""; keep=()
while [ $# -gt 0 ]; do
  case "$1" in
    -f|--file) file="$2"; shift 2 ;;
    --file=*) file="${1#--file=}"; shift ;;
    -f?*) file="${1#-f}"; shift ;;
    -h|-p|--host|--port) shift 2 ;;
    -h?*|-p?*|--host=*|--port=*) shift ;;
    *) keep+=("$1"); shift ;;
  esac
done
run() { docker compose -f "$SINCE_COMPOSE" exec -T -e PGPASSWORD=postgres postgres psql -U postgres "${keep[@]}" "$@"; }
if [ -n "$file" ]; then run -f - < "$file"; else run; fi
EOF
chmod +x ~/since-bin/psql
```

Then run the test with that folder first on the path (`SINCE_COMPOSE` is set by the Step 4 block, so paste the block first):

```sh
PATH=$HOME/since-bin:$PATH SINCE_BIN=$PWD/../since/since PGHOST=localhost PGPORT=54329 PGUSER=postgres PGPASSWORD=postgres npm run e2e
```

You should see: the run ends with `7/7 steps passed`. It makes its own database and slot, so the example server can keep running.

The commands for the test steps come from the repositories' `CONTRIBUTING.md`, `Makefile`, `package.json`, and their CI workflow files.

## Stop

In terminal 1, press Control-C. Stop the databases with `make dev-down` from the `since` folder. That deletes the test data.

## Next

Use the [tester brief]({% link tester-brief.md %}) to run each check in order.
