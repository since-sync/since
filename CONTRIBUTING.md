# Contributing

Thanks for your interest. Since is pre-release. Using it is covered in [docs](docs/); this page is about changing it.

## Who can contribute

People and AI agents alike, on the same terms: the tests pass, the change follows this page, and a named person answers for it. A pull request written by an agent needs a human who has read it and stands behind it.

## Design notes

- [design/requirements.md](design/requirements.md): what Since is for, the decisions behind it, and what it deliberately does not do.
- [design/roadmap.md](design/roadmap.md): what is done, what is decided but not built, and what waits for a user's numbers.
- [design/mongodb.md](design/mongodb.md): how the MongoDB connector is designed.

Read the design notes before proposing a change to the protocol or the configuration.

## Running the tests

```sh
go test ./...                        # everything that needs no database; the rest is skipped
```

The TypeScript client lives in its own repository, https://github.com/since-sync/since-js, with its own checks.

### Running the whole suite with only Docker (recommended)

```sh
make test-docker                     # unit tests, PostgreSQL, MongoDB, SQL Server and the acceptance matrix
make test-docker DB=postgres         # one database: postgres, mongodb or sqlserver
make test-docker-down                # only if a run was killed and left containers behind
```

This needs only Docker with the compose plugin (Docker Desktop on a Mac; macOS's own bash 3.2 is enough for the script). Nothing else is installed on your machine: Go, a C compiler, `psql`, `pg_dump` (16) and `mongosh` live in a test container (`dev/test/Dockerfile`), and PostgreSQL, MongoDB and SQL Server run as containers next to it. The command builds the runner, starts the databases, waits until each is healthy, runs the tests, prints one line per database and stops and deletes everything it started. It exits non-zero if anything failed. The full output is in `.test-output/` (git-ignored): `full.log`, one log per database, and `summary.txt`. The Go module and build caches are kept in two Docker volumes, so the second run is much faster than the first. Every step prints a banner, so a failure says which step it was; a database that does not become healthy has its log printed for you.

What it runs: `go vet` and every unit test; the PostgreSQL, MongoDB and SQL Server suites; the acceptance matrix (`internal/acceptance`), which starts the real server and drives it with real clients on each database. The MongoDB fault-injection tests stay skipped: they kill and restart members of a three-member replica set (the `mongodb-faults` CI job), which one container cannot do.

**Ports.** `make test-docker` opens no port on your machine. The tests run in a container in the same Docker network as the databases and connect to them by service name (`postgres`, `mssql`, and `localhost` inside the MongoDB container's own network), so a PostgreSQL, MongoDB or SQL Server already running on your Mac, on its default port or any other, cannot be reached by the suite. Only the host-tools path below (`make dev-up`) publishes ports: PostgreSQL on `127.0.0.1:54329` (change it with `SINCE_PG_PORT`) and MongoDB on `127.0.0.1:27019` (fixed, because the replica set names its member `localhost:27019`). Both are bound to 127.0.0.1 and neither is a default port. SQL Server is only ever started by `make test-docker`, with no published port.

**What each `DB=` value starts.** `DB=postgres` starts PostgreSQL only; `DB=sqlserver` starts SQL Server only; `DB=mongodb` starts MongoDB only; no value starts all three. The MongoDB phase runs in its own container in the network of the MongoDB container; the other phases run in a second container that does not need MongoDB.

**Disk and memory (estimates, not measured on every platform).** Free about 10 GB before the first run, and more if Docker's disk image is small. Roughly: the test runner image about 1.5 GB (Ubuntu, Go, `psql`, `mongosh`; the Go base image it copies from adds about 0.8 GB while it is pulled), PostgreSQL 16 about 0.5 GB, MongoDB 7 about 0.8 GB, SQL Server 2022 about 1.6 GB (the largest), and the Go module and build caches in the two volumes about 1 to 3 GB. Give Docker at least 4 GB of memory for SQL Server (it refuses to start with less than 2 GB), and 6 GB if you run everything. The start of a run prints the Docker and Compose versions, Docker's memory and your free disk, so a report from your machine carries them.

Run times, measured once on an Apple M5 with 8 GB of memory given to Docker and the images already pulled: about 15 minutes for everything (unit tests 1 minute, PostgreSQL 7, SQL Server 2, MongoDB 4; MongoDB now runs one package at a time, so expect it to take longer than that). The first run also downloads the images, the Go modules and the apt packages.

A failed part names its log as `.test-output/<part>.log`, a path inside the repository folder on your machine.

**Troubleshooting**

- **Intel Homebrew on an Apple chip, or a Homebrew that cannot install `mongosh` or `psql`.** Use this command: it does not use Homebrew at all.
- **`error getting credentials ... docker-credential-desktop: executable file not found`.** Docker Desktop's helper is in `/Applications/Docker.app/Contents/Resources/bin`. The script adds that folder to its own `PATH` when it exists; if it still warns, add the folder to your `PATH`, or remove the `credsStore` line from `~/.docker/config.json`.
- **A name or container is already in use.** Another run of `make test-docker` from this or another clone holds it. Run `make test-docker-down` there, or stop the other containers (`docker ps`). (A port can only be busy for the host-tools path, 54329 or 27019: `make dev-down`.)
- **SQL Server is slow or never becomes healthy on an Apple chip.** The image exists only for Intel (amd64), so Docker runs it under emulation. In Docker Desktop turn on Settings, General, "Use Rosetta for x86_64/amd64 emulation on Apple Silicon", and give Docker at least 4 GB of memory. It can take several minutes to start; `TEST_DOCKER_WAIT=900 make test-docker` waits longer. `make test-docker DB=postgres` skips it.
- **A second clone on the same machine.** Compose names a project after the folder, so two folders both called `since` share containers and `down -v` in one deletes the other's databases. Give each its own name: `COMPOSE_PROJECT_NAME=since-two make test-docker`. The suite publishes no ports, so two clones with different names can run together.
- **The image does not build.** The error names the download that failed (apt, Go or the module proxy). A network that blocks `apt.postgresql.org`, `repo.mongodb.org` or `mcr.microsoft.com` needs those allowed.

### Running the integration tests on the host

The integration tests are for people who change the server. They run against real PostgreSQL and MongoDB in Docker, so a user who only wants to try Since does not need them.

Tools you need on your machine:

- Docker with the compose plugin, running.
- Go (the version in `go.mod`) with a C compiler, because the local journal driver is C.
- `psql` and a `pg_dump` of PostgreSQL 16 (not 17 or newer: a newer dump does not restore on the 16 test server). macOS: `brew install postgresql@16`, then put `$(brew --prefix postgresql@16)/bin` first on your `PATH`. Linux: `postgresql-client-16`, with `/usr/lib/postgresql/16/bin` first on your `PATH`.
- `mongosh`. macOS: `brew install mongosh` (if it does not run, `brew reinstall mongosh`). Linux: the `mongodb-mongosh` package, or `npm install -g mongosh`.

Commands:

```sh
make preflight-tools                 # checks the tools above, before anything starts
make test-integration                # checks the tools, starts the databases, checks again, runs every test
make preflight                       # the same checks on their own, once the databases are up
SINCE_TEST_LATENCY=1 make test-integration   # adds the push latency measurement
make dev-down                        # stops the databases and deletes their data
```

`make test-integration` stops at the first check that fails and prints one line per problem with the fix for macOS and for Linux. It runs `go test` with `-timeout 30m`, the same as CI, because the MongoDB suites take longer than Go's default 10 minutes. Plan for well over 10 minutes after the images are pulled (the first run also downloads them); CI is the guide.

The MongoDB replica set in `docker-compose.yml` names its one member `localhost:27019`, and `mongod` listens on that port inside the container, so the name works from your machine and from the container. You do not need an `/etc/hosts` line. If the tests fail with `lookup mongo: no such host`, the set was created by an older version of the compose file: run `make dev-down && make dev-up` once.

**A second clone on the same machine.** Docker Compose names a project after the folder it runs in, and `dev-up` publishes fixed ports. A second clone of the repository whose folder has the same name (for example two folders called `since`) uses the same project name, so its `make dev-up` takes over the first clone's containers instead of making new ones, and `make dev-down` in either deletes both clones' data. Give each clone its own name:

```sh
export COMPOSE_PROJECT_NAME=since-second    # in the shell you use for that clone
make dev-up
```

or run `docker compose -p since-second ...` directly. Two projects cannot both publish ports 54329 and 27019, so stop the first clone's databases (`make dev-down` there) before starting the second's.

## Where help is most useful

- **Database connectors.** Every connector implements one interface, `connector.Connector` in `internal/connector/api.go`, and registers itself for its database type; the compiler refuses a connector that misses a method. A connector supplies only its database's side: the catalog, the queries (scoped snapshot, fetch by key, a parent's scope and children), writes in a transaction, and its change stream decoded into plain row events. Everything else is shared and written once: pull and push in `internal/engine`, and turning row events into journal entries (scopes, access revocation, cascade deletes, foreign-key order) in `internal/changes` (the shared feed core is `internal/changes/feedcore`).
- **Example clients** in Swift, Kotlin or Dart, following the TypeScript client (https://github.com/since-sync/since-js).
- **Protocol review.** If you have built a sync client before, read the [client guide](docs/client-guide.md) and the [API reference](docs/reference/api/) and tell us what breaks.

## Ground rules

- Open an issue before a large change so the design conversation happens first.
- Keep the configuration small. A change that adds a knob needs a reason a small team would recognize.
- The server never reads application data except to answer a client request. Changes that inspect rows for any other purpose will not be merged.
- `go vet`, `go build`, and `go test` must pass.
- No em-dashes anywhere, in code or prose. Use a comma, a colon, or parentheses. CI checks.

## Developer certificate of origin

By contributing you agree to the [Developer Certificate of Origin](https://developercertificate.org/). Sign off your commits with `git commit -s`.
