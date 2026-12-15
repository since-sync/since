# Contributing

Thanks for your interest. Since is pre-release. Using it is covered in [docs](docs/); this page is about changing it.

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

### Running the integration tests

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

**A second clone on the same machine.** Docker Compose names a project after the folder it runs in, and `dev-up` uses fixed ports. A second clone of the repository whose folder has the same name (for example two folders called `since`) uses the same project name, so its `make dev-up` takes over the first clone's containers instead of making new ones, and `make dev-down` in either deletes both clones' data. Give each clone its own name:

```sh
export COMPOSE_PROJECT_NAME=since-second    # in the shell you use for that clone
make dev-up
```

or run `docker compose -p since-second ...` directly. Two projects cannot both publish ports 54329 and 27019, so stop the first clone's databases (`make dev-down` there) before starting the second's.

## Where help is most useful

- **Database connectors.** Every connector implements one interface, `connector.Connector` in `internal/connector/api.go`, and registers itself for its database type; the compiler refuses a connector that misses a method. A connector supplies only its database's side: the catalog, the queries (scoped snapshot, fetch by key, a parent's scope and children), writes in a transaction, and its change stream decoded into plain row events. Everything else is shared and written once: pull and push in `internal/engine`, and turning row events into journal entries (scopes, access revocation, cascade deletes, foreign-key order) in `internal/feed`.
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
