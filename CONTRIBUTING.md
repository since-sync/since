# Contributing

Thanks for your interest. Since is pre-release. Using it is covered in [docs](docs/); this page is about changing it.

## Design notes

- [design/requirements.md](design/requirements.md): what Since is for, the decisions behind it, and what it deliberately does not do.
- [design/roadmap.md](design/roadmap.md): what is done, what is decided but not built, and what waits for a user's numbers.
- [design/mongodb.md](design/mongodb.md): how the MongoDB connector is designed.

Read the design notes before proposing a change to the protocol or the configuration.

## Running the tests

```sh
docker compose up -d --wait          # PostgreSQL with logical WAL and the test schema, MongoDB
make test-integration                # everything, against those databases
SINCE_TEST_LATENCY=1 make test-integration   # adds the push latency measurement
```

Without a database, `go test ./...` runs everything that does not need one and skips the rest.

The example demo is type-checked separately: build the SDK first (`cd sdk/typescript && npm install && npm run build`), then `cd examples/client && npm install && npm run check`.

## Where help is most useful

- **Database connectors.** Every connector implements one interface, `connector.Connector` in `internal/connector/api.go`, and registers itself for its database type; the compiler refuses a connector that misses a method. A connector supplies only its database's side: the catalog, the queries (scoped snapshot, fetch by key, a parent's scope and children), writes in a transaction, and its change stream decoded into plain row events. Everything else is shared and written once: pull and push in `internal/engine`, and turning row events into journal entries (scopes, access revocation, cascade deletes, foreign-key order) in `internal/feed`.
- **Example clients** in Swift, Kotlin or Dart, following the [TypeScript one](examples/client).
- **Protocol review.** If you have built a sync client before, read the [client guide](docs/client-guide.md) and the [API reference](docs/reference/api/) and tell us what breaks.

## Ground rules

- Open an issue before a large change so the design conversation happens first.
- Keep the configuration small. A change that adds a knob needs a reason a small team would recognize.
- The server never reads application data except to answer a client request. Changes that inspect rows for any other purpose will not be merged.
- `go vet`, `go build`, and `go test` must pass.
- No em-dashes anywhere, in code or prose. Use a comma, a colon, or parentheses. CI checks.

## Developer certificate of origin

By contributing you agree to the [Developer Certificate of Origin](https://developercertificate.org/). Sign off your commits with `git commit -s`.
