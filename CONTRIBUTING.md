# Contributing

Thanks for your interest. Since is early; the design in `docs/requirements.md` is settled, and the code is catching up to it.

## Where help is most useful

- **Database connectors.** The contract is in `internal/connector`. Each connector turns a native change feed into journal entries, introspects the catalog, runs scoped snapshot and fetch-by-id queries, and applies writes in a transaction.
- **Local-storage adapters** for the Level 2 SDK, once the SDK repository is up.
- **Protocol review.** If you have built a sync client before, read the pull and push sections of the requirements and tell us what breaks.

## Ground rules

- Open an issue before a large change so the design conversation happens first.
- Keep the configuration small. A change that adds a knob needs a reason a small team would recognize.
- The server never reads application data except to answer a client request. Changes that inspect rows for any other purpose will not be merged.
- `go vet`, `go build`, and `go test` must pass.
- No em-dashes anywhere, in code or prose. Use a comma, a colon, or parentheses. CI checks.

## Developer certificate of origin

By contributing you agree to the [Developer Certificate of Origin](https://developercertificate.org/). Sign off your commits with `git commit -s`.
