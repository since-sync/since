# Roadmap

Pull-only on Postgres is a legitimate product on its own, and it is the first milestone. Push is the second. Nothing ships before the scoping spike proves the central bet.

| Milestone | Scope | Exit criterion |
| --- | --- | --- |
| 0 — Spike | One real Postgres schema, two scope columns, one `scopeFk` hop, bootstrap and incremental pull, scope change and revoke | Config stays at a list of column names; no rules written. If it doesn't, stop and rethink. |
| 1 — Pull-only | Postgres connector, JWT auth, scope matching, metadata-only journal, bootstrap at pinned position, `check`/`pull`, two-layer config validation (`check-config`), index warnings, retention, metrics, Level 1 docs | A team adopts it in an afternoon with writes still going through their existing API. |
| 2 — Push | `push` with scope check, journal staleness check, compare-and-set, field-level merge with per-field rules, in-memory idempotency, echo confirmation | One Postgres table with constraints round-trips a change both ways with correct conflict behavior. |
| 3 — Level 2 SDK | TypeScript SDK core plus the first adapter: apply, capture, echo suppression, outbox, conflict events | Round-trip from a real client app with near-zero developer mapping code. |
| 4 — MongoDB | Second connector, change streams, resume tokens | Same test suite passes on Mongo. |
| 5 — MySQL, SQL Server | Tier 2 connectors; on-demand polling for Change Tracking | Same test suite passes. |
| Later | Row cache per table, per-role precedence rules, SSE hint, revocation endpoint, shared journal for multi-node, cloud identity auth, JS scope hook, more adapters | Driven by a user's numbers, not speculation. |

The protocol — `check`, `pull`, `push`; cursor semantics; change and delete representation; hash-as-version; error and conflict shapes; retry semantics; bootstrap sequence — is documented before milestone 1 ships. A client written against the docs alone must work.
