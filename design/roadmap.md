# Roadmap

Pull-only on Postgres is a legitimate product on its own, and it is the first milestone. Push is the second. Nothing ships before the scoping spike proves the central bet.

| Milestone | Scope | Exit criterion |
| --- | --- | --- |
| 0: Spike | One real Postgres schema, two scope columns, one `scopeFk` hop, bootstrap and incremental pull, scope change and revoke | Config stays at a list of column names; no rules written. If it doesn't, stop and rethink. **Done against the test schema: config is a column list; catalog validation caught every planted fault.** |
| 1: Pull-only | Postgres connector, JWT auth, scope matching, metadata-only journal, bootstrap at pinned position, `check`/`pull`, two-layer config validation (`check-config`), index warnings, retention, metrics, Level 1 docs | A team adopts it in an afternoon with writes still going through their existing API. |
| 2: Push | `push` of rows rather than operations (insert or edit inferred, server deletes reported `gone`), scope check, journal staleness check, whole rows decided per table by a strategy (`latest`, `client`, `create-only`), retries made safe by content, echo confirmation | One Postgres table with constraints round-trips a change both ways with correct conflict behavior. **Done: a push re-enters through logical replication and echoes at the version the push returned; a push older than a server-side write comes back `conflict` with the database's row.** |
| 3: Level 2 SDK | TypeScript SDK core plus the first adapter: apply, capture, echo suppression, outbox, conflict events | Round-trip from a real client app with near-zero developer mapping code. |
| Later, optional | Per-column delta push through the SDK: the SDK tracks which columns a device edited and sends only those, so two edits to different columns of one row both survive. An add-on; whole-row push stays the contract. | Driven by users who need concurrent column edits that child rows cannot model. |
| 4: MongoDB | Second connector, change streams, resume tokens | Same test suite passes on Mongo. |
| 5: MySQL, SQL Server | Tier 2 connectors; on-demand polling for Change Tracking | Same test suite passes. |
| Later | Row cache per table, per-role precedence rules, resolver functions (developer code that decides a colliding column from both values, like another engine's custom conflict resolvers), SSE hint, revocation endpoint, shared journal for multi-node, cloud identity auth, JS scope hook, more adapters, pure-Go SQLite driver for a static binary, JWE tokens | Driven by a user's numbers, not speculation. |

**Observability.** Done: structured logs for every push problem, Prometheus counters on `/metrics`, and SMTP email (a report every hour to every day with server stats and push problems, plus immediate notices for feed outages, epoch rotations, a damaged journal, schema changes, and a nearly full disk). Later, if a support workflow needs it: a queryable rejection log (`since rejections`) and webhooks.

**Built.** Response compression on pull and push through `Accept-Encoding` (zstd at its default level, else gzip), chosen from the [transport compression benchmarks](../docs/transport-compression-benchmarks.md); no level to configure.

**Decided, not built.** `largeRows` per-table paging, or a byte cap per page, for tables with wide columns; the benchmarks show base64 blob columns barely compress, so they need their own path (requirements, Pull section). Scheduled with the MongoDB connector (milestone 4), where whole documents make wide rows the norm; until then the preview documents the limit. Multi-node: a load balancer in front, the journal moved into Postgres, one leader-elected feed consumer.

**Status.** Milestone 1 is complete on PostgreSQL, including the logical-replication consumer; milestone 2's push engine is complete and tested. What runs today: `check-config` (both validation layers, Postgres and MongoDB catalogs), `serve` with JWT auth, the Postgres feed, paged bootstrap, incremental pull, and push with whole-row strategies, all end to end against PostgreSQL. Scope columns may be a jsonb path. MongoDB (milestone 4) runs the same flow on a replica set: see [the MongoDB connector](../docs/connectors/mongodb.md). Next: the TypeScript SDK (milestone 3).

The protocol (`check`, `pull`, `push`; cursor semantics; change and delete representation; hash-as-version; error and conflict shapes; retry semantics; bootstrap sequence) is documented before milestone 1 ships. A client written against the docs alone must work.
