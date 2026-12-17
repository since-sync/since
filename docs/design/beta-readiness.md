# Beta readiness: databases, setup, backups

Status: decided in the review on 2026-12-15. Answers items 1, 3 and 4 of the outside evaluation; item 2 (whole-row push) is answered in [field edits](field-edits.md).

## In short

- **MongoDB and SQL Server stay "experimental" for the beta**, but the README says exactly what that means and what lifts it. The tests that passed this week are real evidence; what is missing is hours of running after the last data fixes, one re-proof under load, and version claims we have not tested.
- **Setup aids:** one `docker compose up` that starts Postgres, the server built from source and a seeded demo and prints a token; a token helper in `dev/`; and a README that stops saying a C compiler is required. About one engineer-week together.
- **Backups:** the beta notes tell teams to back up the database before every upgrade, that there is no downgrade, and what a restore does to devices.

## 1. MongoDB and SQL Server: from experimental to supported

### What we have

All three databases passed, this week: the 16-scenario acceptance matrix, the 17-step client end-to-end suite, and 30 to 45 minute soaks with restarts and kills. The release review found and fixed two SQL Server data-corruption defects (text conversion in the column's collation, and TRUNCATE detection) and a MongoDB purge defect under load.

### Why that is not enough yet

- SQL Server first ran against a real server on 2026-12-13. Both of its corruption defects were found in the last three days, and the soaks that passed were short. Two defects in a few days says more defects of that kind are likely, not that there are none left.
- The MongoDB purge fix (2026-12-15) is tested by unit and fault tests but has not been re-proven under the load that found it.
- Half an hour does not cross the things that break slowly: purge cycles at real retention, Change Tracking retention running out, index growth, a long weekend offline.
- The README claims SQL Server 2016 and later, Azure SQL Database and Managed Instance. CI runs 2022 (2019 non-blocking). Nothing else has run.

### The remaining checks

Each check passes when every device equals the source in its scope at the end, byte for byte, with no row lost or brought back. Any fix that touches the data path afterwards restarts that database's checks.

| # | Database | Check | Size |
| --- | --- | --- | --- |
| 1 | MongoDB | Re-prove the purge fix: a soak of at least 4 hours with retention shortened so purge runs many times under write load, with restarts and kills; the purge horizon advances every cycle and the feed never disconnects | 1 day, mostly waiting |
| 2 | MongoDB | An overnight soak (8 hours or more) with two primary step-downs | 1 day |
| 3 | SQL Server | The soak again after both fixes, with a text mix: `varchar` in a Windows-1252 collation and in a `_UTF8` collation, `nvarchar`, `char(n)`, non-ASCII letters and keys, and a TRUNCATE during load and one while Since is stopped | 2 days |
| 4 | SQL Server | An overnight soak with kills, crossing a Change Tracking retention expiry (retention set short) so the partial rebuild runs under load | 1 day |
| 5 | Both | A restore drill: restore the database to an earlier point while devices are syncing; devices past the point get `409 restored` and converge | 1 day each |
| 6 | Both | One brownfield first sync: a schema shaped like a real customer's (not the test schema), at least a million rows, through `check-config`, `setup` and the first sync, timed | 1 day each |
| 7 | Both | The acceptance matrix and the client end-to-end suite blocking in CI (MongoDB 7.0, SQL Server 2022) | 0.5 day |

Then: two clean long soaks in a row per database after the last data-path fix, and no open data defect. At that point the word "experimental" goes, by a README change; no release is needed.

Versions: the README lists what CI runs as supported. MongoDB 8.0 and SQL Server 2019 stay "runs in a non-blocking test job". SQL Server 2016, Azure SQL Database and Managed Instance move to "expected to work, not yet tested" until someone runs them.

### What the README says for the beta

| Database | Status line |
| --- | --- |
| PostgreSQL | Supported in the beta. Logical replication (`wal_level = logical`). Tested on 16 and 17. |
| MongoDB | Experimental. It passes the same acceptance, client and restart-and-kill soak tests as PostgreSQL, but has far fewer hours of running behind it, and a purge fix made on 2026-12-15 has not yet been re-proven under load. Replica set, version 7.0 (8.0 runs in a non-blocking test job). |
| SQL Server | Experimental. It passes the same tests as PostgreSQL. It first ran against a real server on 2026-12-13, and two data defects (text conversion and TRUNCATE detection) were found and fixed in the release review. Tested on SQL Server 2022 (2019 in a non-blocking job); 2016, Azure SQL Database and Managed Instance are expected to work and not yet tested. |

And one sentence under the table: "Experimental means: use it for trials and for data you can restore; it becomes supported when the checks listed in the beta readiness notes pass, which is a README change, not a new release."

## 3. Setup aids for a beta distributed as source

Ranked by what they save a first-time user. Prebuilt binaries and published images stay out, by the maintainer's choice.

| Rank | Aid | What it does | Size |
| --- | --- | --- | --- |
| 1 | `docker compose up` quickstart | A compose file of its own (for example `examples/quickstart/compose.yml`, separate from the test compose file): Postgres 16 with `wal_level = logical`, the todo schema and seed, a one-shot step that runs `since setup`, the server built from the repository's Dockerfile, and a last step that prints a development token and a `curl` line to try. No Go, no C compiler, no `psql`, no Python on the host. The first run builds the image (a few minutes). | 2 to 3 days, with a CI job that runs it |
| 2 | README: the C compiler is optional | `make build-nocgo` builds without one and runs with the local journal off (pulls and checks read `since_changes`). The README and Getting started say "a C compiler for the local journal, optional" instead of "needs a C compiler". | 1 hour |
| 3 | Token helper in `dev/` | `go run ./dev/mint` (it exists for the acceptance run) gains the HS256 `secret:` form the examples use, so `token.py` and Python are no longer needed: `go run ./dev/mint -config examples/todo/since.json -scope team_id:red`. The compose quickstart calls the same code. It stays out of the `since` binary: the docs promise that Since never issues tokens, and a minting command in the production binary would be used in production. | 1 day |
| 4 | Logical replication on managed Postgres | One page section: how to turn on logical replication on RDS, Azure Database for PostgreSQL, Cloud SQL and Supabase, with the check-config line each failure prints. | 1 day |
| 5 | MongoDB and SQL Server profiles for the quickstart | `docker compose --profile mongodb up` and `--profile sqlserver up`. Useful, but after the checks of section 1. | 1 to 2 days each, later |

Ranks 1 to 4 total about one engineer-week and go into the beta.

## 4. Backups and upgrades: what the beta notes say

1. **Back up your database before every Since upgrade and before running a new `since setup`.** Test that the backup restores. Since is pre-release; an upgrade may change its own tables.
2. **No downgrade.** Going back to an older Since after a new `since setup` or a first start of the new version is not supported. To go back, restore the backup taken before the upgrade and run the older version.
3. **What Since keeps, and where.** Since writes only to its own `since` schema (`since_changes`, a collection of that name on MongoDB, a table on SQL Server) and, on Postgres, a replication slot and publication. Include `since_changes` in your backups like any other table: its bookkeeping rows cannot be rebuilt. The local journal on the server's disk is disposable.
4. **What a restore does.** Restoring the database to an earlier point is safe: Since notices it, starts a new generation and rebuilds `since_changes`; devices that had synced past the restore point get `409 restored`, push their pending edits and download their scope again. Edits accepted by the server after the restore point are lost with the restore, as for any app.
5. **What each release note states.** Every beta release note says, for its upgrade: whether `since setup` must be run again, whether the first start rebuilds `since_changes` (and roughly how long), whether devices download again (`409`), and the oldest client SDK it accepts. Servers keep accepting older SDKs within the beta (the protocol only grows); an SDK may need a newer server.
6. **The device's file holds unsent edits.** The SDK's SQLite file is the outbox. An app upgrade must not delete it; a deleted file loses the edits not yet pushed.
7. **Removing Since** leaves your tables as they were: drop the `since` schema, and on Postgres the replication slot and publication; on SQL Server, turn Change Tracking off where Since turned it on. A slot left behind keeps WAL growing.

## Decided in the review (2026-12-15)

1. MongoDB and SQL Server stay experimental for the beta, with the README lines above; the seven checks in section 1 lift it, as a README change.
2. Supported versions are what CI runs; untested version claims move to "expected to work, not yet tested".
3. Setup aids for the beta: the compose quickstart, the README line on the C compiler, the token helper in `dev/mint`, and the managed Postgres section. About one engineer-week. Prebuilt artifacts stay out.
4. No token command in the `since` binary.
5. The beta notes carry the seven backup and upgrade points of section 4.

## Open decisions for the maintainer

1. **Hardware and hours for the long soaks.** Checks 1 to 4 need about four overnight runs. Only you know whether there is a machine to leave running, or whether CI time is to be bought for it.
2. **The Azure and SQL Server 2016 claims.** If you or a customer have run Since on Azure SQL Database, Managed Instance or 2016, say so and the README keeps the claim with that evidence; otherwise it moves to "not yet tested".
3. **Will any beta team use MongoDB or SQL Server with data they cannot restore?** If yes, checks 1 to 4 should finish before that team starts, not during the beta.
