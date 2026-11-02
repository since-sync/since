# Soak kit

Scripts for measuring what Since costs a Postgres server over time. They are
for people who run Since and want numbers from their own hardware, and for
developers checking a change.

## What it measures

1. **Bloat soak** (`run-soak.sh`). A mixed update, insert and delete workload
   runs against a scratch database while Since is running. Once a minute a
   sampler records the heap size, each index size, dead tuples, autovacuum
   count and replication slot lag of `since.since_changes`. An "ager" moves the
   change time of deleted entries back 25 hours (`changes.retentionDays` is a
   whole number of at least 1, so without this the first purge would be a day
   away), so the purge, vacuum and index growth cycle runs throughout. At the
   end it runs the REINDEX check from the DBA page: it builds the same indexes
   fresh on a copy of the rows and reports whether the live indexes are more
   than twice that size.
2. **Write overhead** (`run-overhead.sh`). A 5 minute pgbench write run without
   Since and one with Since running, repeated three times each. It reports
   transactions per second, latency, and WAL bytes written per transaction.

## Requirements

- A quiet Linux host. Other load changes the numbers; do not share it.
- Postgres 14 or later with `wal_level=logical`, and `synchronous_commit` left
  on (the default).
- A Postgres user that can create and drop databases and replication slots (a
  superuser is simplest). Since connects as the same user.
- Go (to build Since), `pgbench`, `psql`, `python3` and `curl` on the PATH.

The kit only creates and drops one database (default `since_soak`) and its
slot and publication (`since_soak_slot`, `since_soak_pub`). It touches nothing
else.

## Settings

Connection settings are the usual Postgres variables, set in the shell:

    export PGHOST=db.example.com PGPORT=5432 PGUSER=postgres PGPASSWORD=...

Optional:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SOAK_DB` | `since_soak` | scratch database (also names the slot and publication) |
| `SOAK_OUT` | `./soak-out` | where results are written |
| `SOAK_RATE` | `100` | soak workload, transactions per second |
| `SOAK_SAMPLE_SECONDS` | `60` | sampler interval |
| `SOAK_PORT` | `18710` | port Since listens on |
| `SOAK_KEEP` | `0` | `1` keeps the database and slot after the run |
| `SINCE_BIN` | built from this repo | path to an existing Since binary |

## Commands

From the repository root:

    dev/soak/run-soak.sh            # the 24 hour soak
    dev/soak/run-soak.sh 2m         # a short check that everything works
    dev/soak/run-overhead.sh        # 3 x (5 min without, 5 min with)
    dev/soak/run-overhead.sh 20 1   # quick check: 20 s runs, once

Durations take `24h`, `90m`, `120s` or plain seconds.

## How long

- `run-soak.sh`: the duration you give (24 hours by default) plus about 5
  minutes for setup and the end checks.
- `run-overhead.sh`: about 35 minutes (six 5 minute runs plus a fresh database
  build before each).

Run the soak in `tmux` or with `nohup`; a dropped SSH session will otherwise
stop it. Stopping a run with Ctrl-C drops the scratch database unless
`SOAK_KEEP=1`.

## Reading the results

Everything is in `SOAK_OUT`.

`soak.csv`, one row per sample:

- `heap`, `total_idx`, `idx_*`: sizes in bytes. A healthy run levels off after
  the first hours. Steady growth that never levels off is bloat.
- `dead_est`: dead tuples. It should rise and fall as autovacuum runs, not climb.
- `autovac`: autovacuum runs on the table so far. It should keep rising.
- `hot_upd` against `upd`: the share of updates that were heap-only.
- `rows_total`, `rows_deleted`, `horizon`: the purge is keeping up if
  `rows_deleted` stays small and `horizon` keeps advancing.
- `slot_retained`: WAL held back for Since. It should stay small and flat.
  `slot_unconfirmed` is the part Since has not yet confirmed.

`reindex.txt`: one line. `ratio` is live index bytes over fresh index bytes.
Above 2 the DBA page says to run `REINDEX TABLE CONCURRENTLY
since.since_changes`; at or below 2 it is optional.

`overhead.csv` and the printed summary: compare `without` and `with` medians.
`wal_bytes_per_txn` is the whole server's WAL divided by transactions, so it
includes the rows Since writes to `since.since_changes`. A throughput drop of a
few percent is expected; much more than that is worth investigating.

Also kept: `pgbench.log` (progress every minute), `since.log`, `since.json`
(the config used) and `setup.sql` (the SQL `since setup` produced).

## Files

- `run-soak.sh`, `run-overhead.sh`: the two entry points.
- `wal-per-write.sh`: one timed write run; prints one CSV row.
- `sampler.sh`, `ager.sh`, `reindex-check.sh`: the pieces of the soak.
- `schema.sql`, `seed.sql`, `*.pgb`: the fixture and the pgbench scripts.
- `lib.sh`: shared settings and helpers.
