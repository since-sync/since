<!-- dev/supabase/README.md -->
# Acceptance run against local Supabase

The target is the `lms-supabase` project's Postgres (container `supabase_db_lms-supabase`, port 55322). Its tables scope by `team->>'_id'`.

Run every command from the repository root.

## One-time database setup

    docker exec -i supabase_db_lms-supabase psql -U postgres -d postgres < dev/supabase/setup.sql

This sets `REPLICA IDENTITY FULL` on the three tables (so a delete and an
update carry every column into the WAL, not just the primary key) and
creates the `since_pub` publication. Both are safe to leave in place; they
do not touch `supabase_realtime` or the `cainophile_*` slot Supabase's own
realtime service owns. `REPLICA IDENTITY FULL` does increase WAL volume
for every consumer of this database, including Supabase realtime, not
just Since, since it is a property of the table, not of one subscriber.

## Start

    export SYNC_DB_TYPE=postgres SYNC_DB_HOST=localhost SYNC_DB_PORT=55322 SYNC_DB_NAME=postgres \
           SYNC_DB_USER=postgres SYNC_DB_PASSWORD=postgres SYNC_DB_SCHEMA=public SYNC_DB_TLS=false
    go run ./dev/mint -dir dev/supabase -scope team._id:TEAM_ID > /dev/null   # creates the key and JWKS
    go run ./cmd/since check-config -config dev/supabase/since.json
    go run ./cmd/since serve -config dev/supabase/since.json

`check-config` must print `catalog: ok` (warnings about indexes are fine).
`serve` logs `feed streaming` within a second.

The minter writes `key.pem` and `jwks.json` into `dev/supabase` on first
run; `since.json` resolves `"jwks": "file://jwks.json"` against its own
directory, so both files stay next to the config. Neither is committed
(see `.gitignore`).

Pick a team id:

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -Atc \
      "select team->>'_id', count(*) from employees group by 1 order by 2 desc limit 3"

## Pull

    TOKEN=$(go run ./dev/mint -dir dev/supabase -scope team._id:TEAM_ID)
    curl -s -H "Authorization: Bearer $TOKEN" 'localhost:8080/v1/sync/pull?limit=500' | head -c 600

Repeat with the returned `cursor` until `more` is false; the last page's cursor starts with `c:`. Then:

    curl -s -H "Authorization: Bearer $TOKEN" "localhost:8080/v1/sync/check?cursor=$CURSOR"

returns `"hasChanges": false`.

## Change rows and watch them arrive

This step must not touch real data, so it works against a throwaway row
instead of an existing employee: insert one with a fresh id, watch it
arrive as an `upsert`, update it and watch the update arrive, then delete
it and watch the delete arrive. No existing row is ever modified or
removed.

    ID="since-acceptance-$(date +%s)"
    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c \
      "insert into employees (id, team, name) select '$ID', team, 'Since Acceptance Test' from employees where team->>'_id' = 'TEAM_ID' limit 1"

`check` now says true and `pull?cursor=$CURSOR` returns the new row as an `upsert`, with `team` the same as the source employee's.

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c \
      "update employees set notes = 'since acceptance test' where id = '$ID'"

`check` says true again and the next page returns the same row, again as an `upsert`, now carrying the updated `notes`.

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c \
      "delete from employees where id = '$ID'"

arrives as a `delete`. A token scoped to a different `team._id` never sees any of the three changes.

## Clean up

Routine cleanup after a run; always safe, and leaves the publication and
`REPLICA IDENTITY FULL` in place so the kit can be run again without
redoing the one-time setup:

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c "select pg_drop_replication_slot('since_dev')"
    rm -f dev/supabase/since.db*

This whole section is optional. Run it between acceptance runs to drop the
replication slot (`serve` otherwise resumes from where it left off, which
is fine too) and clear the journal. Full teardown, only when done testing
against this database for good, additionally drops the publication the
one-time setup created:

    docker exec supabase_db_lms-supabase psql -U postgres -d postgres -c "drop publication since_pub"
