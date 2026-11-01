#!/usr/bin/env bash
# The REINDEX trigger check from the DBA page: add up the sizes of the indexes
# on since.since_changes, build the same indexes fresh on a copy of the same
# rows, and compare. When the live total is more than twice the fresh total, a
# REINDEX is due. Prints one line and exits 0 either way (exit 1 on error).
# The copy lives in a scratch table that is dropped before the script ends.
# usage: reindex-check.sh
set -eu
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
fresh=since.since_changes_fresh
q -c "drop table if exists $fresh" >/dev/null
q -c "create table $fresh (like since.since_changes including defaults)" >/dev/null
q -c "insert into $fresh select * from since.since_changes" >/dev/null
# Recreate every index of the live table on the copy, after the rows are in,
# which is what a fresh build looks like.
q -c "select indexdef from pg_indexes where schemaname='since' and tablename='since_changes'" |
while IFS= read -r def; do
  [ -n "$def" ] || continue
  new="$(printf '%s\n' "$def" | sed -E 's/INDEX ([a-z_0-9]+) ON since\.since_changes /INDEX \1_fresh ON since.since_changes_fresh /')"
  q -c "$new" >/dev/null
done
live="$(q -c "select pg_indexes_size('since.since_changes')")"
fr="$(q -c "select pg_indexes_size('$fresh')")"
q -c "drop table $fresh" >/dev/null
python3 - "$live" "$fr" <<'PY'
import sys
live, fresh = int(sys.argv[1]), int(sys.argv[2])
ratio = live / fresh if fresh else float("inf")
verdict = "REINDEX due (more than 2x fresh)" if ratio > 2 else "no REINDEX needed (2x fresh or less)"
print(f"index_bytes_live={live} index_bytes_fresh={fresh} ratio={ratio:.2f} verdict={verdict}")
PY
