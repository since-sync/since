#!/usr/bin/env bash
# The bloat soak. Builds a fresh database, starts Since, then drives a mixed
# update, insert and delete workload at SOAK_RATE transactions per second for
# the given duration while sampling since.since_changes once a minute. At the
# end it runs the REINDEX trigger check.
# Results in $SOAK_OUT: soak.csv (one row per sample), reindex.txt, pgbench.log,
# since.log. Without arguments it runs for 24 hours.
# usage: run-soak.sh [DURATION]    DURATION like 24h, 90m, 120s (default 24h)
set -eu
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
dur="$(to_seconds "${1:-24h}")"
need_tools
build_since
pids=()
cleanup() {
  local p
  for p in "${pids[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  stop_since
  [ "$SOAK_KEEP" = 1 ] || drop_all
}
trap cleanup EXIT
log "fresh database ${SOAK_DB}, duration ${dur} s, rate ${SOAK_RATE} tps"
fixture_reset setup
start_since
log "Since caught up; starting sampler, ager and workload"
"$KIT/sampler.sh" "$SOAK_OUT/soak.csv" & pids+=($!)
"$KIT/ager.sh" & pids+=($!)
sleep 2
# Weights: updates 4, inserts 2, deletes 2, multi-statement transactions 2.
pgbench -n -c 4 -j 2 -R "$SOAK_RATE" -T "$dur" -P 60 \
  -f "$KIT/mix_upd.pgb@4" -f "$KIT/mix_ins.pgb@2" -f "$KIT/mix_del.pgb@2" -f "$KIT/mix_txn.pgb@2" \
  "$SOAK_DB" > "$SOAK_OUT/pgbench.log" 2>&1 || log "pgbench reported an error; see pgbench.log"
log "workload finished; letting Since drain"
sleep 10
wait_caught_up 300
sleep "$SOAK_SAMPLE_SECONDS"
kill "${pids[@]}" 2>/dev/null || true
pids=()
"$KIT/reindex-check.sh" | tee "$SOAK_OUT/reindex.txt"
python3 - "$SOAK_OUT/soak.csv" <<'PY'
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
if not rows:
    print("no samples were taken"); sys.exit(0)
first, last = rows[0], rows[-1]
peak = lambda c: max(int(r[c] or 0) for r in rows)
print(f"samples={len(rows)} from {first['t']} to {last['t']}")
print(f"heap bytes: first={first['heap']} last={last['heap']} peak={peak('heap')}")
print(f"index bytes: first={first['total_idx']} last={last['total_idx']} peak={peak('total_idx')}")
print(f"dead tuples: last={last['dead_est']} peak={peak('dead_est')}; autovacuum runs={last['autovac']}")
print(f"rows: total={last['rows_total']} deleted entries={last['rows_deleted']} purge horizon={last['horizon']}")
PY
log "results are in $SOAK_OUT"
