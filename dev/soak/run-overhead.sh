#!/usr/bin/env bash
# Write overhead of running Since: a 5 minute pgbench write run without Since
# and a 5 minute run with Since running and caught up, repeated three times
# each, alternating. Every run starts from a freshly built database so the runs
# are comparable. Total time: about 30 minutes plus setup.
# Results: $SOAK_OUT/overhead.csv and a summary printed at the end.
# usage: run-overhead.sh [SECONDS_PER_RUN [REPEATS]]   (defaults 300 and 3)
set -eu
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
secs="$(to_seconds "${1:-300}")"
reps="${2:-3}"
need_tools
build_since
csv="$SOAK_OUT/overhead.csv"
echo "label,seconds,transactions,tps,latency_ms,wal_bytes,wal_bytes_per_txn" > "$csv"
cleanup() { stop_since; [ "$SOAK_KEEP" = 1 ] || drop_all; }
trap cleanup EXIT
for i in $(seq 1 "$reps"); do
  log "run $i of $reps: without Since"
  fixture_reset nosetup
  "$KIT/wal-per-write.sh" without "$secs" >> "$csv"
  log "run $i of $reps: with Since"
  fixture_reset setup
  start_since
  sleep 5
  "$KIT/wal-per-write.sh" with "$secs" >> "$csv"
  stop_since
done
python3 - "$csv" <<'PY'
import csv, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1])))
def med(label, col):
    return statistics.median(float(r[col]) for r in rows if r["label"] == label)
print("median of runs (without -> with):")
for col, name in (("tps", "tps"), ("latency_ms", "latency ms"), ("wal_bytes_per_txn", "WAL bytes per transaction")):
    a, b = med("without", col), med("with", col)
    print(f"  {name}: {a:.2f} -> {b:.2f} ({(b - a) / a * 100:+.1f}%)")
PY
log "wrote $csv"
