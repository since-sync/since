#!/usr/bin/env bash
# One timed write run against the current scratch database. Prints one CSV row:
#   label,seconds,transactions,tps,latency_ms,wal_bytes,wal_bytes_per_txn
# WAL is the whole server's WAL position delta over the run, so it includes
# Since's own writes to since.since_changes when Since is running.
# usage: wal-per-write.sh LABEL SECONDS [CLIENTS]
# SOAK_RATE_LIMIT (transactions per second, default 0 = unthrottled) caps the rate.
set -eu
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
label="${1:?usage: wal-per-write.sh LABEL SECONDS [CLIENTS]}"
secs="${2:?usage: wal-per-write.sh LABEL SECONDS [CLIENTS]}"
clients="${3:-4}"
rate=()
[ "${SOAK_RATE_LIMIT:-0}" -gt 0 ] && rate=(-R "$SOAK_RATE_LIMIT")
q -c "checkpoint" >/dev/null
lsn0="$(q -c "select pg_current_wal_lsn()")"
out="$(pgbench -n -f "$KIT/write.pgb" -c "$clients" -j 2 ${rate[@]+"${rate[@]}"} -T "$secs" "$SOAK_DB" 2>&1)"
lsn1="$(q -c "select pg_current_wal_lsn()")"
wal="$(q -c "select pg_wal_lsn_diff('$lsn1','$lsn0')::bigint")"
txns="$(printf '%s\n' "$out" | sed -n 's/^number of transactions actually processed: //p')"
tps="$(printf '%s\n' "$out" | sed -n 's/^tps = \([0-9.]*\).*/\1/p')"
lat="$(printf '%s\n' "$out" | sed -n 's/^latency average = \([0-9.]*\) ms.*/\1/p')"
[ -n "$txns" ] && [ -n "$tps" ] || die "could not read pgbench output: $out"
python3 - "$label" "$secs" "$txns" "$tps" "$lat" "$wal" <<'PY'
import sys
label, secs, txns, tps, lat, wal = sys.argv[1:]
print(f"{label},{secs},{txns},{tps},{lat},{wal},{int(wal)//max(int(txns),1)}")
PY
