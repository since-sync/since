#!/usr/bin/env bash
# Runs inside the test container: the phases named in KINDS, one go test run
# each, a log per phase in OUT_DIR, one summary line per phase at the end.
# Exits non-zero if any phase failed. The databases are already up. With
# KEEP_SUMMARY set the summary of an earlier run is added to, not replaced.
set -u

OUT="${OUT_DIR:-/src/.test-output}"
KINDS="${KINDS:-unit postgres mongodb sqlserver}"
mkdir -p "$OUT"
: "${KEEP_SUMMARY:=}"
if [ -z "$KEEP_SUMMARY" ]; then : > "$OUT/summary.txt"; fi
rc=0

# The fault-injection tests of the MongoDB package stay skipped here
# (SINCE_TEST_MONGO_FAULTS is not set): they kill and restart members of a
# three-member replica set through docker, which this single-member set,
# and a container without the docker socket, cannot do. CI runs them in the
# mongodb-faults job.
unset SINCE_TEST_PG SINCE_TEST_MONGO SINCE_TEST_MSSQL SINCE_TEST_MONGO_FAULTS

phase() {
  local name="$1"; shift
  local start=$SECONDS
  echo "=== $name: $*"
  ( "$@" ) 2>&1 | tee "$OUT/$name.log"
  local st=${PIPESTATUS[0]}
  local took=$((SECONDS - start))
  if [ "$st" -eq 0 ]; then
    echo "$name: PASS (${took}s)" | tee -a "$OUT/summary.txt"
  else
    echo "$name: FAIL (${took}s), see .test-output/$name.log in the repository folder" | tee -a "$OUT/summary.txt"
    rc=1
  fi
}

run_go() { go test -count=1 -timeout 30m "$@"; }

for k in $KINDS; do
  case "$k" in
    unit)
      phase unit bash -c 'go vet ./... && go test -count=1 -timeout 30m ./...' ;;
    postgres)
      phase postgres env SINCE_TEST_PG=postgres:5432 PGPASSWORD=postgres \
        go test -count=1 -timeout 30m ./internal/connector/postgres/... ./internal/changes/... ./cmd/... ./internal/acceptance/... ;;
    mongodb)
      # One package at a time (-p 1): a test of the connector package lowers
      # a limit of the whole MongoDB server for a few seconds
      # (transactionLifetimeLimitSeconds), and a Since server that another
      # package starts in those seconds rightly refuses to start.
      phase mongodb env SINCE_TEST_MONGO=localhost:27019 \
        go test -p 1 -count=1 -timeout 30m ./internal/connector/mongodb/... ./internal/changes/... ./cmd/... ./internal/acceptance/... ;;
    sqlserver)
      phase sqlserver env "SINCE_TEST_MSSQL=sqlserver://sa:${MSSQL_SA_PASSWORD}@mssql:1433?encrypt=disable" \
        go test -count=1 -timeout 30m ./internal/connector/sqlserver/... ./internal/changes/... ./internal/acceptance/... ;;
    *) echo "unknown phase $k" >&2; rc=1 ;;
  esac
done

# Files made here belong to whoever started the run, not to root.
if [ -n "${HOST_UID:-}" ]; then chown -R "$HOST_UID:${HOST_GID:-$HOST_UID}" "$OUT" 2>/dev/null || true; fi
exit $rc
