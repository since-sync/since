#!/usr/bin/env bash
# `make test-docker [DB=postgres|mongodb|sqlserver]`: builds the test runner,
# starts the databases it needs as containers, runs the tests in a container
# next to them, then stops and deletes everything it started. It needs only
# Docker with the compose plugin. Exit status is the tests' status.
#
# COMPOSE_PROJECT_NAME is honoured (compose reads it). Output goes to
# .test-output/ (git-ignored): full.log, one log per phase, summary.txt.
set -u
cd "$(dirname "$0")/../.."

DB="${1:-${DB:-all}}"
case "$DB" in
  all)       KINDS="unit postgres mongodb sqlserver"; SERVICES="postgres mongo mssql" ;;
  postgres)  KINDS="postgres";  SERVICES="postgres mongo" ;;
  mongodb)   KINDS="mongodb";   SERVICES="mongo" ;;
  sqlserver) KINDS="sqlserver"; SERVICES="mongo mssql" ;;
  *) echo "DB must be postgres, mongodb or sqlserver (or empty for everything), not '$DB'" >&2; exit 2 ;;
esac
# The runner shares the network of the mongo service (see docker-compose.yml),
# so that service is always started, whichever database is tested.

if ! docker info >/dev/null 2>&1; then
  echo "Docker is not running (or not installed). This needs only Docker with the compose plugin." >&2
  exit 1
fi

OUT=.test-output
mkdir -p "$OUT"
dc() { docker compose --profile test --profile init "$@"; }

cleanup() { echo "=== stopping the databases"; dc down -v --remove-orphans >/dev/null 2>&1; }
trap 'cleanup; exit 130' INT TERM

# Caches that outlive a run, so the second run is fast. They are external
# volumes so `down -v` leaves them alone.
docker volume create since-test-gomod >/dev/null
docker volume create since-test-gobuild >/dev/null

echo "=== building the test runner"
dc build tests || { echo "the test runner image did not build" >&2; exit 1; }

echo "=== starting: $SERVICES"
if ! dc up -d --wait $SERVICES; then
  echo "the databases did not become healthy" >&2
  dc ps -a >&2
  dc logs --tail 40 $SERVICES >&2
  cleanup
  exit 1
fi
case " $KINDS " in *" mongodb "*) dc run --rm -T mongo-init || { cleanup; exit 1; } ;; esac

rm -f "$OUT"/*.log "$OUT/summary.txt"
start=$SECONDS
dc run --rm -T --no-deps -e KINDS="$KINDS" -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" tests 2>&1 | tee "$OUT/full.log"
rc=${PIPESTATUS[0]}
took=$((SECONDS - start))

cleanup

echo
echo "=== summary (total ${took}s; full output in $OUT/full.log)"
cat "$OUT/summary.txt" 2>/dev/null
[ "$rc" -eq 0 ] || echo "FAILED" >&2
exit $rc
