#!/usr/bin/env bash
# `make test-docker [DB=postgres|mongodb|sqlserver]`: builds the test runner,
# starts the databases it needs as containers, runs the tests in a container
# next to them, then stops and deletes everything it started. It needs only
# Docker with the compose plugin. Exit status is the tests' status.
#
# COMPOSE_PROJECT_NAME is honoured (compose reads it). Output goes to
# .test-output/ (git-ignored): full.log, one log per phase, summary.txt.
# Every step prints a banner, so a failure says which step it was.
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

# Seconds to wait for each database to become healthy. SQL Server under
# emulation on an Apple chip can need several minutes.
WAIT="${TEST_DOCKER_WAIT:-300}"

step() { echo; echo "=== [$1/6] $2"; }
die() { echo >&2; echo "FAILED at: $1" >&2; shift; [ $# -gt 0 ] && echo "$*" >&2; cleanup; exit 1; }

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is not installed. This needs only Docker (Docker Desktop on a Mac) with the compose plugin." >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "Docker is installed but not running (or you may not use it). Start Docker Desktop, or on Linux check that your user can run docker." >&2
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "The docker compose plugin is missing (docker compose version fails). Update Docker Desktop, or install docker-compose-plugin." >&2
  exit 1
fi

OUT=.test-output
mkdir -p "$OUT"
dc() { docker compose --profile test --profile init "$@"; }

cleanup() { echo; echo "=== stopping and deleting the test databases"; dc down -v --remove-orphans >/dev/null 2>&1; }
trap 'cleanup; exit 130' INT TERM

# Print what a service said, for a failed start.
show_logs() {
  for s in "$@"; do
    echo "----- last log lines of $s" >&2
    dc logs --no-color --tail 60 "$s" >&2 2>&1
  done
}

# Wait until a service reports healthy, with a message per database.
wait_healthy() {
  local svc="$1" what="$2" cid status waited=0
  while [ "$waited" -lt "$WAIT" ]; do
    cid="$(dc ps -q "$svc" 2>/dev/null)"
    if [ -n "$cid" ]; then
      status="$(docker inspect -f '{{if .State.Running}}{{if .State.Health}}{{.State.Health.Status}}{{else}}running{{end}}{{else}}exited({{.State.ExitCode}}){{end}}' "$cid" 2>/dev/null)"
      case "$status" in
        healthy|running) echo "$what is healthy (${waited}s)"; return 0 ;;
        exited*) show_logs "$svc"; return 1 ;;
      esac
    fi
    sleep 3; waited=$((waited + 3))
    [ $((waited % 30)) -eq 0 ] && echo "  still waiting for $what (${waited}s of ${WAIT}s, status: ${status:-starting})"
  done
  echo "$what did not become healthy within ${WAIT}s (status: ${status:-unknown})." >&2
  show_logs "$svc"
  return 1
}

step 1 "checking Docker and the cache volumes"
echo "docker $(docker version -f '{{.Server.Version}}' 2>/dev/null), $(docker compose version --short 2>/dev/null), host architecture $(uname -m)"
# Caches that outlive a run, so the second run is fast. They are external
# volumes so `down -v` leaves them alone.
docker volume create since-test-gomod >/dev/null && docker volume create since-test-gobuild >/dev/null \
  || die "step 1" "could not create the cache volumes"

step 2 "building the test runner image (the first time this downloads Go, psql, pg_dump and mongosh; later runs use the cache)"
dc build tests || die "step 2" "the test runner image did not build. The error above names the package or download that failed."

step 3 "starting the databases: $SERVICES"
dc up -d $SERVICES || { show_logs $SERVICES; die "step 3" "a database container could not be started. If a port is already in use, run 'make dev-down' (or stop the other clone) and try again."; }
for s in $SERVICES; do
  case "$s" in
    postgres) wait_healthy postgres "PostgreSQL 16" || die "step 3" "PostgreSQL did not become healthy." ;;
    mongo)    wait_healthy mongo "MongoDB 7" || die "step 3" "MongoDB did not become healthy." ;;
    mssql)    wait_healthy mssql "SQL Server 2022 (slow under emulation on an Apple chip; it needs Rosetta turned on in Docker Desktop and at least 4 GB of memory)" || die "step 3" "SQL Server did not become healthy." ;;
  esac
done

step 4 "preparing the MongoDB replica set"
case " $KINDS " in
  *" mongodb "*) dc run --rm -T mongo-init || { show_logs mongo; die "step 4" "the replica set could not be initiated."; } ;;
  *) echo "not needed for this run" ;;
esac

step 5 "running the tests in the container: $KINDS"
rm -f "$OUT"/*.log "$OUT/summary.txt"
start=$SECONDS
dc run --rm -T --no-deps -e KINDS="$KINDS" -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" tests 2>&1 | tee "$OUT/full.log"
rc=${PIPESTATUS[0]}
took=$((SECONDS - start))

step 6 "stopping the databases"
cleanup

echo
echo "=== summary (tests took ${took}s; full output in $OUT/full.log, one log per database beside it)"
cat "$OUT/summary.txt" 2>/dev/null
if [ "$rc" -ne 0 ]; then
  echo "FAILED: see the failing phase's log in $OUT/ (the line 'FAIL' or '--- FAIL' says which test)." >&2
fi
exit $rc
