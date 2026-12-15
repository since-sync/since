#!/usr/bin/env bash
# Checks what `make test-integration` needs and prints one line per problem,
# with the fix for macOS and for Linux. Exits 1 if anything is wrong.
#
#   dev/preflight.sh tools   only the tools on this machine (before Docker starts)
#   dev/preflight.sh         the tools, and then Docker and the services
#
# Environment: SINCE_TEST_MONGOSH (path to mongosh), SINCE_TEST_MONGO_PORT
# (default 27019, the port in docker-compose.yml).
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MONGO_PORT="${SINCE_TEST_MONGO_PORT:-27019}"
PG_SERVER_MAJOR="$(sed -n 's/.*image: *postgres:\([0-9][0-9]*\).*/\1/p' "$ROOT/docker-compose.yml" | head -1)"
PG_SERVER_MAJOR="${PG_SERVER_MAJOR:-16}"
bad=0

problem() { echo "PROBLEM: $1" >&2; bad=1; }

mongosh_bin() {
  if [ -n "${SINCE_TEST_MONGOSH:-}" ]; then echo "$SINCE_TEST_MONGOSH"; return; fi
  if command -v mongosh >/dev/null 2>&1; then command -v mongosh; return; fi
  local p="${SINCE_MONGO_DIR:-$HOME/.cache/since-mongo}/mongosh/node_modules/.bin/mongosh"
  [ -x "$p" ] && echo "$p"
}

# resolves NAME: does this machine find an address for it?
resolves() {
  case "$1" in localhost|127.0.0.1|::1|\[::1\]) return 0 ;; esac
  if command -v getent >/dev/null 2>&1; then getent hosts "$1" >/dev/null 2>&1; return; fi
  if command -v dscacheutil >/dev/null 2>&1; then dscacheutil -q host -a name "$1" 2>/dev/null | grep -q ip_address; return; fi
  ping -c 1 -t 2 "$1" >/dev/null 2>&1
}

check_tools() {
  local sh out
  sh="$(mongosh_bin)"
  if [ -z "$sh" ] || ! out="$("$sh" --version 2>&1)"; then
    problem "mongosh is missing or does not run (the MongoDB tests apply the setup script with it). macOS: brew reinstall mongosh (or brew install mongosh); Linux: install the mongodb-mongosh package from MongoDB's apt repository, or run npm install -g mongosh. Then check that mongosh --version prints a version."
  fi

  if ! command -v psql >/dev/null 2>&1; then
    problem "psql is not installed (the tests restore a dump with it). macOS: brew install postgresql@$PG_SERVER_MAJOR; Linux: sudo apt-get install postgresql-client-$PG_SERVER_MAJOR."
  fi

  local v major
  if ! v="$(pg_dump --version 2>&1)"; then
    problem "pg_dump is not installed (the restore test needs it). macOS: brew install postgresql@$PG_SERVER_MAJOR, then put \$(brew --prefix postgresql@$PG_SERVER_MAJOR)/bin first on PATH; Linux: sudo apt-get install postgresql-client-$PG_SERVER_MAJOR, then put /usr/lib/postgresql/$PG_SERVER_MAJOR/bin first on PATH."
  else
    major="$(echo "$v" | sed -n 's/[^0-9]*\([0-9][0-9]*\).*/\1/p' | head -1)"
    if [ -z "$major" ]; then
      problem "cannot read the version from: pg_dump --version said \"$v\"."
    elif [ "$major" -gt "$PG_SERVER_MAJOR" ]; then
      problem "pg_dump is version $major but the test server is version $PG_SERVER_MAJOR, and a newer dump may not restore on it. macOS: brew install postgresql@$PG_SERVER_MAJOR and put \$(brew --prefix postgresql@$PG_SERVER_MAJOR)/bin first on PATH; Linux: sudo apt-get install postgresql-client-$PG_SERVER_MAJOR and put /usr/lib/postgresql/$PG_SERVER_MAJOR/bin first on PATH."
    fi
  fi
}

check_services() {
  if ! command -v docker >/dev/null 2>&1; then
    problem "docker is not installed. macOS: install Docker Desktop (or brew install colima docker docker-compose); Linux: install Docker Engine and the compose plugin."
    return
  fi
  if ! docker info >/dev/null 2>&1; then
    problem "Docker is not running. macOS: open Docker Desktop (or run colima start) and wait until it says it is running; Linux: sudo systemctl start docker."
    return
  fi
  local up
  up="$(cd "$ROOT" && docker compose ps --status running --services 2>/dev/null)"
  if ! echo "$up" | grep -qx postgres || ! echo "$up" | grep -qx mongo; then
    problem "the postgres and mongo services are not both running (running: $(echo $up)). On macOS and Linux: make dev-up, from $ROOT. If you have another clone of this repository, its containers share the project name: see CONTRIBUTING.md (COMPOSE_PROJECT_NAME)."
    return
  fi

  # The Mongo tests connect to a replica set, and the driver reconnects to
  # the member names the set reports. Those names must resolve here.
  local sh me host port
  sh="$(mongosh_bin)"
  [ -n "$sh" ] || return
  me="$("$sh" --quiet --norc "mongodb://localhost:$MONGO_PORT/?directConnection=true" --eval 'print(db.hello().me)' 2>/dev/null | tail -1)"
  if [ -z "$me" ]; then
    problem "cannot read the MongoDB replica set member name from localhost:$MONGO_PORT. Run: make dev-down && make dev-up (macOS and Linux)."
    return
  fi
  host="${me%:*}"
  port="${me##*:}"
  if ! resolves "$host"; then
    problem "the MongoDB replica set names its member \"$me\" and this machine cannot resolve \"$host\" (the tests fail with: lookup $host: no such host). Fix on macOS and Linux: make dev-down && make dev-up, which creates the set with the name localhost:$MONGO_PORT. Last resort: add the line \"127.0.0.1 $host\" to /etc/hosts (sudo, both systems)."
  elif [ "$port" != "$MONGO_PORT" ]; then
    problem "the MongoDB replica set names its member \"$me\" but the tests connect on port $MONGO_PORT, so the driver would follow the set to the wrong port. Fix on macOS and Linux: make dev-down && make dev-up."
  fi
}

case "${1:-all}" in
  tools) check_tools ;;
  all) check_tools; check_services ;;
  *) echo "usage: $0 [tools]" >&2; exit 2 ;;
esac

if [ "$bad" -ne 0 ]; then
  echo "preflight: fix the problems above, then run make test-integration again." >&2
  exit 1
fi
echo "preflight: ok"
