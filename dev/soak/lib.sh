#!/usr/bin/env bash
# Shared settings and helpers for the soak kit. Source it; do not run it.
#
# Connection settings come from the standard libpq variables:
#   PGHOST (default localhost), PGPORT (default 5432), PGUSER (default postgres),
#   PGPASSWORD (no default; use ~/.pgpass instead if you prefer).
# The user must be allowed to create databases and replication slots.
# Kit settings (all optional):
#   SOAK_DB        scratch database name         (default since_soak)
#   SOAK_OUT       where results are written     (default ./soak-out)
#   SOAK_PORT      port Since listens on         (default 18710)
#   SOAK_RATE      mixed workload, transactions per second (default 100)
#   SOAK_SAMPLE_SECONDS  sampler interval        (default 60)
#   SOAK_KEEP      1 keeps the database and slot after the run (default 0)
#   SINCE_BIN      a built Since binary; if unset the kit builds one

KIT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$KIT/../.." && pwd)"

export PGHOST="${PGHOST:-localhost}"
export PGPORT="${PGPORT:-5432}"
export PGUSER="${PGUSER:-postgres}"
export PGOPTIONS="${PGOPTIONS:--c client_min_messages=warning}"
SOAK_DB="${SOAK_DB:-since_soak}"
SOAK_OUT="${SOAK_OUT:-$PWD/soak-out}"
SOAK_PORT="${SOAK_PORT:-18710}"
SOAK_RATE="${SOAK_RATE:-100}"
SOAK_SAMPLE_SECONDS="${SOAK_SAMPLE_SECONDS:-60}"
SOAK_KEEP="${SOAK_KEEP:-0}"
SLOT="${SOAK_DB}_slot"
PUB="${SOAK_DB}_pub"
mkdir -p "$SOAK_OUT"
SOAK_OUT="$(cd "$SOAK_OUT" && pwd)"

log() { printf '%s %s\n' "$(date +%T)" "$*" >&2; }
die() { log "error: $*"; exit 1; }

need_tools() {
  local t
  for t in psql pgbench python3 curl; do
    command -v "$t" >/dev/null 2>&1 || die "$t is required but not on PATH"
  done
}

# Run psql against the maintenance database or the scratch database.
adm() { psql -qAtX -v ON_ERROR_STOP=1 -d postgres "$@"; }
q()   { psql -qAtX -v ON_ERROR_STOP=1 -d "$SOAK_DB" "$@"; }

# "24h", "90m", "120s" or a bare number of seconds -> seconds.
to_seconds() {
  case "$1" in
    *h) echo $(( ${1%h} * 3600 )) ;;
    *m) echo $(( ${1%m} * 60 )) ;;
    *s) echo "${1%s}" ;;
    *[!0-9]*|'') die "bad duration '$1' (use 24h, 90m, 120s)" ;;
    *) echo "$1" ;;
  esac
}

build_since() {
  if [ -n "${SINCE_BIN:-}" ]; then
    [ -x "$SINCE_BIN" ] || die "SINCE_BIN=$SINCE_BIN is not executable"
    return
  fi
  command -v go >/dev/null 2>&1 || die "go is required to build Since (or set SINCE_BIN)"
  SINCE_BIN="$SOAK_OUT/since"
  log "building Since into $SINCE_BIN"
  (cd "$REPO" && CGO_ENABLED=1 go build -o "$SINCE_BIN" ./cmd/since) || die "build failed"
}

# Write the Since config to $SOAK_OUT/since.json.
write_config() {
  local secret
  secret="$(python3 -c 'import secrets; print(secrets.token_urlsafe(40))')"
  cat > "$SOAK_OUT/since.json" <<JSON
{
  "mode": "pull-push",
  "auth": { "issuer": "https://soak.invalid", "jwks": "secret:${secret}" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"] },
    "training_records": { "scopeFk": { "employee_id": "employees" } },
    "gadgets": { "scopes": { "tenant_id": true } }
  },
  "feed": { "publication": "${PUB}", "slot": "${SLOT}" },
  "changes": {
    "localJournal": "${SOAK_OUT}/local.db",
    "leaseSeconds": 15,
    "leaseRenewSeconds": 5,
    "purgeIntervalMinutes": 1,
    "retentionDays": 1,
    "batchRows": 100
  }
}
JSON
}

# Environment Since reads for its database connection.
since_env() {
  export SYNC_DB_TYPE=postgres SYNC_DB_HOST="$PGHOST" SYNC_DB_PORT="$PGPORT"
  export SYNC_DB_NAME="$SOAK_DB" SYNC_DB_USER="$PGUSER" SYNC_DB_PASSWORD="${PGPASSWORD:-}"
  export SYNC_DB_TLS="${SOAK_TLS:-false}"
}

drop_all() {
  stop_since
  adm -c "select pg_terminate_backend(pid) from pg_stat_activity where datname='${SOAK_DB}' and pid<>pg_backend_pid()" >/dev/null 2>&1 || true
  adm -c "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name='${SLOT}'" >/dev/null 2>&1 || true
  adm -c "drop database if exists \"${SOAK_DB}\" with (force)" >/dev/null
  rm -f "$SOAK_OUT"/local.db*
}

# fixture_reset setup|nosetup : fresh database; "setup" also applies the Since setup SQL.
fixture_reset() {
  drop_all
  adm -c "create database \"${SOAK_DB}\"" >/dev/null
  q -f "$KIT/schema.sql" >/dev/null
  q -f "$KIT/seed.sql" >/dev/null
  if [ "$1" = setup ]; then
    write_config
    since_env
    "$SINCE_BIN" setup -config "$SOAK_OUT/since.json" -role "$PGUSER" > "$SOAK_OUT/setup.sql" 2>"$SOAK_OUT/setup.err" \
      || die "since setup failed: $(cat "$SOAK_OUT/setup.err")"
    q -f "$SOAK_OUT/setup.sql" >/dev/null 2>"$SOAK_OUT/setup.err" || die "applying setup SQL failed: $(cat "$SOAK_OUT/setup.err")"
  fi
}

start_since() {
  since_env
  : > "$SOAK_OUT/since.log"
  "$SINCE_BIN" serve -config "$SOAK_OUT/since.json" --listen ":${SOAK_PORT}" >> "$SOAK_OUT/since.log" 2>&1 &
  SINCE_PID=$!
  echo "$SINCE_PID" > "$SOAK_OUT/since.pid"
  wait_caught_up 900
}

wait_caught_up() {
  local i=0
  until curl -s "localhost:${SOAK_PORT}/metrics" | grep -q '^since_changes_caught_up 1'; do
    kill -0 "${SINCE_PID:-0}" 2>/dev/null || die "Since exited early; see $SOAK_OUT/since.log"
    i=$((i + 1)); [ "$i" -gt "$1" ] && die "Since did not catch up in $1 s"
    sleep 1
  done
}

stop_since() {
  local pid="${SINCE_PID:-}"
  [ -z "$pid" ] && [ -f "$SOAK_OUT/since.pid" ] && pid="$(cat "$SOAK_OUT/since.pid")"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    local i=0
    while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 30 ]; do sleep 1; i=$((i + 1)); done
    kill -KILL "$pid" 2>/dev/null || true
  fi
  SINCE_PID=""
  rm -f "$SOAK_OUT/since.pid"
}
