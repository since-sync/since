#!/usr/bin/env bash
# A local single-node MongoDB replica set for developers without Docker.
#
#   dev/mongo/local.sh [start]   install (first run), start, initiate, print SINCE_TEST_MONGO
#   dev/mongo/local.sh start3    a three-member replica set instead, for the
#                                fault-injection tests; prints their variables
#   dev/mongo/local.sh kill H:P  kill -9 that member of the three-member set
#   dev/mongo/local.sh revive H:P  start that member again
#   dev/mongo/local.sh stop      shut every server down (data is kept)
#   dev/mongo/local.sh stop3     shut the three-member set down only
#   dev/mongo/local.sh clean     stop and delete the data directories
#
# mongod 7.0.x comes from conda-forge through micromamba (docs/design/mongodb.md
# section 11.2). micromamba itself is fetched as a conda-forge package from
# conda.anaconda.org, with its sha256 checked, because the micro.mamba.pm
# installer host is not reachable from every network. TLS verification is never
# disabled; set HTTPS_PROXY / SSL_CERT_FILE as usual if you sit behind a proxy.
#
# mongosh is not on conda-forge. It is installed with npm when npm is present
# (or taken from PATH) and loads dev/mongo/init.js, which initiates the replica
# set and seeds the fixture collections. Without mongosh the server is started
# but not initiated, and a note says so.
#
# Environment:
#   SINCE_MONGO_DIR   state directory (default ~/.cache/since-mongo)
#   SINCE_MONGO_PORT  port (default 27017)
#   SINCE_MONGO_PORT3 first port of the three-member set (default 27031; the
#                     members take it and the next two)
#
# The three-member set (rs3, under $SINCE_MONGO_DIR/rs3) runs three mongod on
# 127.0.0.1 with a small cache, the smallest oplog replSetResizeOplog accepts
# (990 MB, so the rollover test's resize and its undo both work; it takes
# disk only as it fills), and an election timeout of 3 s so a
# killed primary is replaced quickly. start3 prints SINCE_TEST_MONGO as the
# comma-separated member list, which the tests turn into a replica set URI,
# SINCE_TEST_MONGO_MEMBERS=3, and the kill and revive commands the failover
# tests call with a member's host:port (SINCE_TEST_MONGO_KILL and
# SINCE_TEST_MONGO_REVIVE).
set -euo pipefail

DIR="${SINCE_MONGO_DIR:-$HOME/.cache/since-mongo}"
PORT="${SINCE_MONGO_PORT:-27017}"
PORT3="${SINCE_MONGO_PORT3:-27031}"
RS3="$DIR/rs3"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
MM_VERSION="2.10.0-0"
MM_SHA256="9a97976244929bbae28fb1fae504e74a3e7e6d1932870e3a03321f01b7fbd07b"
MM_URL="https://conda.anaconda.org/conda-forge/linux-64/micromamba-${MM_VERSION}.tar.bz2"
ENV_DIR="$DIR/env"
MM="$DIR/micromamba/bin/micromamba"
export MAMBA_ROOT_PREFIX="$DIR/mamba-root"

die() { echo "local.sh: $*" >&2; exit 1; }

mongosh_bin() {
  if [ -x "$DIR/mongosh/node_modules/.bin/mongosh" ]; then
    echo "$DIR/mongosh/node_modules/.bin/mongosh"
  elif command -v mongosh >/dev/null 2>&1; then
    command -v mongosh
  fi
}

install_mongod() {
  [ -x "$ENV_DIR/bin/mongod" ] && return 0
  [ "$(uname -s)-$(uname -m)" = "Linux-x86_64" ] || die "this installer supports linux-64 only; install a 7.0 mongod yourself (docs/design/mongodb.md 11.2)"
  mkdir -p "$DIR/micromamba"
  if [ ! -x "$MM" ]; then
    echo "fetching micromamba ${MM_VERSION} from conda-forge" >&2
    curl -fsS --retry 3 -o "$DIR/micromamba.tar.bz2" "$MM_URL" || die "download of $MM_URL failed"
    echo "$MM_SHA256  $DIR/micromamba.tar.bz2" | sha256sum -c - >/dev/null || die "micromamba checksum mismatch"
    tar -xjf "$DIR/micromamba.tar.bz2" -C "$DIR/micromamba" bin/micromamba
    rm -f "$DIR/micromamba.tar.bz2"
  fi
  echo "installing mongodb 7.0 from conda-forge (first run only)" >&2
  "$MM" create -y -q -p "$ENV_DIR" -c conda-forge --override-channels 'mongodb=7.0' || die "micromamba could not install mongodb=7.0"
}

install_mongosh() {
  [ -n "$(mongosh_bin)" ] && return 0
  if command -v npm >/dev/null 2>&1; then
    echo "installing mongosh with npm" >&2
    mkdir -p "$DIR/mongosh"
    (cd "$DIR/mongosh" && npm install --silent --no-audit --no-fund mongosh) || echo "local.sh: npm install mongosh failed" >&2
  fi
}

running() {
  [ -f "$DIR/mongod.pid" ] && kill -0 "$(cat "$DIR/mongod.pid")" 2>/dev/null
}

start() {
  mkdir -p "$DIR/data"
  install_mongod
  install_mongosh
  if running; then
    echo "mongod already running (pid $(cat "$DIR/mongod.pid"))" >&2
  else
    "$ENV_DIR/bin/mongod" --replSet rs0 --dbpath "$DIR/data" --port "$PORT" \
      --bind_ip 127.0.0.1 --setParameter enableTestCommands=1 \
      --fork --logpath "$DIR/mongod.log" --pidfilepath "$DIR/mongod.pid" >/dev/null \
      || { tail -20 "$DIR/mongod.log" >&2; die "mongod did not start"; }
  fi
  local sh
  sh="$(mongosh_bin)"
  if [ -n "$sh" ]; then
    MONGO_HOST="127.0.0.1:$PORT" "$sh" --host 127.0.0.1 --port "$PORT" --quiet "$ROOT/dev/mongo/init.js" >/dev/null \
      || die "loading dev/mongo/init.js failed"
  else
    echo "local.sh: no mongosh found: the replica set is not initiated and init.js is not loaded" >&2
  fi
  echo "export SINCE_TEST_MONGO=127.0.0.1:$PORT"
}

stop_single() {
  if running; then
    "$ENV_DIR/bin/mongod" --shutdown --dbpath "$DIR/data" >/dev/null 2>&1 || kill "$(cat "$DIR/mongod.pid")"
    for _ in $(seq 1 30); do running || break; sleep 1; done
    if running; then die "mongod did not stop"; fi
    echo "stopped" >&2
  else
    echo "not running" >&2
  fi
}

# The three-member set: member i (0, 1, 2) listens on PORT3+i.
member_running() {
  [ -f "$RS3/m$1.pid" ] && kill -0 "$(cat "$RS3/m$1.pid")" 2>/dev/null
}

start_member() {
  local i="$1"
  mkdir -p "$RS3/m$i"
  member_running "$i" && return 0
  "$ENV_DIR/bin/mongod" --replSet rs3 --dbpath "$RS3/m$i" --port "$((PORT3 + i))" \
    --bind_ip 127.0.0.1 --setParameter enableTestCommands=1 \
    --oplogSize 990 --wiredTigerCacheSizeGB 0.25 \
    --fork --logpath "$RS3/m$i.log" --pidfilepath "$RS3/m$i.pid" >/dev/null \
    || { tail -20 "$RS3/m$i.log" >&2; die "mongod member $i did not start"; }
}

# member_of HOST:PORT prints the member index.
member_of() {
  local p="${1##*:}" i
  for i in 0 1 2; do
    if [ "$p" = "$((PORT3 + i))" ]; then echo "$i"; return 0; fi
  done
  die "$1 is not a member of the three-member set (ports $PORT3 to $((PORT3 + 2)))"
}

start3() {
  install_mongod
  install_mongosh
  local sh i hosts
  sh="$(mongosh_bin)"
  [ -n "$sh" ] || die "start3 needs mongosh to initiate the set (npm, or put mongosh on PATH)"
  for i in 0 1 2; do start_member "$i"; done
  hosts="127.0.0.1:$PORT3,127.0.0.1:$((PORT3 + 1)),127.0.0.1:$((PORT3 + 2))"
  "$sh" --quiet --norc "mongodb://127.0.0.1:$PORT3/?directConnection=true" --eval "
    try { rs.status(); } catch (e) {
      rs.initiate({ _id: 'rs3', settings: { electionTimeoutMillis: 3000 }, members: [
        { _id: 0, host: '127.0.0.1:$PORT3' },
        { _id: 1, host: '127.0.0.1:$((PORT3 + 1))' },
        { _id: 2, host: '127.0.0.1:$((PORT3 + 2))' }] });
    }" >/dev/null || die "rs.initiate of the three-member set failed"
  local ok=""
  for _ in $(seq 1 120); do
    if "$sh" --quiet --norc "mongodb://$hosts/?replicaSet=rs3" --eval \
      'quit(rs.status().members.filter(m => m.state === 1 || m.state === 2).length === 3 ? 0 : 1)' >/dev/null 2>&1; then
      ok=1; break
    fi
    sleep 1
  done
  [ -n "$ok" ] || die "the three-member set has no primary and two secondaries after 120 s"
  MONGO_HOST="127.0.0.1:$PORT3" "$sh" --quiet --norc "mongodb://$hosts/?replicaSet=rs3" "$ROOT/dev/mongo/init.js" >/dev/null \
    || die "loading dev/mongo/init.js failed"
  echo "export SINCE_TEST_MONGO=$hosts"
  echo "export SINCE_TEST_MONGO_MEMBERS=3"
  echo "export SINCE_TEST_MONGO_KILL='$ROOT/dev/mongo/local.sh kill'"
  echo "export SINCE_TEST_MONGO_REVIVE='$ROOT/dev/mongo/local.sh revive'"
}

kill_member() {
  local i
  i="$(member_of "$1")"
  if member_running "$i"; then
    kill -9 "$(cat "$RS3/m$i.pid")"
    for _ in $(seq 1 50); do member_running "$i" || break; sleep 0.1; done
  fi
  # kill -9 leaves the pid file behind; a reused pid must not look alive.
  rm -f "$RS3/m$i.pid"
}

stop3() {
  local i any=""
  for i in 2 1 0; do
    if member_running "$i"; then
      any=1
      "$ENV_DIR/bin/mongod" --shutdown --dbpath "$RS3/m$i" >/dev/null 2>&1 || kill "$(cat "$RS3/m$i.pid")"
      for _ in $(seq 1 30); do member_running "$i" || break; sleep 1; done
      if member_running "$i"; then die "mongod member $i did not stop"; fi
    fi
  done
  if [ -n "$any" ]; then echo "three-member set stopped" >&2; fi
}

stop() {
  stop_single
  stop3
}

case "${1:-start}" in
  start) start ;;
  start3) start3 ;;
  kill) [ $# -eq 2 ] || die "usage: $0 kill HOST:PORT"; kill_member "$2" ;;
  revive) [ $# -eq 2 ] || die "usage: $0 revive HOST:PORT"; start_member "$(member_of "$2")" ;;
  stop) stop ;;
  stop3) stop3 ;;
  clean) stop; rm -rf "$DIR/data" "$RS3" ;;
  *) die "usage: $0 [start|start3|kill H:P|revive H:P|stop|stop3|clean]" ;;
esac
