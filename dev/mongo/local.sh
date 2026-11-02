#!/usr/bin/env bash
# A local single-node MongoDB replica set for developers without Docker.
#
#   dev/mongo/local.sh [start]   install (first run), start, initiate, print SINCE_TEST_MONGO
#   dev/mongo/local.sh stop      shut the server down (data is kept)
#   dev/mongo/local.sh clean     stop and delete the data directory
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
set -euo pipefail

DIR="${SINCE_MONGO_DIR:-$HOME/.cache/since-mongo}"
PORT="${SINCE_MONGO_PORT:-27017}"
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

stop() {
  if running; then
    "$ENV_DIR/bin/mongod" --shutdown --dbpath "$DIR/data" >/dev/null 2>&1 || kill "$(cat "$DIR/mongod.pid")"
    for _ in $(seq 1 30); do running || break; sleep 1; done
    if running; then die "mongod did not stop"; fi
    echo "stopped" >&2
  else
    echo "not running" >&2
  fi
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  clean) stop; rm -rf "$DIR/data" ;;
  *) die "usage: $0 [start|stop|clean]" ;;
esac
