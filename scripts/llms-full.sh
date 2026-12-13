#!/usr/bin/env bash
# Writes llms-full.txt: the docs an agent needs, in reading order, each under
# a file header. Run from anywhere; commit the result when the docs change.
set -euo pipefail

cd "$(dirname "$0")/.."

files=(
  README.md
  docs/for-coding-agents.md
  docs/getting-started.md
  docs/concepts.md
  docs/client-guide.md
  docs/reference/api/README.md
  docs/reference/api/pull.md
  docs/reference/api/push.md
  docs/reference/api/version.md
  docs/reference/api/openapi.yaml
  docs/reference/configuration.md
  docs/troubleshooting.md
  docs/how-push-works.md
  docs/connectors/postgres.md
  docs/connectors/mongodb.md
  docs/connectors/sqlserver.md
  docs/deployment.md
  docs/dba.md
)

out=llms-full.txt
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

{
  echo "# Since: full documentation"
  echo
  echo "The documents listed in llms.txt, concatenated in reading order. Each starts with a line"
  echo "of the form '=== FILE: path ===' and the path is relative to the repository root."
  for f in "${files[@]}"; do
    [ -f "$f" ] || { echo "missing: $f" >&2; exit 1; }
    echo
    echo "=== FILE: $f ==="
    echo
    cat "$f"
  done
} > "$tmp"

mv "$tmp" "$out"
trap - EXIT
echo "wrote $out ($(wc -l < "$out") lines from ${#files[@]} files)"
