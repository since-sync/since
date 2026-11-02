#!/usr/bin/env bash
# Test aid. changes.retentionDays is an integer of at least 1, so a soak would
# otherwise wait a day before the first purge. Every minute this sets
# changed_at back to 25 hours ago on deleted entries that are older than two
# minutes, so the hourly-style purge (set to every minute here) has work to do
# and the soak shows the steady state of delete, purge, vacuum.
# usage: ager.sh   (runs until killed)
set -u
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
while true; do
  q -c "update since.since_changes set changed_at = now() - interval '25 hours'
        where deleted and source_table <> '~since'
          and changed_at > now() - interval '24 hours'
          and changed_at < now() - interval '2 minutes'" >> "$SOAK_OUT/ager.log" 2>&1
  sleep 60
done
