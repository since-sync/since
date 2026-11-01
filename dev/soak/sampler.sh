#!/usr/bin/env bash
# Once per interval, append one CSV row describing since.since_changes: heap
# and index sizes, dead tuples, vacuum and HOT update counters, row counts,
# purge horizon, and how far the replication slot lags.
# usage: sampler.sh OUT.csv   (runs until killed; interval is SOAK_SAMPLE_SECONDS)
set -u
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
out="${1:?usage: sampler.sh OUT.csv}"
echo "t,heap,toast,total_idx,idx_pkey,idx_live,idx_scope_pos,idx_pos,idx_parent,live_est,dead_est,hot_upd,upd,autovac,rows_total,rows_deleted,horizon,position,applied,slot_retained,slot_unconfirmed,slot_active" > "$out"
while true; do
  psql -qAtX -F, -d "$SOAK_DB" -c "
    select to_char(now(),'YYYY-MM-DD\"T\"HH24:MI:SS'),
      pg_relation_size('since.since_changes'),
      coalesce(pg_relation_size(c.reltoastrelid),0),
      pg_indexes_size('since.since_changes'),
      pg_relation_size('since.since_changes_pkey'),
      pg_relation_size('since.since_changes_live_idx'),
      pg_relation_size('since.since_changes_scope_position_idx'),
      pg_relation_size('since.since_changes_position_idx'),
      pg_relation_size('since.since_changes_parent_idx'),
      s.n_live_tup, s.n_dead_tup, s.n_tup_hot_upd, s.n_tup_upd, s.autovacuum_count,
      (select count(*) from since.since_changes),
      (select count(*) from since.since_changes where deleted),
      (select data->>'n' from since.since_changes where source_table='~since' and doc_id='purge_horizon'),
      (select data->>'n' from since.since_changes where source_table='~since' and doc_id='position'),
      (select data->>'n' from since.since_changes where source_table='~since' and doc_id='applied_through'),
      (select pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint from pg_replication_slots where slot_name='${SLOT}'),
      (select pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn)::bigint from pg_replication_slots where slot_name='${SLOT}'),
      (select active from pg_replication_slots where slot_name='${SLOT}')
    from pg_class c join pg_stat_user_tables s on s.relid=c.oid
    where c.oid='since.since_changes'::regclass" >> "$out" 2>>"$SOAK_OUT/sampler.err"
  sleep "$SOAK_SAMPLE_SECONDS"
done
