package postgres

import (
	"context"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
)

var _ connector.FeedClock = (*Connector)(nil)

// StreamPosition implements connector.FeedClock: the WAL position now.
func (r *Reader) StreamPosition(ctx context.Context) (string, error) {
	var lsn string
	if err := r.db.QueryRowContext(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn); err != nil {
		return "", err
	}
	return lsn, nil
}

// FeedReached implements connector.FeedClock.
func (r *Reader) FeedReached(ctx context.Context, store journal.Store, pos string) (bool, string, error) {
	want, err := pglogrepl.ParseLSN(pos)
	if err != nil {
		return false, "", err
	}
	stored, ok, err := store.Position(ctx, connectorName)
	if err != nil || !ok {
		return false, "", err
	}
	got, err := pglogrepl.ParseLSN(stored.Pos)
	if err != nil {
		return false, stored.Pos, nil
	}
	return got >= want, stored.Pos, nil
}
