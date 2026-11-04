package postgres

// This file is the Postgres part of the since_changes side of the feed:
// the wait for a source transaction to become visible, how the feed
// position is recorded, and the gauges of how far behind the source the
// feed is. The writer lease, the transactions the applier runs in, where
// the feed resumes from and the progress itself are the shared feed core
// (package feedcore; docs/design/since-changes.md, sections 5 and 7).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/observe"
)

// setupError marks slot and publication problems, and a since_changes
// that is not set up; fatal on the first connection, retried afterwards.
type setupError = feedcore.SetupError

// BeginFeedRead implements feedcore.FeedReader: the feed's plan
// transaction waits for a pool connection as long as it takes.
func (s *Store) BeginFeedRead(ctx context.Context) (changes.ReadTx, error) {
	return s.beginRead(ctx, 0)
}

// newSide is the feed core's since_changes side for a store.
func newSide(store changes.Store, owner string, lease, renew, txLimit time.Duration, log *slog.Logger) *feedcore.Side {
	return feedcore.NewSide(feedcore.SideOptions{Store: store, Owner: owner, Lease: lease, Renew: renew, TxLimit: txLimit, Log: log, Redact: redact})
}

// recordedLSN reads the feed position since_changes recorded,
// {"lsn": text}, as the LSN's canonical text.
func recordedLSN(data json.RawMessage) (string, error) {
	var st struct {
		LSN string `json:"lsn"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return "", fmt.Errorf("since_changes feed position %s: %w", data, err)
	}
	lsn, err := pglogrepl.ParseLSN(st.LSN)
	if err != nil {
		return "", fmt.Errorf("since_changes feed position %q: %w", st.LSN, err)
	}
	return lsn.String(), nil
}

// visibility is the wait for a source transaction to become visible. It
// says once per session that it gave up.
type visibility struct {
	txLimit    time.Duration
	log        *slog.Logger
	waitLogged bool
}

// visiblePoll is how often the visibility wait asks again.
const visiblePoll = 50 * time.Millisecond

// fullXID widens a 32-bit transaction id from the stream into the 64-bit
// xid8 pg_visible_in_snapshot takes, using the high half of xmax, the next
// transaction id of a current snapshot. The transaction is older than
// xmax, so a 32-bit id at or above xmax's low half belongs to the
// previous high half.
func fullXID(xid uint32, xmax uint64) uint64 {
	high := xmax >> 32
	if uint64(xid) >= xmax&0xffffffff && high > 0 {
		high--
	}
	return high<<32 | uint64(xid)
}

// waitVisible waits until the source transaction xid is visible to new
// snapshots on the read pool, so a pull that starts after applied_through
// moves can read the rows it covers. Logical decoding may deliver a
// commit before a synchronous standby has confirmed it, and until then
// other sessions do not see it. The wait is bounded by the transaction
// limit; past it the feed proceeds and says so once per session.
func (c *visibility) waitVisible(ctx context.Context, db *sql.DB, xid uint32) error {
	var xmaxText string
	if err := db.QueryRowContext(ctx, `SELECT pg_snapshot_xmax(pg_current_snapshot())::text`).Scan(&xmaxText); err != nil {
		return fmt.Errorf("visibility wait: %w", redact(err))
	}
	xmax, err := strconv.ParseUint(xmaxText, 10, 64)
	if err != nil {
		return fmt.Errorf("visibility wait: xmax %q: %w", xmaxText, err)
	}
	full := strconv.FormatUint(fullXID(xid, xmax), 10)
	visible := func(ctx context.Context) (bool, error) {
		var ok bool
		err := db.QueryRowContext(ctx, `SELECT pg_visible_in_snapshot($1::text::xid8, pg_current_snapshot())`, full).Scan(&ok)
		return ok, redact(err)
	}
	waited, err := pollVisible(ctx, visible, visiblePoll, c.txLimit)
	if err != nil {
		return fmt.Errorf("visibility wait: %w", err)
	}
	if !waited && !c.waitLogged {
		c.waitLogged = true
		c.log.Warn("a committed source transaction stayed invisible past changes.transactionSeconds; a synchronous standby is holding commits. The feed goes on.", "xid", xid, "waited", observe.Seconds(c.txLimit))
	}
	return nil
}

// pollVisible asks visible every interval until it answers true (ok) or
// limit has passed (not ok, nil error). It is the loop of the visibility
// wait, apart from the database so it is tested without one.
func pollVisible(ctx context.Context, visible func(context.Context) (bool, error), every, limit time.Duration) (ok bool, err error) {
	deadline := time.Now().Add(limit)
	for {
		v, err := visible(ctx)
		if err != nil {
			return false, err
		}
		if v {
			return true, nil
		}
		if !time.Now().Before(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(every):
		}
	}
}

// CaughtUp reports whether the feed was caught up at the last keepalive
// from the primary: nothing in flight, everything decoded applied, and
// the slot confirmed up to the keepalive's WAL end, short only of WAL that
// carries nothing for the feed (Since's own feed-position write, other
// databases' traffic), which is confirmed within one status interval.
func (f *Feed) CaughtUp() bool { return f.progress.CaughtUp() }

// OldestUnapplied is the commit time of the oldest source transaction the
// feed has decoded and not yet applied, or the start of the rebuild while
// one runs. ok is false when there is none.
func (f *Feed) OldestUnapplied() (at time.Time, ok bool) { return f.progress.OldestUnapplied() }

// LastKeepalive is when the last keepalive from the primary arrived (the
// start of the feed until one has).
func (f *Feed) LastKeepalive() time.Time { return f.progress.LastKeepalive() }

// LastApplied is the commit time of the last applied source transaction
// and when it was applied (both zero before one is).
func (f *Feed) LastApplied() (commitAt, appliedAt time.Time) { return f.progress.LastApplied() }
