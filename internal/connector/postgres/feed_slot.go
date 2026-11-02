package postgres

// This file is what the feed does when the replication slot is busy while
// it holds the writer lease (docs/design/since-changes.md, section 7): a
// walsender of an earlier instance of Since can outlive its process (a
// stopped container, a network that dropped without a reset), and until
// Postgres notices it, START_REPLICATION fails with SQLSTATE 55006. The
// lease says this process is the only writer, so a Since walsender on the
// slot is stale and is ended; anything else holding the slot is left alone.

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"slices"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/since-sync/since/internal/config"
)

// replApplicationName names the feed's replication connection in
// pg_stat_activity, so a slot holder can be told to be Since's. Every
// other connection Since opens is named "since".
const replApplicationName = "since-feed"

// replicationDSN is the connection string of the replication connection:
// the database's own, in replication mode, named replApplicationName
// unless the operator named their connections.
func replicationDSN(d *config.Database) string {
	u, err := url.Parse(DSN(d))
	if err != nil {
		return DSN(d) + "&replication=database"
	}
	q := u.Query()
	if _, ok := d.Params["application_name"]; !ok {
		q.Set("application_name", replApplicationName)
	}
	q.Set("replication", "database")
	u.RawQuery = q.Encode()
	return u.String()
}

// slotInUse reports whether err is "replication slot is active for
// another process" (SQLSTATE 55006, object_in_use).
func slotInUse(err error) bool {
	var pge *pgconn.PgError
	return errors.As(err, &pge) && pge.Code == "55006"
}

// slotHolder is the backend that has the slot.
type slotHolder struct {
	pid                   int
	application, user, at string
}

// holder reads who holds the slot from pg_replication_slots and
// pg_stat_activity. found is false when nobody does any more. The
// application name is empty when the role may not see the other session.
func (f *Feed) holder(ctx context.Context) (h slotHolder, found bool, err error) {
	var pid sql.NullInt64
	var app, user, addr sql.NullString
	err = f.cat.db.QueryRowContext(ctx, `SELECT s.active_pid, a.application_name, a.usename, a.client_addr::text
		FROM pg_replication_slots s LEFT JOIN pg_stat_activity a ON a.pid = s.active_pid
		WHERE s.slot_name = $1`, f.cfg.Feed.Slot).Scan(&pid, &app, &user, &addr)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !pid.Valid) {
		return slotHolder{}, false, nil
	}
	if err != nil {
		return slotHolder{}, false, redact(err)
	}
	return slotHolder{pid: int(pid.Int64), application: app.String, user: user.String, at: addr.String}, true, nil
}

// sinceNames are the application names of Since's own sessions: the feed's
// (what the operator set for it, or replApplicationName), and the name
// earlier versions gave every connection.
func (f *Feed) sinceNames() []string {
	names := []string{replApplicationName, "since"}
	if n := f.db.Params["application_name"]; n != "" {
		names = append(names, n)
	}
	return names
}

// startReplication starts streaming from start, and takes the slot over
// when it is busy. A busy slot is retried with a growing delay for up to
// the lease length: if the holder is a Since instance (by application
// name), its backend is terminated, once and with a log line; if it is
// anything else, who holds the slot is logged and the retries go on, with
// no termination. A busy slot is never a setup error: the holder goes
// away or the caller backs off and tries again. The connection returned
// is the one streaming (a new one when a retry redialled), and is the
// caller's to close either way.
func (f *Feed) startReplication(ctx context.Context, conn *pgconn.PgConn, slot string, start pglogrepl.LSN, opts pglogrepl.StartReplicationOptions) (*pgconn.PgConn, error) {
	err := pglogrepl.StartReplication(ctx, conn, slot, start, opts)
	if err == nil || !slotInUse(err) || f.side == nil || !f.side.Holding() {
		return conn, err
	}
	deadline := time.Now().Add(f.side.Lease())
	delay := 250 * time.Millisecond
	terminated, told := false, ""
	for {
		h, found, herr := f.holder(ctx)
		switch {
		case herr != nil:
			f.log.Warn("the replication slot is busy and its holder could not be read", "slot", slot, "err", herr)
		case found && slices.Contains(f.sinceNames(), h.application):
			if !terminated {
				f.log.Warn("the replication slot is held by an earlier Since walsender; ending it, because this instance holds the writer lease",
					"slot", slot, "pid", h.pid, "application name", h.application, "client", h.at)
				terminated = true
			}
			var done bool
			if err := f.cat.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1)`, h.pid).Scan(&done); err != nil {
				f.log.Warn("could not end the walsender holding the replication slot", "slot", slot, "pid", h.pid, "err", redact(err))
			}
		case found:
			if who := h.application + "/" + h.user + "/" + h.at; who != told {
				told = who
				f.log.Warn("the replication slot is held by a session that is not Since's; waiting for it to let go, not ending it",
					"slot", slot, "pid", h.pid, "application name", h.application, "user", h.user, "client", h.at)
			}
		}
		if time.Now().Add(delay).After(deadline) {
			return conn, err
		}
		select {
		case <-ctx.Done():
			return conn, ctx.Err()
		case <-f.wait(delay):
		}
		delay = min(delay*2, 2*time.Second)
		// A failed START_REPLICATION leaves the connection mid-protocol;
		// the next try is on a new one.
		conn.Close(context.WithoutCancel(ctx))
		dial := f.dial
		if dial == nil {
			dial = pgconn.Connect
		}
		next, derr := dial(ctx, replicationDSN(f.db))
		if derr != nil {
			return conn, redact(derr)
		}
		conn = next
		if cerr := checkConnSession(ctx, conn); cerr != nil {
			return conn, &setupError{Err: cerr}
		}
		err = pglogrepl.StartReplication(ctx, conn, slot, start, opts)
		if err == nil || !slotInUse(err) {
			return conn, err
		}
	}
}
