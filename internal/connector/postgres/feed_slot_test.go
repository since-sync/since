package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"log/slog"

	"github.com/since-sync/since/internal/config"
)

// syncBuf is a log sink the test and the feed share.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestReplicationDSNIsNamed(t *testing.T) {
	d := &config.Database{Host: "h", Port: 5432, Name: "n", User: "u", Password: "p"}
	u, err := url.Parse(replicationDSN(d))
	if err != nil {
		t.Fatal(err)
	}
	if got := u.Query().Get("application_name"); got != "since-feed" {
		t.Errorf("application_name = %q, want since-feed", got)
	}
	if u.Query().Get("replication") != "database" || u.Query().Get("options") == "" {
		t.Errorf("replication DSN lost a setting: %s", u.RawQuery)
	}
	d.Params = map[string]string{"application_name": "mine"}
	u, _ = url.Parse(replicationDSN(d))
	if got := u.Query().Get("application_name"); got != "mine" {
		t.Errorf("the operator's name was overridden: %q", got)
	}
}

// holdSlot connects as app, replicates from the slot and keeps it, as a
// walsender that outlived its process does. It returns the connection.
func holdSlot(t *testing.T, r *changesRun, app string) *pgconn.PgConn {
	t.Helper()
	u, err := url.Parse(DSN(r.d))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("application_name", app)
	q.Set("replication", "database")
	u.RawQuery = q.Encode()
	ctx := context.Background()
	conn, err := pgconn.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	err = pglogrepl.StartReplication(ctx, conn, r.slot, 0, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names '" + r.cfg.Feed.Publication + "'"},
	})
	if err != nil {
		t.Fatalf("the ghost could not take the slot: %v", err)
	}
	return conn
}

// aliveBackend reports whether the backend with this application name is
// still connected.
func aliveBackend(r *changesRun, app string) bool {
	var n int
	r.su.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, app).Scan(&n)
	return n > 0
}

// A feed that holds the lease finds a Since walsender on its slot (a
// process that stopped without a goodbye), ends it, and streams.
func TestSlotHeldByAnEarlierSinceIsTakenOver(t *testing.T) {
	r := newChangesRunWith(t, `"leaseSeconds": 10, "leaseRenewSeconds": 3`)
	r.start() // creates the slot
	r.stop()
	ghost := holdSlot(t, r, replApplicationName)
	if !aliveBackend(r, replApplicationName) {
		t.Fatal("the ghost walsender is not there")
	}

	var out syncBuf
	r.log = slog.New(slog.NewTextHandler(&out, nil))
	began := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	r.begin(ctx)
	// The ghost itself is a streaming walsender on the slot, so streaming
	// proves nothing until it is gone.
	r.waitFor("the takeover", func() bool { return strings.Contains(out.String(), "ending it, because") })
	r.waitFor("the ghost to be gone", func() bool { return !aliveBackend(r, replApplicationName) || r.feedStreamingAs(replApplicationName) })
	r.waitStreaming()
	if took := time.Since(began); took > 10*time.Second {
		t.Errorf("the takeover took %v, longer than the lease", took)
	}
	logs := out.String()
	if strings.Count(logs, "ending it, because") != 1 || !strings.Contains(logs, `"application name"=since-feed`) {
		t.Errorf("the takeover was not logged once with who held the slot:\n%s", logs)
	}
	// The ghost's connection was ended by the server.
	if _, err := ghost.Exec(context.Background(), "SELECT 1").ReadAll(); err == nil {
		t.Error("the ghost walsender is still alive")
	}
	// And the feed works: a change reaches since_changes.
	r.settle()
}

// A slot held by something that is not Since is never ended; who holds it
// is logged, and the feed streams once the holder lets go.
func TestSlotHeldByAnotherToolIsNotTerminated(t *testing.T) {
	r := newChangesRunWith(t, `"leaseSeconds": 4, "leaseRenewSeconds": 2`)
	r.start()
	r.stop()
	other := holdSlot(t, r, "debezium-connector")

	var out syncBuf
	r.log = slog.New(slog.NewTextHandler(&out, nil))
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	r.begin(ctx)
	r.waitFor("the holder to be named in the log", func() bool { return strings.Contains(out.String(), "not Since's") })
	time.Sleep(time.Second)
	if !aliveBackend(r, "debezium-connector") {
		t.Fatal("the other tool's session was ended")
	}
	if strings.Contains(out.String(), "ending it, because") {
		t.Errorf("the feed claimed to end a session that is not Since's:\n%s", out.String())
	}
	if !strings.Contains(out.String(), `"application name"=debezium-connector`) {
		t.Errorf("the holder's name is not in the log:\n%s", out.String())
	}
	other.Close(context.Background())
	r.waitStreaming()
	r.settle()
}

// A process that held the lease, was stopped past its expiry, and wakes
// checks it before it reconnects: it acquires a new generation first, and
// meanwhile cannot write under the old one.
func TestWokenHolderChecksItsLeaseAndCannotWrite(t *testing.T) {
	r := newChangesRunWith(t, `"leaseSeconds": 2, "leaseRenewSeconds": 1`)
	ctx := context.Background()
	side := &changeSide{store: r.pg, owner: "old-holder", lease: 2 * time.Second, renew: time.Second, txLimit: time.Minute, log: quietLog()}
	if err := side.hold(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := r.pg.Generations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The process is stopped: no renewals, the lease runs out, another
	// instance takes it.
	time.Sleep(2500 * time.Millisecond)
	if _, err := side.Begin(ctx); err == nil || !strings.Contains(err.Error(), "lease") {
		t.Fatalf("a write transaction under an expired lease: %v", err)
	}
	other := &changeSide{store: r.pg, owner: "new-holder", lease: 2 * time.Second, renew: time.Second, txLimit: time.Minute, log: quietLog()}
	if err := other.hold(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := side.Begin(ctx); err == nil {
		t.Fatal("the woken holder wrote under a lease another instance holds")
	}
	// It still believes it holds the lease (held is true); the check
	// before reconnecting finds out. The new holder releases, and the old
	// one acquires again, as a new generation.
	if !side.holding() {
		t.Fatal("test setup: the old holder should still believe it holds the lease")
	}
	other.release()
	if err := side.hold(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ := r.pg.Generations(ctx)
	if len(after) != len(first)+2 {
		t.Errorf("generations %d -> %d, want two more (the new holder's and the woken one's)", len(first), len(after))
	}
	tx, err := side.Begin(ctx)
	if err != nil {
		t.Fatalf("after acquiring again: %v", err)
	}
	tx.Rollback(ctx)
}

// A clean stop gives the lease up and says so; a restart does not wait
// for it.
func TestCleanStopReleasesTheLease(t *testing.T) {
	r := newChangesRunWith(t, `"leaseSeconds": 30, "leaseRenewSeconds": 10`)
	var out syncBuf
	r.log = slog.New(slog.NewTextHandler(&out, nil))
	r.start()
	r.stop()
	if !strings.Contains(out.String(), "writer lease released") {
		t.Errorf("the release was not logged:\n%s", out.String())
	}
	var live bool
	if err := r.su.QueryRow(`SELECT (data->>'expires')::timestamptz > clock_timestamp() FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease'`).Scan(&live); err != nil || live {
		t.Fatalf("the lease is still live after a clean stop: live=%v err=%v", live, err)
	}
	began := time.Now()
	r.start()
	if time.Since(began) > 10*time.Second {
		t.Errorf("the restart waited %v for a lease that was released", time.Since(began))
	}
}

var _ = sql.ErrNoRows

// feedStreamingAs reports whether a walsender with the application name
// holds the slot and is not the ghost: the ghost is gone once the slot's
// holder has a newer backend start than the test's own connection.
func (r *changesRun) feedStreamingAs(app string) bool {
	var n int
	r.su.QueryRow(`SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_activity a ON a.pid = s.active_pid
		WHERE s.slot_name = $1 AND a.application_name = $2 AND a.backend_start > now() - interval '5 seconds'`, r.slot, app).Scan(&n)
	return n > 0
}
