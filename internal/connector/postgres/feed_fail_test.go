package postgres

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// The feed's failure paths: what happens when the replication connection
// drops, when the database is unreachable for a while, and when every
// session fails on the same transaction.

func quietObserver() *observe.Observer {
	return observe.New(slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
}

// startFeed runs a feed with short backoffs and an observer against the
// given connection settings. It returns the observer and a channel that
// receives Run's result.
func (f *feedRun) startFeed(dbc *config.Database, downAlert time.Duration) (*observe.Observer, chan error, context.CancelFunc) {
	f.t.Helper()
	obs := quietObserver()
	ctx, cancel := context.WithCancel(context.Background())
	feed := NewFeed(f.cat, f.cfg, dbc, f.reader, nil)
	feed.StatusInterval = time.Second
	feed.WriteChanges(f.pg, "feed-fail")
	feed.MinBackoff, feed.MaxBackoff = 50*time.Millisecond, 200*time.Millisecond
	feed.DownAlert = downAlert
	feed.Observe = obs
	done := make(chan error, 1)
	go func() { done <- feed.Run(ctx) }()
	f.waitFirstSetup()
	f.waitFor(func() bool { return obs.Metrics().Value("since_feed_up") == 1 })
	return obs, done, cancel
}

func stopFeed(t *testing.T, cancel context.CancelFunc, done chan error, wantErr bool) error {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if (err != nil) != wantErr {
			t.Errorf("feed returned %v", err)
		}
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("feed did not stop")
	}
	return nil
}

func TestFeedReconnectsAfterConnectionKilled(t *testing.T) {
	f := newFeedRun(t)
	obs, done, cancel := f.startFeed(f.dbc, time.Minute)
	defer f.exec(`DELETE FROM assets WHERE id IN (u(950), u(951))`)

	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(950), '{"_id":"t1"}', 'before')`)
	f.waitEntry("assets", uid(950))

	// Kill the walsender serving our slot, as a network drop or a database
	// restart would.
	f.exec(`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active_pid IS NOT NULL`, f.slot)
	f.waitFor(func() bool { return obs.Metrics().Value("since_feed_up") == 0 })

	// A change made while the feed was gone is not lost: the slot held it.
	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(951), '{"_id":"t1"}', 'during')`)
	f.waitFor(func() bool { return obs.Metrics().Value("since_feed_up") == 1 })
	f.waitEntry("assets", uid(951))
	if n := obs.Metrics().Value("since_critical_events_total", "kind", "feed-down"); n != 0 {
		t.Errorf("a short drop is not an outage: %v feed-down alerts", n)
	}
	stopFeed(t, cancel, done, false)
}

func TestFeedDownAlertFiresOnceAndRecovers(t *testing.T) {
	f := newFeedRun(t)
	p := newToggleProxy(t, net.JoinHostPort(f.dbc.Host, strconv.Itoa(f.dbc.Port)))
	viaProxy := *f.dbc
	viaProxy.Host, viaProxy.Port = "127.0.0.1", p.port
	obs, done, cancel := f.startFeed(&viaProxy, 2*time.Second)
	defer f.exec(`DELETE FROM assets WHERE id = u(952)`)

	// The database becomes unreachable: connections refused.
	p.down()
	f.waitFor(func() bool { return obs.Metrics().Value("since_feed_up") == 0 })
	f.waitFor(func() bool { return obs.Metrics().Value("since_critical_events_total", "kind", "feed-down") == 1 })
	// Still down a while later: one alert per outage, not one per retry.
	time.Sleep(time.Second)
	if n := obs.Metrics().Value("since_critical_events_total", "kind", "feed-down"); n != 1 {
		t.Errorf("feed-down alerts during one outage = %v", n)
	}

	// Reachable again: the feed resumes from the slot and nothing is lost.
	f.exec(`INSERT INTO assets (id, team, name) VALUES (u(952), '{"_id":"t1"}', 'while down')`)
	p.up()
	f.waitFor(func() bool { return obs.Metrics().Value("since_feed_up") == 1 })
	f.waitEntry("assets", uid(952))
	stopFeed(t, cancel, done, false)
	p.down()
}

// toggleProxy forwards TCP to target and can refuse connections on demand,
// keeping its port, the way a database host dropping off the network and
// coming back looks to a client.
type toggleProxy struct {
	t      *testing.T
	target string
	port   int
	mu     sync.Mutex
	ln     net.Listener
	conns  []net.Conn
}

func newToggleProxy(t *testing.T, target string) *toggleProxy {
	p := &toggleProxy{t: t, target: target}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.port = ln.Addr().(*net.TCPAddr).Port
	p.serve(ln)
	return p
}

func (p *toggleProxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.target)
			if err != nil {
				in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			go func() { io.Copy(out, in); out.Close() }()
			go func() { io.Copy(in, out); in.Close() }()
		}
	}()
}

// down closes the listener and every open connection.
func (p *toggleProxy) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		p.ln.Close()
		p.ln = nil
	}
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

// up listens again on the same port.
func (p *toggleProxy) up() {
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ {
		if ln, err = net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(p.port)); err == nil {
			p.serve(ln)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	p.t.Fatalf("proxy could not listen again: %v", err)
}

// TestFeedDownAlertFiresWhenEveryReconnectFailsAgain: the feed connects
// and starts streaming each time, then fails on the same transaction (here
// a revoked grant on since_changes breaks its write). That is an outage,
// not a run of brief drops: the alert fires.
func TestFeedDownAlertFiresWhenEveryReconnectFailsAgain(t *testing.T) {
	f := newFeedRun(t)
	defer f.exec(`DELETE FROM employees WHERE id = u(954)`)
	obs, done, cancel := f.startFeed(f.dbc, 2*time.Second)
	if _, err := f.su.Exec(`REVOKE INSERT ON since.since_changes FROM since_rw`); err != nil {
		t.Fatal(err)
	}
	defer f.su.Exec(`GRANT INSERT ON since.since_changes TO since_rw`)
	f.su.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(954), 42, 7, 'Grant')`)

	f.waitFor(func() bool { return obs.Metrics().Value("since_critical_events_total", "kind", "feed-down") == 1 })

	// Granted again, the feed catches up with nothing lost.
	f.su.Exec(`GRANT INSERT ON since.since_changes TO since_rw`)
	f.waitEntry("employees", uid(954))
	stopFeed(t, cancel, done, false)
}
