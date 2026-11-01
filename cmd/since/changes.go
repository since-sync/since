package main

// This file connects the since_changes feed to the server: the instance id
// the writer lease is held under, the store, and the reporting of the
// since_changes gauges. The feeder (internal/connector/postgres) knows
// nothing of metrics; the store it writes through is wrapped here, so what
// the gauges show is what the store did.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/postgres"
	"github.com/since-sync/since/internal/observe"
)

// instanceID names this process in the writer lease: the host name and a
// random suffix, so two instances on one host (or a restart that finds its
// own old lease still live) are told apart. The suffix is fresh per start.
func instanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "since"
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// A failing random source is not a reason to refuse to start; the
		// clock still tells two starts apart.
		return host + "-" + hex.EncodeToString([]byte(time.Now().Format("0405.000")))
	}
	return host + "-" + hex.EncodeToString(b[:])
}

// changeStorer is a connector that can keep since_changes. The Postgres
// connector is the only one today.
type changeStorer interface {
	ChangeStore(leaseTTL time.Duration) *postgres.Store
}

// changeFeeder is a feed that can write since_changes next to the journal.
type changeFeeder interface {
	WriteChanges(store changes.Store, owner string)
}

// observedStore reports the writer lease and applied_through to the
// observer as the store works.
type observedStore struct {
	changes.Store
	obs *observe.Observer
	log *slog.Logger
}

func (s *observedStore) Acquire(ctx context.Context, owner string, ttl time.Duration) (changes.Lease, bool, error) {
	lease, ok, err := s.Store.Acquire(ctx, owner, ttl)
	if err == nil && ok {
		s.obs.ChangesLease(true)
		s.log.Info("writer lease held", "owner", lease.Owner, "generation", lease.Generation, "generation id", lease.GenerationID)
	}
	return lease, ok, err
}

func (s *observedStore) Renew(ctx context.Context, owner string, ttl time.Duration) (bool, error) {
	ok, err := s.Store.Renew(ctx, owner, ttl)
	if err == nil && !ok {
		s.obs.ChangesLease(false)
	}
	return ok, err
}

func (s *observedStore) Release(ctx context.Context, owner string) error {
	err := s.Store.Release(ctx, owner)
	s.obs.ChangesLease(false)
	return err
}

// PurgeBatch and PurgeGenerations pass housekeeping through to the store,
// which is a changes.Purger when it is the Postgres one. The purge series
// are reported by the feed's own loop (observe.ChangesPurged).
func (s *observedStore) PurgeBatch(ctx context.Context, owner string, o changes.PurgeOptions) (changes.PurgeBatchResult, error) {
	p, ok := s.Store.(changes.Purger)
	if !ok {
		return changes.PurgeBatchResult{}, errors.New("this store cannot purge")
	}
	r, err := p.PurgeBatch(ctx, owner, o)
	if lostLease(err) {
		s.obs.ChangesLease(false)
	}
	return r, err
}

func (s *observedStore) PurgeGenerations(ctx context.Context, owner string, limit time.Duration) (int, error) {
	p, ok := s.Store.(changes.Purger)
	if !ok {
		return 0, errors.New("this store cannot purge")
	}
	n, err := p.PurgeGenerations(ctx, owner, limit)
	if lostLease(err) {
		s.obs.ChangesLease(false)
	}
	return n, err
}

// lostLease reports whether err says this instance no longer writes.
func lostLease(err error) bool {
	return errors.Is(err, changes.ErrLeaseLost) || errors.Is(err, changes.ErrRestored)
}

func (s *observedStore) Begin(ctx context.Context, owner string) (changes.WriteTx, error) {
	tx, err := s.Store.Begin(ctx, owner)
	if err != nil {
		if lostLease(err) {
			s.obs.ChangesLease(false)
		}
		return nil, err
	}
	return &observedTx{WriteTx: tx, s: s}, nil
}

// observedTx reports applied_through when a write transaction that moves
// it commits. How far behind the feed is comes from the feed itself
// (observe.FeedProgress), not from commit times written here.
type observedTx struct {
	changes.WriteTx
	s       *observedStore
	through int64
}

func (t *observedTx) Upsert(ctx context.Context, entries []changes.Entry) error {
	return t.fenced(t.WriteTx.Upsert(ctx, entries))
}

func (t *observedTx) MarkDeleted(ctx context.Context, table, docID, scope string, position, txn int64, at time.Time) error {
	return t.fenced(t.WriteTx.MarkDeleted(ctx, table, docID, scope, position, txn, at))
}

func (t *observedTx) MarkTableDeleted(ctx context.Context, table string, txn int64, at time.Time, limit int) (int, int64, int64, error) {
	n, first, last, err := t.WriteTx.MarkTableDeleted(ctx, table, txn, at, limit)
	return n, first, last, t.fenced(err)
}

func (t *observedTx) CheckPlan(ctx context.Context, position, applied int64) error {
	return t.fenced(t.WriteTx.CheckPlan(ctx, position, applied))
}

func (t *observedTx) SetAppliedThrough(ctx context.Context, pos int64) error {
	err := t.WriteTx.SetAppliedThrough(ctx, pos)
	if err == nil {
		t.through = pos
	}
	return t.fenced(err)
}

func (t *observedTx) Commit(ctx context.Context) error {
	err := t.WriteTx.Commit(ctx)
	if err == nil && t.through > 0 {
		t.s.obs.ChangesApplied(t.through)
	}
	return t.fenced(err)
}

// fenced passes err on, noting a lost lease on the way.
func (t *observedTx) fenced(err error) error {
	if lostLease(err) {
		t.s.obs.ChangesLease(false)
	}
	return err
}

// wireChanges makes the feed write since_changes when the connector keeps
// it, and starts the gauges, fed by the store wrapper and by the feed's
// own progress. The old journal feed keeps running beside it (the bridge
// until pull reads since_changes). It returns the owner id, or "" when the
// connector has no change store.
func wireChanges(conn any, feed any, leaseTTL time.Duration, obs *observe.Observer, log *slog.Logger) (owner string, store changes.Store) {
	cs, ok := conn.(changeStorer)
	if !ok {
		return "", nil
	}
	cf, ok := feed.(changeFeeder)
	if !ok {
		return "", nil
	}
	owner = instanceID()
	obs.TrackChanges()
	store = &observedStore{Store: cs.ChangeStore(leaseTTL), obs: obs, log: log}
	cf.WriteChanges(store, owner)
	if p, ok := feed.(observe.FeedProgress); ok {
		obs.ChangesFeed(p)
	}
	if r, ok := feed.(rebuildProgress); ok {
		// For the life of the process, like the feed itself.
		go reportRebuild(context.Background(), r, obs, rebuildReportEvery)
	}
	return owner, store
}

// rebuildProgress is what a feed tells about its rebuild of since_changes:
// whether one runs, when it started and how many entries it has written
// (the figures of the latest rebuild, running or finished). The Postgres
// feed implements it. While one runs, the feed's OldestUnapplied is the
// rebuild's start, so the lag gauge needs no case of its own here.
type rebuildProgress interface {
	Rebuild() (running bool, startedAt time.Time, written int64)
}

// rebuildReportEvery is how often the rebuild series are refreshed. A
// rebuild is long and its figures change slowly, so a second is plenty.
const rebuildReportEvery = time.Second

// reportRebuild feeds the rebuild gauge and counter from the feed until
// ctx ends. It reports once at once, so the series are right from the
// first scrape, and once more on the way out so a rebuild that finished
// in the last interval is counted.
func reportRebuild(ctx context.Context, r rebuildProgress, obs *observe.Observer, every time.Duration) {
	report := func() {
		running, started, written := r.Rebuild()
		obs.ChangesRebuild(running, started, written)
	}
	report()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			report()
			return
		case <-t.C:
			report()
		}
	}
}

// trackAppliedThrough keeps the applied_through gauge current on an
// instance that is not the writer (a standby), whose store never commits
// a move itself. It also seeds the gauge at startup.
func trackAppliedThrough(ctx context.Context, store changes.Store, obs *observe.Observer, every time.Duration) {
	read := func() {
		if n, err := store.AppliedThrough(ctx); err == nil {
			obs.ChangesApplied(n)
		}
		// The holder reports the horizon as it purges; a standby reads it.
		if n, err := store.PurgeHorizon(ctx); err == nil {
			obs.ChangesPurged(0, n)
		}
	}
	read()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			read()
		}
	}
}
