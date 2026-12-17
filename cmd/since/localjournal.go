package main

// This file chooses where pull and check read page selection from: the
// instance's local copy of since_changes when one is configured and can
// be opened, the database otherwise. The copy is derived data, so any
// trouble with it means reading from the database, never a failed start.

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
	"github.com/since-sync/since/internal/config"
)

// unwrapper is a store that wraps another (observedStore): the page source
// is a capability of the store underneath.
type unwrapper interface{ Unwrap() changes.Store }

// Unwrap returns the store this one reports on.
func (s *observedStore) Unwrap() changes.Store { return s.Store }

// databaseSource finds the store's own page source, looking through
// wrappers. It is nil when the connector keeps no since_changes.
func databaseSource(store changes.Store) local.Origin {
	for store != nil {
		if o, ok := store.(local.Origin); ok {
			return o
		}
		u, ok := store.(unwrapper)
		if !ok {
			return nil
		}
		store = u.Unwrap()
	}
	return nil
}

// wirePageSource returns what pull and check select pages from, and the
// local journal when one was started (nil otherwise). The journal's
// tailer runs until ctx ends.
func wirePageSource(ctx context.Context, store changes.Store, ch config.Changes, log *slog.Logger) (changes.PageSource, *local.Journal) {
	origin := databaseSource(store)
	if origin == nil {
		return nil, nil
	}
	if !ch.LocalJournal.Enabled() {
		log.Info("the local journal is off; pull and check read since_changes")
		return origin, nil
	}
	if !local.Available {
		log.Info("the local journal is off: this binary was built without cgo (CGO_ENABLED=0); pull and check read since_changes, which works and is only slower")
		return origin, nil
	}
	path := ch.LocalJournal.Path
	// The directory is made on the way, so a fresh install needs no setup step.
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		log.Warn("the local journal's directory could not be made; pull and check read since_changes", "path", path, "err", err)
		return origin, nil
	}
	j, err := local.Open(ctx, path, origin, local.Options{
		Poll:      ch.LocalPoll(),
		BatchRows: ch.BatchRows,
		Retention: ch.Retention(),
		OwnsFile:  true,
		Log:       log,
	})
	if err != nil {
		log.Warn("the local journal could not be opened; pull and check read since_changes", "path", path, "err", err)
		return origin, nil
	}
	go func() {
		defer recovered(log, "the local journal")
		j.Run(ctx)
		j.Close()
	}()
	log.Info("the local journal copies since_changes", "path", path, "poll ms", ch.LocalPollMillis)
	return j, j
}
