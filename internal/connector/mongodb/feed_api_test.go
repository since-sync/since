package mongodb

import (
	"context"
	"log/slog"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/observe"
)

// The methods cmd/since type-asserts on a connector and its feed
// (changeStorer, changeFeeder, changeRebuilder, changePurger,
// stateDescriber, configChanger, rebuildProgress, observe.FeedProgress).
var (
	_ interface {
		ChangeStore(leaseTTL time.Duration) changes.Store
		RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error)
		PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error)
		ChangesState(ctx context.Context) (string, error)
		ConfigChanges(ctx context.Context) ([]string, error)
	} = (*Connector)(nil)
	_ interface {
		WriteChanges(store changes.Store, owner string)
		Rebuild() (running bool, startedAt time.Time, written int64)
		Run(ctx context.Context) error
	} = (*Feed)(nil)
	_ observe.FeedProgress = (*Feed)(nil)
)
