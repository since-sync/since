package connector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// Connector is the one internal API every database connector implements.
// The engine (pull and push) and the server call only these methods, so the logic is written once and a connector
// supplies only its database's queries and change stream. The database
// settings' type picks the implementation at startup (Open); each
// connector asserts at compile time that it implements all of it:
//
//	var _ connector.Connector = (*Connector)(nil)
//
// A method a connector cannot support yet returns ErrNotImplemented.
type Connector interface {
	// The catalog: tables, keys, columns, foreign keys, grants and the
	// change mechanism, checked by check-config and at startup.
	config.Catalog
	// Tables returns what the catalog knows of every configured table.
	Tables() map[string]config.TableInfo
	// IndexStatement renders the statement that creates an index on the
	// given columns, for check-config's suggestions.
	IndexStatement(table string, columns []string) string

	// Pull's queries.
	Reader
	// Push's writes. A connector that can hold a whole push in one
	// transaction also implements BatchWriter.
	Writer

	// Feed builds the runner that follows the database's change stream
	// into since_changes.
	Feed(obs *observe.Observer, log *slog.Logger) (FeedRunner, error)

	Close() error
}

// FeedRunner follows the change stream until ctx ends. It returns nil on
// cancellation and an error only for conditions it cannot retry.
type FeedRunner interface {
	Run(ctx context.Context) error
}

// ErrNotImplemented is returned by a connector method its database does not
// support yet.
var ErrNotImplemented = errors.New("not implemented by this connector yet")

// Opener connects to a database and loads the catalog of the configured
// tables.
type Opener func(ctx context.Context, d *config.Database, cfg *config.Config) (Connector, error)

var (
	mu      sync.Mutex
	openers = map[config.DBType]Opener{}
)

// Register makes a connector available under a database type. Connector
// packages call it from init.
func Register(t config.DBType, open Opener) {
	mu.Lock()
	defer mu.Unlock()
	openers[t] = open
}

// Open connects with the connector registered for the database's type.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (Connector, error) {
	mu.Lock()
	open, ok := openers[d.Type]
	mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no connector for database type %q (available: %v)", d.Type, Types())
	}
	return open(ctx, d, cfg)
}

// Types lists the registered database types.
func Types() []string {
	mu.Lock()
	defer mu.Unlock()
	out := make([]string, 0, len(openers))
	for t := range openers {
		out = append(out, string(t))
	}
	sort.Strings(out)
	return out
}
