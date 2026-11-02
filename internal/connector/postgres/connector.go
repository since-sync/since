package postgres

import (
	"context"
	"log/slog"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/postgres/pgtext"
	"github.com/since-sync/since/internal/observe"
)

// Connector is the PostgreSQL implementation of connector.Connector: the
// catalog, the queries pull, push and the feed run, and the logical
// replication stream.
type Connector struct {
	*Catalog
	*Reader
	db  *config.Database
	cfg *config.Config
}

var (
	_ connector.Connector   = (*Connector)(nil)
	_ connector.BatchWriter = (*Connector)(nil)
	_ connector.WireDecoder = (*Reader)(nil)
)

func init() {
	connector.Register(config.Postgres, func(ctx context.Context, d *config.Database, cfg *config.Config) (connector.Connector, error) {
		return OpenConnector(ctx, d, cfg)
	})
}

// OpenConnector connects and loads the catalog of the configured tables.
func OpenConnector(ctx context.Context, d *config.Database, cfg *config.Config) (*Connector, error) {
	cat, err := Open(ctx, d, cfg)
	if err != nil {
		return nil, err
	}
	return &Connector{Catalog: cat, Reader: NewReader(cat, cfg), db: d, cfg: cfg}, nil
}

// ChangeStore returns the store since_changes is kept in, as the server
// takes it: the catalog's (Catalog.ChangeStore), as a changes.Store.
func (c *Connector) ChangeStore(leaseTTL time.Duration) changes.Store {
	return c.Catalog.ChangeStore(leaseTTL)
}

// Feed implements connector.Connector with logical replication.
func (c *Connector) Feed(obs *observe.Observer, log *slog.Logger) (connector.FeedRunner, error) {
	f := NewFeed(c.Catalog, c.cfg, c.db, c.Reader, log)
	f.Observe = obs
	return f, nil
}

// FromWire implements connector.WireDecoder with pgtext.FromWire, the
// inverse of the decoding every read path uses.
func (r *Reader) FromWire(v any, col config.Column) (any, error) {
	return pgtext.FromWire(v, col)
}
