package mongodb

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/observe"
)

// Connector is the MongoDB implementation of connector.Connector: the
// catalog check-config validates, the change stream that feeds
// since_changes, pull's reads in the pull's snapshot (read.go) and push's
// transactions (write.go).
type Connector struct {
	*Catalog
	close func() error

	shapeOnce sync.Once
	shape     *shapes
}

var (
	_ connector.Connector   = (*Connector)(nil)
	_ connector.WireDecoder = (*Connector)(nil)
)

func init() {
	connector.Register(config.MongoDB, func(ctx context.Context, d *config.Database, cfg *config.Config) (connector.Connector, error) {
		cat, closer, err := Open(ctx, d, cfg)
		if err != nil {
			return nil, err
		}
		return &Connector{Catalog: cat, close: closer}, nil
	})
}

// Tables implements connector.Connector.
func (c *Connector) Tables() map[string]config.TableInfo { return c.tables }

// IndexStatement implements connector.Connector.
func (c *Connector) IndexStatement(collection string, keys []string) string {
	return IndexStatement(collection, keys)
}

// Close implements connector.Connector.
func (c *Connector) Close() error { return c.close() }

// Feed implements connector.Connector with the database's change stream
// (docs/design/mongodb.md, section 4).
func (c *Connector) Feed(obs *observe.Observer, log *slog.Logger) (connector.FeedRunner, error) {
	if c.conn == nil {
		return nil, fmt.Errorf("the MongoDB catalog has no connection")
	}
	f := NewFeed(c.Catalog, c.conn.cfg, log)
	f.Observe = obs
	return f, nil
}
