package mongodb

import (
	"context"
	"log/slog"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
)

// Connector is the MongoDB implementation of connector.Connector. Its
// catalog is complete, so check-config validates a MongoDB configuration;
// the queries and the change stream are on the roadmap and return
// connector.ErrNotImplemented until then.
type Connector struct {
	*Catalog
	close func() error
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

// FromWire implements connector.WireDecoder. Push is not implemented for
// MongoDB yet; until it is, values pass through as sent.
func (c *Connector) FromWire(v any, _ config.Column) (any, error) { return v, nil }

// Close implements connector.Connector.
func (c *Connector) Close() error { return c.close() }

// Snapshot is not implemented yet.
func (c *Connector) Snapshot(context.Context, string, []string, []string, *string, int) ([]connector.Row, string, bool, error) {
	return nil, "", false, connector.ErrNotImplemented
}

// Fetch is not implemented yet.
func (c *Connector) Fetch(context.Context, string, []string) ([]connector.Row, error) {
	return nil, connector.ErrNotImplemented
}

// ParentScope is not implemented yet.
func (c *Connector) ParentScope(string, string) (map[string]string, bool, error) {
	return nil, false, connector.ErrNotImplemented
}

// Invalidate is not implemented yet; there is no cache to drop.
func (c *Connector) Invalidate(string, string) {}

// ChildRows is not implemented yet.
func (c *Connector) ChildRows(context.Context, string, string, string, func([]connector.Row) error) error {
	return connector.ErrNotImplemented
}

// LiveColumns is not implemented yet.
func (c *Connector) LiveColumns(string) ([]string, error) { return nil, connector.ErrNotImplemented }

// Begin is not implemented yet.
func (c *Connector) Begin(context.Context) (connector.Tx, error) {
	return nil, connector.ErrNotImplemented
}

// Feed is not implemented yet: serve refuses a MongoDB configuration.
func (c *Connector) Feed(journal.Store, *observe.Observer, *slog.Logger) (connector.FeedRunner, error) {
	return nil, connector.ErrNotImplemented
}
