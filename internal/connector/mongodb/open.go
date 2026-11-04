package mongodb

import (
	"context"

	"github.com/since-sync/since/internal/config"
)

// Open connects and loads the catalog. The returned func releases the
// connection.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, func() error, error) {
	return openDriver(ctx, d, cfg)
}
