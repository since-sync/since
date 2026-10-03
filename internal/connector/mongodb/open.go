package mongodb

import (
	"context"
	"errors"

	"github.com/since-sync/since/internal/config"
)

// open is set by driver.go when the binary is built with the driver.
var open func(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, func() error, error)

// ErrNotBuilt is returned when the binary was built without MongoDB support.
var ErrNotBuilt = errors.New("this build has no MongoDB driver; build with -tags mongo")

// Open connects and loads the catalog. The returned func releases the
// connection.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, func() error, error) {
	if open == nil {
		return nil, nil, ErrNotBuilt
	}
	return open(ctx, d, cfg)
}
