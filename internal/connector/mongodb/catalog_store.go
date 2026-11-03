package mongodb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// catalogConn is what a catalog opened on a server keeps: the client, the
// URI it was opened with, the configuration, and the clients opened since
// (closed with the catalog).
type catalogConn struct {
	client *mongo.Client
	uri    string
	cfg    *config.Config
	// readGate says client was made with ReadClientOptions, so a pull's
	// reads wait at most the acquire wait for a connection (design 6.1).
	readGate bool

	mu    sync.Mutex
	extra []*mongo.Client
}

// close disconnects the extra clients.
func (c *catalogConn) close() {
	c.mu.Lock()
	extra := c.extra
	c.extra = nil
	c.mu.Unlock()
	for _, x := range extra {
		x.Disconnect(context.Background())
	}
}

// ChangeStore returns the store since_changes is kept in: pulls and plain
// reads on the catalog's client, the lease and the write transactions on a
// client of their own named since-feed (design 3.3 and 3.5), closed with
// the catalog. It is nil for a catalog that has no connection.
func (c *Catalog) ChangeStore(leaseTTL time.Duration) changes.Store {
	if c.conn == nil {
		return nil
	}
	read := storeDatabase(c.conn.client, c.db)
	write := read
	if wc, err := mongo.Connect(options.Client().ApplyURI(c.conn.uri).SetAppName(feedAppName(c.db))); err == nil {
		c.conn.mu.Lock()
		c.conn.extra = append(c.conn.extra, wc)
		c.conn.mu.Unlock()
		write = storeDatabase(wc, c.db)
	}
	s := NewStore(read, write, leaseTTL)
	s.gate = c.conn.readGate
	return s
}

// ChangesState describes since_changes for check-config: the identity
// (the replica set name and the identity document's id, what cursors are
// checked against), how many generations are recorded, the position
// counter and the purge horizon. A database where since_changes is not
// set up has nothing to say.
func (c *Connector) ChangesState(ctx context.Context) (string, error) {
	if c.conn == nil {
		return "", errors.New("the MongoDB catalog has no connection")
	}
	store := c.ChangeStore(c.conn.cfg.Changes.Lease())
	identity, err := store.Identity(ctx)
	if errors.Is(err, changes.ErrNotSetUp) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	gens, err := store.Generations(ctx)
	if errors.Is(err, changes.ErrNotSetUp) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	pos, err := store.Position(ctx)
	if err != nil {
		return "", err
	}
	horizon, err := store.PurgeHorizon(ctx)
	if err != nil {
		return "", err
	}
	newest := "none yet"
	if n := len(gens); n > 0 {
		newest = fmt.Sprintf("newest %d, id %s, starting at position %d", gens[n-1].Number, gens[n-1].ID, gens[n-1].Start)
	}
	return fmt.Sprintf("identity %s, %d generation(s) recorded (%s), position counter %d, purge horizon %d",
		identity, len(gens), newest, pos, horizon), nil
}
