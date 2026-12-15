package sqlserver

// The connector cmd/since opens for kind sqlserver: the catalog, the
// pools, the feed, pull's reads (read.go) and push's transactions
// (write.go). It is registered under config.SQLServer the way the Postgres
// and MongoDB connectors are.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	_ "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/observe"
)

// Connector is the SQL Server implementation of connector.Connector.
type Connector struct {
	*Catalog
	cfg *config.Config

	// Four pools, each with its own app name and cap, so one kind of work
	// never starves another (design 3.5 and 10.5): app runs push and the
	// catalog; store runs the change store's transactions and pull's reads
	// (named for the feed, so a standby finds a hung writer by it); lease
	// runs the lease; poll runs the feed's polls.
	app, store, lease, poll *sql.DB

	metaOnce sync.Once
	metas    map[string]*tableMeta
	metaErrs map[string]error

	mu   sync.Mutex
	feed *Feed
}

var (
	_ connector.Connector   = (*Connector)(nil)
	_ connector.BatchWriter = (*Connector)(nil)
	_ connector.WireDecoder = (*Connector)(nil)
)

func init() {
	connector.Register(config.SQLServer, func(ctx context.Context, d *config.Database, cfg *config.Config) (connector.Connector, error) {
		return Open(ctx, d, cfg)
	})
}

// DSN is the connection string of database d for a pool named app. TLS is
// on unless the database settings turn it off; every other query parameter
// of DATABASE_URL (TrustServerCertificate, ApplicationIntent, ...) goes to
// the driver as it was given.
func DSN(d *config.Database, app string) string {
	u := url.URL{Scheme: "sqlserver", Host: net.JoinHostPort(d.Host, strconv.Itoa(d.Port))}
	if d.User != "" {
		u.User = url.UserPassword(d.User, d.Password)
	}
	q := url.Values{}
	q.Set("database", d.Name)
	q.Set("app name", app)
	if d.TLS {
		q.Set("encrypt", "true")
	} else {
		q.Set("encrypt", "disable")
	}
	for k, v := range d.Params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// poolSizes are the caps of the four pools from the configuration.
func poolSizes(cfg *config.Config) (app, store int) {
	return max(cfg.Connections.WriteOr(), 2), max(cfg.Connections.ReadOr(), 2)
}

// Open connects and loads the catalog of the configured tables.
func Open(ctx context.Context, d *config.Database, cfg *config.Config) (*Connector, error) {
	appSize, storeSize := poolSizes(cfg)
	c := &Connector{cfg: cfg}
	pools := []struct {
		dst  **sql.DB
		app  string
		size int
	}{
		{&c.app, "since " + d.Name, appSize},
		{&c.store, FeedAppName(d.Name), storeSize},
		{&c.lease, FeedAppName(d.Name), 2},
		{&c.poll, "since-poll " + d.Name, 4},
	}
	for _, p := range pools {
		db, err := sql.Open("sqlserver", DSN(d, p.app))
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("cannot open SQL Server at %s: %v", d.Host, err)
		}
		db.SetMaxOpenConns(p.size)
		db.SetMaxIdleConns(p.size)
		db.SetConnMaxIdleTime(5 * time.Minute)
		*p.dst = db
	}
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := c.app.PingContext(pctx); err != nil {
		c.Close()
		msg := fmt.Sprintf("cannot reach SQL Server at %s: %v", d.Host, classify(err))
		if certificateError(err) {
			msg += certificateHint
		}
		return nil, errors.New(msg)
	}
	schema := cfg.SchemaOr(d.Schema)
	if schema == "" {
		schema = "dbo"
	}
	cat, err := Load(pctx, &driverSource{db: c.app}, cfg, schema, d.Params)
	if err != nil {
		c.Close()
		return nil, err
	}
	c.Catalog = cat
	return c, nil
}

// Close implements connector.Connector.
func (c *Connector) Close() error {
	var first error
	for _, db := range []*sql.DB{c.app, c.store, c.lease, c.poll} {
		if db == nil {
			continue
		}
		if err := db.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Tables implements connector.Connector.
func (c *Connector) Tables() map[string]config.TableInfo { return c.tables }

// ChangeStore returns the store since_changes is kept in: the write
// transactions and pull's reads on the store pool, the lease on its own
// connections (design 3.3).
func (c *Connector) ChangeStore(leaseTTL time.Duration) changes.Store {
	s := NewStore(c.store, c.lease, leaseTTL, c.schema)
	s.KillIdle = c.cfg.Feed.KillHungWriter
	return s
}

// Feed implements connector.Connector with the polling feed (design 4).
func (c *Connector) Feed(obs *observe.Observer, log *slog.Logger) (connector.FeedRunner, error) {
	if c.poll == nil {
		return nil, fmt.Errorf("the SQL Server connector has no connection")
	}
	f := NewFeed(c.poll, c.cfg, c.tables, log)
	f.Observe = obs
	if n := c.cfg.Feed.PollSeconds; n > 0 {
		f.PollInterval = time.Duration(n) * time.Second
	}
	if n := c.cfg.Feed.PollSnapshotSeconds; n > 0 {
		f.PollSnapshot = time.Duration(n) * time.Second
	}
	c.mu.Lock()
	c.feed = f
	c.mu.Unlock()
	return f, nil
}

// wake asks the feed for a poll now, after a push committed (design 4.2):
// the push's own change reaches devices without waiting out the interval.
func (c *Connector) wake() {
	c.mu.Lock()
	f := c.feed
	c.mu.Unlock()
	if f != nil {
		f.Wake()
	}
}

// ChangesState describes since_changes for check-config: the identity,
// how many generations are recorded, the position counter and the purge
// horizon. A database where since_changes is not set up has nothing to say.
func (c *Connector) ChangesState(ctx context.Context) (string, error) {
	return c.ChangeStore(c.cfg.Changes.Lease()).(*Store).ChangesState(ctx)
}

// tableMetas builds what reading and writing a configured table needs.
// A table the codec cannot read is kept as an error, answered when that
// table is used.
func (c *Connector) tableMetas() (map[string]*tableMeta, map[string]error) {
	c.metaOnce.Do(func() {
		c.metas, c.metaErrs = map[string]*tableMeta{}, map[string]error{}
		names := c.cfg.TableNames()
		sort.Strings(names)
		for _, name := range names {
			info, ok := c.tables[name]
			if !ok {
				continue
			}
			m, err := newTableMeta(c.schema, name, c.cfg.Tables[name], info)
			if err != nil {
				c.metaErrs[name] = err
				continue
			}
			c.metas[name] = m
		}
	})
	return c.metas, c.metaErrs
}

// meta is the table's description, or why it cannot be used.
func (c *Connector) meta(table string) (*tableMeta, error) {
	metas, errs := c.tableMetas()
	if m, ok := metas[table]; ok {
		return m, nil
	}
	if err, ok := errs[table]; ok {
		return nil, err
	}
	return nil, fmt.Errorf("table %s is not configured", table)
}
