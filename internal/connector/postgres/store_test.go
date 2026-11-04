package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/storetest"
	"github.com/since-sync/since/internal/config"
)

// storeDatabase creates a database of its own for one test, dropped on
// cleanup, and returns how the test role reaches it and a superuser
// connection to it. With setup, the since schema is applied as `since
// setup` prints it, with grants for since_rw and no publication.
func storeDatabase(t *testing.T, setup bool) (*config.Database, *sql.DB) {
	t.Helper()
	base := testDB(t)
	maint := *base
	maint.Name = "postgres"
	admin := superDB(t, &maint)
	name := fmt.Sprintf("since_store_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	d := *base
	d.Name = name
	su := superDB(t, &d)
	if setup {
		if _, err := su.Exec(changes.SetupSQL("public", d.User, nil, "since_pub")); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	return &d, su
}

// openChangeStore opens a store as since_rw on its own pool, as a separate
// instance of Since would.
func openChangeStore(t *testing.T, d *config.Database, ttl time.Duration) *Store {
	t.Helper()
	db, err := sql.Open("postgres", DSN(d))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return NewStore(db, ttl)
}

func mustAcquire(t *testing.T, s *Store, owner string, ttl time.Duration) changes.Lease {
	t.Helper()
	lease, ok, err := s.Acquire(context.Background(), owner, ttl)
	if err != nil || !ok {
		t.Fatalf("%s: acquire = %v %v", owner, ok, err)
	}
	return lease
}

// writePositions reserves n positions for owner in one committed transaction.
func writePositions(t *testing.T, s *Store, owner string, n int) (first, last int64) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Begin(ctx, owner)
	if err != nil {
		t.Fatalf("%s: begin: %v", owner, err)
	}
	defer tx.Rollback(ctx)
	first, last, err = tx.NextPositions(ctx, n)
	if err != nil {
		t.Fatalf("%s: next positions: %v", owner, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("%s: commit: %v", owner, err)
	}
	return first, last
}

func generations(t *testing.T, s *Store) []changes.Generation {
	t.Helper()
	gens, err := s.Generations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return gens
}

// writeMany reserves n positions in transactions of at most 50.
func writeMany(t *testing.T, s *Store, owner string, n int) {
	t.Helper()
	for n > 0 {
		k := min(n, 50)
		writePositions(t, s, owner, k)
		n -= k
	}
}

// TestStore runs the store conformance suite against Postgres.
func TestStore(t *testing.T) { storetest.Run(t, pgHarness{}) }

// pgHarness gives the suite a database of its own per test.
type pgHarness struct{}

func (pgHarness) Database(t *testing.T, s storetest.Setup) storetest.Database {
	t.Helper()
	d, su := storeDatabase(t, s == storetest.SetUp)
	if s == storetest.NoTable {
		if _, err := su.Exec(`CREATE SCHEMA since; GRANT USAGE ON SCHEMA since TO since_rw`); err != nil {
			t.Fatal(err)
		}
	}
	return &pgDatabase{d: d, su: su}
}

// FeedPosition is an LSN, recorded as {"lsn"}.
func (pgHarness) FeedPosition() (position, doc string) {
	return "0/16B3748", `{"lsn": "0/16B3748"}`
}

// pgDatabase is one test's database: d is how since_rw reaches it, su a
// superuser connection that does what the suite does by hand.
type pgDatabase struct {
	d  *config.Database
	su *sql.DB
}

func (p *pgDatabase) Open(t *testing.T, ttl time.Duration) changes.Store {
	t.Helper()
	return openChangeStore(t, p.d, ttl)
}

func (p *pgDatabase) SetCounter(t *testing.T, n int64) {
	t.Helper()
	if _, err := p.su.Exec(`UPDATE since.since_changes SET data = jsonb_build_object('n', $1::bigint) WHERE source_table = '~since' AND doc_id = 'position'`, n); err != nil {
		t.Fatal(err)
	}
}

// CutOff terminates the backend the transaction runs on.
func (p *pgDatabase) CutOff(t *testing.T, tx changes.WriteTx) {
	t.Helper()
	var pid int
	if err := tx.(*writeTx).tx.QueryRowContext(context.Background(), `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := p.su.Exec(`SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
}

// KillIdle waits for the server: the store sets
// idle_in_transaction_session_timeout to the lease length, so half a lease
// past it the session is gone.
func (p *pgDatabase) KillIdle(t *testing.T, tx changes.WriteTx, ttl time.Duration) {
	time.Sleep(ttl + ttl/2)
}

func (p *pgDatabase) Stall(t *testing.T, tx changes.WriteTx, d time.Duration) {
	t.Helper()
	if _, err := tx.(*writeTx).tx.ExecContext(context.Background(), `SELECT pg_sleep($1)`, d.Seconds()); err != nil {
		t.Fatal(err)
	}
}

func (p *pgDatabase) Doc(t *testing.T, doc string) string {
	t.Helper()
	var data string
	if err := p.su.QueryRow(`SELECT data::text FROM since.since_changes WHERE source_table = '~since' AND doc_id = $1`, doc).Scan(&data); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	return data
}

func (p *pgDatabase) SetDoc(doc, data string) error {
	_, err := p.su.Exec(`UPDATE since.since_changes SET data = $2::jsonb WHERE source_table = '~since' AND doc_id = $1`, doc, data)
	return err
}

func (p *pgDatabase) RemoveDocs(t *testing.T, docs ...string) {
	t.Helper()
	var err error
	if len(docs) == 0 {
		_, err = p.su.Exec(`DELETE FROM since.since_changes WHERE source_table = '~since'`)
	} else {
		_, err = p.su.Exec(`DELETE FROM since.since_changes WHERE source_table = '~since' AND doc_id = ANY($1)`, pq.Array(docs))
	}
	if err != nil {
		t.Fatal(err)
	}
}

func (p *pgDatabase) Backup(t *testing.T) (restore func()) {
	t.Helper()
	if _, err := p.su.Exec(`CREATE TABLE public.backup AS SELECT * FROM since.since_changes WHERE source_table = '~since'`); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := p.su.Exec(`DELETE FROM since.since_changes WHERE source_table = '~since';
			INSERT INTO since.since_changes SELECT * FROM public.backup`); err != nil {
			t.Fatal(err)
		}
	}
}
