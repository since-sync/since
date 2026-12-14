package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/storetest"
)

// TestStore runs the store conformance suite against SQL Server (design
// 11.1). It is package 3's failing-first test and skips without
// SINCE_TEST_MSSQL.
func TestStore(t *testing.T) { storetest.Run(t, mssqlHarness{}) }

// mssqlHarness gives the suite a database of its own per test, set up by
// the setup script itself.
type mssqlHarness struct{}

// FeedPosition is a Change Tracking version and the start of its poll.
func (mssqlHarness) FeedPosition() (position, doc string) {
	return FeedPosition(1234, 1200), `{"version": 1234, "from": 1200}`
}

func (mssqlHarness) Database(t *testing.T, s storetest.Setup) storetest.Database {
	t.Helper()
	name, admin := tempDB(t)
	switch s {
	case storetest.SetUp:
		runScript(t, admin, changes.SQLServerSetupScript(changes.SQLServerSetup{}))
	case storetest.NoTable:
		exec(t, admin, "CREATE SCHEMA since")
	}
	return &mssqlDatabase{name: name, admin: admin, raw: testURL(t)}
}

// mssqlDatabase is one test's database; admin is a pool of its own that
// does what the suite does by hand, outside every fence.
type mssqlDatabase struct {
	name, raw string
	admin     *sql.DB
}

// openStore opens a store on pools of its own, as a separate instance of
// Since would, with the feed's app name.
func openStore(t *testing.T, raw, name string, ttl time.Duration) *Store {
	t.Helper()
	d := dsn(t, raw, name, FeedAppName(name))
	db, lease := openDB(t, d), openDB(t, d)
	lease.SetMaxOpenConns(1)
	return NewStore(db, lease, ttl, "dbo")
}

func (m *mssqlDatabase) Open(t *testing.T, ttl time.Duration) changes.Store {
	t.Helper()
	return openStore(t, m.raw, m.name, ttl)
}

func bkSQL(doc string) string { return bkOf(doc) }

func (m *mssqlDatabase) SetCounter(t *testing.T, n int64) {
	t.Helper()
	exec(t, m.admin, fmt.Sprintf("UPDATE %s SET data = JSON_MODIFY(data, '$.n', %d) WHERE %s", qualifiedTable, n, bkSQL(changes.DocPosition)))
}

// CutOff ends the writer's session on the server, as a lost network or a
// dead process would: the server rolls the transaction back at once.
func (m *mssqlDatabase) CutOff(t *testing.T, tx changes.WriteTx) {
	t.Helper()
	exec(t, m.admin, fmt.Sprintf("KILL %d", tx.(*writeTx).spid))
}

// KillIdle ends the idle transaction as an operator would, once the lease
// has lapsed: SQL Server never ends an idle transaction by itself (design
// 3.5).
func (m *mssqlDatabase) KillIdle(t *testing.T, tx changes.WriteTx, ttl time.Duration) {
	t.Helper()
	time.Sleep(ttl + ttl/2)
	exec(t, m.admin, fmt.Sprintf("KILL %d", tx.(*writeTx).spid))
}

// Stall runs one long statement inside the transaction.
func (m *mssqlDatabase) Stall(t *testing.T, tx changes.WriteTx, d time.Duration) {
	t.Helper()
	ms := d.Milliseconds()
	delay := fmt.Sprintf("%02d:%02d:%02d.%03d", ms/3600000, ms/60000%60, ms/1000%60, ms%1000)
	if _, err := tx.(*writeTx).tx.ExecContext(context.Background(), "WAITFOR DELAY '"+delay+"'"); err != nil {
		t.Fatal(err)
	}
}

func (m *mssqlDatabase) Doc(t *testing.T, doc string) string {
	t.Helper()
	var data sql.NullString
	if err := m.admin.QueryRow("SELECT data FROM " + qualifiedTable + " WHERE " + bkSQL(doc)).Scan(&data); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	return data.String
}

func (m *mssqlDatabase) SetDoc(doc, data string) error {
	_, err := m.admin.Exec("UPDATE "+qualifiedTable+" SET data = @d WHERE "+bkSQL(doc), sql.Named("d", data))
	return err
}

// RemoveDocs deletes the named bookkeeping rows, or all of them. Each named
// row is deleted by its exact key, a seek on since_changes_pk that locks
// that row alone: the conformance suite removes the position row while a
// write transaction holds the lease row, and a delete that scanned (as an
// IN list over OPENJSON does) would wait on the lease row's lock for ever.
func (m *mssqlDatabase) RemoveDocs(t *testing.T, docs ...string) {
	t.Helper()
	if len(docs) == 0 {
		exec(t, m.admin, "DELETE FROM "+qualifiedTable+" WHERE source_table = "+bookkeepingLit)
		return
	}
	for _, doc := range docs {
		exec(t, m.admin, "DELETE FROM "+qualifiedTable+" WHERE "+bkSQL(doc))
	}
}

func (m *mssqlDatabase) Backup(t *testing.T) (restore func()) {
	t.Helper()
	rows, err := m.admin.Query("SELECT doc_id, data FROM " + qualifiedTable + " WHERE source_table = " + bookkeepingLit)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		doc  []byte
		data sql.NullString
	}
	var saved []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.doc, &r.data); err != nil {
			t.Fatal(err)
		}
		saved = append(saved, r)
	}
	rows.Close()
	return func() {
		exec(t, m.admin, "DELETE FROM "+qualifiedTable+" WHERE source_table = "+bookkeepingLit)
		for _, r := range saved {
			if _, err := m.admin.Exec("INSERT INTO "+qualifiedTable+" (source_table, doc_id, scope, data) VALUES ("+bookkeepingLit+", @d, 0x, @data)",
				sql.Named("d", r.doc), sql.Named("data", r.data)); err != nil {
				t.Fatal(err)
			}
		}
	}
}
