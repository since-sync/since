package sqlserver

// Package 0 of docs/design/sqlserver.md: the server behaviours the feed and
// the store rely on, each a test that stays in the suite (design 12). They
// need SINCE_TEST_MSSQL and skip without it. The measurements are logged
// (go test -v) as well as asserted.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// spikeTable creates dbo.spike with Change Tracking on it and returns the
// version Change Tracking is at.
func spikeTable(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	exec(t, db,
		"CREATE TABLE dbo.spike (id int NOT NULL PRIMARY KEY, v int NOT NULL DEFAULT 0)",
		"ALTER TABLE dbo.spike ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)")
	return currentVersion(t, db)
}

func currentVersion(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var v int64
	if err := db.QueryRow("SELECT CHANGE_TRACKING_CURRENT_VERSION()").Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// poll is one poll as the feed makes it (design 4.2): @to read in its own
// statement, then the change list since from read in a snapshot that
// starts after it, cut at @to. It returns @to and each changed key with
// its version.
func poll(ctx context.Context, db *sql.DB, from int64) (to int64, seen map[int]int64, err error) {
	if err := db.QueryRowContext(ctx, "SELECT CHANGE_TRACKING_CURRENT_VERSION()").Scan(&to); err != nil {
		return 0, nil, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSnapshot})
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "SELECT ct.id, ct.SYS_CHANGE_VERSION FROM CHANGETABLE(CHANGES dbo.spike, @from) AS ct WHERE ct.SYS_CHANGE_VERSION <= @to",
		sql.Named("from", from), sql.Named("to", to))
	if err != nil {
		return 0, nil, err
	}
	seen = map[int]int64{}
	for rows.Next() {
		var id int
		var v int64
		if err := rows.Scan(&id, &v); err != nil {
			rows.Close()
			return 0, nil, err
		}
		seen[id] = v
	}
	rows.Close()
	return to, seen, tx.Commit()
}

// How late, under concurrent writers, a commit at or below a
// CHANGE_TRACKING_CURRENT_VERSION() read becomes visible to a snapshot
// started afterwards (design 4.2 and 4.5). The one poll of overlap is the
// guarantee; this asserts that every late commit is visible to the next
// poll, and logs the margin.
func TestSpikeOverlapMargin(t *testing.T) {
	ctx := context.Background()
	_, db := tempDB(t)
	base := spikeTable(t, db)
	db.SetMaxOpenConns(32)

	const writers = 8
	var next atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := next.Add(1)
				if _, err := db.ExecContext(ctx, "INSERT INTO dbo.spike (id) VALUES (@id)", sql.Named("id", id)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}

	type result struct {
		to   int64
		at   time.Time
		seen map[int]int64
	}
	var polls []result
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		to, seen, err := poll(ctx, db, base)
		if err != nil {
			t.Fatal(err)
		}
		polls = append(polls, result{to, time.Now(), seen})
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	to, final, err := poll(ctx, db, base)
	if err != nil {
		t.Fatal(err)
	}
	polls = append(polls, result{to, time.Now(), final})
	if int64(len(final)) != next.Load() {
		t.Fatalf("the last poll saw %d of %d inserted rows", len(final), next.Load())
	}

	late, maxPolls := 0, 0
	var maxLate time.Duration
	for i, p := range polls[:len(polls)-1] {
		for id, v := range final {
			if v > p.to {
				continue
			}
			if _, ok := p.seen[id]; ok {
				continue
			}
			// A commit at or below @to the poll's snapshot did not see.
			late++
			j := i + 1
			for ; j < len(polls); j++ {
				if _, ok := polls[j].seen[id]; ok {
					break
				}
			}
			maxPolls = max(maxPolls, j-i)
			maxLate = max(maxLate, polls[j].at.Sub(p.at))
			if j-i > 1 {
				t.Errorf("row %d (version %d <= @to %d of poll %d) became visible only %d polls later; one poll of overlap does not cover it", id, v, p.to, i, j-i)
			}
		}
	}
	t.Logf("%d polls, %d rows by %d writers; %d late-visible commits, the latest seen %d poll(s) and %v after the poll that missed it",
		len(polls), len(final), writers, late, maxPolls, maxLate)
}

// One transaction's rows share one SYS_CHANGE_VERSION (design 4.3).
func TestSpikeOneVersionPerTransaction(t *testing.T) {
	ctx := context.Background()
	_, db := tempDB(t)
	base := spikeTable(t, db)
	exec(t, db, "BEGIN TRAN; INSERT INTO dbo.spike (id) VALUES (1), (2); INSERT INTO dbo.spike (id) VALUES (3); COMMIT;",
		"INSERT INTO dbo.spike (id) VALUES (4)")
	_, seen, err := poll(ctx, db, base)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 4 || seen[1] != seen[2] || seen[2] != seen[3] || seen[4] <= seen[3] {
		t.Errorf("versions = %v", seen)
	}
}

// A row updated more often than the gap between reading @to and the
// snapshot's first read can be postponed poll after poll (design 12.1).
// The test counts how often it happens under a tight update loop, and
// asserts that the row is reported once the loop stops.
func TestSpikeStarvation(t *testing.T) {
	ctx := context.Background()
	_, db := tempDB(t)
	exec(t, db, "CREATE TABLE dbo.spike (id int NOT NULL PRIMARY KEY, v int NOT NULL DEFAULT 0)", "INSERT INTO dbo.spike (id) VALUES (1)",
		"ALTER TABLE dbo.spike ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)")
	from := currentVersion(t, db)

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.ExecContext(ctx, "UPDATE dbo.spike SET v = v + 1 WHERE id = 1"); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	polls, postponed, run, longest := 0, 0, 0, 0
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); polls++ {
		to, seen, err := poll(ctx, db, from)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := seen[1]; ok {
			run = 0
		} else {
			// The row changed since from (it always has) but carries a
			// version above @to: postponed to the next poll.
			postponed++
			run++
			longest = max(longest, run)
		}
		_ = to
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	<-done
	if _, seen, err := poll(ctx, db, from); err != nil || seen[1] == 0 {
		t.Errorf("after the loop stopped the row was not reported: %v %v", seen, err)
	}
	t.Logf("%d polls under a tight update loop: the row was postponed in %d, at most %d in a row (since_feed_postponed_rows counts this)", polls, postponed, longest)
}

// TRUNCATE raises the table's minimum valid version (design 4.7).
func TestSpikeTruncateRaisesMinValid(t *testing.T) {
	_, db := tempDB(t)
	spikeTable(t, db)
	exec(t, db, "INSERT INTO dbo.spike (id) VALUES (1), (2)")
	minValid := func() int64 {
		var v int64
		if err := db.QueryRow("SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.spike'))").Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	before, cur := minValid(), currentVersion(t, db)
	exec(t, db, "TRUNCATE TABLE dbo.spike")
	if after := minValid(); after <= before || after < cur {
		t.Errorf("min valid version %d before TRUNCATE, %d after; current version was %d", before, after, cur)
	}
}

// varbinary holding UTF-8 orders as Go compares strings, byte by byte
// (design 2.2), on every version from 2016.
//
// One exception, measured here: SQL Server pads the shorter value with zero
// bytes before comparing, so 0x61 = 0x6100 and two texts that differ only in
// trailing NUL characters are equal as varbinary. The vector therefore holds
// a NUL only in the middle of a text, and the rule itself is pinned below.
func TestSpikeVarbinaryOrder(t *testing.T) {
	ctx := context.Background()
	_, db := tempDB(t)
	var trailingZeroEqual bool
	if err := db.QueryRowContext(ctx, "SELECT CAST(CASE WHEN @a = @b THEN 1 ELSE 0 END AS bit)",
		sql.Named("a", vb("a")), sql.Named("b", vb("a\x00"))).Scan(&trailingZeroEqual); err != nil {
		t.Fatal(err)
	}
	if !trailingZeroEqual {
		t.Error("expected 0x61 = 0x6100 (trailing zero bytes ignored in varbinary comparison); this server compares them as different")
	}
	exec(t, db, "CREATE TABLE dbo.ord (k varbinary(1000) NOT NULL PRIMARY KEY)")
	vector := []string{"", "a", "A", "b", "B", "a\x00b", "ab", "a b", "é", "é", "ÿ", "Ā", "퟿", "", "�",
		"\U00010000", "\U0001F600", "\U0010FFFF", "z", "Z", "0", "~", "~since", "*", "site_id:7", "site_id:7,tenant_id:42", "%25"}
	for _, s := range vector {
		if _, err := db.ExecContext(ctx, "INSERT INTO dbo.ord (k) VALUES (@k)", sql.Named("k", vb(s))); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT k FROM dbo.ord ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			t.Fatal(err)
		}
		got = append(got, string(b))
	}
	rows.Close()
	want := slices.Clone(vector)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("ORDER BY on varbinary gave\n%q\nGo byte order is\n%q", got, want)
	}
	var below int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dbo.ord WHERE k > @k", sql.Named("k", vb(""))).Scan(&below); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, s := range vector {
		if s > "" {
			n++
		}
	}
	if below != n {
		t.Errorf("k > U+E000 counts %d rows, Go counts %d", below, n)
	}
}

// The version goes backwards when the database is restored to an earlier
// point (design 4.8): BACKUP, more writes, RESTORE WITH REPLACE, and
// CHANGE_TRACKING_CURRENT_VERSION() is below what it was. The backup goes
// to SINCE_TEST_MSSQL_BACKUP_DIR on the server's file system (default
// /var/opt/mssql/data, the Linux image's data directory).
func TestSpikeVersionGoesBackwards(t *testing.T) {
	ctx := context.Background()
	name, db := tempDB(t)
	spikeTable(t, db)
	exec(t, db, "INSERT INTO dbo.spike (id) VALUES (1)")
	dir := os.Getenv("SINCE_TEST_MSSQL_BACKUP_DIR")
	if dir == "" {
		dir = "/var/opt/mssql/data"
	}
	file := path.Join(dir, name+".bak")
	master := openDB(t, dsn(t, testURL(t), "master", "since-test"))
	q := func(s string) string { return "N'" + s + "'" }
	exec(t, master, "BACKUP DATABASE "+quoteIdent(name)+" TO DISK = "+q(file)+" WITH INIT, COPY_ONLY")
	atBackup := currentVersion(t, db)
	for i := 2; i < 20; i++ {
		exec(t, db, fmt.Sprintf("INSERT INTO dbo.spike (id) VALUES (%d)", i))
	}
	before := currentVersion(t, db)
	if before <= atBackup {
		t.Fatalf("the version did not move: %d then %d", atBackup, before)
	}
	db.Close()
	exec(t, master,
		"ALTER DATABASE "+quoteIdent(name)+" SET SINGLE_USER WITH ROLLBACK IMMEDIATE",
		"RESTORE DATABASE "+quoteIdent(name)+" FROM DISK = "+q(file)+" WITH REPLACE",
		"ALTER DATABASE "+quoteIdent(name)+" SET MULTI_USER")
	after := currentVersion(t, openDB(t, dsn(t, testURL(t), name, "since-test")))
	if after >= before {
		t.Errorf("after the restore the version is %d, before it %d: it must go back", after, before)
	}
	t.Logf("version %d at the backup, %d before the restore, %d after it", atBackup, before, after)
	_ = ctx
}
