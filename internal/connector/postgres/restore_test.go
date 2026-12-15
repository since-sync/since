package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// vouchAll checks Vouch for every cursor (generation id, position) in
// want, a map from "gen/pos" to the expected reason.
type cursorCase struct {
	gen  string
	pos  int64
	want string
}

func checkCursors(t *testing.T, s *Store, cluster string, cases []cursorCase) {
	t.Helper()
	for _, c := range cases {
		if got, err := s.Vouch(context.Background(), cluster, c.gen, c.pos); err != nil || got != c.want {
			t.Errorf("Vouch(generation %s, position %d) = %q %v, want %q", c.gen[:6], c.pos, got, err, c.want)
		}
	}
}

// skipIfDumpToolTooNew skips the test when pg_dump is a newer major version
// than the server: its dump can set parameters the older server does not
// know (for example transaction_timeout from version 17), so the restore
// would fail for a reason that is not in the product.
func skipIfDumpToolTooNew(t *testing.T, admin *sql.DB) {
	t.Helper()
	var num int
	if err := admin.QueryRow("SHOW server_version_num").Scan(&num); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("pg_dump", "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("pg_dump --version: %v\n%s", err, out)
	}
	m := regexp.MustCompile(`(\d+)(?:\.\d+)*`).FindStringSubmatch(string(out))
	if m == nil {
		t.Fatalf("cannot read the pg_dump version from %q", out)
	}
	client, _ := strconv.Atoi(m[1])
	if server := num / 10000; client > server {
		t.Skipf("pg_dump is version %d but the server is version %d: its dump may not restore on the older server; put the version %d client tools first on PATH", client, server, server)
	}
}

// dumpAndRestore copies the since schema of database from (data and
// grants) into a new database in the same cluster with pg_dump and psql,
// which is what a restore from a logical backup does, and returns how
// the test role reaches the copy.
func dumpAndRestore(t *testing.T, from *config.Database) *config.Database {
	t.Helper()
	base := testDB(t)
	maint := *base
	maint.Name = "postgres"
	admin := superDB(t, &maint)
	name := fmt.Sprintf("since_restored_%d", rand.Int63())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(name) + " WITH (FORCE)")
	})
	skipIfDumpToolTooNew(t, admin)
	file := filepath.Join(t.TempDir(), "since.sql")
	env := append(os.Environ(), "PGPASSWORD=postgres")
	port := strconv.Itoa(from.Port)
	dump := exec.Command("pg_dump", "-h", from.Host, "-p", port, "-U", "postgres", "-n", "since", "-f", file, from.Name)
	dump.Env = env
	if out, err := dump.CombinedOutput(); err != nil {
		t.Fatalf("pg_dump: %v\n%s", err, out)
	}
	restore := exec.Command("psql", "-h", from.Host, "-p", port, "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-q", "-f", file, name)
	restore.Env = env
	if out, err := restore.CombinedOutput(); err != nil {
		t.Fatalf("restore: %v\n%s", err, out)
	}
	d := *from
	d.Name = name
	return &d
}

// A point-in-time restore: a logical backup is taken while the writer is
// at position 100, the writer goes on to 200, and the database is restored
// from the backup into a new database of the same cluster (the same
// identity). Every cursor past the restore point answers restored, before
// and after a writer starts again and hands the same positions out with
// other contents; every cursor before it is untouched.
func TestRestorePointInTime(t *testing.T) {
	d, _ := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = time.Minute
	w := openChangeStore(t, d, ttl)

	g1 := mustAcquire(t, w, "w", ttl)
	writeMany(t, w, "w", 100)
	if ok, err := w.Renew(ctx, "w", ttl); err != nil || !ok {
		t.Fatal(ok, err)
	}
	cluster, _ := w.Identity(ctx)
	backup := dumpAndRestore(t, d) // the backup, restored at once: the state at position 100
	r := openChangeStore(t, backup, ttl)
	// The writer carries on in the original, and devices pull from it.
	writeMany(t, w, "w", 100)
	w.Renew(ctx, "w", ttl)
	if gens := generations(t, w); gens[0].End != 200 {
		t.Fatalf("end so far of the original = %d, want 200", gens[0].End)
	}
	// What the restored database recorded stops at the restore point.
	if gens := generations(t, r); len(gens) != 1 || gens[0].End != 100 {
		t.Fatalf("restored generations = %+v, want one ending at 100", gens)
	}
	if id, err := r.Identity(ctx); err != nil || id != cluster {
		t.Fatalf("the restored database has identity %q %v, want the cluster's %q", id, err, cluster)
	}

	// Before the writer is back: the restored counter alone refuses the
	// lost stretch.
	checkCursors(t, r, cluster, []cursorCase{
		{g1.GenerationID, 1, ""}, {g1.GenerationID, 40, ""}, {g1.GenerationID, 100, ""},
		{g1.GenerationID, 101, changes.ReasonRestored}, {g1.GenerationID, 150, changes.ReasonRestored}, {g1.GenerationID, 200, changes.ReasonRestored},
	})
	// The writer starts again (a new process, a new generation) and
	// writes past the lost positions.
	g2 := mustAcquire(t, r, "w", ttl)
	if g2.Generation != 2 || g2.GenerationID == g1.GenerationID {
		t.Fatalf("generation after the restore = %+v", g2)
	}
	for range 3 {
		writePositions(t, r, "w", 100)
		checkCursors(t, r, cluster, []cursorCase{
			{g1.GenerationID, 100, ""}, {g1.GenerationID, 101, changes.ReasonRestored}, {g1.GenerationID, 150, changes.ReasonRestored}, {g1.GenerationID, 200, changes.ReasonRestored},
			{g2.GenerationID, 101, ""}, {g2.GenerationID, 150, ""},
		})
	}
	// The original, untouched, still vouches for everything it handed out.
	checkCursors(t, w, cluster, []cursorCase{{g1.GenerationID, 150, ""}, {g1.GenerationID, 200, ""}, {g1.GenerationID, 201, changes.ReasonRestored}})
}

// A restore that loses nothing (a backup taken at the current position,
// as a standby that has everything is) answers no 409 for any cursor,
// before or after the writer starts again.
func TestRestoreLosingNothing(t *testing.T) {
	d, _ := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = time.Minute
	w := openChangeStore(t, d, ttl)
	g1 := mustAcquire(t, w, "w", ttl)
	writeMany(t, w, "w", 100)
	w.Release(ctx, "w")
	g2 := mustAcquire(t, w, "w", ttl)
	writeMany(t, w, "w", 100)
	w.Renew(ctx, "w", ttl)
	cluster, _ := w.Identity(ctx)

	r := openChangeStore(t, dumpAndRestore(t, d), ttl)
	all := []cursorCase{
		{g1.GenerationID, 1, ""}, {g1.GenerationID, 100, ""},
		{g2.GenerationID, 101, ""}, {g2.GenerationID, 150, ""}, {g2.GenerationID, 200, ""},
	}
	checkCursors(t, r, cluster, all)
	g3 := mustAcquire(t, r, "w", ttl)
	writePositions(t, r, "w", 50)
	checkCursors(t, r, cluster, append(all, cursorCase{g3.GenerationID, 201, ""}, cursorCase{g3.GenerationID, 250, ""}))
}

// A disk-snapshot restore, as the step 1 restore tests do it: the rows of
// the snapshot go back over the database, with the lease row as the
// snapshot caught it (live, held by the old writer). The old writer is
// fenced out when the restore lands under it; a different instance takes
// the lease once the restored one lapses, and its generation starts after
// the restored counter. Every cursor past the snapshot answers restored,
// none before it.
func TestRestoreDiskSnapshot(t *testing.T) {
	d, su := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = 2 * time.Second
	old := openChangeStore(t, d, ttl)

	g1 := mustAcquire(t, old, "old", ttl)
	writeMany(t, old, "old", 100)
	old.Renew(ctx, "old", ttl)
	// The snapshot: the whole table as it stands.
	if _, err := su.Exec(`CREATE TABLE public.snapshot AS SELECT * FROM since.since_changes`); err != nil {
		t.Fatal(err)
	}
	writeMany(t, old, "old", 150)
	old.Renew(ctx, "old", ttl)
	cluster, _ := old.Identity(ctx)
	checkCursors(t, old, cluster, []cursorCase{{g1.GenerationID, 200, ""}, {g1.GenerationID, 250, ""}})

	// The snapshot is restored over the running database.
	if _, err := su.Exec(`DELETE FROM since.since_changes; INSERT INTO since.since_changes SELECT * FROM public.snapshot`); err != nil {
		t.Fatal(err)
	}
	// The old writer's memory of what it committed refuses it before its
	// transaction does any work.
	if _, err := old.Begin(ctx, "old"); err == nil {
		t.Errorf("the old writer began a transaction on the restored database")
	}
	checkCursors(t, old, cluster, []cursorCase{
		{g1.GenerationID, 100, ""}, {g1.GenerationID, 101, changes.ReasonRestored}, {g1.GenerationID, 250, changes.ReasonRestored},
	})

	// Another instance, with no memory of the lost stretch, waits out the
	// restored lease and takes over.
	fresh := openChangeStore(t, d, ttl)
	deadline := time.Now().Add(10 * time.Second)
	var g2 changes.Lease
	for {
		lease, ok, err := fresh.Acquire(ctx, "fresh", ttl)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			g2 = lease
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the restored lease never lapsed")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if g2.Generation != 2 {
		t.Fatalf("generation after the restore = %d, want 2", g2.Generation)
	}
	for range 4 {
		writePositions(t, fresh, "fresh", 100)
		checkCursors(t, fresh, cluster, []cursorCase{
			{g1.GenerationID, 1, ""}, {g1.GenerationID, 100, ""},
			{g1.GenerationID, 101, changes.ReasonRestored}, {g1.GenerationID, 200, changes.ReasonRestored}, {g1.GenerationID, 250, changes.ReasonRestored},
			{g2.GenerationID, 101, ""}, {g2.GenerationID, 200, ""},
		})
	}
}

// A failover that loses nothing: the leader is cut off (no release), the
// standby takes the lease when it lapses and carries on from the exact
// counter. Cursors of the old and the new generation all stay valid.
func TestFailoverLosingNothing(t *testing.T) {
	d, _ := storeDatabase(t, true)
	ctx := context.Background()
	const ttl = time.Second
	a, b := openChangeStore(t, d, ttl), openChangeStore(t, d, ttl)
	ga := mustAcquire(t, a, "a", ttl)
	writeMany(t, a, "a", 100)
	cluster, _ := a.Identity(ctx)
	var gb changes.Lease
	deadline := time.Now().Add(10 * time.Second)
	for {
		lease, ok, err := b.Acquire(ctx, "b", ttl)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			gb = lease
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lease never lapsed")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if gb.Generation != 2 {
		t.Fatalf("standby's generation = %d", gb.Generation)
	}
	writeMany(t, b, "b", 100)
	for _, s := range []*Store{a, b} {
		checkCursors(t, s, cluster, []cursorCase{
			{ga.GenerationID, 1, ""}, {ga.GenerationID, 100, ""}, {gb.GenerationID, 101, ""}, {gb.GenerationID, 200, ""},
		})
	}
}

// latestGeneration is the newest generation recorded.
func latestGeneration(t *testing.T, s *Store) changes.Generation {
	t.Helper()
	gens := generations(t, s)
	if len(gens) == 0 {
		t.Fatal("no generation recorded")
	}
	return gens[len(gens)-1]
}

// matchesSource reports whether every row of shift_types has a live entry
// with the version a pull would send, and no live entry lacks its row:
// what a device that downloads everything again would end up with.
func (r *changesRun) matchesSource() bool {
	r.t.Helper()
	rows, err := r.su.Query(`SELECT id::text FROM shift_types`)
	if err != nil {
		r.t.Fatal(err)
	}
	var keys []string
	for rows.Next() {
		var k string
		rows.Scan(&k)
		keys = append(keys, k)
	}
	rows.Close()
	var live int
	r.su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = 'shift_types' AND NOT deleted`).Scan(&live)
	if live != len(keys) {
		return false
	}
	for _, k := range keys {
		e, ok := r.entry("shift_types", k)
		if !ok || e.version != r.readerVersion("shift_types", k) {
			return false
		}
	}
	return true
}

// A restore under the running server: since_changes goes back to a
// snapshot (bookkeeping and entries, the lease row live and still this
// server's) while the feed keeps running, after a device took a cursor
// past the snapshot. The store's counter guard (the highest position it
// committed, checked at every write, the feed position's included) trips
// on the next write, without a source write to trip over it: the lease is
// lost, the next session acquires a new generation after the counter as it
// now stands and rebuilds. The cursor past the snapshot then answers
// restored, one at the snapshot stays valid, and since_changes matches the
// source again. The lease renewal does not compare anything: this guard is
// the detector (design decision in the step 7 and 8 fix round).
func TestRestoreUnderRunningFeed(t *testing.T) {
	r := newChangesRunWith(t, `"batchRows": 5000, "leaseSeconds": 4, "leaseRenewSeconds": 1`)
	r.start()
	r.settle()
	ctx := context.Background()
	cluster, err := r.pg.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	g1 := latestGeneration(t, r.pg)
	r.exec(`CREATE TABLE public.snapshot AS SELECT * FROM since.since_changes`)
	atSnapshot, _ := r.counters()

	r.exec(`INSERT INTO shift_types VALUES (u(500), 42, 'After'), (u(501), 42, 'After too')`)
	r.exec(`UPDATE shift_types SET name = 'Renamed' WHERE id = u(1)`)
	r.waitFor("the writes after the snapshot", func() bool {
		e, ok := r.entry("shift_types", uid(1))
		_, ok2 := r.entry("shift_types", uid(501))
		return ok && ok2 && e.version == r.readerVersion("shift_types", uid(1))
	})
	past, _ := r.counters()
	checkCursors(t, r.pg, cluster, []cursorCase{{g1.ID, atSnapshot, ""}, {g1.ID, past, ""}})
	// Wait for a renewal to record the end so far past the snapshot, the
	// state the finding described; the guard must still catch the restore.
	r.waitFor("a renewal past the snapshot", func() bool { return latestGeneration(t, r.pg).End >= past })

	r.exec(`DELETE FROM since.since_changes; INSERT INTO since.since_changes SELECT * FROM public.snapshot`)
	r.waitFor("a new generation after the restore", func() bool {
		gens := generations(t, r.pg)
		return len(gens) == 2 && gens[1].ID != g1.ID
	})
	g2 := latestGeneration(t, r.pg)
	if g2.Start != atSnapshot+1 {
		t.Errorf("the new generation starts at %d, want %d (after the restored counter)", g2.Start, atSnapshot+1)
	}
	r.waitFor("the rebuild after the restore", func() bool {
		_, why, _ := r.feedState()
		return why == "" && r.matchesSource()
	})
	checkCursors(t, r.pg, cluster, []cursorCase{
		{g1.ID, 1, ""}, {g1.ID, atSnapshot, ""},
		{g1.ID, atSnapshot + 1, changes.ReasonRestored}, {g1.ID, past, changes.ReasonRestored},
	})
	// The feed carries on in the new generation.
	r.settle()
	now, _ := r.counters()
	checkCursors(t, r.pg, cluster, []cursorCase{{g2.ID, now, ""}, {g1.ID, past, changes.ReasonRestored}})
	if !r.matchesSource() {
		t.Error("since_changes does not match the source after the feed carried on")
	}
	r.checkInvariants()
}
