package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// sqlErr is a database error that carries a SQLSTATE, as the Postgres
// connector's errors do.
type sqlErr string

func (e sqlErr) Error() string    { return "database error " + string(e) }
func (e sqlErr) SQLState() string { return string(e) }

// fakeDB is a one-table store whose batches fail as scripted. Writes take
// effect only when a batch commits, as in a database.
type fakeDB struct {
	mu   sync.Mutex
	rows map[string]version.Row
	// failAt maps an attempt number (1-based) to the step that fails in it:
	// "lock", "apply" or "commit"; the error is failWith.
	failAt   map[int]string
	failWith error
	attempts int
	commits  int
	writes   int // writes handed to Apply by batches that committed
	// refuseInsert names the attempts in which Apply refuses every write
	// with a constraint error, as a primary key clash does; onRefuse runs
	// first, under no lock.
	refuseInsert map[int]bool
	onRefuse     func()
	// refuseOther makes that refusal something other than a duplicate key.
	refuseOther bool
	// hold, when set, blocks Lock until it is closed.
	hold    chan struct{}
	entered chan struct{}
}

type fakeBatch struct {
	db      *fakeDB
	attempt int
	pending map[string]version.Row
	nwrites int
}

func (d *fakeDB) BeginBatch(ctx context.Context) (connector.Batch, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.attempts++
	return &fakeBatch{db: d, attempt: d.attempts, pending: map[string]version.Row{}}, nil
}

func (d *fakeDB) Begin(ctx context.Context) (connector.Tx, error) {
	return nil, errors.New("not used")
}

func (b *fakeBatch) step(name string) error {
	if b.db.failAt[b.attempt] == name {
		return b.db.failWith
	}
	return nil
}

func (b *fakeBatch) Lock(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	if b.db.entered != nil {
		select {
		case b.db.entered <- struct{}{}:
		default:
		}
	}
	if b.db.hold != nil {
		<-b.db.hold
	}
	if err := b.step("lock"); err != nil {
		return nil, err
	}
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	out := map[string]connector.Row{}
	for _, k := range keys {
		if v, ok := b.db.rows[k]; ok {
			out[k] = connector.Row{Table: table, Key: k, Values: v, Version: version.Of(v)}
		}
	}
	return out, nil
}

func (b *fakeBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return map[string]connector.Row{}, nil
}

func (b *fakeBatch) Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	return map[string]changes.Entry{}, nil
}

func (b *fakeBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	if err := b.step("apply"); err != nil {
		return nil, err
	}
	out := make([]connector.WriteResult, len(writes))
	if b.db.refuseInsert[b.attempt] {
		if b.db.onRefuse != nil {
			b.db.onRefuse()
		}
		for i := range writes {
			out[i].Err = &connector.ConstraintError{Constraint: "items_pkey", Detail: "duplicate key", LogDetail: "SQLSTATE 23505 items_pkey", Unique: b.db.refuseOther == false}
		}
		return out, nil
	}
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	for i, w := range writes {
		row := version.Row{}
		for k, v := range b.db.rows[w.Key] {
			row[k] = v
		}
		for k, v := range w.Values {
			row[k] = v
		}
		b.pending[w.Key] = row
		b.nwrites++
		out[i].Row = connector.Row{Table: w.Table, Key: w.Key, Values: row, Version: version.Of(row)}
	}
	return out, nil
}

func (b *fakeBatch) Commit(ctx context.Context) error {
	if err := b.step("commit"); err != nil {
		return err
	}
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	for k, v := range b.pending {
		b.db.rows[k] = v
	}
	b.db.commits++
	b.db.writes += b.nwrites
	return nil
}

func (b *fakeBatch) Rollback(ctx context.Context) error { return nil }

func newFakePusher(t *testing.T, db *fakeDB, maxConcurrent int) (*Pusher, scope.Set) {
	t.Helper()
	cfg, err := config.Parse([]byte(`{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "push": { "maxConcurrent": `+itoa(maxConcurrent)+` },
  "tables": { "items": { "scopes": { "tenant_id": true }, "conflictResolution": "client" } }
}`), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]config.TableInfo{"items": {
		PrimaryKey: []string{"id"},
		Columns: map[string]config.Column{
			"id":        {Kind: config.KindString, Type: "text"},
			"tenant_id": {Kind: config.KindNumber, Type: "bigint"},
			"name":      {Kind: config.KindString, Type: "text"},
		},
	}}
	p := NewPusher(cfg, tables, db, nil)
	p.RetryDelay = func() time.Duration { return time.Millisecond }
	set, err := scope.Parse([]string{"tenant_id:1"})
	if err != nil {
		t.Fatal(err)
	}
	return p, set
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	s := ""
	for ; n > 0; n /= 10 {
		s = string(rune('0'+n%10)) + s
	}
	return s
}

func change(name string) PushChange {
	return PushChange{Table: "items", Key: map[string]any{"id": "a"},
		Values: map[string]any{"id": "a", "tenant_id": int64(1), "name": name}, Version: "h:x"}
}

func newFakeDB() *fakeDB {
	return &fakeDB{rows: map[string]version.Row{"a": {"id": "a", "tenant_id": int64(1), "name": "old"}}, failAt: map[int]string{}}
}

// A serialization failure or a deadlock, at any step, retries the push once
// as a fresh transaction; the row is written once.
func TestPushRetriesSerializationFailureOnce(t *testing.T) {
	for _, code := range []string{"40001", "40P01"} {
		for _, step := range []string{"lock", "apply", "commit"} {
			db := newFakeDB()
			db.failAt[1], db.failWith = step, sqlErr(code)
			p, set := newFakePusher(t, db, 4)
			res, err := p.Push(context.Background(), set, []PushChange{change("new")})
			if err != nil || len(res) != 1 || res[0].Status != Applied {
				t.Fatalf("%s at %s: %+v %v", code, step, res, err)
			}
			if db.attempts != 2 || db.commits != 1 || db.writes != 1 {
				t.Errorf("%s at %s: attempts %d commits %d writes %d, want 2, 1, 1", code, step, db.attempts, db.commits, db.writes)
			}
			if db.rows["a"]["name"] != "new" {
				t.Errorf("%s at %s: row = %v", code, step, db.rows["a"])
			}
		}
	}
}

// The retry decides from the live row again: when the failed attempt's
// competitor wrote the very values the push carries, the retry finds the row
// already there and writes nothing. Nothing is ever applied twice.
func TestPushRetryDecidesAgainstTheLiveRow(t *testing.T) {
	db := newFakeDB()
	db.failAt[1], db.failWith = "commit", sqlErr("40001")
	p, set := newFakePusher(t, db, 4)
	// The competitor commits between the attempts.
	orig := p.RetryDelay
	p.RetryDelay = func() time.Duration {
		db.mu.Lock()
		db.rows["a"] = version.Row{"id": "a", "tenant_id": int64(1), "name": "new"}
		db.mu.Unlock()
		return orig()
	}
	res, err := p.Push(context.Background(), set, []PushChange{change("new")})
	if err != nil || res[0].Status != Applied || len(res[0].Applied) != 0 {
		t.Fatalf("result = %+v %v", res, err)
	}
	if db.writes != 0 {
		t.Errorf("writes = %d, want 0: the retry must not write what is already there", db.writes)
	}
}

// A second failure answers contended, after exactly one retry.
func TestPushSecondSerializationFailureIsContended(t *testing.T) {
	db := newFakeDB()
	db.failAt[1], db.failAt[2], db.failWith = "commit", "commit", sqlErr("40P01")
	p, set := newFakePusher(t, db, 4)
	_, err := p.Push(context.Background(), set, []PushChange{change("new")})
	var ce *ContentionError
	if !errors.As(err, &ce) || ce.Detail != DetailContended {
		t.Fatalf("err = %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Error("contention must not be the source-unavailable error")
	}
	if db.attempts != 2 || db.commits != 0 {
		t.Errorf("attempts %d commits %d, want 2 and 0", db.attempts, db.commits)
	}
}

// A wait past a limit is locked, not retried.
func TestPushLockTimeoutIsLockedWithoutRetry(t *testing.T) {
	for _, code := range []string{"55P03", "57014", "25P04"} {
		db := newFakeDB()
		db.failAt[1], db.failWith = "lock", sqlErr(code)
		p, set := newFakePusher(t, db, 4)
		_, err := p.Push(context.Background(), set, []PushChange{change("new")})
		var ce *ContentionError
		if !errors.As(err, &ce) || ce.Detail != DetailLocked || errors.Is(err, ErrUnavailable) {
			t.Fatalf("%s: err = %v", code, err)
		}
		if db.attempts != 1 {
			t.Errorf("%s: attempts = %d, want 1", code, db.attempts)
		}
	}
	// A statement cancelled because the caller went away is not a lock wait.
	db := newFakeDB()
	db.failAt[1], db.failWith = "lock", sqlErr("57014")
	p, set := newFakePusher(t, db, 4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Push(ctx, set, []PushChange{change("new")})
	var ce *ContentionError
	if err == nil || errors.As(err, &ce) {
		t.Errorf("cancelled caller: err = %v", err)
	}
}

// Any other database failure is still unavailable, and not retried.
func TestPushOtherFailureIsUnavailable(t *testing.T) {
	db := newFakeDB()
	db.failAt[1], db.failWith = "commit", sqlErr("08006")
	p, set := newFakePusher(t, db, 4)
	_, err := p.Push(context.Background(), set, []PushChange{change("new")})
	var ce *ContentionError
	if !errors.Is(err, ErrUnavailable) || errors.As(err, &ce) || db.attempts != 1 {
		t.Fatalf("err = %v attempts %d", err, db.attempts)
	}
}

// Past push.maxConcurrent a push is answered busy at once; a slot freed
// takes the next push.
func TestPushBusyBeyondMaxConcurrent(t *testing.T) {
	db := newFakeDB()
	db.hold = make(chan struct{})
	db.entered = make(chan struct{}, 1)
	p, set := newFakePusher(t, db, 1)
	done := make(chan error, 1)
	go func() {
		_, err := p.Push(context.Background(), set, []PushChange{change("one")})
		done <- err
	}()
	<-db.entered
	start := time.Now()
	_, err := p.Push(context.Background(), set, []PushChange{change("two")})
	var ce *ContentionError
	if !errors.As(err, &ce) || ce.Detail != DetailBusy || errors.Is(err, ErrUnavailable) {
		t.Fatalf("second push: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("busy took %v; it must not queue", time.Since(start))
	}
	close(db.hold)
	if err := <-done; err != nil {
		t.Fatalf("first push: %v", err)
	}
	if _, err := p.Push(context.Background(), set, []PushChange{change("three")}); err != nil {
		t.Fatalf("after the slot freed: %v", err)
	}
}

// The same insert sent twice at the same moment (a device that reconnected
// and pushed twice): both transactions look for the row before either has
// saved it, and the second insert meets the primary key. That is not a
// refusal of the change. The push is decided once more, finds the row the
// first copy wrote, and answers as it would have one after the other.
func TestPushInsertThatLostARaceIsDecidedAgain(t *testing.T) {
	db := newFakeDB()
	delete(db.rows, "a") // the row is new: the change is an insert
	db.refuseInsert = map[int]bool{1: true}
	db.onRefuse = func() {
		db.mu.Lock()
		db.rows["a"] = version.Row{"id": "a", "tenant_id": int64(1), "name": "new"}
		db.mu.Unlock()
	}
	p, set := newFakePusher(t, db, 4)
	res, err := p.Push(context.Background(), set, []PushChange{insertOf("new")})
	if err != nil || res[0].Status != Applied || len(res[0].Applied) != 0 {
		t.Fatalf("result = %+v %v, want applied with nothing left to write", res, err)
	}
	if db.attempts != 2 || db.writes != 0 {
		t.Errorf("attempts %d writes %d, want 2 and 0", db.attempts, db.writes)
	}
}

// An insert the database refuses for a reason of its own is refused again
// by the second attempt, and that rejection stands: exactly one more try.
func TestPushInsertRefusedTwiceIsRejected(t *testing.T) {
	db := newFakeDB()
	delete(db.rows, "a")
	db.refuseInsert = map[int]bool{1: true, 2: true, 3: true}
	p, set := newFakePusher(t, db, 4)
	res, err := p.Push(context.Background(), set, []PushChange{insertOf("new")})
	if err != nil || res[0].Status != Rejected || res[0].Reason != ReasonConstraint {
		t.Fatalf("result = %+v %v, want rejected on the constraint", res, err)
	}
	if db.attempts != 2 || db.commits != 1 {
		t.Errorf("attempts %d commits %d, want 2 and 1", db.attempts, db.commits)
	}
}

// insertOf is change without a version: the device made the row.
func insertOf(name string) PushChange {
	c := change(name)
	c.Version = ""
	return c
}

// A refusal that is not a duplicate key (a check, a validator) would be the
// same on a second try: it is rejected at once.
func TestPushInsertRefusedForAnotherReasonIsNotTriedAgain(t *testing.T) {
	db := newFakeDB()
	delete(db.rows, "a")
	db.refuseInsert = map[int]bool{1: true}
	db.refuseOther = true
	p, set := newFakePusher(t, db, 4)
	res, err := p.Push(context.Background(), set, []PushChange{insertOf("new")})
	if err != nil || res[0].Status != Rejected || res[0].Reason != ReasonConstraint {
		t.Fatalf("result = %+v %v, want rejected on the constraint", res, err)
	}
	if db.attempts != 1 {
		t.Errorf("attempts %d, want 1", db.attempts)
	}
}
