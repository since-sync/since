package engine

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/version"
)

// abortDB is a one-table store whose transactions behave like MongoDB's: a
// write the database refuses aborts the whole transaction, so Apply stops
// at it with connector.WriteAbortedError and nothing of the batch stands
// (docs/design/mongodb.md 8.4). A name in refuse is refused.
type abortDB struct {
	mu      sync.Mutex
	rows    map[string]version.Row
	refuse  map[string]bool
	batches int // batches begun
	commits int // batches committed
	txs     int // per-change transactions begun
}

func newAbortDB(keys ...string) *abortDB {
	d := &abortDB{rows: map[string]version.Row{}, refuse: map[string]bool{}}
	for _, k := range keys {
		d.rows[k] = version.Row{"id": k, "tenant_id": int64(1), "name": "old"}
	}
	return d
}

func (d *abortDB) refusal() error {
	return &connector.ConstraintError{Constraint: "names_check", Detail: "refused", LogDetail: "refused"}
}

func (d *abortDB) row(table, key string) (connector.Row, bool) {
	v, ok := d.rows[key]
	if !ok {
		return connector.Row{}, false
	}
	return connector.Row{Table: table, Key: key, Values: v, Version: version.Of(v)}, true
}

func (d *abortDB) BeginBatch(ctx context.Context) (connector.Batch, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.batches++
	return &abortBatch{db: d, pending: map[string]version.Row{}}, nil
}

type abortBatch struct {
	db      *abortDB
	pending map[string]version.Row
	aborted bool
}

func (b *abortBatch) Lock(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	out := map[string]connector.Row{}
	for _, k := range keys {
		if r, ok := b.db.row(table, k); ok {
			out[k] = r
		}
	}
	return out, nil
}

func (b *abortBatch) Share(ctx context.Context, table string, keys []string) (map[string]connector.Row, error) {
	return b.Lock(ctx, table, keys)
}

func (b *abortBatch) Entries(ctx context.Context, table string, keys []string) (map[string]changes.Entry, error) {
	return map[string]changes.Entry{}, nil
}

func (b *abortBatch) Apply(ctx context.Context, writes []connector.Write) ([]connector.WriteResult, error) {
	if b.aborted {
		return nil, errors.New("the transaction was aborted")
	}
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	out := make([]connector.WriteResult, len(writes))
	for i, w := range writes {
		if name, _ := w.Values["name"].(string); b.db.refuse[name] {
			b.aborted, b.pending = true, nil
			return nil, &connector.WriteAbortedError{Index: i, Err: b.db.refusal()}
		}
		row := version.Row{}
		for k, v := range b.db.rows[w.Key] {
			row[k] = v
		}
		for k, v := range w.Values {
			row[k] = v
		}
		b.pending[w.Key] = row
		out[i].Row = connector.Row{Table: w.Table, Key: w.Key, Values: row, Version: version.Of(row)}
	}
	return out, nil
}

func (b *abortBatch) Commit(ctx context.Context) error {
	if b.aborted {
		return errors.New("the transaction was aborted")
	}
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	for k, v := range b.pending {
		b.db.rows[k] = v
	}
	b.db.commits++
	return nil
}

func (b *abortBatch) Rollback(ctx context.Context) error { return nil }

func (d *abortDB) Begin(ctx context.Context) (connector.Tx, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.txs++
	return &abortTx{db: d}, nil
}

type abortTx struct {
	db      *abortDB
	pending map[string]version.Row
}

func (t *abortTx) Get(ctx context.Context, table, key string) (connector.Row, bool, error) {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	r, ok := t.db.row(table, key)
	return r, ok, nil
}

func (t *abortTx) Share(ctx context.Context, table, key string) (connector.Row, bool, error) {
	return t.Get(ctx, table, key)
}

func (t *abortTx) EntryAny(ctx context.Context, table, key string) (changes.Entry, bool, error) {
	return changes.Entry{}, false, nil
}

func (t *abortTx) Insert(ctx context.Context, table string, values map[string]any) (connector.Row, error) {
	return connector.Row{}, errors.New("not used")
}

func (t *abortTx) Update(ctx context.Context, table, key string, set map[string]any) (connector.Row, error) {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	if name, _ := set["name"].(string); t.db.refuse[name] {
		return connector.Row{}, t.db.refusal()
	}
	row := version.Row{}
	for k, v := range t.db.rows[key] {
		row[k] = v
	}
	for k, v := range set {
		row[k] = v
	}
	t.pending = map[string]version.Row{key: row}
	return connector.Row{Table: table, Key: key, Values: row, Version: version.Of(row)}, nil
}

func (t *abortTx) Commit() error {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	for k, v := range t.pending {
		t.db.rows[k] = v
	}
	return nil
}

func (t *abortTx) Rollback() error { return nil }

func renamed(key, name string) PushChange {
	return PushChange{Table: "items", Key: map[string]any{"id": key},
		Values: map[string]any{"id": key, "tenant_id": int64(1), "name": name}, Version: "h:x"}
}

// A refused write aborts the whole transaction: the refused change is
// rejected with the database's reason and the push runs again without it,
// as a fresh transaction, so every other change lands (design 8.4).
func TestPushRefusalAbortsAndRerunsWithoutIt(t *testing.T) {
	db := newAbortDB("a", "b", "c")
	db.refuse["bad"] = true
	p, set := newFakePusher(t, &fakeDB{}, 4)
	p.writer = db
	res, err := p.Push(context.Background(), set, []PushChange{renamed("a", "one"), renamed("b", "bad"), renamed("c", "three")})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Status != Applied || res[2].Status != Applied {
		t.Errorf("the others: %+v, %+v", res[0], res[2])
	}
	if res[1].Status != Rejected || res[1].Reason != ReasonConstraint || res[1].Detail != "refused" {
		t.Errorf("the refused change: %+v", res[1])
	}
	if db.rows["a"]["name"] != "one" || db.rows["b"]["name"] != "old" || db.rows["c"]["name"] != "three" {
		t.Errorf("rows: %v", db.rows)
	}
	if db.batches != 2 || db.commits != 1 || db.txs != 0 {
		t.Errorf("batches %d, commits %d, per-change transactions %d; want 2, 1, 0", db.batches, db.commits, db.txs)
	}
	if res[0].Version != version.Of(db.rows["a"]) {
		t.Errorf("version %s, row %s", res[0].Version, version.Of(db.rows["a"]))
	}
}

// After a second abort in one push the remaining changes run one
// transaction each, in order, so each refusal costs only its own
// transaction.
func TestPushSecondAbortFallsBackToOneTransactionPerChange(t *testing.T) {
	db := newAbortDB("a", "b", "c", "d", "e")
	db.refuse["bad"] = true
	p, set := newFakePusher(t, &fakeDB{}, 4)
	p.writer = db
	res, err := p.Push(context.Background(), set, []PushChange{
		renamed("a", "bad"), renamed("b", "two"), renamed("c", "bad"), renamed("d", "bad"), renamed("e", "five")})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []Status{Rejected, Applied, Rejected, Rejected, Applied} {
		if res[i].Status != want {
			t.Errorf("change %d: %+v, want %s", i, res[i], want)
		}
		if want == Rejected && res[i].Reason != ReasonConstraint {
			t.Errorf("change %d: reason %q", i, res[i].Reason)
		}
	}
	if db.rows["b"]["name"] != "two" || db.rows["e"]["name"] != "five" || db.rows["a"]["name"] != "old" || db.rows["d"]["name"] != "old" {
		t.Errorf("rows: %v", db.rows)
	}
	// Two batches aborted, then the three changes not yet refused, one
	// transaction each.
	if db.batches != 2 || db.commits != 0 || db.txs != 3 {
		t.Errorf("batches %d, commits %d, per-change transactions %d; want 2, 0, 3", db.batches, db.commits, db.txs)
	}
}

// A push with no refusal is one transaction.
func TestPushWithoutRefusalIsOneTransaction(t *testing.T) {
	db := newAbortDB("a", "b")
	p, set := newFakePusher(t, &fakeDB{}, 4)
	p.writer = db
	if _, err := p.Push(context.Background(), set, []PushChange{renamed("a", "x"), renamed("b", "y")}); err != nil {
		t.Fatal(err)
	}
	if db.batches != 1 || db.commits != 1 || db.txs != 0 {
		t.Errorf("batches %d, commits %d, transactions %d", db.batches, db.commits, db.txs)
	}
}
