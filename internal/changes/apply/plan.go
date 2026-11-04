package apply

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// planner works out, per document, the entry before and after the
// transaction. It reads since_changes, in one read transaction, and never
// writes.
type planner struct {
	a    *Applier
	at   time.Time
	read changes.Reader
	docs map[ref]*doc
	// order lists docs in the order they were added, for determinism.
	order []*doc
	// replay is true when an earlier attempt left positions beyond
	// applied_through (see detectReplay).
	replay bool
	// rewrite is Txn.Rewrite.
	rewrite bool
	// position and applied are the counter and applied_through when the
	// plan began.
	position, applied int64
	// truncated maps each table truncated in the transaction to the
	// index of its (last) TRUNCATE.
	truncated map[string]int
	// removed lets the deletes of tables outside the configuration
	// through (ApplyRemoved).
	removed bool
}

func (p *planner) add(d *doc) {
	p.docs[d.ref] = d
	p.order = append(p.order, d)
}

// collapse keeps the last change of each document. A TRUNCATE discards
// the table's earlier changes: they are gone with it. A primary key change
// becomes a delete of the old key and an upsert of the new one.
func (p *planner) collapse(list []Change) error {
	for i := range list {
		c := &list[i]
		if _, ok := p.a.cfg.Tables[c.Table]; !ok && !(p.removed && c.Op == Delete) {
			continue
		}
		switch c.Op {
		case Truncate:
			p.truncated[c.Table] = i
			for _, d := range p.order {
				if d.table == c.Table {
					delete(p.docs, d.ref)
				}
			}
			p.order = slices.DeleteFunc(p.order, func(d *doc) bool { return d.table == c.Table })
		case Delete:
			key := either(c.OldKey, c.Key)
			if key == "" {
				continue
			}
			p.own(ref{c.Table, key}, c, i)
		case Insert, Update:
			if c.Key == "" {
				continue
			}
			if c.OldKey != "" && c.OldKey != c.Key {
				p.own(ref{c.Table, c.OldKey}, &Change{Table: c.Table, Op: Delete, OldKey: c.OldKey}, i)
			}
			p.own(ref{c.Table, c.Key}, c, i)
		}
	}
	return nil
}

// either returns a when it is not empty, else b.
func either(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// own records c as the latest change of the document r. An update that
// lacks an unchanged large value borrows it from an earlier full image of
// the same document in this transaction: the value did not change.
func (p *planner) own(r ref, c *Change, i int) {
	d, ok := p.docs[r]
	if !ok {
		d = &doc{ref: r}
		p.add(d)
	} else {
		// The latest change decides both the content and the place
		// among rows of the same rank.
		p.order = slices.DeleteFunc(p.order, func(x *doc) bool { return x == d })
		p.order = append(p.order, d)
	}
	next := *c
	if next.Op == Update && next.Unknown && d.own != nil && d.own.Op != Delete {
		merged := maps.Clone(d.own.Values)
		if merged == nil {
			merged = map[string]any{}
		}
		maps.Copy(merged, next.Values)
		next.Values = merged
		next.Unknown = d.own.Unknown
	}
	d.own = &next
	d.seq = i
}

// plan fills orig and final for every document, adding the scopeFk
// children of parents that appear, disappear or move.
func (p *planner) plan(ctx context.Context) error {
	if err := p.detectReplay(ctx); err != nil {
		return err
	}
	if err := p.loadOrig(ctx, p.order); err != nil {
		return err
	}
	// Documents with their own scope first: children take their parent's
	// final scope.
	for _, d := range p.order {
		if _, _, fk := p.a.cfg.Tables[d.table].Fk(); !fk {
			p.finalOwn(d)
		}
	}
	if err := p.rescopeChildren(ctx); err != nil {
		return err
	}
	if err := p.finalChildren(ctx); err != nil {
		return err
	}
	return p.strandedChildren(ctx)
}

// detectReplay sets replay when positions were handed out beyond
// applied_through: an earlier attempt at this transaction committed some
// of its batches and failed. Its children may then sit half moved under a
// parent that already looks settled, so every changed parent's children
// are read, not only those of parents that move.
func (p *planner) detectReplay(ctx context.Context) error {
	var n [2]int64
	for i, doc := range []string{changes.DocPosition, changes.DocAppliedThrough} {
		data, ok, err := p.read.Get(ctx, doc)
		if err != nil {
			return err
		}
		var v struct {
			N int64 `json:"n"`
		}
		if ok {
			if err := json.Unmarshal(data, &v); err != nil {
				return fmt.Errorf("apply: bookkeeping row %s: %w", doc, err)
			}
		}
		n[i] = v.N
	}
	p.position, p.applied = n[0], n[1]
	p.replay = n[0] > n[1]
	return nil
}

// loadOrig reads the live entries of docs, by table, in chunks.
func (p *planner) loadOrig(ctx context.Context, docs []*doc) error {
	byTable := map[string][]*doc{}
	for _, d := range docs {
		byTable[d.table] = append(byTable[d.table], d)
	}
	for _, table := range sortedKeys(byTable) {
		list := byTable[table]
		ids := make([]string, len(list))
		for i, d := range list {
			ids[i] = d.doc
		}
		found, err := p.lookup(ctx, table, ids)
		if err != nil {
			return err
		}
		for _, d := range list {
			if e, ok := found[d.doc]; ok {
				d.orig = p.adjust(e)
			}
		}
	}
	return nil
}

// lookup reads live entries, one query per chunk of the batch size.
func (p *planner) lookup(ctx context.Context, table string, ids []string) (map[string]changes.Entry, error) {
	out := map[string]changes.Entry{}
	for len(ids) > 0 {
		n := min(len(ids), p.a.opts.BatchRows)
		found, err := p.read.Lookup(ctx, table, ids[:n])
		if err != nil {
			return nil, err
		}
		maps.Copy(out, found)
		ids = ids[n:]
	}
	return out, nil
}

// adjust is the entry as it stands once the transaction's TRUNCATEs have
// run: gone when its table was truncated, moved to no scope when its
// scopeFk parent's table was. Nil means no live entry.
func (p *planner) adjust(e changes.Entry) *changes.Entry {
	if _, ok := p.truncated[e.SourceTable]; ok {
		return nil
	}
	if _, parent, ok := p.a.cfg.Tables[e.SourceTable].Fk(); ok {
		if _, gone := p.truncated[parent]; gone && e.Parent != nil && e.Scope != changes.ScopeNone {
			e.Scope = changes.ScopeNone
			e.Edits++
		}
	}
	return &e
}

// finalOwn sets the final state of a document of a table with its own
// scope columns (or none: scopes false).
func (p *planner) finalOwn(d *doc) {
	c := d.own
	if c == nil || c.Op == Delete {
		d.final = state{}
		return
	}
	t := p.a.cfg.Tables[d.table]
	values := p.synced(t, c.Values)
	d.final = state{live: true, scope: p.scopeOf(t, c, values, d.orig)}
	p.setVersion(d, values)
}

// synced drops columns the table excludes, so the version is the one pull
// computes whatever the feeder passed.
func (p *planner) synced(t config.Table, values map[string]any) map[string]any {
	out := make(map[string]any, len(values))
	for k, v := range values {
		if !t.Excluded(k) {
			out[k] = v
		}
	}
	return out
}

func (p *planner) setVersion(d *doc, values map[string]any) {
	if d.own.Unknown {
		d.unknown = true
		d.final.version = nil
		return
	}
	v := version.Of(version.Row(values))
	d.final.version = &v
}

// scopeOf is the canonical scope key of a row of a table with its own
// scope: "*" for scopes false, "" when a scope column is NULL. A scope
// column the stream omitted (an unchanged large value) keeps the scope
// the entry had.
func (p *planner) scopeOf(t config.Table, c *Change, values map[string]any, orig *changes.Entry) string {
	if t.Unscoped {
		return changes.ScopeEveryone
	}
	if c.Unknown && orig != nil {
		for _, col := range t.ScopeColumns() {
			base, _, _ := config.SplitScope(col)
			if _, ok := values[base]; !ok {
				return orig.Scope
			}
		}
	}
	stamped, ok := scope.Stamp(t, scope.RowFrom(t, values))
	if !ok {
		return changes.ScopeNone
	}
	return changes.ScopeKey(stamped)
}

// moved reports whether a parent's children must follow it: it appeared,
// disappeared or changed scope.
func moved(d *doc) bool {
	if d.orig == nil {
		return d.final.live
	}
	return !d.final.live || d.final.scope != d.orig.Scope
}

// rescopeChildren adds, for every parent that moved, its live children
// the transaction does not change itself: they take the parent's final
// scope, or none when it is gone. The children are read in batches, one
// query per child table for a chunk of parents, on a first run and a
// replay alike: a replay reads the children of every changed parent, and
// one query per parent made a large replay slower than the run it
// replays.
func (p *planner) rescopeChildren(ctx context.Context) error {
	var parents []*doc
	byTable := map[string][]string{}
	for _, d := range p.order {
		if len(p.a.children[d.table]) == 0 || (!moved(d) && !p.replay) {
			continue
		}
		parents = append(parents, d)
		byTable[d.table] = append(byTable[d.table], d.doc)
	}
	found := map[ref][]changes.Entry{}
	for _, table := range sortedKeys(byTable) {
		keys := byTable[table]
		for _, kid := range p.a.children[table] {
			for rest := keys; len(rest) > 0; {
				n := min(len(rest), p.a.opts.BatchRows)
				list, err := p.read.Children(ctx, kid, rest[:n])
				if err != nil {
					return err
				}
				for _, e := range list {
					if e.Parent != nil {
						r := ref{table, *e.Parent}
						found[r] = append(found[r], e)
					}
				}
				rest = rest[n:]
			}
		}
	}
	for _, d := range parents {
		list := found[d.ref]
		to := changes.ScopeNone
		if d.final.live {
			to = d.final.scope
		}
		for _, e := range list {
			r := ref{e.SourceTable, e.DocID}
			if _, ok := p.docs[r]; ok {
				continue
			}
			adjusted := p.adjust(e)
			if adjusted == nil {
				continue
			}
			// A deleted entry here is a move an earlier attempt cut short:
			// its old-scope row committed, its live row did not. It has no
			// live entry, and it gets one now.
			orig := adjusted
			if e.Deleted {
				orig = nil
			}
			p.add(&doc{ref: r, orig: orig, seq: d.seq,
				final: state{live: true, scope: to, version: adjusted.Version, parent: adjusted.Parent}})
		}
	}
	return nil
}

// strandedChildren gives, on a replay, a live row back to every scopeFk
// child that the interrupted attempt moved half way (its old-scope row
// committed above applied_through, its live row did not) and that this
// transaction does not reach through a parent. A feed that merges source
// transactions (MongoDB) may replay a shorter merge than the attempt it
// replays: the parent that moved is then in a later transaction, which no
// longer counts as a replay once this one moves applied_through past the
// stranded positions, and the children would stay without a live entry.
// The child takes its parent's scope as it stands after this transaction,
// or none; the parent's own transaction moves it on as usual when it is
// applied. A child the attempt deleted itself is deleted again by its own
// transaction. A child of a table the transaction truncates stays gone.
// Stores that cannot read entries by position skip this.
func (p *planner) strandedChildren(ctx context.Context) error {
	rr, ok := p.read.(changes.RangeReader)
	if !p.replay || !ok {
		return nil
	}
	stranded := map[ref]changes.Entry{}
	for after := p.applied; after < p.position; {
		list, err := rr.EntriesAfter(ctx, after, p.position, p.a.opts.BatchRows)
		if err != nil {
			return err
		}
		if len(list) == 0 {
			break
		}
		for _, e := range list {
			after = max(after, e.Position)
			if !e.Deleted || e.Parent == nil {
				continue
			}
			if _, _, fk := p.a.cfg.Tables[e.SourceTable].Fk(); !fk {
				continue
			}
			// A table this transaction truncates is gone, and so are
			// the children the attempt deleted with it.
			if _, gone := p.truncated[e.SourceTable]; gone {
				continue
			}
			r := ref{e.SourceTable, e.DocID}
			if _, ok := p.docs[r]; ok {
				continue
			}
			if cur, ok := stranded[r]; !ok || e.Position > cur.Position {
				stranded[r] = e
			}
		}
	}
	if len(stranded) == 0 {
		return nil
	}
	byTable := map[string][]string{}
	for r := range stranded {
		byTable[r.table] = append(byTable[r.table], r.doc)
	}
	parents := map[string][]string{}
	for _, table := range sortedKeys(byTable) {
		ids := byTable[table]
		slices.Sort(ids)
		live, err := p.lookup(ctx, table, ids)
		if err != nil {
			return err
		}
		_, parent, _ := p.a.cfg.Tables[table].Fk()
		for _, id := range ids {
			r := ref{table, id}
			if _, ok := live[id]; ok {
				delete(stranded, r)
				continue
			}
			if _, ok := p.docs[ref{parent, *stranded[r].Parent}]; !ok {
				parents[parent] = append(parents[parent], *stranded[r].Parent)
			}
		}
	}
	found := map[ref]*changes.Entry{}
	for _, table := range sortedKeys(parents) {
		ids := slices.Compact(slices.Sorted(slices.Values(parents[table])))
		got, err := p.lookup(ctx, table, ids)
		if err != nil {
			return err
		}
		for id, e := range got {
			found[ref{table, id}] = p.adjust(e)
		}
	}
	refs := slices.SortedFunc(maps.Keys(stranded), func(a, b ref) int {
		if c := strings.Compare(a.table, b.table); c != 0 {
			return c
		}
		return strings.Compare(a.doc, b.doc)
	})
	seq := len(p.order)
	for _, r := range refs {
		e := stranded[r]
		_, parent, _ := p.a.cfg.Tables[r.table].Fk()
		to := changes.ScopeNone
		pr := ref{parent, *e.Parent}
		if pd, ok := p.docs[pr]; ok {
			if pd.final.live {
				to = pd.final.scope
			}
		} else if pe := found[pr]; pe != nil {
			to = pe.Scope
		}
		p.add(&doc{ref: r, seq: seq, final: state{live: true, scope: to, version: e.Version, parent: e.Parent}})
	}
	return nil
}

// finalChildren sets the final state of the scopeFk children the
// transaction changes itself: the parent's final scope, read from this
// transaction when it changes the parent, else from since_changes.
func (p *planner) finalChildren(ctx context.Context) error {
	type need struct {
		d   *doc
		key string
	}
	var pending []need
	lookups := map[string][]string{}
	for _, d := range p.order {
		col, parent, fk := p.a.cfg.Tables[d.table].Fk()
		if !fk || d.own == nil {
			continue
		}
		if d.own.Op == Delete {
			d.final = state{}
			continue
		}
		t := p.a.cfg.Tables[d.table]
		values := p.synced(t, d.own.Values)
		d.final = state{live: true, scope: changes.ScopeNone}
		p.setVersion(d, values)
		v, ok := values[col]
		if !ok && d.own.Unknown && d.orig != nil {
			// The key column was omitted as unchanged: keep the parent.
			if d.orig.Parent == nil {
				continue
			}
			key := *d.orig.Parent
			d.final.parent = &key
		} else {
			if v == nil {
				continue
			}
			key := p.a.opts.KeyText(v)
			d.final.parent = &key
		}
		key := *d.final.parent
		if pd, ok := p.docs[ref{parent, key}]; ok && pd.own != nil {
			if pd.final.live {
				d.final.scope = pd.final.scope
			}
			continue
		}
		pending = append(pending, need{d, key})
		lookups[parent] = append(lookups[parent], key)
	}
	found := map[ref]*changes.Entry{}
	for _, table := range sortedKeys(lookups) {
		ids := slices.Compact(slices.Sorted(slices.Values(lookups[table])))
		got, err := p.lookup(ctx, table, ids)
		if err != nil {
			return err
		}
		for id, e := range got {
			found[ref{table, id}] = p.adjust(e)
		}
	}
	for _, n := range pending {
		_, parent, _ := p.a.cfg.Tables[n.d.table].Fk()
		if e := found[ref{parent, n.key}]; e != nil {
			n.d.final.scope = e.Scope
		}
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// opKind is the kind of one planned write.
type opKind int

const (
	// opMark marks a live row deleted: a delete, or the old-scope row of
	// a move.
	opMark opKind = iota
	// opUpsert writes the live row.
	opUpsert
	// opTruncate marks every live row of a table deleted, in batches.
	opTruncate
	// opOrphan moves every live child of a truncated parent table to no
	// scope, in batches.
	opOrphan
)

// op is one planned write. Positions are assigned when it is written.
type op struct {
	kind  opKind
	entry changes.Entry // opMark: table, doc and scope; opUpsert: the row
	table string        // opTruncate, opOrphan
	rank  int
	depth int
	seq   int
}

// ops turns the plan into writes, in the order of design section 5.
func (p *planner) ops() []op {
	p.depths()
	var del, up []op
	for table, i := range p.truncated {
		del = append(del, op{kind: opTruncate, table: table, rank: p.a.ranks[table], seq: i})
		for _, child := range p.a.children[table] {
			del = append(del, op{kind: opOrphan, table: child, rank: p.a.ranks[child], seq: i})
		}
	}
	for _, d := range p.order {
		o, f := d.orig, d.final
		rank := p.a.ranks[d.table]
		base := op{rank: rank, depth: d.depth, seq: d.seq}
		if o != nil && (!f.live || f.scope != o.Scope) {
			m := base
			m.kind = opMark
			m.entry = changes.Entry{SourceTable: d.table, DocID: d.doc, Scope: o.Scope}
			del = append(del, m)
		}
		if !f.live {
			continue
		}
		if o != nil && f.scope == o.Scope && !d.unknown && samePtr(f.version, o.Version) && samePtr(f.parent, o.Parent) && !(p.rewrite && o.Position <= p.applied) {
			continue
		}
		edits := int64(1)
		if o != nil {
			edits = o.Edits + 1
		}
		u := base
		u.kind = opUpsert
		u.entry = changes.Entry{SourceTable: d.table, DocID: d.doc, Scope: f.scope, Version: f.version,
			Edits: edits, ChangedAt: p.at, Parent: f.parent}
		up = append(up, u)
	}
	// Deletes: children before parents, the bulk operations of a rank
	// before single rows (a row deleted after a TRUNCATE of its parent's
	// table must find its entry already moved), deeper rows first.
	slices.SortStableFunc(del, func(x, y op) int {
		if c := compare(y.rank, x.rank); c != 0 {
			return c
		}
		if c := compare(bulk(y), bulk(x)); c != 0 {
			return c
		}
		if c := compare(y.depth, x.depth); c != 0 {
			return c
		}
		return compare(x.seq, y.seq)
	})
	// Upserts: parents before children, shallower rows first.
	slices.SortStableFunc(up, func(x, y op) int {
		if c := compare(x.rank, y.rank); c != 0 {
			return c
		}
		if c := compare(x.depth, y.depth); c != 0 {
			return c
		}
		return compare(x.seq, y.seq)
	})
	return append(del, up...)
}

func bulk(o op) int {
	if o.kind == opTruncate || o.kind == opOrphan {
		return 1
	}
	return 0
}

func compare(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func samePtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// depths sets, in each self-referencing table, every changed row's depth
// below the rows of the same table this transaction also writes: a row
// whose parent is not in the transaction has depth 0.
func (p *planner) depths() {
	parentOf := map[ref]ref{}
	for _, d := range p.order {
		cols, ok := p.a.selfFk[d.table]
		if !ok || d.own == nil || d.own.Values == nil {
			continue
		}
		parts := make([]string, len(cols))
		complete := true
		for i, c := range cols {
			v, ok := d.own.Values[c]
			if !ok || v == nil {
				complete = false
				break
			}
			parts[i] = p.a.opts.KeyText(v)
		}
		if complete {
			parentOf[d.ref] = ref{d.table, connector.JoinKey(parts)}
		}
	}
	memo := map[ref]int{}
	var depth func(r ref, seen map[ref]bool) int
	depth = func(r ref, seen map[ref]bool) int {
		if v, ok := memo[r]; ok {
			return v
		}
		parent, ok := parentOf[r]
		if !ok || seen[r] {
			return 0
		}
		if pd, ok := p.docs[parent]; !ok || pd.own == nil {
			return 0
		}
		seen[r] = true
		v := depth(parent, seen) + 1
		memo[r] = v
		return v
	}
	for _, d := range p.order {
		if _, ok := parentOf[d.ref]; ok {
			d.depth = depth(d.ref, map[ref]bool{})
		}
	}
}
