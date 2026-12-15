package engine

// Pull and check, served from since_changes (docs/design/since-changes.md,
// sections 7 and 8; docs/design/spec-wire.md). A page source picks which
// entries come next for the device's scope keys; the rows go out as they
// stand in the source, read in the same snapshot as the live entries.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/scope"
)

// Change is one row delivered by pull.
type Change struct {
	Table   string         `json:"table"`
	Key     map[string]any `json:"key"`
	Op      string         `json:"op"` // "upsert" or "delete"
	Version string         `json:"version,omitempty"`
	Row     Wire           `json:"row,omitempty"`
}

// PullResult is one page.
type PullResult struct {
	Cursor    string   `json:"cursor"`
	More      bool     `json:"more"`
	Bootstrap bool     `json:"bootstrap"`
	Changes   []Change `json:"changes"`
	// OpenGroup is true when the cursor ends inside a group: the next
	// entry in the device's scopes belongs to a source transaction the
	// device has already received part of. The device keeps such a page
	// out of its live tables until a page with OpenGroup false arrives
	// (protocol 3, spec-wire.md).
	OpenGroup bool `json:"openGroup"`
	// TotalPages is an estimate of how many pages the whole first sync
	// takes, on the first page of a first sync only (an empty cursor) and
	// only when it could be counted in time. TotalPagesCapped says it is a
	// lower bound: the count stopped at TotalPagesCap entries. Never a
	// completion signal: only More=false ends a pull.
	TotalPages       *int `json:"totalPages,omitempty"`
	TotalPagesCapped bool `json:"totalPagesCapped,omitempty"`
	// RetryAfter is set on a waiting page: the next rows depend on a
	// change still in flight, and the device pulls again with the same
	// cursor after this long. It travels as the Retry-After header.
	RetryAfter time.Duration `json:"-"`
}

// TotalPagesCap is the most entries the first-sync estimate counts; a var so
// a test can lower it. EstimateTimeout bounds the count's statement.
var (
	TotalPagesCap   = 1_000_000
	EstimateTimeout = 2 * time.Second
)

// estimatePages sets res.TotalPages for a first sync: live entries in the
// keys' scopes up to upTo, over limit, rounded up, at least 1. It runs last,
// in the pull's own snapshot and connection, and touches nothing the page
// holds; any failure leaves the field out.
func estimatePages(ctx context.Context, tx changes.ReadTx, keys []string, upTo int64, limit int, res *PullResult) {
	ec, ok := tx.(changes.EntryCounter)
	if !ok || limit < 1 {
		return
	}
	n, err := ec.CountLive(ctx, keys, upTo, TotalPagesCap, EstimateTimeout)
	if err != nil {
		return
	}
	if n > int64(TotalPagesCap) {
		n, res.TotalPagesCapped = int64(TotalPagesCap), true
	}
	pages := int(max((n+int64(limit)-1)/int64(limit), 1))
	res.TotalPages = &pages
}

// CursorError is a cursor Since cannot vouch for: the 409 answer. Reason
// is one of changes.ReasonPurged, ReasonRestored, ReasonScope and
// ReasonMalformed; Detail says what it means and names nothing secret.
type CursorError struct {
	Reason string
	Detail string
}

func (e *CursorError) Error() string { return "cursor " + e.Reason + ": " + e.Detail }

// cursorDetails are the details of the 409 answers, by reason.
var cursorDetails = map[string]string{
	changes.ReasonPurged:    "the cursor is older than the retention period; pull with no cursor",
	changes.ReasonRestored:  "the database was restored to an earlier point, or the cursor comes from another database; pull with no cursor",
	changes.ReasonScope:     "the token's scope differs from the one this cursor was issued for; pull with no cursor",
	changes.ReasonMalformed: "the cursor cannot be read (cursors issued before this protocol are not accepted); pull with no cursor",
}

func cursorError(reason string) *CursorError {
	return &CursorError{Reason: reason, Detail: cursorDetails[reason]}
}

// CursorRefusal is the 409 answer for reason, for a caller that refuses a
// cursor before pull sees it (a sealed cursor that does not open).
func CursorRefusal(reason string) *CursorError { return cursorError(reason) }

// ErrNotFed is a since_changes that no instance has fed yet: it has no
// generation, so no cursor could be vouched for.
var ErrNotFed = errors.New("since_changes has no generation yet: no instance has fed it")

// CheckSource is what a page source may answer besides pages, so check
// needs no query on the database: applied_through and the vouching of a
// cursor. A source that implements it must refuse a cursor only when the
// database would; Pull always vouches against the store.
type CheckSource interface {
	AppliedThrough(ctx context.Context) (int64, error)
	Vouch(ctx context.Context, identity, genID string, pos int64) (reason string, err error)
}

// Puller serves check and pull.
type Puller struct {
	cfg    *config.Config
	tables map[string]config.TableInfo
	reader connector.Reader
	store  changes.Store
	// pages selects entries; nil means since_changes itself, read in the
	// pull's own snapshot.
	pages changes.PageSource
	// MaxRows caps one page: the configuration's pull.maxRows, default 2000.
	MaxRows int
	// RetryAfter is the wait a waiting page asks for:
	// changes.retryAfterSeconds.
	RetryAfter time.Duration
	// refs lists, per table, the references its rows make to configured
	// tables (scopeFk and declared foreign keys).
	refs map[string][]refSpec
	// rules is the digest of the configuration's scope rules, part of
	// every cursor's fingerprint.
	rules string
	// keyCols caches the key columns of tables no longer configured, so
	// their deletes can name their keys.
	keyCols sync.Map // table -> []string (nil: unknown)
}

// KeyColumnSource is a store that can name the primary key columns of a
// table that is not configured (any more): the deletes of a removed
// table's rows carry their keys by column name. ok is false when the
// table does not exist.
type KeyColumnSource interface {
	KeyColumns(ctx context.Context, table string) (cols []string, ok bool, err error)
}

// refSpec is one reference a table's rows make: the target table and the
// referring columns, in the order of the target's primary key.
type refSpec struct {
	target string
	cols   []string
}

// NewPuller builds a Puller. store is the change table: pull reads its
// snapshot and vouches for cursors against it. pages selects the entries
// (the local journal, or the store's own page source); nil reads them
// from since_changes in the pull's snapshot.
func NewPuller(cfg *config.Config, tables map[string]config.TableInfo, r connector.Reader, store changes.Store, pages changes.PageSource) *Puller {
	retry := cfg.Changes.RetryAfter()
	if retry <= 0 {
		retry = time.Duration(config.DefaultRetryAfterSeconds) * time.Second
	}
	return &Puller{cfg: cfg, tables: tables, reader: r, store: store, pages: pages,
		MaxRows: cfg.Pull.MaxRowsOr(), RetryAfter: retry, refs: referenceSpecs(cfg, tables), rules: scopeRules(cfg)}
}

// scopeRules is the digest of what the scopes mean: each table's rule
// (its scope columns, or its scopeFk column and its parent's rule), with
// no table named, so the set of tables does not enter it
// (changes.ScopeRules). An unscoped table's rule, and that of a scopeFk
// child of one, is left out: their rows are in the scope "*", which is in
// every device's key set whatever is configured, so adding or removing a
// scopes:false table never changes a fingerprint.
func scopeRules(cfg *config.Config) string {
	own := func(t config.Table) string {
		if t.Unscoped {
			return changes.ScopeEveryone
		}
		return "s:" + strings.Join(t.ScopeColumns(), ",")
	}
	var rules []string
	for _, t := range cfg.Tables {
		if col, parent, ok := t.Fk(); ok {
			if r := own(cfg.Tables[parent]); r != changes.ScopeEveryone {
				rules = append(rules, "fk:"+col+">"+r)
			}
			continue
		}
		if r := own(t); r != changes.ScopeEveryone {
			rules = append(rules, r)
		}
	}
	return changes.ScopeRules(rules)
}

// Fingerprint is the scope fingerprint of a token's scope: its claims and
// the configuration's scope rules (changes.ScopeFingerprint).
func (p *Puller) Fingerprint(set scope.Set) string {
	claims := make([]string, 0, len(set))
	for dim, v := range set {
		claims = append(claims, changes.ScopeKey([]string{dim + ":" + v}))
	}
	return changes.ScopeFingerprint(claims, p.rules)
}

// referenceSpecs lists the references of every configured table to
// configured tables. A declared foreign key counts only when it targets
// the target's primary key (rows are fetched by key); scopeFk targets it
// by definition.
func referenceSpecs(cfg *config.Config, tables map[string]config.TableInfo) map[string][]refSpec {
	out := map[string][]refSpec{}
	for name, t := range cfg.Tables {
		seen := map[string]bool{}
		add := func(s refSpec) {
			k := s.target + "\x00" + strings.Join(s.cols, "\x00")
			if !seen[k] {
				seen[k] = true
				out[name] = append(out[name], s)
			}
		}
		if col, parent, ok := t.Fk(); ok {
			add(refSpec{target: parent, cols: []string{col}})
		}
		for _, fk := range tables[name].ForeignKeys {
			if _, ok := cfg.Tables[fk.TargetTable]; !ok || len(fk.Columns) != len(fk.TargetColumns) {
				continue
			}
			pk := tables[fk.TargetTable].PrimaryKey
			if len(pk) == 0 || len(pk) != len(fk.TargetColumns) {
				continue
			}
			cols := make([]string, len(pk))
			ok := true
			for i, pkc := range pk {
				j := indexOf(fk.TargetColumns, pkc)
				if j < 0 {
					ok = false
					break
				}
				cols[i] = fk.Columns[j]
			}
			if ok {
				add(refSpec{target: fk.TargetTable, cols: cols})
			}
		}
	}
	return out
}

func indexOf(s []string, v string) int {
	for i, x := range s {
		if x == v {
			return i
		}
	}
	return -1
}

// ScopeKeys returns the scope keys a token's scope can read, sorted: for
// every table, the key its rows (or its scopeFk parent's rows) carry when
// they are in that scope, and always "*", the scope of unscoped tables,
// whether one is configured now or not (a removed one's deletes and an
// added one's rows reach every device on the cursor it holds).
func (p *Puller) ScopeKeys(set scope.Set) []string {
	seen := map[string]bool{changes.ScopeEveryone: true}
	for _, name := range p.cfg.TableNames() {
		t := p.cfg.Tables[name]
		if _, parent, ok := t.Fk(); ok {
			t = p.cfg.Tables[parent]
		}
		if t.Unscoped {
			continue
		}
		cols, vals, ok := scope.Filter(t, set)
		if !ok {
			continue
		}
		entries := make([]string, len(cols))
		for i := range cols {
			entries[i] = cols[i] + ":" + vals[i]
		}
		seen[changes.ScopeKey(entries)] = true
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// readCursor decodes a cursor and vouches for it: malformed, then scope,
// then what the voucher says (purged or restored). A first sync's cursor
// (FirstSync set) is not purged by a purge horizon at or below its A0:
// the deleted entries a purge removes there are ones a first sync skips.
// That holds only while its generation is recorded.
func (p *Puller) readCursor(ctx context.Context, v CheckSource, cursor, fingerprint string) (changes.Cursor, error) {
	c, err := changes.DecodeCursor(cursor)
	if err != nil {
		return changes.Cursor{}, cursorError(changes.ReasonMalformed)
	}
	if c.Fingerprint != fingerprint {
		return changes.Cursor{}, cursorError(changes.ReasonScope)
	}
	reason, err := v.Vouch(ctx, c.Identity, c.Generation, c.Pos)
	if err != nil {
		return changes.Cursor{}, err
	}
	if reason == changes.ReasonPurged && c.FirstSync > 0 {
		horizon, err := p.store.PurgeHorizon(ctx)
		if err != nil {
			return changes.Cursor{}, err
		}
		// A0 excuses only the entries the horizon removed. A cursor whose
		// generation row was purged was vouched for by nothing, so it
		// stays purged.
		if horizon <= c.FirstSync {
			gens, err := p.store.Generations(ctx)
			if err != nil {
				return changes.Cursor{}, err
			}
			if slices.ContainsFunc(gens, func(g changes.Generation) bool { return g.ID == c.Generation }) {
				reason = ""
			}
		}
	}
	if reason != "" {
		return changes.Cursor{}, cursorError(reason)
	}
	return c, nil
}

// Check reports whether anything lies after the cursor for the token's
// scope. An empty cursor always has changes: the device has nothing yet.
// The cursor comes back unchanged.
func (p *Puller) Check(ctx context.Context, set scope.Set, cursor string) (bool, string, error) {
	if cursor == "" {
		return true, cursor, nil
	}
	keys := p.ScopeKeys(set)
	var v CheckSource = p.store
	if cs, ok := p.pages.(CheckSource); ok {
		v = cs
	}
	c, err := p.readCursor(ctx, v, cursor, p.Fingerprint(set))
	if err != nil {
		return false, "", err
	}
	upTo, err := v.AppliedThrough(ctx)
	if err != nil {
		return false, "", err
	}
	src := p.pages
	if src == nil {
		if ps, ok := p.store.(changes.PageSource); ok {
			src = ps
		} else {
			tx, err := p.store.BeginRead(ctx)
			if err != nil {
				return false, "", err
			}
			defer tx.Rollback(context.WithoutCancel(ctx))
			if src, ok = tx.(changes.PageSource); !ok {
				return false, "", errors.New("the change store has no page source")
			}
		}
	}
	has, err := src.HasChanges(ctx, keys, c.Place(), upTo)
	if err != nil {
		return false, "", err
	}
	return has, cursor, nil
}

// Pull returns the next page after the cursor for the token's scope. An
// empty cursor starts a first sync.
func (p *Puller) Pull(ctx context.Context, set scope.Set, cursor string, limit int) (*PullResult, error) {
	return p.pull(ctx, p.ScopeKeys(set), p.Fingerprint(set), cursor, limit)
}

// pull answers one page. A snapshot the database stopped holding while the
// page was read (changes.ErrSnapshotTooOld: the pull ran past MongoDB's
// snapshot history window) is answered as a waiting page: nothing, the
// same cursor, more. Its openGroup is true for any cursor but the empty
// one, so a device holding part of a group keeps it staged until a page
// read in full says the group is closed.
func (p *Puller) pull(ctx context.Context, keys []string, fingerprint, cursor string, limit int) (*PullResult, error) {
	res, err := p.page(ctx, keys, fingerprint, cursor, limit)
	if errors.Is(err, changes.ErrSnapshotTooOld) {
		return &PullResult{Cursor: cursor, More: true, Changes: []Change{}, RetryAfter: p.RetryAfter, OpenGroup: cursor != ""}, nil
	}
	return res, err
}

func (p *Puller) page(ctx context.Context, keys []string, fingerprint, cursor string, limit int) (*PullResult, error) {
	if limit <= 0 || limit > p.MaxRows {
		limit = p.MaxRows
	}
	first := cursor == ""
	var cur changes.Cursor
	if !first {
		c, err := p.readCursor(ctx, p.store, cursor, fingerprint)
		if err != nil {
			return nil, err
		}
		cur = c
	}

	// One snapshot for everything below: applied_through, the entries,
	// the live entries and the rows. applied_through as this snapshot has
	// it is upTo for every page source: the local copy answers only when
	// it holds every entry up to it, and the database otherwise.
	tx, err := p.store.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	ctx = changes.WithReadTx(ctx, tx)
	upTo, ok, err := counterRow(ctx, tx, changes.DocAppliedThrough)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, changes.ErrNotSetUp
	}
	setupEnd, setupDone, err := counterRow(ctx, tx, changes.DocSetupEnd)
	if err != nil {
		return nil, err
	}
	after := cur.Place()
	// A0: a first sync skips the deleted entries up to applied_through as
	// its first page found it. The device never held those rows.
	a0 := cur.FirstSync
	if first {
		a0 = upTo
	}
	src := p.pages
	if src == nil {
		var ok bool
		if src, ok = tx.(changes.PageSource); !ok {
			return nil, errors.New("the change store has no page source")
		}
	}
	// One entry past the limit is read as a peek: it tells whether the
	// page ends inside a group without another query.
	entries, _, err := selectPage(ctx, src, keys, after, upTo, a0, limit+1)
	if err != nil {
		return nil, err
	}
	var peek *changes.Entry
	if len(entries) > limit {
		peek = &entries[limit]
		entries = entries[:limit]
	}
	full := len(entries) >= limit

	b := newBuilder(p, tx, keys, after, upTo)
	page, err := b.build(ctx, entries, limit)
	if err != nil {
		return nil, err
	}
	res := &PullResult{Changes: page.changes}
	place := after
	// The cursor never passes an entry that went without its operation
	// because its change is in flight: it stops just before the earliest
	// such entry, so the next pull reads it again. Stopped where it
	// started, the page waits.
	held := page.held >= 0
	if held && page.held == 0 {
		page.waiting = true
	}
	if page.waiting {
		res.Changes = []Change{}
		res.Cursor, res.More, res.RetryAfter = cursor, true, p.RetryAfter
		res.Bootstrap = !setupDone || place.Pos < setupEnd
		res.OpenGroup = openGroup(place, entries, peek)
		return res, nil
	}
	place = changes.Through(upTo)
	switch {
	case page.early:
		place = page.end
	case full:
		place = entries[len(entries)-1].At()
	}
	if held {
		if before := entries[page.held-1].At(); changes.ComparePositions(before, place) < 0 {
			place = before
		}
	}
	if changes.ComparePositions(place, after) < 0 {
		place = after
	}
	res.More = page.early || full || held
	res.OpenGroup = openGroup(place, entries, peek)
	res.Bootstrap = !setupDone || place.Pos < setupEnd

	next := changes.Cursor{Identity: cur.Identity, Generation: cur.Generation, Fingerprint: fingerprint,
		Pos: place.Pos, Scope: place.Scope, DocID: place.DocID}
	if a0 > 0 && changes.ComparePositions(place, changes.Through(a0)) < 0 {
		next.FirstSync = a0
	}
	if first {
		if next.Identity, err = p.store.Identity(ctx); err != nil {
			return nil, err
		}
	}
	if first || place.Pos != cur.Pos {
		if next.Generation, err = p.generationOf(ctx, place.Pos); err != nil {
			return nil, err
		}
	}
	res.Cursor = changes.EncodeCursor(next)
	if first {
		estimatePages(ctx, tx, keys, upTo, limit, res)
	}
	return res, nil
}

// openGroup reports whether place lies inside a group: one source
// transaction's entries in the device's scopes. A source transaction's
// positions are one contiguous range starting at its Txn, so place is
// inside the group of the next entry after it exactly when that entry's
// transaction started at or before place. The next entry is one of the
// page's own entries or the peek read past the limit; when there is none,
// place is applied_through and every transaction up to it is whole. An
// entry written before transactions were recorded (Txn 0) closes.
func openGroup(place changes.Position, entries []changes.Entry, peek *changes.Entry) bool {
	var next *changes.Entry
	for i := range entries {
		if changes.ComparePositions(entries[i].At(), place) > 0 {
			next = &entries[i]
			break
		}
	}
	if next == nil {
		next = peek
	}
	return next != nil && next.Txn > 0 && next.Txn <= place.Pos
}

// selectPage selects the next entries after `after`, up to upTo, at most
// limit. Deleted entries at or below a0 are left out (a first sync's
// device never held them); those after it are included. full reports that
// the selection stopped at limit, so more entries may follow its last.
//
// upTo is passed to every call as it stands, so the local copy answers
// only when it holds every entry up to it. Below a0 the source is asked
// for live entries only; what it returns past a0 is dropped and asked for
// again with the deleted ones.
func selectPage(ctx context.Context, src changes.PageSource, keys []string, after changes.Position, upTo, a0 int64, limit int) ([]changes.Entry, bool, error) {
	if a0 <= 0 || changes.ComparePositions(after, changes.Through(a0)) >= 0 {
		entries, err := src.Page(ctx, keys, after, upTo, limit, false)
		return entries, len(entries) >= limit, err
	}
	live, err := src.Page(ctx, keys, after, upTo, limit, true)
	if err != nil {
		return nil, false, err
	}
	below := live
	for i, e := range live {
		if e.Position > a0 {
			below = live[:i]
			break
		}
	}
	if len(below) == len(live) && len(live) >= limit {
		return live, true, nil
	}
	if len(below) == len(live) && len(live) < limit && upTo <= a0 {
		return live, false, nil
	}
	rest, err := src.Page(ctx, keys, changes.Through(a0), upTo, limit-len(below), false)
	if err != nil {
		return nil, false, err
	}
	return append(below, rest...), len(rest) >= limit-len(below), nil
}

// counterRow reads the {"n": int} value of a bookkeeping row in the
// snapshot; ok is false when the row does not exist.
func counterRow(ctx context.Context, tx changes.Reader, doc string) (int64, bool, error) {
	data, ok, err := tx.Get(ctx, doc)
	if err != nil || !ok {
		return 0, false, err
	}
	var v struct {
		N *int64 `json:"n"`
	}
	if err := json.Unmarshal(data, &v); err != nil || v.N == nil {
		return 0, false, fmt.Errorf("since_changes bookkeeping row %s has no n", doc)
	}
	return *v.N, true, nil
}

// generationOf returns the id of the generation position pos belongs to:
// the newest one starting at or before it, or the oldest kept one for a
// position before every start (0, or a purged prefix). The list is read
// after applied_through, so a generation it misses starts after every
// position this pull can hand out.
func (p *Puller) generationOf(ctx context.Context, pos int64) (string, error) {
	gens, err := p.store.Generations(ctx)
	if err != nil {
		return "", err
	}
	if len(gens) == 0 {
		return "", ErrNotFed
	}
	sort.Slice(gens, func(a, b int) bool { return gens[a].Number < gens[b].Number })
	id := gens[0].ID
	for _, g := range gens {
		if g.Start <= pos {
			id = g.ID
		}
	}
	return id, nil
}

// docKey names one document: a table and its key.
type docKey struct{ table, key string }

// pageDoc is a document with entries in the page.
type pageDoc struct {
	dk docKey
	// idx are the indexes of its entries in the page, in order.
	idx []int
	// upsert: its row exists and is in one of the device's scopes now.
	upsert bool
	// skip: it goes without an operation (its change is on its way).
	skip bool
	// removed: its table is no longer configured; only its deleted
	// entries are here, and they go out as deletes.
	removed bool
}

// builder turns one page of entries into changes (design section 8,
// steps 3 to 6). Everything it reads goes through the pull's snapshot.
type builder struct {
	p     *Puller
	tx    changes.ReadTx
	keys  map[string]bool
	after changes.Position
	// upTo is applied_through in the pull's snapshot.
	upTo int64

	// rows holds every row read, nil for a key read and not found.
	rows map[docKey]*connector.Row
	// live holds every live entry looked up, nil when there is none.
	live map[docKey]*changes.Entry
	// scopes is the live scope of each row read: its own scope key, or
	// its scopeFk parent's.
	scopes map[docKey]string

	blockedMemo map[docKey]bool
	visiting    map[docKey]bool
}

func newBuilder(p *Puller, tx changes.ReadTx, keys []string, after changes.Position, upTo int64) *builder {
	b := &builder{p: p, tx: tx, keys: map[string]bool{}, after: after, upTo: upTo,
		rows: map[docKey]*connector.Row{}, live: map[docKey]*changes.Entry{}, scopes: map[docKey]string{},
		blockedMemo: map[docKey]bool{}, visiting: map[docKey]bool{}}
	for _, k := range keys {
		if k != changes.ScopeNone {
			b.keys[k] = true
		}
	}
	return b
}

// built is a page's outcome.
type built struct {
	changes []Change
	// waiting: the first row depends on a change in flight; nothing can
	// be sent and the cursor stays.
	waiting bool
	// early: the page ends before its last entry, at end.
	early bool
	end   changes.Position
	// held is the index of the earliest entry, before the page's end, of a
	// document that went without its operation because its change is in
	// flight (skipped); -1 when there is none. The cursor stops before it.
	held int
}

func (b *builder) build(ctx context.Context, entries []changes.Entry, limit int) (built, error) {
	var docs []*pageDoc
	byKey := map[docKey]*pageDoc{}
	for i, e := range entries {
		_, configured := b.p.cfg.Tables[e.SourceTable]
		if !configured && !e.Deleted {
			// A live entry of a table no longer configured: the device
			// has no use for it. Its deletes still go out, so a device
			// that holds the table drops the rows.
			continue
		}
		dk := docKey{e.SourceTable, e.DocID}
		d := byKey[dk]
		if d == nil {
			d = &pageDoc{dk: dk, removed: !configured}
			byKey[dk] = d
			docs = append(docs, d)
		}
		d.idx = append(d.idx, i)
	}
	want := make([]docKey, 0, len(docs))
	for _, d := range docs {
		if !d.removed {
			want = append(want, d.dk)
		}
	}
	if err := b.load(ctx, want); err != nil {
		return built{}, err
	}

	// The selected entries against the live ones in the snapshot (only a
	// live entry can disagree; a deleted one is never written again).
	// A live entry past upTo means the document changed again in a source
	// transaction not applied in full yet: skip it, its new entry brings
	// it to a later page. A live entry older than the selected one means
	// the selection is ahead of the snapshot: the page ends before it.
	cut := len(entries)
	var queue []docKey
	for _, d := range docs {
		if d.removed {
			continue
		}
		l := b.live[d.dk]
		hasLive := false
		for _, i := range d.idx {
			e := entries[i]
			if e.Deleted {
				continue
			}
			hasLive = true
			switch {
			case l != nil && l.Position > b.upTo:
				d.skip = true
			case l != nil && l.Position < e.Position:
				cut = min(cut, i)
			}
		}
		if d.skip {
			continue
		}
		d.upsert = b.visible(d.dk)
		if d.upsert && (l == nil || l.Scope != b.scopes[d.dk]) {
			// The row stands in one of the device's scopes, but
			// since_changes does not record it there yet: its change is in
			// flight. Sent now, the device would hold a row whose entry is
			// elsewhere, and if that change never lands as it stands (a
			// lost slot, a rebuild after the row changed again) nothing
			// would ever take it back. It goes without an operation, and
			// the cursor stops before it until its entry catches up.
			d.upsert, d.skip = false, true
			continue
		}
		if !d.upsert && hasLive {
			// Its entry says the device may hold it, and the row is gone
			// or out of the device's scopes: that change is on its way and
			// its own entry brings the delete. Until then the device keeps
			// the row, so nothing that refers to it breaks.
			d.skip = true
		}
		if d.upsert {
			queue = append(queue, d.dk)
		}
	}
	if err := b.loadReferences(ctx, queue); err != nil {
		return built{}, err
	}

	// The page ends before the first row that depends on a change in
	// flight. A row whose own change is on its way too (its live entry
	// disagrees with it) is skipped instead: that change brings it to a
	// later page, together with what it depends on, and until then the
	// device keeps the version it has, which depends on nothing new.
	for _, d := range docs {
		if d.idx[0] >= cut {
			break
		}
		if !d.upsert || !b.blocked(d.dk) {
			continue
		}
		if b.ownChangeOnItsWay(d.dk) {
			d.upsert, d.skip = false, true
			continue
		}
		cut = d.idx[0]
		break
	}
	// A page carries at most limit plus pull.maxRows changes: it ends
	// before the first entry whose closure would take it past that. The
	// first entry's closure always goes, whatever its size.
	if c := b.closureCut(docs, entries, cut, limit+b.p.MaxRows); c < cut {
		cut = c
	}
	if cut == 0 && len(entries) > 0 {
		return built{waiting: true, changes: []Change{}, held: -1}, nil
	}
	out := built{changes: []Change{}, early: cut < len(entries), end: b.after, held: -1}
	if cut > 0 {
		out.end = entries[cut-1].At()
	}
	for _, d := range docs {
		if d.idx[0] >= cut {
			break
		}
		if d.skip {
			out.held = d.idx[0]
			break
		}
	}

	sent := map[docKey]bool{}
	for _, d := range docs {
		if d.idx[0] >= cut {
			break
		}
		if d.upsert {
			sent[d.dk] = true
		}
	}
	emitted := map[docKey]bool{}
	for _, d := range docs {
		if d.idx[0] >= cut {
			break
		}
		switch {
		case d.removed:
			if c, ok, err := b.removedDelete(ctx, d.dk); err != nil {
				return built{}, err
			} else if ok {
				out.changes = append(out.changes, c)
			}
		case d.upsert:
			if emitted[d.dk] {
				continue
			}
			emitted[d.dk] = true
			// Referenced rows the device lacks go out ahead of their first
			// dependent, parents first.
			for _, ref := range b.closure(d.dk, func(ref docKey) bool { return emitted[ref] || sent[ref] }) {
				emitted[ref] = true
				out.changes = append(out.changes, b.p.change(*b.rows[ref]))
			}
			out.changes = append(out.changes, b.p.change(*b.rows[d.dk]))
		case d.skip || b.dropDelete(d, entries, cut):
		default:
			out.changes = append(out.changes, Change{Table: d.dk.table, Key: b.p.keyMap(d.dk.table, d.dk.key), Op: "delete"})
		}
	}
	return out, nil
}

// closure lists the referenced rows that go out ahead of dk, parents
// first: those in the device's scopes whose entry lies beyond the cursor,
// except the ones done says are already taken care of.
func (b *builder) closure(dk docKey, done func(docKey) bool) []docKey {
	var list []docKey
	seen := map[docKey]bool{dk: true}
	var walk func(docKey)
	walk = func(dk docKey) {
		for _, ref := range b.references(dk) {
			if seen[ref] || done(ref) || b.status(ref) != refSent {
				continue
			}
			seen[ref] = true
			walk(ref)
			list = append(list, ref)
		}
	}
	walk(dk)
	return list
}

// closureCut is the index of the first entry, before cut, whose document
// and closure would take the page past max changes; cut when none would.
// It counts each referenced row with its first dependent, an upper bound
// of what the page sends, and never cuts before the first operation.
func (b *builder) closureCut(docs []*pageDoc, entries []changes.Entry, cut, max int) int {
	counted := map[docKey]bool{}
	total := 0
	for _, d := range docs {
		if d.idx[0] >= cut {
			break
		}
		size := 0
		switch {
		case d.upsert:
			if counted[d.dk] {
				continue
			}
			refs := b.closure(d.dk, func(ref docKey) bool { return counted[ref] })
			size = len(refs) + 1
			if total > 0 && total+size > max {
				return d.idx[0]
			}
			counted[d.dk] = true
			for _, r := range refs {
				counted[r] = true
			}
		case d.removed, !d.skip && !b.dropDelete(d, entries, cut):
			size = 1
			if total > 0 && total+size > max {
				return d.idx[0]
			}
		}
		total += size
	}
	return cut
}

// removedDelete is the delete of a row of a table no longer configured,
// its key named by the table's key columns as the store reads them. ok is
// false when they cannot be known (the table is gone from the database
// too): the delete is then not sent, and a device that still has such a
// table keeps those rows.
func (b *builder) removedDelete(ctx context.Context, dk docKey) (Change, bool, error) {
	cols, err := b.p.removedKeyColumns(ctx, dk.table)
	if err != nil || len(cols) == 0 {
		return Change{}, false, err
	}
	parts := connector.SplitKey(dk.key)
	if len(parts) != len(cols) {
		return Change{}, false, nil
	}
	key := make(map[string]any, len(cols))
	for i, c := range cols {
		key[c] = parts[i]
	}
	return Change{Table: dk.table, Key: key, Op: "delete"}, true, nil
}

// removedKeyColumns returns the key columns of a table that is not
// configured, asking the store once per table; nil when unknown.
func (p *Puller) removedKeyColumns(ctx context.Context, table string) ([]string, error) {
	if v, ok := p.keyCols.Load(table); ok {
		return v.([]string), nil
	}
	var src KeyColumnSource
	for st := p.store; st != nil; {
		if ks, ok := st.(KeyColumnSource); ok {
			src = ks
			break
		}
		u, ok := st.(interface{ Unwrap() changes.Store })
		if !ok {
			break
		}
		st = u.Unwrap()
	}
	var cols []string
	if src != nil {
		c, ok, err := src.KeyColumns(ctx, table)
		if err != nil {
			return nil, err
		}
		if ok {
			cols = c
		}
	}
	p.keyCols.Store(table, cols)
	return cols, nil
}

// dropDelete says whether a document whose row is gone or out of the
// device's scopes goes without an operation in this page: when every
// entry of it here is a deleted one and its live entry is in another of
// the device's scopes, the device keeps the document. That live entry, on
// this page or a later one, or the change still in flight after it,
// decides.
func (b *builder) dropDelete(d *pageDoc, entries []changes.Entry, cut int) bool {
	for _, i := range d.idx {
		if i < cut && !entries[i].Deleted {
			return false
		}
	}
	l := b.live[d.dk]
	return l != nil && b.keys[l.Scope]
}

// ownChangeOnItsWay reports whether a row has changed since its live
// entry was written: no live entry, or one whose scope or version differs
// from the row as it stands. The feed has yet to write that change, and
// it writes it at a position after every one this pull can serve.
func (b *builder) ownChangeOnItsWay(dk docKey) bool {
	l, r := b.live[dk], b.rows[dk]
	if l == nil {
		return true
	}
	return l.Scope != b.scopes[dk] || l.Version != nil && *l.Version != r.Version
}

// visible: the row exists and its live scope is one of the device's.
func (b *builder) visible(dk docKey) bool {
	return b.rows[dk] != nil && b.keys[b.scopes[dk]]
}

// Reference states.
const (
	// refIgnored: not a row the device could hold (not configured, gone,
	// or outside the device's scopes), so it never stops the page.
	refIgnored = iota
	// refBlocked: in the device's scopes but in flight: no live entry yet,
	// or one whose scope disagrees with the row.
	refBlocked
	// refHeld: the device already holds it (its live entry is at or
	// before the cursor, and the row has not changed since).
	refHeld
	// refSent: it goes out in this page: its entry lies beyond the
	// cursor, or the row changed since its entry behind the cursor.
	refSent
)

func (b *builder) status(dk docKey) int {
	if _, ok := b.p.cfg.Tables[dk.table]; !ok || !b.visible(dk) {
		return refIgnored
	}
	l := b.live[dk]
	if l == nil || l.Scope != b.scopes[dk] {
		return refBlocked
	}
	if changes.ComparePositions(l.At(), b.after) <= 0 {
		if l.Version != nil && *l.Version != b.rows[dk].Version {
			// Its entry is behind the cursor but the row has changed since:
			// the device may not hold it as it stands (or at all, if it
			// left the device's scopes and came back while the feed was
			// behind), so it goes out with its dependent.
			return refSent
		}
		return refHeld
	}
	return refSent
}

// blocked reports whether a row that goes out depends, directly or
// through rows that go out with it, on a row in flight.
func (b *builder) blocked(dk docKey) bool {
	if v, ok := b.blockedMemo[dk]; ok {
		return v
	}
	if b.visiting[dk] {
		return false
	}
	b.visiting[dk] = true
	defer delete(b.visiting, dk)
	res := false
	for _, ref := range b.references(dk) {
		switch b.status(ref) {
		case refBlocked:
			res = true
		case refSent:
			res = b.blocked(ref)
		}
		if res {
			break
		}
	}
	b.blockedMemo[dk] = res
	return res
}

// references are the configured rows a row refers to, as it stands.
func (b *builder) references(dk docKey) []docKey {
	r := b.rows[dk]
	if r == nil {
		return nil
	}
	var out []docKey
	for _, spec := range b.p.refs[dk.table] {
		parts := make([]string, len(spec.cols))
		ok := true
		for i, c := range spec.cols {
			if parts[i], ok = scope.Value(map[string]any(r.Values), c); !ok {
				break
			}
		}
		if ok {
			out = append(out, docKey{spec.target, connector.JoinKey(parts)})
		}
	}
	return out
}

// loadReferences reads, level by level, the rows the queued rows refer
// to, and the rows those refer to when they go out too.
func (b *builder) loadReferences(ctx context.Context, queue []docKey) error {
	expanded := map[docKey]bool{}
	for len(queue) > 0 {
		var want []docKey
		for _, dk := range queue {
			expanded[dk] = true
			want = append(want, b.references(dk)...)
		}
		if err := b.load(ctx, want); err != nil {
			return err
		}
		var next []docKey
		for _, dk := range queue {
			for _, ref := range b.references(dk) {
				if !expanded[ref] && b.status(ref) == refSent {
					expanded[ref] = true
					next = append(next, ref)
				}
			}
		}
		queue = next
	}
	return nil
}

// load reads the rows and live entries of the documents not read yet, and
// works out each new row's live scope.
func (b *builder) load(ctx context.Context, want []docKey) error {
	rowKeys := map[string][]string{}
	liveKeys := map[string][]string{}
	seen := map[docKey]bool{}
	for _, dk := range want {
		if seen[dk] {
			continue
		}
		seen[dk] = true
		if _, ok := b.p.cfg.Tables[dk.table]; !ok {
			continue
		}
		if _, ok := b.rows[dk]; !ok {
			rowKeys[dk.table] = append(rowKeys[dk.table], dk.key)
		}
		if _, ok := b.live[dk]; !ok {
			liveKeys[dk.table] = append(liveKeys[dk.table], dk.key)
		}
	}
	for _, table := range tableNames(liveKeys) {
		found, err := b.tx.Lookup(ctx, table, liveKeys[table])
		if err != nil {
			return err
		}
		for _, k := range liveKeys[table] {
			if e, ok := found[k]; ok {
				b.live[docKey{table, k}] = &e
			} else {
				b.live[docKey{table, k}] = nil
			}
		}
	}
	fresh, err := b.fetch(ctx, rowKeys)
	if err != nil {
		return err
	}
	// A scopeFk child's scope is its parent's, as the parent stands.
	parents := map[string][]string{}
	for _, dk := range fresh {
		fkCol, parent, isFk := b.p.cfg.Tables[dk.table].Fk()
		if !isFk {
			continue
		}
		if v, ok := scope.Value(map[string]any(b.rows[dk].Values), fkCol); ok {
			if _, read := b.rows[docKey{parent, v}]; !read {
				parents[parent] = append(parents[parent], v)
			}
		}
	}
	if _, err := b.fetch(ctx, parents); err != nil {
		return err
	}
	// Every row read gets its scope, parents read for a child's sake too.
	for dk, r := range b.rows {
		if _, done := b.scopes[dk]; r != nil && !done {
			b.scopes[dk] = b.liveScope(dk)
		}
	}
	return nil
}

// fetch reads rows by key, records them (nil for a key not found) and
// returns the keys found.
func (b *builder) fetch(ctx context.Context, keys map[string][]string) ([]docKey, error) {
	var found []docKey
	for _, table := range tableNames(keys) {
		ks := dedupe(keys[table])
		rows, err := b.p.reader.Fetch(ctx, table, ks)
		if err != nil {
			return nil, err
		}
		for _, k := range ks {
			dk := docKey{table, k}
			if _, read := b.rows[dk]; !read {
				b.rows[dk] = nil
			}
		}
		for i := range rows {
			dk := docKey{table, rows[i].Key}
			b.rows[dk] = &rows[i]
			found = append(found, dk)
		}
	}
	return found, nil
}

// liveScope is the scope key a row has as it stands: "*" for an unscoped
// table, its own scope columns' key, or its scopeFk parent's; "" when it
// is in no scope (a NULL scope column, no parent).
func (b *builder) liveScope(dk docKey) string {
	t := b.p.cfg.Tables[dk.table]
	values := map[string]any(b.rows[dk].Values)
	if fkCol, parent, isFk := t.Fk(); isFk {
		v, ok := scope.Value(values, fkCol)
		if !ok {
			return changes.ScopeNone
		}
		pr := b.rows[docKey{parent, v}]
		if pr == nil {
			return changes.ScopeNone
		}
		return ownScope(b.p.cfg.Tables[parent], map[string]any(pr.Values))
	}
	return ownScope(t, values)
}

// ownScope is the scope key of a row of a table with its own scope, the
// way the feed writes it.
func ownScope(t config.Table, values map[string]any) string {
	if t.Unscoped {
		return changes.ScopeEveryone
	}
	stamped, ok := scope.Stamp(t, scope.RowFrom(t, values))
	if !ok {
		return changes.ScopeNone
	}
	return changes.ScopeKey(stamped)
}

func tableNames(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func dedupe(s []string) []string {
	seen := make(map[string]bool, len(s))
	out := s[:0:0]
	for _, v := range s {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func (p *Puller) change(r connector.Row) Change {
	return Change{Table: r.Table, Key: p.keyMap(r.Table, r.Key), Op: "upsert", Version: r.Version, Row: Wire(r.Values)}
}

func (p *Puller) keyMap(table, key string) map[string]any {
	pk := p.tables[table].PrimaryKey
	parts := connector.SplitKey(key)
	m := make(map[string]any, len(pk))
	for i, col := range pk {
		if i < len(parts) {
			m[col] = parts[i]
		}
	}
	return m
}

// CheckScope checks a token's scope against the configured tables before
// any query runs, and returns it with uuid values in canonical form (so a
// token spelling a uuid in capitals matches the rows). A dimension no table
// is scoped by, or a value that cannot be one of that column's values
// (text where the column is a uuid or a number), is a token the issuer got
// wrong: the caller answers 401 naming it, rather than an empty sync or a
// failed query.
func (p *Puller) CheckScope(set scope.Set) (scope.Set, error) {
	kinds := map[string]map[config.Kind]bool{}
	integer := map[string]int{} // smallest width, in bits, of the dimension's integer columns
	for name, t := range p.cfg.Tables {
		for _, col := range t.ScopeColumns() {
			if kinds[col] == nil {
				kinds[col] = map[config.Kind]bool{}
			}
			if c, ok := p.tables[name].Columns[col]; ok {
				kinds[col][c.Kind] = true
				if bits := integerBits(c.Type); bits > 0 && (integer[col] == 0 || bits < integer[col]) {
					integer[col] = bits
				}
			}
		}
	}
	out := make(scope.Set, len(set))
	dims := make([]string, 0, len(set))
	for d := range set {
		dims = append(dims, d)
	}
	sort.Strings(dims)
	for _, dim := range dims {
		ks, known := kinds[dim]
		if !known {
			names := make([]string, 0, len(kinds))
			for k := range kinds {
				names = append(names, k)
			}
			sort.Strings(names)
			return nil, fmt.Errorf("token scope dimension %q is not a scope column of any table; this server's dimensions are %s", dim, strings.Join(names, ", "))
		}
		v := set[dim]
		if strings.ContainsRune(v, 0) || !utf8.ValidString(v) {
			return nil, fmt.Errorf("token scope %s holds a NUL or invalid UTF-8", dim)
		}
		hint := ""
		if strings.ContainsAny(strings.TrimSpace(v), " ,") {
			hint = "; it looks like a list, and a token carries one value per dimension"
		}
		if ks[config.KindUUID] {
			canon, err := canonicalID("uuid", v)
			if err != nil {
				return nil, fmt.Errorf("token scope %s:%q is not a uuid, the type of %s%s", dim, v, dim, hint)
			}
			v = canon
		}
		if ks[config.KindNumber] {
			if bits := integer[dim]; bits > 0 {
				n, ok := new(big.Int).SetString(v, 10)
				if !ok {
					return nil, fmt.Errorf("token scope %s:%q is not an integer, the type of %s%s", dim, v, dim, hint)
				}
				if n.BitLen() >= bits {
					return nil, fmt.Errorf("token scope %s:%q is out of range for %s, a %d-bit integer", dim, v, dim, bits)
				}
				// As the database writes it, so site_id:007 matches the
				// the stored site_id:7.
				v = n.String()
			} else if _, ok := new(big.Rat).SetString(v); !ok {
				return nil, fmt.Errorf("token scope %s:%q is not a number, the type of %s%s", dim, v, dim, hint)
			}
		}
		out[dim] = v
	}
	return out, nil
}

// integerBits is the width of a whole-number column type, or 0 for any
// other type: a value such as "2.5", or one past the width, can never
// match it.
func integerBits(t string) int {
	switch strings.ToLower(t) {
	case "smallint", "int2", "smallserial":
		return 16
	case "integer", "int", "int4", "serial":
		return 32
	case "bigint", "int8", "bigserial":
		return 64
	}
	return 0
}
