package engine

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
)

// Cursor encoding. Opaque to clients; documented in docs/reference/api/pull.md.
//
//	c:<epoch>:<seq>                      steady state: the journal epoch and
//	                                      the journal position reached
//	b:<epoch>:<J>:<table index>:<lastKey> first sync in progress: caught
//	                                      up to journal position J of that
//	                                      epoch, the snapshot resuming table
//	                                      i after lastKey (base64url; empty
//	                                      for the start, "~" for an empty
//	                                      key)
const (
	cursorSteady    = "c:"
	cursorBootstrap = "b:"
)

// ErrBadCursor is returned for a cursor the server did not issue.
var ErrBadCursor = errors.New("cursor is not one this server issued")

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
}

// Puller serves check and pull.
type Puller struct {
	cfg     *config.Config
	tables  map[string]config.TableInfo
	reader  connector.Reader
	journal journal.Store
	// MaxRows caps one page: the configuration's pull.maxRows, default 2000.
	MaxRows int
	// rank orders tables parents first along their foreign keys.
	rank map[string]int
}

// NewPuller builds a Puller.
func NewPuller(cfg *config.Config, tables map[string]config.TableInfo, r connector.Reader, j journal.Store) *Puller {
	return &Puller{cfg: cfg, tables: tables, reader: r, journal: j, MaxRows: cfg.Pull.MaxRowsOr(), rank: cfg.FKRanks(tables)}
}

// Check reports whether the journal holds anything after the cursor for
// the scope set. An empty or bootstrap-in-progress cursor always has
// changes; a cursor from another epoch is too old.
func (p *Puller) Check(ctx context.Context, set scope.Set, cursor string) (bool, string, error) {
	if cursor == "" {
		return true, cursor, nil
	}
	if err := p.checkEpoch(ctx, cursor); err != nil {
		return false, "", err
	}
	if err := checkScope(cursor, set); err != nil {
		return false, "", err
	}
	if strings.HasPrefix(cursor, cursorBootstrap) {
		return true, cursor, nil
	}
	epoch, seq, err := parseSteady(cursor)
	if err != nil {
		return false, "", err
	}
	head, err := p.journal.Head(ctx)
	if err != nil {
		return false, "", err
	}
	if seq > head {
		return false, "", errAhead
	}
	if head <= seq {
		return false, encodeSteady(epoch, head), nil
	}
	// A row delivered later at a newer entry leaves this window empty but
	// more set.
	changes, _, more, err := p.journal.After(ctx, seq, journal.ScopeKeysFor(p.cfg, set), 1)
	if err != nil {
		return false, "", err
	}
	return len(changes) > 0 || more, encodeSteady(epoch, head), nil
}

// Pull returns the next page for the cursor. An empty cursor starts a
// first sync: every scoped table is snapshotted in pages, each page also
// carrying what changed since the last among rows already sent, and the
// final page hands back a steady cursor for the incremental pulls that
// follow.
func (p *Puller) Pull(ctx context.Context, set scope.Set, cursor string, limit int) (*PullResult, error) {
	if limit <= 0 || limit > p.MaxRows {
		limit = p.MaxRows
	}
	switch {
	case cursor == "":
		epoch, err := p.journal.Epoch(ctx)
		if err != nil {
			return nil, err
		}
		head, err := p.journal.Head(ctx)
		if err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, cursorEpoch(epoch, set), head, 0, nil, limit)
	case strings.HasPrefix(cursor, cursorBootstrap):
		if err := p.checkEpoch(ctx, cursor); err != nil {
			return nil, err
		}
		if err := checkScope(cursor, set); err != nil {
			return nil, err
		}
		epoch, j, idx, lastKey, err := parseBootstrap(cursor)
		if err != nil {
			return nil, err
		}
		if err := p.notAhead(ctx, j); err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, epoch, j, idx, lastKey, limit)
	default:
		if err := p.checkEpoch(ctx, cursor); err != nil {
			return nil, err
		}
		if err := checkScope(cursor, set); err != nil {
			return nil, err
		}
		epoch, seq, err := parseSteady(cursor)
		if err != nil {
			return nil, err
		}
		if err := p.notAhead(ctx, seq); err != nil {
			return nil, err
		}
		return p.incremental(ctx, set, epoch, seq, limit)
	}
}

// scopedTables lists the tables this set can receive anything from, in
// name order, with the scope filter each one's snapshot needs.
func (p *Puller) scopedTables(set scope.Set) []snapshotPlan {
	// Parents before children, so a device enforcing foreign keys can
	// apply every page as it arrives.
	names := p.cfg.TableNames()
	sort.SliceStable(names, func(a, b int) bool { return p.rank[names[a]] < p.rank[names[b]] })
	var plans []snapshotPlan
	for _, name := range names {
		t := p.cfg.Tables[name]
		filterOn := t
		if _, parent, isFk := t.Fk(); isFk {
			filterOn = p.cfg.Tables[parent]
		}
		cols, vals, ok := scope.Filter(filterOn, set)
		if !ok {
			continue
		}
		plans = append(plans, snapshotPlan{table: name, cols: cols, vals: vals})
	}
	return plans
}

type snapshotPlan struct {
	table      string
	cols, vals []string
}

// bootstrap serves one first-sync page. The cursor carries the snapshot's
// position (table idx, after lastKey) and J, the journal position the
// pages have caught up to; J starts at the journal head when the first
// sync starts.
//
// Each page reads the next snapshot rows, then the journal from J to its
// head (catch-up). A journal entry matters only for a row the snapshot has
// already passed, in an earlier page or in this one: a row the snapshot
// has not reached yet will be read as it stands then, so its entry is
// dropped. Catch-up and snapshot rows go out together, parents first, and
// a row in both keeps its catch-up copy, read later. When the journal
// holds more than a page since J, the page carries catch-up alone, cut by
// journal position, and the snapshot waits: snapshot rows must never pass
// rows whose changes the device has not seen. The first sync ends when the
// snapshot does, with a steady cursor at J.
func (p *Puller) bootstrap(ctx context.Context, set scope.Set, epoch string, j uint64, idx int, lastKey *string, limit int) (*PullResult, error) {
	plans := p.scopedTables(set)
	planIdx := make(map[string]int, len(plans))
	for i, plan := range plans {
		planIdx[plan.table] = i
	}
	scopeKeys := journal.ScopeKeysFor(p.cfg, set)

	// More than a page of changes since J: this page is catch-up only,
	// against the position the previous page left, and the snapshot waits.
	catchUpOnly := func(entries []journal.Change, next uint64) (*PullResult, error) {
		kept := passedEntries(entries, planIdx, idx, lastKey != nil, len(plans))
		changes, err := p.resolve(ctx, set, kept)
		if err != nil {
			return nil, err
		}
		p.order(changes)
		return &PullResult{Bootstrap: true, Changes: changes, Cursor: encodeBootstrap(epoch, next, idx, lastKey), More: true}, nil
	}
	if entries, next, more, err := p.journal.After(ctx, j, scopeKeys, limit); err != nil {
		return nil, err
	} else if more {
		return catchUpOnly(entries, next)
	}

	// The stream position before the snapshot read, for the feed wait.
	clock, _ := p.reader.(connector.FeedClock)
	var streamPos string
	if clock != nil {
		if pos, err := clock.StreamPosition(ctx); err == nil {
			streamPos = pos
		}
	}

	// The snapshot's next rows.
	var snap []connector.Row
	sIdx, sKey := idx, lastKey
	partial := lastKey != nil
	for sIdx < len(plans) && len(snap) < limit {
		plan := plans[sIdx]
		rows, last, more, err := p.reader.Snapshot(ctx, plan.table, plan.cols, plan.vals, sKey, limit-len(snap))
		if err != nil {
			return nil, err
		}
		snap = append(snap, rows...)
		if more {
			sKey, partial = &last, true
			break
		}
		sIdx++
		sKey, partial = nil, false
	}

	if streamPos != "" {
		p.waitFeed(ctx, clock, streamPos)
	}

	// Catch-up from J, read after the snapshot so it covers every change
	// the snapshot may have missed.
	entries, next, more, err := p.journal.After(ctx, j, scopeKeys, limit)
	if err != nil {
		return nil, err
	}
	if more {
		return catchUpOnly(entries, next)
	}

	kept := passedEntries(entries, planIdx, sIdx, partial, len(plans))
	if room := limit - len(kept); len(snap) > room {
		// Catch-up takes its share first; the snapshot resumes after the
		// last row it sends, and catch-up is filtered again to that
		// position.
		if room < 0 {
			room = 0
		}
		snap = snap[:room]
		if len(snap) > 0 {
			last := snap[len(snap)-1]
			sIdx, sKey, partial = planIdx[last.Table], &last.Key, true
		} else {
			sIdx, sKey, partial = idx, lastKey, lastKey != nil
		}
		kept = passedEntries(entries, planIdx, sIdx, partial, len(plans))
	}
	changes, err := p.resolve(ctx, set, kept)
	if err != nil {
		return nil, err
	}
	caught := make(map[string]bool, len(kept))
	for _, e := range kept {
		caught[e.Table+"\x00"+e.Key] = true
	}
	for _, r := range snap {
		if !caught[r.Table+"\x00"+r.Key] {
			changes = append(changes, p.change(r))
		}
	}
	p.order(changes)

	res := &PullResult{Bootstrap: true, Changes: changes}
	if sIdx >= len(plans) {
		// Snapshot complete: the device holds every row as of J or later,
		// and incremental pulls from J deliver whatever moved since.
		res.Cursor = encodeSteady(epoch, next)
		return res, nil
	}
	res.Cursor = encodeBootstrap(epoch, next, sIdx, sKey)
	res.More = true
	return res, nil
}

// passedEntries keeps the journal entries for rows the snapshot has
// passed: tables before idx, and table idx itself when the snapshot is
// partway through it (its passed and unread rows are not told apart, so
// an unread row may arrive twice, never zero times). A table outside the
// plan is kept, and so is every delete: a device can hold a row the
// snapshot has not reached, one it pushed during its first sync, and a
// delete of a row it does not hold is harmless.
func passedEntries(entries []journal.Change, planIdx map[string]int, idx int, partial bool, n int) []journal.Change {
	var out []journal.Change
	for _, e := range entries {
		i, ok := planIdx[e.Table]
		if !ok || idx >= n || i < idx || (partial && i == idx) || e.Op == journal.Delete {
			out = append(out, e)
		}
	}
	return out
}

// waitFeed waits, briefly, for the change feed to journal what the
// database had committed at pos. It gives up after feedWait, or sooner
// when the feed's position stops moving: a stream position ahead of the
// feed's with nothing arriving is WAL the feed has no use for.
func (p *Puller) waitFeed(ctx context.Context, clock connector.FeedClock, pos string) {
	deadline := time.Now().Add(feedWait)
	last, still := "", time.Now()
	for {
		reached, stored, err := clock.FeedReached(ctx, p.journal, pos)
		if err != nil || reached {
			return
		}
		if stored != last {
			last, still = stored, time.Now()
		}
		if time.Now().After(deadline) || time.Since(still) > feedIdle {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(feedPoll):
		}
	}
}

// Feed wait bounds.
var (
	feedWait = 2 * time.Second
	feedIdle = 250 * time.Millisecond
	feedPoll = 20 * time.Millisecond
)

func (p *Puller) incremental(ctx context.Context, set scope.Set, epoch string, seq uint64, limit int) (*PullResult, error) {
	entries, next, more, err := p.journal.After(ctx, seq, journal.ScopeKeysFor(p.cfg, set), limit)
	if err != nil {
		return nil, err
	}
	changes, err := p.resolve(ctx, set, entries)
	if err != nil {
		return nil, err
	}
	p.order(changes)
	return &PullResult{Cursor: encodeSteady(epoch, next), More: more, Changes: changes}, nil
}

// resolve turns journal entries into changes: each live row as it stands
// now, and a delete for a row that is gone or out of the token's scope.
func (p *Puller) resolve(ctx context.Context, set scope.Set, entries []journal.Change) ([]Change, error) {
	out := []Change{}
	// Group live rows to fetch by table; deletes need no fetch.
	byTable := map[string][]string{}
	order := []string{}
	for _, c := range entries {
		if c.Op == journal.Delete {
			continue
		}
		if _, seen := byTable[c.Table]; !seen {
			order = append(order, c.Table)
		}
		byTable[c.Table] = append(byTable[c.Table], c.Key)
	}
	fetched := map[string]map[string]connector.Row{}
	for _, table := range order {
		rows, err := p.reader.Fetch(ctx, table, byTable[table])
		if err != nil {
			return nil, err
		}
		m := make(map[string]connector.Row, len(rows))
		for _, r := range rows {
			m[r.Key] = r
		}
		fetched[table] = m
	}
	visible, err := p.visible(ctx, set, fetched)
	if err != nil {
		return nil, err
	}
	for _, c := range entries {
		if c.Op == journal.Delete {
			out = append(out, Change{Table: c.Table, Key: p.keyMap(c.Table, c.Key), Op: "delete"})
			continue
		}
		row, ok := fetched[c.Table][c.Key]
		if ok && !visible[c.Table+"\x00"+c.Key] {
			// The journal entry was in scope, but the row has since moved
			// out of it (its own scope, or its parent's), and the entry
			// saying so may be on a later page or not journaled yet. Never
			// send a row the token cannot see now; the device drops it.
			ok = false
		}
		if !ok {
			// Changed, then deleted or moved away before we fetched it.
			out = append(out, Change{Table: c.Table, Key: p.keyMap(c.Table, c.Key), Op: "delete"})
			continue
		}
		out = append(out, p.change(row))
	}
	return out, nil
}

// order sorts a page so it applies under foreign keys: deletes before
// upserts, children deleted before parents and parents written before
// children. The sort is stable, so within a table catch-up rows stay
// ahead of snapshot rows.
func (p *Puller) order(changes []Change) {
	sort.SliceStable(changes, func(a, b int) bool {
		ca, cb := changes[a], changes[b]
		return config.ApplyBefore(ca.Op == "delete", p.rank[ca.Table], cb.Op == "delete", p.rank[cb.Table])
	})
}

// visible checks each fetched row against the token's scope as the row
// stands now, through its parent for a scopeFk table. Parents are read in
// one query per parent table.
func (p *Puller) visible(ctx context.Context, set scope.Set, fetched map[string]map[string]connector.Row) (map[string]bool, error) {
	out := map[string]bool{}
	parentKeys := map[string][]string{}
	for table, rows := range fetched {
		t := p.cfg.Tables[table]
		fkCol, parent, isFk := t.Fk()
		for key, r := range rows {
			if !isFk {
				out[table+"\x00"+key] = scope.Matches(t, set, scope.RowFrom(t, map[string]any(r.Values)))
				continue
			}
			if v, ok := scope.Value(map[string]any(r.Values), fkCol); ok {
				parentKeys[parent] = append(parentKeys[parent], v)
			}
		}
	}
	parentOK := map[string]bool{}
	for parent, keys := range parentKeys {
		rows, err := p.reader.Fetch(ctx, parent, keys)
		if err != nil {
			return nil, err
		}
		pt := p.cfg.Tables[parent]
		for _, r := range rows {
			parentOK[parent+"\x00"+r.Key] = scope.Matches(pt, set, scope.RowFrom(pt, map[string]any(r.Values)))
		}
	}
	for table, rows := range fetched {
		fkCol, parent, isFk := p.cfg.Tables[table].Fk()
		if !isFk {
			continue
		}
		for key, r := range rows {
			v, ok := scope.Value(map[string]any(r.Values), fkCol)
			out[table+"\x00"+key] = ok && parentOK[parent+"\x00"+v]
		}
	}
	return out, nil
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

// ---- cursor codec ----

func encodeSteady(epoch string, seq uint64) string {
	return cursorSteady + epoch + ":" + strconv.FormatUint(seq, 10)
}

func parseSteady(c string) (epoch string, seq uint64, err error) {
	if !strings.HasPrefix(c, cursorSteady) {
		return "", 0, ErrBadCursor
	}
	epoch, n, ok := strings.Cut(c[len(cursorSteady):], ":")
	if !ok || epoch == "" {
		return "", 0, ErrBadCursor
	}
	seq, err = strconv.ParseUint(n, 10, 64)
	if err != nil {
		return "", 0, ErrBadCursor
	}
	return epoch, seq, nil
}

// encodeBootstrap writes the snapshot's position: nothing at the start of
// a table, "~" after a row whose key is empty, the key in base64url
// otherwise.
func encodeBootstrap(epoch string, j uint64, idx int, lastKey *string) string {
	k := ""
	switch {
	case lastKey == nil:
	case *lastKey == "":
		k = "~"
	default:
		k = base64.RawURLEncoding.EncodeToString([]byte(*lastKey))
	}
	return fmt.Sprintf("%s%s:%d:%d:%s", cursorBootstrap, epoch, j, idx, k)
}

func parseBootstrap(c string) (epoch string, j uint64, idx int, lastKey *string, err error) {
	parts := strings.SplitN(c[len(cursorBootstrap):], ":", 4)
	if len(parts) != 4 || parts[0] == "" {
		return "", 0, 0, nil, ErrBadCursor
	}
	epoch = parts[0]
	if j, err = strconv.ParseUint(parts[1], 10, 64); err != nil {
		return "", 0, 0, nil, ErrBadCursor
	}
	if idx, err = strconv.Atoi(parts[2]); err != nil || idx < 0 {
		return "", 0, 0, nil, ErrBadCursor
	}
	switch parts[3] {
	case "":
		return epoch, j, idx, nil, nil
	case "~":
		empty := ""
		return epoch, j, idx, &empty, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil {
		return "", 0, 0, nil, ErrBadCursor
	}
	k := string(b)
	return epoch, j, idx, &k, nil
}

// epochOf extracts the epoch from either cursor shape.
func epochOf(c string) (string, error) {
	switch {
	case strings.HasPrefix(c, cursorSteady):
		e, _, err := parseSteady(c)
		return e, err
	case strings.HasPrefix(c, cursorBootstrap):
		e, _, _, _, err := parseBootstrap(c)
		return e, err
	}
	return "", ErrBadCursor
}

// checkEpoch rejects a cursor issued under another epoch: the journal was
// replaced or the feed could not resume exactly, and the client must
// bootstrap.
func (p *Puller) checkEpoch(ctx context.Context, cursor string) error {
	got, err := epochOf(cursor)
	if err != nil {
		return err
	}
	got, _, _ = strings.Cut(got, ".")
	want, err := p.journal.Epoch(ctx)
	if err != nil {
		return err
	}
	if got != want {
		return errOtherJournal
	}
	return nil
}

// ErrScopeChanged is a cursor issued for another scope than the token now
// carries: a user moved to another site with a new token, and the device
// kept its cursor. Pulling on would deliver only the new scope's changes
// from here on and never its existing rows, so the device bootstraps.
var ErrScopeChanged = errors.New("the token's scope differs from the one this cursor was issued for; pull with no cursor to bootstrap")

// scopeTag fingerprints a token's scope. Cursors carry it after the epoch
// ("<epoch>.<tag>"), so a cursor follows the scope it was issued for.
func scopeTag(set scope.Set) string {
	dims := make([]string, 0, len(set))
	for d := range set {
		dims = append(dims, d)
	}
	sort.Strings(dims)
	h := sha256.New()
	for _, d := range dims {
		h.Write([]byte(d + "\x00" + set[d] + "\x00"))
	}
	return hex.EncodeToString(h.Sum(nil))[:8]
}

// checkScope refuses a cursor issued for another scope. A cursor without a
// tag predates tags and is accepted.
func checkScope(cursor string, set scope.Set) error {
	e, err := epochOf(cursor)
	if err != nil {
		return err
	}
	if _, tag, ok := strings.Cut(e, "."); ok && tag != scopeTag(set) {
		return ErrScopeChanged
	}
	return nil
}

// cursorEpoch is the epoch segment of new cursors for this scope.
func cursorEpoch(epoch string, set scope.Set) string {
	return epoch + "." + scopeTag(set)
}

// notAhead refuses a cursor past the journal's head. The server never
// issued it for this journal (a journal restored from an older copy keeps
// its epoch), and honoring it would skip every change up to it, so the
// device bootstraps.
func (p *Puller) notAhead(ctx context.Context, seq uint64) error {
	head, err := p.journal.Head(ctx)
	if err != nil {
		return err
	}
	if seq > head {
		return errAhead
	}
	return nil
}

// Cursors no journal of this server can resume.
var (
	errAhead        = journal.TooOld("cursor is ahead of this server's journal, which was replaced or restored from an older copy")
	errOtherJournal = journal.TooOld("cursor belongs to another journal: it was replaced, or the change feed could not resume where it left off")
)

// CheckCursor validates a cursor for push: it returns the journal position
// the client has reached, 0 for an empty or bootstrap cursor. A malformed
// cursor is ErrBadCursor; one from another epoch or below retention is
// journal.ErrCursorTooOld.
func (p *Puller) CheckCursor(ctx context.Context, cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	if err := p.checkEpoch(ctx, cursor); err != nil {
		return 0, err
	}
	if strings.HasPrefix(cursor, cursorBootstrap) {
		return 0, nil
	}
	_, seq, err := parseSteady(cursor)
	if err != nil {
		return 0, err
	}
	oldest, err := p.journal.Oldest(ctx)
	if err != nil {
		return 0, err
	}
	if oldest > 0 && seq+1 < oldest {
		return 0, journal.ErrCursorTooOld
	}
	return seq, nil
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
				// journal's site_id:7.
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
