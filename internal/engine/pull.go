package engine

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/scope"
)

// Cursor encoding. Opaque to clients; documented in protocol/pull.md.
//
//	c:<seq>                      steady state: the journal position reached
//	b:<P>:<table index>:<lastKey> bootstrap in progress: snapshot pinned at
//	                              journal position P, resuming table i after
//	                              lastKey (base64url, empty for the start)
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
	Row     map[string]any `json:"row,omitempty"`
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
	// MaxRows caps one page. Default 2000.
	MaxRows int
}

// NewPuller builds a Puller.
func NewPuller(cfg *config.Config, tables map[string]config.TableInfo, r connector.Reader, j journal.Store) *Puller {
	return &Puller{cfg: cfg, tables: tables, reader: r, journal: j, MaxRows: 2000}
}

// Check reports whether the journal holds anything after the cursor for
// the scope set. A bootstrap-in-progress cursor always has changes.
func (p *Puller) Check(ctx context.Context, set scope.Set, cursor string) (bool, string, error) {
	if cursor == "" || strings.HasPrefix(cursor, cursorBootstrap) {
		return true, cursor, nil
	}
	seq, err := parseSteady(cursor)
	if err != nil {
		return false, "", err
	}
	head, err := p.journal.Head(ctx)
	if err != nil {
		return false, "", err
	}
	if head <= seq {
		return false, cursorSteady + strconv.FormatUint(head, 10), nil
	}
	changes, _, _, err := p.journal.After(ctx, seq, journal.ScopeKeysFor(p.cfg, set), 1)
	if err != nil {
		return false, "", err
	}
	return len(changes) > 0, cursorSteady + strconv.FormatUint(head, 10), nil
}

// Pull returns the next page for the cursor. An empty cursor starts a
// bootstrap: the journal position is pinned, every scoped table is
// snapshotted in pages, and the final page hands back a steady cursor at
// the pinned position so the incremental pulls that follow deliver
// whatever changed during the snapshot.
func (p *Puller) Pull(ctx context.Context, set scope.Set, cursor string, limit int) (*PullResult, error) {
	if limit <= 0 || limit > p.MaxRows {
		limit = p.MaxRows
	}
	switch {
	case cursor == "":
		head, err := p.journal.Head(ctx)
		if err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, head, 0, "", limit)
	case strings.HasPrefix(cursor, cursorBootstrap):
		pin, idx, lastKey, err := parseBootstrap(cursor)
		if err != nil {
			return nil, err
		}
		return p.bootstrap(ctx, set, pin, idx, lastKey, limit)
	default:
		seq, err := parseSteady(cursor)
		if err != nil {
			return nil, err
		}
		return p.incremental(ctx, set, seq, limit)
	}
}

// scopedTables lists the tables this set can receive anything from, in
// name order, with the scope filter each one's snapshot needs.
func (p *Puller) scopedTables(set scope.Set) []snapshotPlan {
	var plans []snapshotPlan
	for _, name := range p.cfg.TableNames() {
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

func (p *Puller) bootstrap(ctx context.Context, set scope.Set, pin uint64, idx int, lastKey string, limit int) (*PullResult, error) {
	plans := p.scopedTables(set)
	res := &PullResult{Bootstrap: true, Changes: []Change{}}
	for idx < len(plans) && len(res.Changes) < limit {
		plan := plans[idx]
		rows, last, more, err := p.reader.Snapshot(ctx, plan.table, plan.cols, plan.vals, lastKey, limit-len(res.Changes))
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			res.Changes = append(res.Changes, p.change(r))
		}
		if more {
			res.Cursor = encodeBootstrap(pin, idx, last)
			res.More = true
			return res, nil
		}
		idx++
		lastKey = ""
	}
	if idx < len(plans) {
		res.Cursor = encodeBootstrap(pin, idx, "")
		res.More = true
		return res, nil
	}
	// Snapshot complete: hand over the pinned position. The client's next
	// pull is incremental from P and picks up everything that moved.
	res.Cursor = cursorSteady + strconv.FormatUint(pin, 10)
	res.More = false
	return res, nil
}

func (p *Puller) incremental(ctx context.Context, set scope.Set, seq uint64, limit int) (*PullResult, error) {
	changes, next, more, err := p.journal.After(ctx, seq, journal.ScopeKeysFor(p.cfg, set), limit)
	if err != nil {
		return nil, err
	}
	res := &PullResult{Cursor: cursorSteady + strconv.FormatUint(next, 10), More: more, Changes: []Change{}}

	// Group live rows to fetch by table; deletes need no fetch.
	byTable := map[string][]string{}
	order := []string{}
	for _, c := range changes {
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
	for _, c := range changes {
		if c.Op == journal.Delete {
			res.Changes = append(res.Changes, Change{Table: c.Table, Key: p.keyMap(c.Table, c.Key), Op: "delete"})
			continue
		}
		row, ok := fetched[c.Table][c.Key]
		if !ok {
			// Changed, then deleted before we fetched it.
			res.Changes = append(res.Changes, Change{Table: c.Table, Key: p.keyMap(c.Table, c.Key), Op: "delete"})
			continue
		}
		res.Changes = append(res.Changes, p.change(row))
	}
	return res, nil
}

func (p *Puller) change(r connector.Row) Change {
	return Change{Table: r.Table, Key: p.keyMap(r.Table, r.Key), Op: "upsert", Version: r.Version, Row: map[string]any(r.Values)}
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

func parseSteady(c string) (uint64, error) {
	if !strings.HasPrefix(c, cursorSteady) {
		return 0, ErrBadCursor
	}
	n, err := strconv.ParseUint(c[len(cursorSteady):], 10, 64)
	if err != nil {
		return 0, ErrBadCursor
	}
	return n, nil
}

func encodeBootstrap(pin uint64, idx int, lastKey string) string {
	return fmt.Sprintf("%s%d:%d:%s", cursorBootstrap, pin, idx, base64.RawURLEncoding.EncodeToString([]byte(lastKey)))
}

func parseBootstrap(c string) (pin uint64, idx int, lastKey string, err error) {
	parts := strings.SplitN(c[len(cursorBootstrap):], ":", 3)
	if len(parts) != 3 {
		return 0, 0, "", ErrBadCursor
	}
	if pin, err = strconv.ParseUint(parts[0], 10, 64); err != nil {
		return 0, 0, "", ErrBadCursor
	}
	if idx, err = strconv.Atoi(parts[1]); err != nil || idx < 0 {
		return 0, 0, "", ErrBadCursor
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return 0, 0, "", ErrBadCursor
	}
	return pin, idx, string(b), nil
}

// SeqOf extracts the journal position from a steady cursor, for push's
// staleness check. A bootstrap cursor or an empty one is position 0.
func SeqOf(cursor string) uint64 {
	if n, err := parseSteady(cursor); err == nil {
		return n
	}
	return 0
}

// CheckCursor reports whether a steady cursor is still within retention.
// It returns journal.ErrCursorTooOld when it is not.
func (p *Puller) CheckCursor(ctx context.Context, seq uint64) (oldest uint64, head uint64, ok bool, err error) {
	oldest, err = p.journal.Oldest(ctx)
	if err != nil {
		return 0, 0, false, err
	}
	head, err = p.journal.Head(ctx)
	if err != nil {
		return 0, 0, false, err
	}
	if oldest > 0 && seq+1 < oldest {
		return oldest, head, false, journal.ErrCursorTooOld
	}
	return oldest, head, true, nil
}
