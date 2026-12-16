// Package engine ties since_changes, scope matching, pull and push
// processing together. It is database-agnostic and talks to the
// source only through a connector.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/scope"
	"github.com/since-sync/since/internal/version"
)

// PushChange is one row a device sends: its key, its values as the device
// holds them (the whole row), and the version it last received for the row,
// if any. There is no operation and no client-made id. The server decides
// from the database row and the table's strategy whether the row is
// written. Devices never delete through push: a row removed locally is
// local eviction, and a row meant to go away everywhere is soft-deleted,
// which syncs as a row.
type PushChange struct {
	Table string         `json:"table"`
	Key   map[string]any `json:"key"`
	// Values is the row as the device holds it. Columns whose value
	// already equals the database's are not written.
	Values map[string]any `json:"values"`
	// Version is the version the device last received for the row, from a
	// pull or a push result; empty for a row the device created and has
	// not had acknowledged. It is never compared with anything: it only
	// proves the row existed, so a row the database no longer has is gone
	// rather than created again.
	Version string `json:"version,omitempty"`
}

// Status is a per-change outcome.
type Status string

const (
	// Applied: the row now holds the device's values. Also returned when
	// nothing needed writing because the row already matched, which makes
	// a retried push harmless.
	Applied Status = "applied"
	// Conflict: the strategy kept the database's row; nothing was written.
	// Current is that row, which the device takes in place of its own.
	Conflict Status = "conflict"
	// Rejected: the change is not allowed; Reason says why.
	Rejected Status = "rejected"
	// Gone: the row was deleted on the server. The device drops its copy.
	Gone Status = "gone"
)

// Reason explains a rejection.
type Reason string

const (
	ReasonScope      Reason = "scope"
	ReasonReadOnly   Reason = "read-only"
	ReasonConstraint Reason = "constraint"
	ReasonExcluded   Reason = "excluded"
	ReasonMalformed  Reason = "malformed"
	ReasonTooMany    Reason = "too-many"
)

// Result is the outcome of one change. Results come back in the order the
// changes were sent, and carry the table and key so they read on their own.
type Result struct {
	Table   string         `json:"table"`
	Key     map[string]any `json:"key"`
	Status  Status         `json:"status"`
	Version string         `json:"version,omitempty"`
	// Row is the row as it now stands, every synced column, on applied:
	// the same values a pull of this version delivers, so the device holds
	// the full row without waiting for the echo.
	Row Wire `json:"row,omitempty"`
	// Applied lists the columns written.
	Applied []string `json:"applied,omitempty"`
	// Current is the database's row on conflict.
	Current Wire   `json:"current,omitempty"`
	Reason  Reason `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
	// LogDetail, when set, replaces Detail in logs and operator reports:
	// Detail may quote values the device sent, LogDetail never does.
	LogDetail string `json:"-"`
}

// Pusher applies changes.
type Pusher struct {
	cfg    *config.Config
	tables map[string]config.TableInfo
	writer connector.Writer
	// MaxChanges caps one request. Default 500.
	MaxChanges int
	// rank orders tables parents first along their foreign keys, so a
	// push that creates a work order and its checklist works in any order.
	rank map[string]int
	// wire converts a pushed value to the form the connector reads the
	// column in, so push compares like with like.
	wire connector.WireDecoder
	// stored is wire when it also takes the stored row into account: the
	// value written and the value compared are then two forms of one
	// value, and a value is converted again once its row has been read.
	stored connector.StoredWireDecoder
	// inflight bounds the pushes in progress (push.maxConcurrent): a push
	// that finds it full is answered busy at once rather than queued.
	inflight chan struct{}
	// RetryDelay is how long a push waits before its one retry after a
	// serialization failure or a deadlock: a short random time, so two
	// pushes that deadlocked do not collide again in step. Tests replace it.
	RetryDelay func() time.Duration
}

// NewPusher builds a Pusher. tables is the catalog's view, for primary keys
// and column types. Every row a push reads, the rows it writes, the parents
// it checks scope against and their entries in since_changes, it reads
// through w, in the push's own transaction; r is asked only for its
// WireDecoder when w has none.
func NewPusher(cfg *config.Config, tables map[string]config.TableInfo, w connector.Writer, r connector.Reader) *Pusher {
	n := cfg.Push.MaxConcurrent
	if n <= 0 {
		n = config.DefaultPushMaxConcurrent(cfg.Connections.WriteOr())
	}
	p := &Pusher{cfg: cfg, tables: tables, writer: w, MaxChanges: 500, rank: cfg.FKRanks(tables), wire: wireDecoder(w, r),
		inflight: make(chan struct{}, n), RetryDelay: defaultRetryDelay}
	p.stored, _ = p.wire.(connector.StoredWireDecoder)
	return p
}

// defaultRetryDelay is 20 to 100 ms.
func defaultRetryDelay() time.Duration {
	return 20*time.Millisecond + time.Duration(rand.Int64N(int64(80*time.Millisecond)))
}

// wireDecoder is the connector's WireDecoder, found on the writer or the
// reader (one connector is usually both), or one that passes values
// through for a connector without one.
func wireDecoder(w connector.Writer, r connector.Reader) connector.WireDecoder {
	if d, ok := w.(connector.WireDecoder); ok {
		return d
	}
	if d, ok := r.(connector.WireDecoder); ok {
		return d
	}
	return asSent{}
}

type asSent struct{}

func (asSent) FromWire(v any, _ config.Column) (any, error) { return v, nil }

// order returns the indexes of changes in the order they are decided:
// parent tables before the tables that reference them, and the request's
// own order among changes to the same table or tables of equal depth.
func (p *Pusher) order(changes []PushChange) []int {
	idx := make([]int, len(changes))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		return p.rank[changes[idx[a]].Table] < p.rank[changes[idx[b]].Table]
	})
	return idx
}

// ErrUnavailable is a push the source database could not take: a lost
// connection, a commit that may or may not have landed. (A wait on a lock or
// a lost race is a ContentionError instead.) It
// is never a per-change result, because a device treats those as final;
// the whole request fails and the device sends it again, which is safe.
var ErrUnavailable = errors.New("source database unavailable")

type unavailableError struct{ err error }

func (e unavailableError) Error() string        { return "source database unavailable: " + e.err.Error() }
func (e unavailableError) Is(target error) bool { return target == ErrUnavailable }
func (e unavailableError) Unwrap() error        { return e.err }

func unavailable(err error) error {
	if err == nil || errors.Is(err, ErrUnavailable) {
		return err
	}
	return unavailableError{err}
}

// The reasons a push is turned away for contention, which the API sends as
// the detail of a 503 and counts apart from an unreachable database.
const (
	// DetailContended: the push lost a serialization or deadlock race twice.
	DetailContended = "contended"
	// DetailLocked: a row the push needs stayed locked past
	// push.lockTimeoutSeconds, or the transaction ran past
	// push.transactionSeconds.
	DetailLocked = "locked"
	// DetailBusy: push.maxConcurrent pushes are already in flight.
	DetailBusy = "busy"
)

// ContentionError is a push the source database could not take because
// other work held it up, not because it was unreachable. Nothing was
// written (or the commit's outcome is unknown, as with ErrUnavailable): the
// device sends the same request again after Retry-After, which is safe. It
// is not ErrUnavailable: the database is up, and no source-unavailable alert
// is raised for it.
type ContentionError struct {
	// Detail is DetailContended, DetailLocked or DetailBusy.
	Detail string
	// Cause is the database error behind it, nil for DetailBusy.
	Cause error
}

func (e *ContentionError) Error() string {
	if e.Cause == nil {
		return "push " + e.Detail
	}
	return "push " + e.Detail + ": " + e.Cause.Error()
}

func (e *ContentionError) Unwrap() error { return e.Cause }

// contention builds a ContentionError from a push's failure, keeping the
// database error and dropping the "unavailable" wrapper the push put on it:
// a contended push is not an unavailable source.
func contention(detail string, err error) *ContentionError {
	var u unavailableError
	if errors.As(err, &u) {
		err = u.err
	}
	return &ContentionError{Detail: detail, Cause: err}
}

// sqlState reads the SQLSTATE a connector's error carries, if it carries one.
func sqlState(err error) string {
	var s interface{ SQLState() string }
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return ""
}

// serializationFailure reports a failure the database resolves by choosing
// a loser: 40001 (serialization failure) and 40P01 (deadlock detected). The
// transaction was rolled back whole, so running the push again as a fresh
// transaction is safe.
func serializationFailure(err error) bool {
	switch sqlState(err) {
	case "40001", "40P01":
		return true
	}
	return false
}

// lockFailure reports a wait the push's own limits cut short: 55P03 (lock
// timeout), 57014 (statement timeout, also a cancelled statement) and 25P04
// (transaction timeout).
func lockFailure(err error) bool {
	switch sqlState(err) {
	case "55P03", "57014", "25P04":
		return true
	}
	return false
}

// withRetry runs one push transaction (all of it a fresh transaction each
// time: it takes its locks, reads the live rows and decides every change
// again) and runs it once more after RetryDelay when the database chose it
// as the loser of a serialization failure or a deadlock. The first attempt
// was rolled back whole before the second begins (nothing of it is kept), and
// the second decides from the rows as they now stand, so a change the first
// attempt would have written is written once, by whichever attempt commits.
// A commit that failed with a serialization error did not commit. Failure
// of the second attempt, or a wait past a limit, is a ContentionError.
func withRetry[T any](ctx context.Context, p *Pusher, run func() (T, error)) (T, error) {
	out, err := run()
	if err == nil {
		return out, nil
	}
	if serializationFailure(err) {
		delay := p.RetryDelay
		if delay == nil {
			delay = defaultRetryDelay
		}
		t := time.NewTimer(delay())
		select {
		case <-ctx.Done():
			t.Stop()
			return out, err
		case <-t.C:
		}
		out, err = run()
		if err == nil {
			return out, nil
		}
		if serializationFailure(err) {
			return out, contention(DetailContended, err)
		}
	}
	// A statement cancelled because the caller went away is also 57014; the
	// caller is gone, so it is no wait of the push's own to report.
	if lockFailure(err) && ctx.Err() == nil {
		return out, contention(DetailLocked, err)
	}
	return out, err
}

// Push applies the changes in order and returns one Result per change. A
// connector that can batch gets the whole push in one transaction;
// otherwise each change has its own.
//
// Each row is decided from the live database row and its entry in
// since_changes (docs/design/since-changes.md, section 10):
//
//   - the row exists: the table's strategy decides, against the live row;
//   - the row is missing and has an entry, or the device sent a version:
//     the row existed and was deleted on the server, so it is gone;
//   - the row is missing, has no entry and no version came with it: it is
//     inserted, after the scope check.
//
// An error means the request as a whole could not be processed (see
// ErrUnavailable). With a batching connector nothing was written, or the
// commit's outcome is unknown; without one, changes before the failure
// were committed. Either way the device sends the same request again and
// gets the results it would have had.
func (p *Pusher) Push(ctx context.Context, set scope.Set, changes []PushChange) ([]Result, error) {
	if p.inflight != nil {
		select {
		case p.inflight <- struct{}{}:
			defer func() { <-p.inflight }()
		default:
			return nil, &ContentionError{Detail: DetailBusy}
		}
	}
	if bw, ok := p.writer.(connector.BatchWriter); ok {
		return p.pushBatches(ctx, bw, set, changes)
	}
	return p.pushEach(ctx, set, changes, nil)
}

// abortedWrite is a push transaction the database aborted because it
// refused one write (connector.WriteAbortedError): idx is the change, res
// its final result.
type abortedWrite struct {
	idx int
	res Result
}

func (e *abortedWrite) Error() string { return "a refused write aborted the push transaction" }

// insertRace is a push transaction whose insert of change idx the database
// refused on a duplicate key. A row that is missing cannot be locked, so
// another transaction (very often the same push, sent twice by a device
// that reconnected) may have inserted the same key after this one looked
// for it; the insert then fails on the primary key although nothing is
// wrong with the change. The push runs once more as a fresh transaction,
// which finds the row and decides the change against it as for any existing
// row. An insert refused a second time is refused for a reason of its own
// (another unique index holds one of its values) and its rejection stands.
type insertRace struct{ idx int }

func (e *insertRace) Error() string { return "an insert met a constraint; the push is decided again" }

// racedInsert reports whether err is the database refusing an insert on a
// duplicate key for the first time in this push. Other refusals (a check, a
// validator) would be the same on a second try and are not tried again.
func racedInsert(w connector.Write, idx int, raced map[int]bool, err error) bool {
	var ce *connector.ConstraintError
	return w.Insert && !raced[idx] && errors.As(err, &ce) && ce.Unique
}

// pushBatches runs a push in one transaction. On a database where a
// refused write aborts the whole transaction (docs/design/mongodb.md 8.4)
// the refused change is recorded as rejected and the push runs again
// without it, as a fresh transaction that reads and decides every other
// change again; after a second abort the rest run one transaction per
// change. A push with no refusal is one transaction.
func (p *Pusher) pushBatches(ctx context.Context, bw connector.BatchWriter, set scope.Set, changes []PushChange) ([]Result, error) {
	var refused map[int]Result
	raced := map[int]bool{}
	for {
		out, err := withRetry(ctx, p, func() ([]Result, error) { return p.pushBatch(ctx, bw, set, changes, refused, raced) })
		var ir *insertRace
		if errors.As(err, &ir) {
			raced[ir.idx] = true
			continue
		}
		var ab *abortedWrite
		if !errors.As(err, &ab) {
			return out, err
		}
		if refused == nil {
			refused = map[int]Result{}
		}
		refused[ab.idx] = ab.res
		if len(refused) >= 2 {
			return p.pushEach(ctx, set, changes, refused)
		}
	}
}

// pushEach applies the changes one transaction each, in the order they are
// decided; done holds the results of changes already decided.
func (p *Pusher) pushEach(ctx context.Context, set scope.Set, changes []PushChange, done map[int]Result) ([]Result, error) {
	out := make([]Result, len(changes))
	for _, i := range p.order(changes) {
		c := changes[i]
		if r, ok := done[i]; ok {
			out[i] = r
			continue
		}
		if i >= p.MaxChanges {
			out[i] = Result{Table: c.Table, Key: c.Key, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d changes per request", p.MaxChanges)}
			continue
		}
		r, err := withRetry(ctx, p, func() (Result, error) { return p.one(ctx, set, c, false) })
		if err != nil {
			return nil, err
		}
		out[i] = r
	}
	return out, nil
}

// pushBatch applies a push in one transaction: every change is checked,
// the rows it touches are read and locked with one query per table, each
// change is decided in memory in order, and the writes go to the database
// together. A change to a row an earlier change in the same push already
// wrote is decided after that write lands, against the row it produced.
//
// refused holds the changes an earlier attempt's database refused: their
// results stand and they are left out.
//
// raced holds the changes whose insert met a constraint in an earlier
// attempt (see insertRace); a first such refusal ends this attempt with an
// insertRace instead of a rejection.
func (p *Pusher) pushBatch(ctx context.Context, bw connector.BatchWriter, set scope.Set, changes []PushChange, refused map[int]Result, raced map[int]bool) ([]Result, error) {
	out := make([]Result, len(changes))
	var todo []prepared
	for i, c := range changes {
		if r, ok := refused[i]; ok {
			out[i] = r
			continue
		}
		if i >= p.MaxChanges {
			out[i] = Result{Table: c.Table, Key: c.Key, Status: Rejected, Reason: ReasonTooMany,
				Detail: fmt.Sprintf("over the limit of %d changes per request", p.MaxChanges)}
			continue
		}
		pr, done := p.prepare(c)
		if done != nil {
			out[i] = *done
			continue
		}
		pr.idx = i
		todo = append(todo, pr)
	}
	if len(todo) == 0 {
		return out, nil
	}
	// Parents first, so a child is decided after a parent it references
	// in the same push.
	sort.SliceStable(todo, func(a, b int) bool {
		return p.rank[todo[a].c.Table] < p.rank[todo[b].c.Table]
	})
	b, err := bw.BeginBatch(ctx)
	if err != nil {
		return nil, unavailable(err)
	}
	defer b.Rollback(ctx)

	// One locked read per table.
	keys := map[string][]string{}
	seen := map[string]bool{}
	for _, pr := range todo {
		if id := pr.c.Table + "\x00" + pr.key; !seen[id] {
			seen[id] = true
			keys[pr.c.Table] = append(keys[pr.c.Table], pr.key)
		}
	}
	rows := map[string]map[string]connector.Row{}
	for _, table := range sortedTableNames(keys) {
		got, err := b.Lock(ctx, table, keys[table])
		if err != nil {
			return nil, unavailable(err)
		}
		rows[table] = got
	}
	// The entries of the rows that are missing, one read per table: an
	// entry, live or deleted, says the row existed.
	existed := map[string]map[string]bool{}
	for _, table := range sortedTableNames(keys) {
		var missing []string
		for _, k := range keys[table] {
			if _, ok := rows[table][k]; !ok {
				missing = append(missing, k)
			}
		}
		if len(missing) == 0 {
			continue
		}
		got, err := b.Entries(ctx, table, missing)
		if err != nil {
			return nil, unavailable(err)
		}
		existed[table] = map[string]bool{}
		for k := range got {
			existed[table][k] = true
		}
	}

	// Decide in order, queueing writes. A second change to a row with a
	// queued write flushes the queue first, so it sees the written row.
	type queued struct {
		idx int
		res Result
	}
	var writes []connector.Write
	var pending []queued
	dirty := map[string]bool{}
	flush := func() error {
		if len(writes) == 0 {
			return nil
		}
		results, err := b.Apply(ctx, writes)
		if err != nil {
			var ae *connector.WriteAbortedError
			if errors.As(err, &ae) && ae.Index >= 0 && ae.Index < len(pending) {
				if racedInsert(writes[ae.Index], pending[ae.Index].idx, raced, ae.Err) {
					return &insertRace{idx: pending[ae.Index].idx}
				}
				if res, final := writeError(pending[ae.Index].res, ae.Err); final {
					return &abortedWrite{idx: pending[ae.Index].idx, res: res}
				}
			}
			return err
		}
		for i, q := range pending {
			r := results[i]
			if r.Err != nil {
				if racedInsert(writes[i], q.idx, raced, r.Err) {
					return &insertRace{idx: q.idx}
				}
				res, final := writeError(q.res, r.Err)
				if !final {
					return r.Err
				}
				out[q.idx] = res
				continue
			}
			q.res.Version, q.res.Row = r.Row.Version, Wire(r.Row.Values)
			out[q.idx] = q.res
			rows[writes[i].Table][writes[i].Key] = r.Row
		}
		writes, pending, dirty = nil, nil, map[string]bool{}
		return nil
	}
	// A scopeFk child's scope is its parent's, read here in the push's own
	// transaction under a share lock: a parent written earlier in this push
	// is visible, and a parent's scope cannot move between the check and
	// the commit. A cached or committed-elsewhere read could let a token
	// write a child under a parent that has just left its scope.
	parentKeys := map[string][]string{}
	for _, pr := range todo {
		fkCol, parent, isFk := pr.t.Fk()
		if !isFk {
			continue
		}
		vals := []map[string]any{pr.values}
		if cur, ok := rows[pr.c.Table][pr.key]; ok {
			vals = append(vals, map[string]any(cur.Values))
		}
		pinfo := p.tables[parent]
		for _, v := range vals {
			fv, ok := v[fkCol]
			if !ok || fv == nil || len(pinfo.PrimaryKey) != 1 {
				continue
			}
			k, err := keyString(pinfo, map[string]any{pinfo.PrimaryKey[0]: fv})
			if err != nil {
				continue
			}
			if _, locked := rows[parent][k]; !locked && !seen[parent+"\x00"+k] {
				seen[parent+"\x00"+k] = true
				parentKeys[parent] = append(parentKeys[parent], k)
			}
		}
	}
	shared := map[string]map[string]connector.Row{}
	for _, table := range sortedTableNames(parentKeys) {
		got, err := b.Share(ctx, table, parentKeys[table])
		if err != nil {
			return nil, unavailable(err)
		}
		shared[table] = got
	}
	// A row a scope check needs that was not read above (a grandparent)
	// is share-read here, in the same transaction, on first use.
	local := func(ctx context.Context, table, key string) (connector.Row, bool, error) {
		if r, ok := rows[table][key]; ok {
			return r, true, nil
		}
		if r, ok := shared[table][key]; ok {
			return r, true, nil
		}
		if seen[table+"\x00"+key] {
			// Locked or share-read in this transaction and not there.
			return connector.Row{}, false, nil
		}
		seen[table+"\x00"+key] = true
		got, err := b.Share(ctx, table, []string{key})
		if err != nil {
			return connector.Row{}, false, unavailable(err)
		}
		r, ok := got[key]
		if ok {
			if shared[table] == nil {
				shared[table] = map[string]connector.Row{}
			}
			shared[table][key] = r
		}
		return r, ok, nil
	}
	for _, pr := range todo {
		id := pr.c.Table + "\x00" + pr.key
		mustFlush := dirty[id]
		for _, parentID := range p.parentIDs(pr) {
			mustFlush = mustFlush || dirty[parentID]
		}
		if mustFlush {
			if err := flush(); err != nil {
				return nil, flushErr(err)
			}
		}
		current, exists := rows[pr.c.Table][pr.key]
		res, w, err := p.decide(ctx, set, pr, current, exists, existed[pr.c.Table][pr.key], local)
		if err != nil {
			return nil, unavailable(err)
		}
		if w == nil {
			out[pr.idx] = res
			continue
		}
		writes = append(writes, *w)
		pending = append(pending, queued{idx: pr.idx, res: res})
		dirty[id] = true
	}
	if err := flush(); err != nil {
		return nil, flushErr(err)
	}
	if err := b.Commit(ctx); err != nil {
		// The commit may or may not have landed. Either way the device
		// sends the push again: whatever did land comes back applied with
		// nothing written.
		return nil, unavailable(err)
	}
	return out, nil
}

// flushErr is a failed flush as pushBatch returns it: an aborted
// transaction as it is, for pushBatches to run again; anything else
// unavailable.
func flushErr(err error) error {
	var ab *abortedWrite
	var ir *insertRace
	if errors.As(err, &ab) || errors.As(err, &ir) {
		return err
	}
	return unavailable(err)
}

func sortedTableNames(m map[string][]string) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// prepared is a change that passed the checks needing no row: shape and
// writability. It carries what decide needs.
type prepared struct {
	idx    int
	t      config.Table
	c      PushChange
	key    string
	values map[string]any
	res    Result
	// sent and write are set with a StoredWireDecoder: the values as the
	// request carried them, converted again once the row has been read,
	// and the values to write, of which values holds the compared form.
	sent, write map[string]any
}

// prepare checks a change against the config and the catalog alone. It
// returns the change ready to decide, or its final result.
func (p *Pusher) prepare(c PushChange) (prepared, *Result) {
	res := Result{Table: c.Table, Key: c.Key}
	fail := func(r Result) (prepared, *Result) { return prepared{}, &r }

	// 1. Shape.
	t, ok := p.cfg.Tables[c.Table]
	if !ok {
		return fail(reject(res, ReasonMalformed, fmt.Sprintf("table %q is not configured", c.Table)))
	}
	info := p.tables[c.Table]
	key, err := keyString(info, c.Key)
	if err != nil {
		return fail(reject(res, ReasonMalformed, err.Error()))
	}
	pk := info.PrimaryKey[0]
	res.Key = map[string]any{pk: key}
	if len(c.Values) == 0 {
		return fail(reject(res, ReasonMalformed, "values is required and must not be empty"))
	}
	values := make(map[string]any, len(c.Values))
	var sent, write map[string]any
	if p.stored != nil {
		sent, write = make(map[string]any, len(c.Values)), make(map[string]any, len(c.Values))
	}
	for col, v := range c.Values {
		if _, exists := info.Columns[col]; !exists && !info.ColumnsUnknown && !info.OpenColumns {
			return fail(reject(res, ReasonMalformed, fmt.Sprintf("column %q does not exist", col)))
		}
		if t.Excluded(col) {
			return fail(reject(res, ReasonExcluded, fmt.Sprintf("column %q is excluded from sync", col)))
		}
		if col == pk {
			// The key in values, if sent, must be the same row.
			if k, err := keyString(info, map[string]any{pk: v}); err != nil || k != key {
				return fail(reject(res, ReasonMalformed, fmt.Sprintf("values.%s does not match key", pk)))
			}
			continue
		}
		if p.stored != nil {
			w, r, err := p.stored.FromWireAs(v, col, info.Columns[col], nil)
			if err != nil {
				return fail(reject(res, ReasonMalformed, fmt.Sprintf("column %q is %v", col, err)))
			}
			sent[col], write[col], values[col] = v, w, r
			continue
		}
		if v, err = p.wire.FromWire(v, info.Columns[col]); err != nil {
			return fail(reject(res, ReasonMalformed, fmt.Sprintf("column %q is %v", col, err)))
		}
		values[col] = v
	}
	// 2. Writable.
	if !p.cfg.PushEnabled() || !t.IsWritable() {
		return fail(reject(res, ReasonReadOnly, "table does not accept client writes"))
	}
	return prepared{t: t, c: c, key: key, values: values, res: res, sent: sent, write: write}, nil
}

// one applies a single change in its own transaction, for connectors that
// cannot batch. again says an insert of this change already met a
// constraint once (see insertRace).
func (p *Pusher) one(ctx context.Context, set scope.Set, c PushChange, again bool) (Result, error) {
	pr, done := p.prepare(c)
	if done != nil {
		return *done, nil
	}
	tx, err := p.writer.Begin(ctx)
	if err != nil {
		return Result{}, unavailable(err)
	}
	defer tx.Rollback()
	current, exists, err := tx.Get(ctx, c.Table, pr.key)
	if err != nil {
		return Result{}, unavailable(err)
	}
	existed := false
	if !exists {
		if _, existed, err = tx.EntryAny(ctx, c.Table, pr.key); err != nil {
			return Result{}, unavailable(err)
		}
	}
	shared := func(ctx context.Context, table, key string) (connector.Row, bool, error) {
		r, ok, err := tx.Share(ctx, table, key)
		if err != nil {
			return connector.Row{}, false, unavailable(err)
		}
		return r, ok, nil
	}
	res, w, err := p.decide(ctx, set, pr, current, exists, existed, shared)
	if err != nil {
		return Result{}, unavailable(err)
	}
	if w == nil {
		return res, nil
	}
	var row connector.Row
	if w.Insert {
		row, err = tx.Insert(ctx, w.Table, w.Values)
	} else {
		row, err = tx.Update(ctx, w.Table, w.Key, w.Values)
	}
	if err != nil {
		if !again && racedInsert(*w, 0, nil, err) {
			tx.Rollback()
			return p.one(ctx, set, c, true)
		}
		res, final := writeError(res, err)
		if !final {
			return Result{}, unavailable(err)
		}
		return res, nil
	}
	if err := tx.Commit(); err != nil {
		return Result{}, unavailable(err)
	}
	res.Version, res.Row = row.Version, Wire(row.Values)
	return res, nil
}

// decide makes every choice for one change from the row as it stands,
// and returns either the final result or the write to perform with the
// result it will have once written (its Version filled in then).
//
// current and exists are the live row, locked. existed says the row,
// missing now, has an entry in since_changes. rows reads the other rows a
// scope check needs, in the push's transaction under a share lock, and
// finds those this push has already read or written, so a new child can be
// checked against a parent created earlier in the push.
func (p *Pusher) decide(ctx context.Context, set scope.Set, pr prepared, current connector.Row, exists, existed bool, rows lookup) (Result, *connector.Write, error) {
	t, c, key, values, res := pr.t, pr.c, pr.key, pr.values, pr.res
	info := p.tables[c.Table]
	pk := info.PrimaryKey[0]

	if !exists {
		// A new row, or a create the device is retrying after the server
		// deleted it. An entry in since_changes (deleted, or live because
		// the feed has not recorded the delete yet) proves the row existed,
		// and so does a version the device received for it, which outlives
		// a purged entry: either way the row is not brought back.
		if existed || c.Version != "" {
			res.Status = Gone
			return res, nil, nil
		}
		if err := p.insertScope(ctx, t, set, values, rows); err != nil {
			if errors.Is(err, ErrUnavailable) {
				return res, nil, err
			}
			return reject(res, ReasonScope, err.Error()), nil, nil
		}
		// A column the database role may not insert is left to its default
		// when the device sends it empty, and refused otherwise.
		var protected []string
		for col, v := range values {
			if info.Columns[col].NoInsert {
				if v == nil {
					delete(values, col)
					continue
				}
				protected = append(protected, col)
			}
		}
		if len(protected) > 0 {
			return reject(res, ReasonReadOnly, readOnlyDetail(protected)), nil, nil
		}
		row := make(map[string]any, len(values)+1)
		for col, v := range values {
			if pr.write != nil {
				v = pr.write[col]
			}
			row[col] = v
		}
		row[pk] = key
		res.Status, res.Applied = Applied, sortedKeys(values)
		return res, &connector.Write{Table: c.Table, Key: key, Insert: true, Values: row}, nil
	}

	// The row exists. Outside the token's scope it is indistinguishable
	// from a row the device may not touch.
	inScope, err := p.rowInScope(ctx, t, set, current, rows)
	if err != nil {
		return res, nil, unavailable(err)
	}
	if !inScope {
		return reject(res, ReasonScope, "row is outside the token's scope"), nil, nil
	}

	// A connector whose stored values carry their types converts what was
	// sent again, now that the row is known (a stored date stays a date).
	write := pr.write
	if p.stored != nil {
		values, write = make(map[string]any, len(pr.sent)), make(map[string]any, len(pr.sent))
		for col, v := range pr.sent {
			w, r, err := p.stored.FromWireAs(v, col, info.Columns[col], &current)
			if err != nil {
				return reject(res, ReasonMalformed, fmt.Sprintf("column %q is %v", col, err)), nil, nil
			}
			values[col], write[col] = r, w
		}
	}

	// Columns that already hold the device's value need nothing.
	changed := map[string]any{}
	for col, v := range values {
		if !sameValue(current.Values[col], v) {
			changed[col] = v
		}
	}
	if len(changed) == 0 {
		// Already there: a retry of a push that landed, or a row the
		// device never changed. Applied under every strategy.
		res.Status, res.Version, res.Row = Applied, current.Version, Wire(current.Values)
		return res, nil, nil
	}

	// The strategy decides whether the incoming row replaces this one.
	switch t.Resolution.Strategy {
	case config.StrategyCreateOnly:
		return conflictResult(res, current), nil, nil
	case config.StrategyLatest:
		ts := t.Resolution.Timestamp
		incoming, ok := timeAt(values, ts)
		if !ok {
			return reject(res, ReasonMalformed, fmt.Sprintf("the row carries no readable %s; the latest strategy compares it", ts)), nil, nil
		}
		stored, ok := timeAt(map[string]any(current.Values), ts)
		if !ok || incoming.Before(stored) {
			// The database's row is later, or has no time to compare: it
			// stays.
			return conflictResult(res, current), nil, nil
		}
	}

	// Scope is the server's: a device may send the scope columns but never
	// change them.
	for col := range changed {
		if t.UsesScopeColumn(col) {
			return reject(res, ReasonScope, fmt.Sprintf("scope column %q cannot be changed by a client", col)), nil, nil
		}
		if fkCol, _, isFk := t.Fk(); isFk && col == fkCol {
			return reject(res, ReasonScope, fmt.Sprintf("%q carries this row's scope and cannot be changed by a client", fkCol)), nil, nil
		}
	}
	var protected []string
	for col := range changed {
		if info.Columns[col].NoUpdate {
			protected = append(protected, col)
		}
	}
	if len(protected) > 0 {
		return reject(res, ReasonReadOnly, readOnlyDetail(protected)), nil, nil
	}
	res.Status, res.Applied = Applied, sortedKeys(changed)
	if write != nil {
		for col := range changed {
			changed[col] = write[col]
		}
	}
	return res, &connector.Write{Table: c.Table, Key: key, Values: changed}, nil
}

// ---- helpers ----

// timeAt reads the time a row carries in column, or column.key inside a
// json column. ok is false when it is missing or not a time.
func timeAt(row map[string]any, column string) (time.Time, bool) {
	base, key, isPath := config.SplitScope(column)
	v, present := row[base]
	if !present || v == nil {
		return time.Time{}, false
	}
	if isPath {
		doc, ok := v.(map[string]any)
		if !ok {
			return time.Time{}, false
		}
		v = doc[key]
	}
	switch x := v.(type) {
	case time.Time:
		return x, true
	case version.Date:
		return time.Time(x), true
	case string:
		return parseTime(x)
	}
	return time.Time{}, false
}

// timeLayouts are the spellings of a moment that brownfield columns and
// devices use: RFC 3339 with or without a zone, with a space instead of the
// T, and a bare date. A time without a zone is read as UTC.
var timeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

func parseTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, l := range timeLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func (p *Pusher) insertScope(ctx context.Context, t config.Table, set scope.Set, values map[string]any, rows lookup) error {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v, ok := values[fkCol]
		if !ok || v == nil {
			return fmt.Errorf("%q is required: it carries the row's scope", fkCol)
		}
		key, err := keyString(p.tables[parent], map[string]any{p.tables[parent].PrimaryKey[0]: v})
		if err != nil {
			return fmt.Errorf("%s: %w", fkCol, err)
		}
		ok, err = p.parentVisible(ctx, parent, key, set, rows, 0)
		if err != nil {
			return err
		}
		if !ok {
			return parentError(fkCol, v, parent)
		}
		return nil
	}
	sr := scope.RowFrom(t, values)
	for _, col := range t.ScopeColumns() {
		v, ok := sr[col]
		if !ok {
			return fmt.Errorf("scope column %q is required on insert", col)
		}
		if v != set[col] {
			return fmt.Errorf("%s=%v is outside the token's scope", col, v)
		}
	}
	return nil
}

// parentVisible reports whether the row of table with key exists and is in
// the token's scope: through its own scope columns, or, for a scopeFk
// table, through its parent. The row is read through rows, in the push's
// transaction under a share lock (or as this push wrote it), so its scope
// cannot move before the push commits. A read that failed is
// ErrUnavailable.
func (p *Pusher) parentVisible(ctx context.Context, table, key string, set scope.Set, rows lookup, depth int) (bool, error) {
	if depth > len(p.cfg.Tables) {
		return false, nil
	}
	pt, configured := p.cfg.Tables[table]
	if !configured {
		return false, nil
	}
	row, ok, err := rows(ctx, table, key)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	vals := map[string]any(row.Values)
	if fkCol, grand, isFk := pt.Fk(); isFk {
		v, ok := vals[fkCol]
		if !ok || v == nil {
			return false, nil
		}
		gk, err := keyString(p.tables[grand], map[string]any{p.tables[grand].PrimaryKey[0]: v})
		if err != nil {
			return false, nil
		}
		return p.parentVisible(ctx, grand, gk, set, rows, depth+1)
	}
	if len(pt.ScopeColumns()) == 0 {
		return true, nil
	}
	return scope.Matches(pt, set, scope.RowFrom(pt, vals)), nil
}

// lookup reads a row a change depends on, in the push's transaction under a
// share lock: exists says whether it is there. An error is ErrUnavailable.
type lookup func(ctx context.Context, table, key string) (row connector.Row, exists bool, err error)

// parentError names a parent the change cannot use. A missing parent and
// one outside the token's scope read the same, so the answer does not
// reveal which rows exist elsewhere.
func parentError(col string, v any, parent string) error {
	return fmt.Errorf("%s=%v: no such %s row in the token's scope (deleted, or never visible to this token)", col, v, parent)
}

// readOnlyDetail names the columns a change wrote that the server's
// database role may not write.
func readOnlyDetail(cols []string) string {
	sort.Strings(cols)
	if len(cols) == 1 {
		return fmt.Sprintf("column %q is read-only to devices", cols[0])
	}
	return fmt.Sprintf("columns %s are read-only to devices", strings.Join(cols, ", "))
}

// parentIDs lists the rows a change references in other configured
// tables, through scopeFk or a declared foreign key, as table and key
// joined by a NUL. A child is decided after any of them written earlier in
// the same push has reached the database.
func (p *Pusher) parentIDs(pr prepared) []string {
	var ids []string
	add := func(col, parent string) {
		v, ok := pr.values[col]
		pinfo, configured := p.tables[parent]
		if !ok || v == nil || !configured || len(pinfo.PrimaryKey) != 1 {
			return
		}
		if key, err := keyString(pinfo, map[string]any{pinfo.PrimaryKey[0]: v}); err == nil {
			ids = append(ids, parent+"\x00"+key)
		}
	}
	if fkCol, parent, isFk := pr.t.Fk(); isFk {
		add(fkCol, parent)
	}
	for _, fk := range p.tables[pr.c.Table].ForeignKeys {
		if len(fk.Columns) == 1 {
			add(fk.Columns[0], fk.TargetTable)
		}
	}
	return ids
}

func (p *Pusher) rowInScope(ctx context.Context, t config.Table, set scope.Set, row connector.Row, rows lookup) (bool, error) {
	if fkCol, parent, isFk := t.Fk(); isFk {
		v := row.Values[fkCol]
		if v == nil {
			return false, nil
		}
		key, err := keyString(p.tables[parent], map[string]any{p.tables[parent].PrimaryKey[0]: v})
		if err != nil {
			return false, nil
		}
		return p.parentVisible(ctx, parent, key, set, rows, 0)
	}
	return scope.Matches(t, set, scope.RowFrom(t, map[string]any(row.Values))), nil
}

func keyString(info config.TableInfo, key map[string]any) (string, error) {
	if len(info.PrimaryKey) == 0 {
		return "", errors.New("table has no primary key")
	}
	parts := make([]string, len(info.PrimaryKey))
	for i, col := range info.PrimaryKey {
		v, ok := key[col]
		if !ok || v == nil {
			return "", fmt.Errorf("key is missing primary key column %q", col)
		}
		s := asString(v)
		if c, ok := info.Columns[col]; ok && c.Kind == config.KindUUID {
			canon, err := canonicalID(c.Type, s)
			if err != nil {
				return "", fmt.Errorf("primary key %q: %w", col, err)
			}
			s = canon
		}
		parts[i] = s
	}
	return connector.JoinKey(parts), nil
}

// canonicalID writes a client's identifier the way the database returns
// it, so the same row is the same key however the client spelled it: a
// UUID as lowercase 8-4-4-4-12 (braces, missing dashes and capitals
// accepted), an ObjectId as 24 lowercase hex digits.
func canonicalID(typ, s string) (string, error) {
	t := strings.ToLower(strings.TrimSpace(s))
	if typ == "objectId" {
		if len(t) != 24 || !isHex(t) {
			return "", fmt.Errorf("%q is not an ObjectId", s)
		}
		return t, nil
	}
	t = strings.TrimSuffix(strings.TrimPrefix(t, "{"), "}")
	t = strings.ReplaceAll(t, "-", "")
	if len(t) != 32 || !isHex(t) {
		return "", fmt.Errorf("%q is not a UUID", s)
	}
	return t[0:8] + "-" + t[8:12] + "-" + t[12:16] + "-" + t[16:20] + "-" + t[20:32], nil
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// reject turns a result into a refusal. Anything decided before the
// refusal is dropped: nothing from this change was written.
func reject(r Result, reason Reason, detail string) Result {
	r.Status, r.Reason, r.Detail = Rejected, reason, detail
	r.Applied, r.Row = nil, nil
	return r
}

func writeError(r Result, err error) (Result, bool) {
	var ce *connector.ConstraintError
	if errors.As(err, &ce) {
		res := reject(r, ReasonConstraint, ce.Detail)
		res.LogDetail = ce.LogDetail
		return res, true
	}
	var po *connector.PolicyError
	if errors.As(err, &po) {
		return reject(r, ReasonScope, "a row-level security policy refused this write: "+po.Detail), true
	}
	// A column the database role may not write (a column-level grant
	// leaves it out) is read-only to devices. Push checks the grants it
	// read at startup first; this catches one granted away since.
	var pe *connector.PermissionError
	if errors.As(err, &pe) {
		return reject(r, ReasonReadOnly, fmt.Sprintf("%s; this change writes %s", pe.Detail, strings.Join(r.Applied, ", "))), true
	}
	// Anything else (a dropped connection, a deadlock, a serialization
	// failure) says nothing about the change itself: the request fails as
	// a whole and is retried.
	return r, false
}

func conflictResult(r Result, current connector.Row) Result {
	r.Status, r.Version, r.Current = Conflict, current.Version, Wire(current.Values)
	return r
}

// sameValue compares a column's value in the database's row with the
// pushed one, both in the form the connector reads the column in (the
// pushed one through its WireDecoder), by their canonical encoding.
func sameValue(a, b any) bool {
	return len(version.Diff(version.Row{"v": a}, version.Row{"v": b})) == 0
}

func asString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return string(x)
	case float64:
		if x == float64(int64(x)) {
			return fmt.Sprintf("%d", int64(x))
		}
		return fmt.Sprint(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(v)
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}
