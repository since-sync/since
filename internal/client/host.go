// Package client is the sync client core: it speaks the wire protocol and
// drives the order of operations, and keeps no storage of its own. Everything
// it needs from storage it gets through the Host hooks.
package client

import (
	"context"
	"encoding/json"
	"math/rand"
	"net/http"
	"time"
)

// Host is what an app (or the binary in replication mode) implements so the
// core can read and write its storage. Hooks are never called concurrently.
// Every hook honours ctx: when ctx ends it stops, leaves storage as it was
// before the call (a transaction is rolled back, never half committed) and
// returns ctx.Err().
//
// A failed Load, Pending or Token ends the cycle: the core reports one error
// event carrying the hook's error and Sync returns ErrCycleEnded. Nothing is
// retried within that cycle; the next Sync starts again from Load.
type Host interface {
	// Token returns a bearer token. With refresh true (after a 401) it must
	// return a new one. An error ends the cycle with an error event.
	Token(ctx context.Context, refresh bool) (string, error)
	// Load returns the stored state, read at the start of every cycle. An
	// error ends the cycle with an error event.
	Load(ctx context.Context) (State, error)
	// Apply runs one batch against the host's storage in one transaction:
	// all of it is stored or none of it. It returns pending rows dropped
	// because a parent was deleted. What each kind must do:
	//
	//   - discard: empty staging and clear Staged and StagedCount.
	//   - stage: add Changes to staging (not to the synced tables) and store
	//     Cursor as Staged and the new total as StagedCount. A failed stage
	//     is not retried: the cycle ends with an error event and the next
	//     cycle continues from what Load reports.
	//   - commit: when Staged is true, apply the staged entries first, then
	//     Changes, in server order; store Cursor; empty staging and clear
	//     Staged and StagedCount. With Sweep (the resync download is
	//     complete), delete every row still marked by begin-resync and clear
	//     the resync flag. A pending row whose parent a delete removed is
	//     dropped and returned.
	//   - begin-resync: mark every synced row, empty the cursor and staging,
	//     clear Staged and StagedCount, and store the resync flag.
	//
	// While the resync flag is set, a row a commit writes is unmarked in the
	// same transaction, so the sweep keeps it.
	//
	// A failed Apply (other than stage) is retried up to MaxApplyRetries
	// times, then the cycle ends with apply-failed.
	Apply(ctx context.Context, b Batch) (dropped []Local, err error)
	// Pending returns at most max pending rows following the resume point
	// after, with the table dependency order in PendingPage.Tables (or rows
	// already parents first). A row answered too large is reported with
	// push-too-large once per cycle and is not sent again until the host
	// changes it (a new Rev). The core keeps that memory for the life of the
	// process, so after a restart such a row is tried once more. An error
	// ends the cycle with an error event.
	Pending(ctx context.Context, after string, max int) (PendingPage, error)
	// Settle records one push response, in the order the rows were sent, in
	// one transaction, together with next as the resume point. Inside that
	// transaction it must durably record every outcome: applied (store
	// Version and Row, clear the pending mark unless the row changed since
	// it was sent, by Rev), conflict (store the current Row and Version),
	// rejected (restore the last synced row, or drop a row never synced) and
	// gone (drop the row). The core reports conflict, rejected and gone
	// events only after Settle returns, so an outcome lost by a crash is
	// pushed again, never reported without being stored.
	//
	// While the resync flag is set, every row Settle stores (applied,
	// conflict, and a rejected row's restore) is unmarked in the same
	// transaction. A resync interrupted later, even one that falls back and
	// commits page by page, then never sweeps a row the server just
	// confirmed.
	Settle(ctx context.Context, outcomes []Outcome, next string) error
	// Event reports something that happened. It must return quickly and must
	// not call Sync.
	Event(e Event)
}

// State is what the host has stored.
type State struct {
	Cursor    string // as stored by the last commit; "" for none
	Resyncing bool   // set by begin-resync, cleared by the sweep
	// Staged is the cursor stored with staging by the last stage batch, so a
	// restart can continue a pass from it. "" when staging is empty or the
	// host does not keep it; the core then discards staging and resumes from
	// Cursor.
	Staged string
	// StagedCount is the number of entries held in staging, so the staging
	// limit still counts them after a restart. Read only when Staged is set.
	StagedCount int
}

// Change is a pulled change, as the server sent it.
type Change struct {
	Table   string                     `json:"table"`
	Key     map[string]string          `json:"key"`               // primary key column to its canonical value
	Op      string                     `json:"op"`                // "upsert" or "delete"
	Version string                     `json:"version,omitempty"` // upserts only; opaque
	Row     map[string]json.RawMessage `json:"row,omitempty"`     // upserts only; every synced column
}

// Batch kinds.
const (
	KindDiscard     = "discard"
	KindStage       = "stage"
	KindCommit      = "commit"
	KindBeginResync = "begin-resync"
)

// Batch is one call to Apply.
type Batch struct {
	Kind    string   // "discard", "stage", "commit", "begin-resync"
	Changes []Change // stage and commit; in server order
	// Cursor on commit is the cursor to store. On stage it is the staged
	// cursor (the page's cursor), stored with the staging in the same
	// transaction so a restart continues from it.
	Cursor string
	Staged bool // commit: apply staged entries first
	Sweep  bool // commit: the resync download is complete
}

// Local is one pending row.
type Local struct {
	Table   string
	Key     map[string]string
	Values  map[string]json.RawMessage // the row whole, as stored
	Version string                     // last received; "" for a row never acknowledged
	Rev     string                     // host's edit marker for this row
	// Parent names the pending row this row depends on, when the server
	// cannot take this row before that one: set it only on a new row whose
	// parent is new too (never acknowledged), and leave it nil otherwise.
	// While the parent is held back as too large, the core holds this row
	// back as well, in the same cycle and later ones, reporting it with one
	// push-held event per cycle whose Row is this row and whose Detail names
	// the parent. Holding chains: a row whose parent is held is held too.
	Parent *RowRef
}

// RowRef names one row by table and primary key.
type RowRef struct {
	Table string
	Key   map[string]string
}

// PendingPage is one answer of Pending.
type PendingPage struct {
	Rows []Local
	Next string // the host's resume point after the last row; "" when Rows is empty
	// Tables is the table dependency order, parents first. The core sends
	// the page's rows in this order (a stable sort, so rows of one table
	// keep the page's order), and a split push sends its halves in order,
	// so a child never reaches the server before its parent. Rows of a
	// table not listed go after every listed table. Nil keeps the page's
	// own order, which must then already be parents first.
	Tables []string
}

// Push statuses.
const (
	StatusApplied  = "applied"
	StatusConflict = "conflict"
	StatusRejected = "rejected"
	StatusGone     = "gone"
)

// Outcome is the server's decision for one pushed row.
type Outcome struct {
	Sent    Local
	Status  string                     // "applied", "conflict", "rejected", "gone"
	Version string                     // applied, conflict
	Row     map[string]json.RawMessage // applied: the row as stored; conflict: current
	Reason  string                     // rejected
	Detail  string                     // rejected
}

// Event kinds.
const (
	EventSyncState       = "sync-state"
	EventProgress        = "progress"
	EventResyncRequired  = "resync-required"
	EventStagingOverflow = "staging-overflow"
	EventConflict        = "conflict"
	EventRejected        = "rejected"
	EventGone            = "gone"
	EventAuthFailed      = "auth-failed"
	EventPushRefused     = "push-refused"
	EventPushTooLarge    = "push-too-large"
	EventPushHeld        = "push-held"
	EventApplyFailed     = "apply-failed"
	EventTierRefused     = "tier-refused"
	EventOffline         = "offline"
	EventError           = "error"
)

// Event is what the core reports to the host. Only the fields that fit the
// kind are set.
type Event struct {
	Kind   string
	Synced bool   // sync-state
	Reason string // resync-required, rejected
	Detail string // auth-failed, push-refused, error, rejected, apply-failed, push-held (the parent)

	Progress         Progress // progress
	StagingOverflows int      // staging-overflow

	Outcome *Outcome // conflict, rejected, gone (from a push)
	Row     *Local   // rejected (a dropped pending child), push-too-large, push-held
	Batch   *Batch   // apply-failed
	Err     error    // apply-failed, error, offline
}

// Progress is first-sync progress. PagesTotal is 0 when unknown.
type Progress struct {
	PagesDone  int
	PagesTotal int
	Capped     bool
}

// Default values that are part of the contract.
const (
	DefaultLimit           = 500
	DefaultStagingLimit    = 5_000_000
	DefaultMaxApplyRetries = 3
	MaxPushRows            = 500
	MaxPushBytes           = 4 << 20
	CompressAbove          = 4 << 10
	ProtocolVersion        = "3"
)

// Clock is the time source; tests inject a fake one.
type Clock interface {
	Now() time.Time
	// Sleep waits d or until ctx ends, returning ctx.Err() in that case.
	Sleep(ctx context.Context, d time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Options configure a Client. Only BaseURL and Host are required.
type Options struct {
	BaseURL string // the server, for example https://sync.example.com
	Host    Host

	// DeviceID is sent as Since-Device unless TokenHasDevice is true.
	DeviceID       string
	TokenHasDevice bool

	Limit           int // pull page size; default 500
	StagingLimit    int // default 5,000,000; raise it, never lower it
	MaxApplyRetries int // default 3

	HTTPClient *http.Client // default: one with the contract's timeouts
	Clock      Clock        // default: the real clock
	Rand       *rand.Rand   // default: seeded from the time
	// Recorder, when set, is told of every random draw the core makes, so a
	// test can replay a run exactly. Nil records nothing.
	Recorder Recorder
}

func (o *Options) fill() {
	if o.Limit <= 0 {
		o.Limit = DefaultLimit
	}
	if o.StagingLimit <= 0 {
		o.StagingLimit = DefaultStagingLimit
	}
	if o.MaxApplyRetries <= 0 {
		o.MaxApplyRetries = DefaultMaxApplyRetries
	}
	if o.Clock == nil {
		o.Clock = realClock{}
	}
	if o.Rand == nil {
		o.Rand = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	if o.HTTPClient == nil {
		o.HTTPClient = defaultHTTPClient()
	}
}
