package mongodb

// The MongoDB change feed (docs/design/mongodb.md, section 4): a
// database-level change stream turned into since_changes through the
// shared feed core (the lease, the start-of-session decisions, the
// applier, housekeeping and the progress gauges). This file opens and
// follows the stream, reads the documents of each group at its commit
// time and records the feed position.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
	"github.com/since-sync/since/internal/observe"
	"github.com/since-sync/since/internal/version"
)

// Server error codes of the change stream and of reads at a cluster time.
const (
	codeSnapshotTooOld      = 239
	codeSnapshotUnavailable = 246
	codeInvalidResumeToken  = 260
	codeStreamFatal         = 280
	codeHistoryLost         = 286
)

// historyLostReason starts the rebuild mark of a start whose recorded
// resume token no longer resumes (design 4.8).
const historyLostReason = "change stream history lost: the recorded resume token no longer resumes, possibly a restore; starting a new generation and rebuilding from collections"

// restoredReason starts the rebuild mark of a replayed drop of
// since_changes or since_locks while since_changes is there again: a
// restore of the whole database (design 9.2).
const restoredReason = "since_changes was dropped and is there again, possibly a restore of the whole database; starting a new generation and rebuilding from collections"

// collectionGoneReason starts the rebuild mark of a synced collection that
// was dropped or renamed, or of a stream that was invalidated (design 4.7).
const collectionGoneReason = "a synced collection was dropped or renamed"

// errRestart ends a session that set a rebuild mark from a stream event:
// the next session rebuilds and resumes after the event, at once.
var errRestart = errors.New("the stream resumes after a rebuild")

// defaultSnapshotWindow is the server's default
// minSnapshotHistoryWindowInSeconds.
const defaultSnapshotWindow = 300 * time.Second

// Feed follows the application database's change stream into
// since_changes. Each group of events (a source transaction, design 4.3)
// is applied through the applier with the documents read at its commit
// time, and its token is recorded in the transaction that moves
// applied_through, so a restart resumes exactly.
type Feed struct {
	cat *Catalog
	cfg *config.Config
	log *slog.Logger
	// db is the application database on the catalog's client, majority
	// reads on the primary.
	db *mongo.Database

	// MinBackoff and MaxBackoff bound the reconnect delay. Defaults 1s and
	// feed.maxBackoffSeconds (30s).
	MinBackoff, MaxBackoff time.Duration
	// StatusInterval paces the recording of an idle stream's token
	// (design 4.6). Default 10s.
	StatusInterval time.Duration
	// MaxAwait is how long an idle getMore waits (feed.maxAwaitMillis,
	// design 4.2). Default 500ms.
	MaxAwait time.Duration
	// Observe receives feed state and events. Optional.
	Observe *observe.Observer
	// DownAlert is how long the feed must be disconnected before it is
	// reported as down. Default 2 minutes.
	DownAlert time.Duration
	// after waits out a backoff (time.After); tests replace it.
	after func(d time.Duration) <-chan time.Time

	// side, applier and starter write since_changes, set by WriteChanges.
	side     *feedcore.Side
	applier  *apply.Applier
	starter  *feedcore.Starter
	progress *feedcore.Progress
	// fields tells bsonval.Row which fields make up a document's row, and
	// ids the _id type of each collection.
	fields map[string]bsonval.Fields
	ids    map[string]bsonval.IDType
	idErr  error

	// progressed is when the feed last applied a group or advanced its
	// position; Run tells a recovery from a failure loop by it.
	progressed time.Time
	// up is true while a session streams.
	up atomic.Bool
	// opened is the stream the session start opened, current whether its
	// first event is in hand; lostNow says the start found the history
	// lost.
	opened  *mongo.ChangeStream
	current bool
	lostNow bool
	// window is the server's snapshot history window; late is true while
	// documents are read at the current state (the fallback of 4.4), and
	// lagWarned while the lag warning stands.
	window          time.Duration
	late, lagWarned bool
	// keptAt is when an idle token was last recorded, ownAt the cluster
	// time of that write: a token not past it carries nothing new.
	keptAt time.Time
	ownAt  bson.Timestamp
	// nudgedAt is when the feed last made its idle write (4.3), and
	// nudgeOff says the role may not make it (logged once).
	nudgedAt time.Time
	nudgeOff bool
	// scan is the rebuild's scanner; beforePage, when set, runs before
	// each page it reads (tests slow a rebuild down with it).
	scan       *scanner
	beforePage func()
}

var (
	_ observe.FeedProgress = (*Feed)(nil)
	_ connector.FeedRunner = (*Feed)(nil)
)

// NewFeed builds a Feed over an open catalog.
func NewFeed(cat *Catalog, cfg *config.Config, log *slog.Logger) *Feed {
	if log == nil {
		log = slog.Default()
	}
	f := &Feed{cat: cat, cfg: cfg, log: log, progress: feedcore.NewProgress(),
		MinBackoff: time.Second, MaxBackoff: maxBackoff(cfg), StatusInterval: 10 * time.Second,
		MaxAwait: 500 * time.Millisecond, DownAlert: 2 * time.Minute, window: defaultSnapshotWindow,
		fields: map[string]bsonval.Fields{}, ids: map[string]bsonval.IDType{}}
	if cfg.Feed.MaxAwaitMillis > 0 {
		f.MaxAwait = time.Duration(cfg.Feed.MaxAwaitMillis) * time.Millisecond
	}
	if cfg.Feed.StatusSeconds > 0 {
		f.StatusInterval = time.Duration(cfg.Feed.StatusSeconds) * time.Second
	}
	if cat != nil && cat.conn != nil {
		f.db = storeDatabase(cat.conn.client, cat.db)
	}
	for _, name := range cfg.TableNames() {
		info := cat.tables[name]
		var declared []string
		if !info.ColumnsUnknown {
			for col := range info.Columns {
				declared = append(declared, col)
			}
		}
		f.fields[name] = bsonval.Fields{Declared: declared, Exclude: cfg.Tables[name].Exclude}
		t, err := bsonval.IDTypeOf(info.Columns["_id"].Type)
		if err != nil && f.idErr == nil {
			f.idErr = fmt.Errorf("collection %s: %w", name, err)
		}
		f.ids[name] = t
	}
	return f
}

// maxBackoff is the longest reconnect delay feed.maxBackoffSeconds allows.
func maxBackoff(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.Feed.MaxBackoffSeconds > 0 {
		return time.Duration(cfg.Feed.MaxBackoffSeconds) * time.Second
	}
	return time.Duration(config.DefaultMaxBackoffSeconds) * time.Second
}

// WriteChanges gives the feed the store it writes since_changes through:
// Run takes the writer lease as owner once and holds it across
// reconnects, and every group goes through the applier.
func (f *Feed) WriteChanges(store changes.Store, owner string) {
	c := f.cfg.Changes
	f.side = feedcore.NewSide(feedcore.SideOptions{Store: store, Owner: owner, Lease: c.Lease(), Renew: c.LeaseRenew(), TxLimit: c.Transaction(), Log: f.log})
	f.starter = &feedcore.Starter{
		Side: f.side, Config: f.cfg, Log: f.log,
		Position:   recordedToken,
		LostPrefix: historyLostReason,
		Cause:      rebuildCause,
		LostReason: func(pos, recorded string) string {
			return fmt.Sprintf("%s (recorded feed position %s, new position %s)", historyLostReason, recorded, pos)
		},
		EventAttrs: []any{"database", f.cat.db},
	}
	f.applier = apply.New(f.cfg, f.cat.tables, apply.Options{
		BatchRows:   c.BatchRows,
		ExtendEvery: c.Lease() / 2,
		KeyText:     parentKeyText,
		Log:         f.log,
	})
}

// parentKeyText renders a scopeFk field's value, as bsonval.Row reduced
// it, as the parent's key text: an ObjectId's hex, a UUID's text, a
// string as stored and an integer in decimal are what KeyText gives the
// parent's _id.
func parentKeyText(v any) string {
	if s, err := bsonval.KeyText(v); err == nil {
		return s
	}
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

// recordedToken reads the feed position since_changes recorded,
// {"token": <_data>, "at": ...}, as the token's _data.
func recordedToken(data json.RawMessage) (string, error) {
	var st struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return "", fmt.Errorf("since_changes feed position %s: %w", data, err)
	}
	if _, err := tokenTime(st.Token); err != nil {
		return "", fmt.Errorf("since_changes feed position: %w", err)
	}
	return st.Token, nil
}

// fatalError is a condition the feed must not retry.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// sideErr classifies a since_changes failure for Run: a missing
// since_changes is a setup problem, anything else ends the session.
func sideErr(err error) error {
	if errors.Is(err, changes.ErrNotSetUp) {
		var se *feedcore.SetupError
		if errors.As(err, &se) {
			return err
		}
		return &feedcore.SetupError{Err: err}
	}
	return err
}

// Run streams until ctx ends. It returns nil on cancellation, and an error
// only for conditions that cannot be retried; anything else reconnects
// with backoff while HTTP keeps serving from since_changes. It holds the
// writer lease for the life of the process (feedcore.Side).
func (f *Feed) Run(ctx context.Context) error {
	if f.side == nil {
		return &fatalError{errors.New("the feed has no since_changes store to write; call WriteChanges first")}
	}
	if f.db == nil {
		return &fatalError{errors.New("the MongoDB catalog has no connection")}
	}
	if f.idErr != nil {
		return &fatalError{f.idErr}
	}
	first := true
	backoff := f.MinBackoff
	var downSince time.Time
	alerted := false
	go f.side.Keep(ctx)
	defer f.side.Release()
	for {
		began := time.Now()
		err := f.side.Hold(ctx)
		streamed := false
		if err == nil {
			streamed, err = f.session(ctx)
		}
		f.Observe.FeedState(false)
		f.progress.Down()
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errRestart) {
			first = false
			continue
		}
		f.Observe.ChangesSessionFailed()
		if errors.Is(err, changes.ErrRestored) {
			f.side.NextCause(feedcore.CauseRestoreDetected)
		}
		if errors.Is(err, changes.ErrLeaseLost) || errors.Is(err, changes.ErrRestored) {
			f.side.Lost()
		}
		progressed := f.progressed.After(began)
		if progressed || downSince.IsZero() {
			downSince, alerted = time.Now(), false
		}
		if !alerted && time.Since(downSince) >= f.DownAlert {
			f.Observe.Critical(observe.FeedDown, "the change feed has been disconnected for "+time.Since(downSince).Round(time.Second).String(),
				"database", f.cat.db, "last error", fmt.Sprint(err))
			alerted = true
		}
		// since_changes not set up is fatal when the first session finds
		// it so before streaming (a missing setup); one that streamed and
		// then lost it (a dropped database) waits for the setup again.
		var fatal *fatalError
		var setup *feedcore.SetupError
		if errors.As(err, &fatal) || (first && !streamed && errors.As(err, &setup)) {
			return err
		}
		backoff = nextBackoff(streamed, notPrimary(err), backoff, f.MinBackoff, f.MaxBackoff)
		f.log.Error("feed disconnected; reconnecting", "err", err, "in", observe.Seconds(backoff))
		select {
		case <-ctx.Done():
			return nil
		case <-f.wait(backoff):
		}
		first = false
	}
}

func (f *Feed) wait(d time.Duration) <-chan time.Time {
	if f.after != nil {
		return f.after(d)
	}
	return time.After(d)
}

// notPrimary reports an error of a failover in progress (design 4.6): it
// ends by itself once a primary is elected, so it is retried every
// minimum interval without growing.
func notPrimary(err error) bool {
	switch codeOf(err) {
	case codeNotWritablePrimary, codePrimarySteppedDown, codeInterruptedReplSt, codeShutdownInProgress, codeNotPrimaryNoSecOK, codeNotPrimaryOrSecond:
		return true
	}
	return false
}

// nextBackoff is the reconnect backoff: reset to min after a session that
// streamed, stay at min during a failover, otherwise double, capped at max.
func nextBackoff(streamed, failover bool, current, min, max time.Duration) time.Duration {
	if streamed || failover {
		return min
	}
	return min2(current*2, max)
}

func min2(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

// streaming reports whether a session streams.
func (f *Feed) streaming() bool { return f.up.Load() }

// session runs one session: the start decisions, a pending rebuild, then
// the stream until it fails or ctx ends.
func (f *Feed) session(ctx context.Context) (streamed bool, err error) {
	sctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	f.side.Attach(stop)
	defer f.side.Attach(nil)
	defer func() {
		if cause := context.Cause(sctx); errors.Is(cause, changes.ErrLeaseLost) {
			err = cause
		}
	}()
	ctx = sctx
	defer f.closeOpened()

	f.readWindow(ctx)
	f.lostNow = false
	start, reason, err := f.starter.Start(ctx, f.Observe, f.cfg.Hash(f.cat.tables), f.streamStart)
	if err != nil {
		return false, sideErr(err)
	}
	if f.lostNow {
		// A stored token that no longer resumes is what a restore looks
		// like: give the lease up and take it again, so a new generation
		// starts after the counter as it stands (design 4.8).
		f.side.NextCause(feedcore.CauseTokenLost)
		f.side.Release()
		if err := f.side.Hold(ctx); err != nil {
			return false, err
		}
	}
	if reason != "" {
		f.closeOpened()
		if _, err := f.runRebuild(ctx, reason); err != nil {
			return false, sideErr(fmt.Errorf("since_changes rebuild: %w", err))
		}
	}
	cs, cur := f.opened, f.current
	f.opened = nil
	if cs == nil {
		if cs, err = f.watch(ctx, start); err != nil {
			return false, err
		}
	}
	defer cs.Close(context.WithoutCancel(ctx))
	f.up.Store(true)
	defer f.up.Store(false)
	f.log.Info("feed streaming", "database", f.cat.db, "from", start)
	f.Observe.FeedState(true)
	defer f.side.Housekeeping(ctx, f.cfg.Changes, f.Observe)()
	return true, f.stream(ctx, cs, cur, start)
}

func (f *Feed) closeOpened() {
	if f.opened != nil {
		f.opened.Close(context.Background())
		f.opened = nil
	}
}

// watch opens the stream after token (startAfter, which also takes an
// invalidate event's token), or at the current point when token is "".
func (f *Feed) watch(ctx context.Context, token string) (*mongo.ChangeStream, error) {
	opts := options.ChangeStream().SetMaxAwaitTime(f.MaxAwait)
	if token != "" {
		opts.SetStartAfter(bson.D{{Key: "_data", Value: token}})
	}
	return f.db.Watch(ctx, streamPipeline(f.cfg.TableNames()), opts)
}

// freshToken opens a stream with no events consumed and returns its
// post-batch resume token: the current point of the stream (T0, design 5).
func (f *Feed) freshToken(ctx context.Context) (string, error) {
	cs, err := f.watch(ctx, "")
	if err != nil {
		return "", err
	}
	defer cs.Close(context.WithoutCancel(ctx))
	tok := tokenData(cs.ResumeToken())
	if tok == "" {
		return "", errors.New("the change stream gave no resume token")
	}
	return tok, nil
}

// tokenData is the _data of a resume token document.
func tokenData(tok bson.Raw) string {
	s, _ := tok.Lookup("_data").StringValueOK()
	return s
}

// historyLost reports a stored token that no longer resumes: it left the
// oplog, or it is not valid for this deployment (design 4.8).
func historyLost(err error) bool {
	switch codeOf(err) {
	case codeHistoryLost, codeInvalidResumeToken, codeStreamFatal:
		return true
	}
	return false
}

// streamStart is the feed core's StreamStart: the stream resumes after the
// recorded token when it can. With none recorded, or one that no longer
// resumes (lost), it starts at the current point. The stream opened for
// the check is kept for the session, with its first event if one came.
func (f *Feed) streamStart(ctx context.Context, recorded string, found bool) (string, bool, error) {
	if !found {
		tok, err := f.freshToken(ctx)
		return tok, false, err
	}
	cs, err := f.watch(ctx, recorded)
	if err == nil {
		ok := cs.TryNext(ctx)
		if ok || cs.Err() == nil {
			f.opened, f.current = cs, ok
			return recorded, false, nil
		}
		err = cs.Err()
		cs.Close(context.WithoutCancel(ctx))
	}
	if !historyLost(err) {
		return "", false, err
	}
	f.lostNow = true
	tok, err := f.freshToken(ctx)
	return tok, true, err
}

// readWindow reads the server's snapshot history window for the gauges,
// 300 s when the role cannot read it.
func (f *Feed) readWindow(ctx context.Context) {
	var p struct {
		W int64 `bson:"minSnapshotHistoryWindowInSeconds"`
	}
	f.window = defaultSnapshotWindow
	cmd := bson.D{{Key: "getParameter", Value: 1}, {Key: "minSnapshotHistoryWindowInSeconds", Value: 1}}
	if err := f.db.Client().Database("admin").RunCommand(ctx, cmd).Decode(&p); err == nil && p.W > 0 {
		f.window = time.Duration(p.W) * time.Second
	}
	f.Observe.FeedSnapshotWindow(f.window)
}

// batchRows is changes.batchRows, or the applier's default.
func (f *Feed) batchRows() int {
	if n := f.cfg.Changes.BatchRows; n > 0 {
		return n
	}
	return apply.DefaultBatchRows
}

// stream follows the stream: events are grouped, complete groups are
// merged and applied once everything received is in hand, and an idle
// stream's token is recorded.
func (f *Feed) stream(ctx context.Context, cs *mongo.ChangeStream, cur bool, start string) error {
	var g grouper
	fPos := start
	inflight := false
	batch := f.batchRows()
	drain := func() error {
		for {
			gs := g.take(batch)
			if len(gs) == 0 {
				break
			}
			if gs[0].control {
				if err := f.control(ctx, gs[0].events[0]); err != nil {
					return err
				}
				continue
			}
			if err := f.applyRun(ctx, newRun(gs), &fPos); err != nil {
				return err
			}
		}
		if inflight && g.idle() {
			f.progress.Applied()
			inflight = false
		}
		return nil
	}
	for {
		if !cur && !cs.TryNext(ctx) {
			if err := cs.Err(); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			pbrt := tokenData(cs.ResumeToken())
			if err := g.batchEnd(pbrt); err != nil {
				return err
			}
			if err := drain(); err != nil {
				return err
			}
			idle := g.idle()
			f.progress.Keepalive(idle)
			if g.pending() != nil {
				f.nudgeCluster(ctx)
			}
			if idle {
				if err := f.recordIdle(ctx, pbrt, &fPos); err != nil {
					return sideErr(err)
				}
			}
			continue
		}
		cur = false
		ev, err := decodeEvent(cs.Current)
		if err == nil {
			err = f.checkKey(ev)
		}
		if err != nil {
			var kt *keyTypeError
			if errors.As(err, &kt) {
				feedcore.Critical(f.Observe, f.log, observe.UnsupportedKey, "a document's _id type is not supported; the feed stops before it until the document or the configuration is fixed",
					"collection", kt.coll, "err", kt.err.Error())
			}
			return err
		}
		if !inflight {
			f.progress.Began(ev.wall)
			inflight = true
		}
		if err := g.add(ev); err != nil {
			return err
		}
		if cs.RemainingBatchLength() == 0 {
			if err := g.batchEnd(tokenData(cs.ResumeToken())); err != nil {
				return err
			}
			if err := drain(); err != nil {
				return err
			}
		} else if g.readyDocs() >= batch {
			if err := drain(); err != nil {
				return err
			}
		}
	}
}

// checkKey refuses a document event whose _id is not of the collection's
// type (design 7.1, decision 6).
func (f *Feed) checkKey(ev event) error {
	if !ev.document() {
		return nil
	}
	want, ok := f.ids[ev.coll]
	if !ok {
		return nil
	}
	if ev.id.Type != idBSONType(want) {
		return &keyTypeError{coll: ev.coll, err: fmt.Errorf("_id is of type %s, the collection's is %s", ev.id.Type, want)}
	}
	return nil
}

// idBSONType is the BSON type of an _id type.
func idBSONType(t bsonval.IDType) bson.Type {
	switch t {
	case bsonval.IDUUID:
		return bson.TypeBinary
	case bsonval.IDString:
		return bson.TypeString
	case bsonval.IDInt32:
		return bson.TypeInt32
	case bsonval.IDInt64:
		return bson.TypeInt64
	}
	return bson.TypeObjectID
}

// control does what an event that is not a document change asks
// (design 4.7). The groups before it are applied already.
func (f *Feed) control(ctx context.Context, ev event) error {
	c := controlOf(ev, f.cfg.TableNames())
	switch c.kind {
	case ctlNotSetUp:
		return f.ownDropped(ctx, ev)
	case ctlRebuild:
		what := fmt.Sprintf("%s of %s", ev.op, ev.coll)
		if ev.to != "" {
			what += " to " + ev.to
		}
		if ev.op == "invalidate" {
			what = "the stream was invalidated"
		}
		reason := fmt.Sprintf("%s (%s)", collectionGoneReason, what)
		cause := feedcore.CauseCollectionDropped
		if ev.op == "rename" {
			cause = feedcore.CauseCollectionRenamed
		}
		f.log.Warn("a synced collection was dropped or renamed; rebuilding it before the stream resumes after the event",
			"event", ev.op, "collection", ev.coll, "to", ev.to, "tables", tablesText(c.tables), "cause", cause)
		if err := f.side.MarkRebuildAt(ctx, ev.token, reason, c.tables); err != nil {
			return sideErr(err)
		}
		f.progressed = time.Now()
		return errRestart
	}
	return nil
}

// ownDropped handles a drop or rename of since_changes or since_locks. When
// since_changes is not there now, the session ends as not set up and
// waits for the setup. When it is there again, the event is history the
// stream replays from a restored, older feed position (a whole-database
// mongorestore --drop, design 9.2): it is taken as a restore, as a token
// that no longer resumes is (4.8). The rebuild mark for every table is set
// from the event, the lease is given up so the next session starts a new
// generation after the counter as it stands, and the stream resumes after
// the event once the rebuild ran.
func (f *Feed) ownDropped(ctx context.Context, ev event) error {
	what := fmt.Sprintf("%s of %s", ev.op, ev.coll)
	if ev.to != "" {
		what += " to " + ev.to
	}
	reason := fmt.Sprintf("%s (%s, and since_changes is there again)", restoredReason, what)
	if err := f.side.MarkRebuildAt(ctx, ev.token, reason, nil); err != nil {
		if errors.Is(err, changes.ErrNotSetUp) {
			return &feedcore.SetupError{Err: fmt.Errorf("%s: %w", what, errNotSetUp)}
		}
		return sideErr(err)
	}
	feedcore.Critical(f.Observe, f.log, observe.RebuildNeeded, feedcore.RebuildNeededMessage,
		"why", reason, "cause", feedcore.CauseRestoreDetected, "from", ev.token, "database", f.cat.db)
	f.side.NextCause(feedcore.CauseRestoreDetected)
	f.side.Release()
	f.progressed = time.Now()
	return errRestart
}

// rebuildCause is the cause of a rebuild mark's reason, for the
// rebuild-needed event: a lost position, or a replayed drop of since_changes.
func rebuildCause(why string) string {
	switch {
	case strings.HasPrefix(why, historyLostReason):
		return feedcore.CauseTokenLost
	case strings.HasPrefix(why, restoredReason):
		return feedcore.CauseRestoreDetected
	}
	return ""
}

func tablesText(tables []string) any {
	if len(tables) == 0 {
		return "all"
	}
	return tables
}

// applyRun applies a run of merged groups as one source transaction,
// with the documents read at its last group's commit.
func (f *Feed) applyRun(ctx context.Context, r run, fPos *string) error {
	images, err := f.readImages(ctx, r)
	if err != nil {
		return err
	}
	if err := f.applyGone(ctx, r, images); err != nil {
		return err
	}
	txn := r.txn(images, f.rowOf)
	began := time.Now()
	first, _, err := f.applier.Apply(ctx, f.side, txn)
	if err != nil {
		if took := time.Since(began); took >= f.side.Lease() && ctx.Err() == nil {
			f.log.Error("a source transaction failed to apply after running longer than the writer lease; if it fails the same way again the feed is stuck on it",
				"token", r.last.token, "documents", len(r.docs), "elapsed", observe.Seconds(took), "lease", observe.Seconds(f.side.Lease()), "err", err)
		}
		return sideErr(fmt.Errorf("since_changes: %w", err))
	}
	if first == 0 {
		if err := f.side.CatchUpApplied(ctx); err != nil {
			return sideErr(fmt.Errorf("since_changes: %w", err))
		}
	}
	*fPos = r.last.token
	f.progressed = time.Now()
	return nil
}

// applyGone keeps the merging of groups from losing a delete. A document
// the run created (it had no live entry) and that, by the run's end, is
// deleted or in another scope would otherwise leave nothing in the scope
// it was created in, where a device that pushed it, or pulled it from
// the feed of another process, holds it. Postgres applies every source
// transaction by itself and always writes that delete; here the
// document as its first group left it is applied first, as a source
// transaction of its own that does not move the feed position, so the
// run then deletes or moves it as usual. Only documents whose events
// span more than one group, the first not a delete, are read again. Past
// the snapshot history window the earlier state is gone, and the
// coalescing of design 4.4 drops it with the intermediate versions.
func (f *Feed) applyGone(ctx context.Context, r run, images map[docRef]bson.Raw) error {
	var cand []runDoc
	for _, d := range r.docs {
		if d.multi && !d.firstDelete {
			cand = append(cand, d)
		}
	}
	if len(cand) == 0 {
		return nil
	}
	live, err := f.liveDocs(ctx, cand)
	if err != nil {
		return sideErr(fmt.Errorf("since_changes: %w", err))
	}
	byAt := map[bson.Timestamp][]runDoc{}
	var ats []bson.Timestamp
	for _, d := range cand {
		if live[d.ref()] {
			continue
		}
		if _, ok := byAt[d.first]; !ok {
			ats = append(ats, d.first)
		}
		byAt[d.first] = append(byAt[d.first], d)
	}
	var txn apply.Txn
	for _, at := range ats {
		docs := byAt[at]
		early, err := f.readAt(ctx, run{docs: docs}, &at)
		if snapshotGone(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, d := range docs {
			doc, ok := early[d.ref()]
			if !ok {
				continue
			}
			if fin, ok := images[d.ref()]; ok && f.sameScope(d.coll, doc, fin) {
				continue
			}
			if txn.CommitAt.IsZero() || d.firstWall.Before(txn.CommitAt) {
				txn.CommitAt = d.firstWall
			}
			txn.Changes = append(txn.Changes, apply.Change{Table: d.coll, Op: apply.Insert, Key: d.key, Values: f.rowOf(d.coll, doc)})
		}
	}
	if len(txn.Changes) == 0 {
		return nil
	}
	f.log.Debug("applying documents a run created and then deleted or moved", "documents", len(txn.Changes))
	if _, _, err := f.applier.Apply(ctx, f.side, txn); err != nil {
		return sideErr(fmt.Errorf("since_changes: %w", err))
	}
	return nil
}

// liveDocs reports which of docs have a live entry.
func (f *Feed) liveDocs(ctx context.Context, docs []runDoc) (map[docRef]bool, error) {
	byColl := map[string][]string{}
	for _, d := range docs {
		byColl[d.coll] = append(byColl[d.coll], d.key)
	}
	tx, err := f.side.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	out := map[docRef]bool{}
	for coll, keys := range byColl {
		got, err := tx.Lookup(ctx, coll, keys)
		if err != nil {
			return nil, err
		}
		for k := range got {
			out[docRef{coll, k}] = true
		}
	}
	return out, nil
}

// sameScope reports whether two states of a document of coll agree on
// the fields its scope comes from: its scope fields, or its scopeFk.
func (f *Feed) sameScope(coll string, a, b bson.Raw) bool {
	t := f.cfg.Tables[coll]
	ra, rb := f.rowOf(coll, a), f.rowOf(coll, b)
	for name := range t.Scopes {
		if !reflect.DeepEqual(ra[name], rb[name]) {
			return false
		}
	}
	for name := range t.ScopeFk {
		if !reflect.DeepEqual(ra[name], rb[name]) {
			return false
		}
	}
	return true
}

// rowOf is a document's row, as the version hashes it.
func (f *Feed) rowOf(coll string, doc bson.Raw) map[string]any {
	return map[string]any(bsonval.Row(doc, f.fields[coll]))
}

// docVersion is the version of a document of table as the feed computes
// it: the synced fields of its row.
func docVersion(cfg *config.Config, cat *Catalog, table string, doc bson.Raw) string {
	f := NewFeed(cat, cfg, nil)
	row := f.rowOf(table, doc)
	t := cfg.Tables[table]
	for k := range row {
		if t.Excluded(k) {
			delete(row, k)
		}
	}
	return version.Of(version.Row(row))
}

// snapshotGone reports a read at a cluster time the server no longer
// holds (design 4.4).
func snapshotGone(err error) bool {
	switch codeOf(err) {
	case codeSnapshotTooOld, codeSnapshotUnavailable:
		return true
	}
	return false
}

// readImages reads the documents of a run in one snapshot at its cluster
// time. Past the snapshot history window it reads them at the current
// majority point instead (the coalescing fallback of design 4.4), until a
// read at the commit succeeds again.
func (f *Feed) readImages(ctx context.Context, r run) (map[docRef]bson.Raw, error) {
	if len(r.docs) == 0 {
		return nil, nil
	}
	lag := time.Since(time.Unix(int64(r.at.T), 0))
	f.log.Debug("reading documents at their commit", "at", fmt.Sprint(r.at), "lag", observe.Seconds(lag), "documents", len(r.docs))
	f.Observe.FeedImageLag(lag)
	near := lag > f.window*8/10
	if near && !f.lagWarned {
		f.lagWarned = true
		f.snapshotWarning("the change feed is close to the server's snapshot history window: past it, documents are read at their current state rather than at their commit; raise minSnapshotHistoryWindowInSeconds",
			"lag", observe.Seconds(lag), "window", observe.Seconds(f.window))
	}
	at := r.at
	images, err := f.readAt(ctx, r, &at)
	if err == nil {
		if f.late {
			f.late = false
			f.log.Info("the change feed reads documents at their commit again", "event", observe.SnapshotWindow)
		}
		if !near {
			f.lagWarned = false
		}
		return images, nil
	}
	if !snapshotGone(err) {
		return nil, err
	}
	if !f.late {
		f.late = true
		f.snapshotWarning("the change feed is behind the server's snapshot history window: documents are read at their current state, coalescing later changes, until it catches up; raise minSnapshotHistoryWindowInSeconds",
			"lag", observe.Seconds(lag), "window", observe.Seconds(f.window))
	}
	f.Observe.FeedLateImages(len(r.docs))
	return f.readAt(ctx, r, nil)
}

// snapshotWarning logs a snapshot-window event at WARN and puts it in the
// digest.
func (f *Feed) snapshotWarning(msg string, attrs ...any) {
	f.log.Warn(msg, append([]any{"event", observe.SnapshotWindow}, attrs...)...)
	f.Observe.Warning(msg)
}

// readAt reads the documents of r in one snapshot session, at the cluster
// time at or, when at is nil, at the current majority point; batchRows
// keys per query.
func (f *Feed) readAt(ctx context.Context, r run, at *bson.Timestamp) (map[docRef]bson.Raw, error) {
	so := options.Session().SetSnapshot(true)
	if at != nil {
		so.SetSnapshotTime(*at)
	}
	sess, err := f.db.Client().StartSession(so)
	if err != nil {
		return nil, err
	}
	defer sess.EndSession(context.WithoutCancel(ctx))
	sctx := mongo.NewSessionContext(ctx, sess)
	byColl := map[string]bson.A{}
	var order []string
	for _, d := range r.docs {
		if _, ok := byColl[d.coll]; !ok {
			order = append(order, d.coll)
		}
		byColl[d.coll] = append(byColl[d.coll], d.id)
	}
	images := make(map[docRef]bson.Raw, len(r.docs))
	batch := f.batchRows()
	for _, coll := range order {
		ids := byColl[coll]
		for i := 0; i < len(ids); i += batch {
			chunk := ids[i:min(i+batch, len(ids))]
			if err := f.find(sctx, coll, chunk, images); err != nil {
				return nil, err
			}
		}
	}
	return images, nil
}

// find reads the documents of ids in coll into images.
func (f *Feed) find(ctx context.Context, coll string, ids bson.A, images map[docRef]bson.Raw) error {
	opts := options.Find()
	if p := f.projection(coll); len(p) > 0 {
		opts.SetProjection(p)
	}
	cur, err := f.db.Collection(coll).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}, opts)
	if err != nil {
		return err
	}
	defer cur.Close(context.WithoutCancel(ctx))
	for cur.Next(ctx) {
		doc := make(bson.Raw, len(cur.Current))
		copy(doc, cur.Current)
		key, err := bsonval.KeyText(doc.Lookup("_id"))
		if err != nil {
			return &keyTypeError{coll: coll, err: err}
		}
		images[docRef{coll, key}] = doc
	}
	return cur.Err()
}

// projection leaves out the top-level fields a collection excludes.
func (f *Feed) projection(coll string) bson.D {
	var p bson.D
	for _, name := range f.cfg.Tables[coll].Exclude {
		if name != "_id" && !strings.Contains(name, ".") {
			p = append(p, bson.E{Key: name, Value: 0})
		}
	}
	return p
}

// recordIdle records an idle stream's post-batch token as the feed
// position, at most once per StatusInterval and only when it has passed
// both the recorded position and the feed's own last such write (design
// 4.6).
func (f *Feed) recordIdle(ctx context.Context, pbrt string, fPos *string) error {
	if pbrt == "" || pbrt == *fPos || time.Since(f.keptAt) < f.StatusInterval {
		return nil
	}
	ts, err := tokenTime(pbrt)
	if err != nil {
		return err
	}
	if cur, err := tokenTime(*fPos); err == nil && !after(ts, cur) {
		return nil
	}
	if !after(ts, f.ownAt) {
		return nil
	}
	if err := f.side.SetFeedPosition(ctx, pbrt, ""); err != nil {
		return err
	}
	*fPos, f.keptAt, f.progressed = pbrt, time.Now(), time.Now()
	f.ownAt = f.lastWrite(ctx)
	return nil
}

// nudgeCluster moves the cluster time while a group is pending, so the
// stream's post-batch token passes the group within one max await instead
// of at the server's periodic no-op write (design 4.3). It is one tiny
// majority-acknowledged upsert of a fixed document of since_locks, which
// the stream's $match excludes: it makes no event, so it cannot wake the
// feed again, and it touches neither a lock bucket, the lease nor the
// counter. At most one per MaxAwait; a failure is only logged, the group
// then completes at the next periodic write as before.
func (f *Feed) nudgeCluster(ctx context.Context) {
	if f.nudgeOff || time.Since(f.nudgedAt) < f.MaxAwait {
		return
	}
	f.nudgedAt = time.Now()
	coll := f.db.Collection(changes.LocksCollection, options.Collection().SetWriteConcern(writeconcern.Majority()))
	_, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: idleDoc}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "at", Value: time.Now().UnixNano()}}}},
		options.UpdateOne().SetUpsert(true))
	if err == nil || ctx.Err() != nil {
		return
	}
	var ce mongo.CommandError
	if errors.As(err, &ce) && ce.Code == 13 {
		f.nudgeOff = true
		f.log.Warn("the role may not insert into "+changes.LocksCollection+", so the last change before an idle period waits for the server's periodic no-op write (up to 10 s); re-run since setup to grant it", "err", err)
		return
	}
	f.log.Debug("idle write failed", "err", err)
}

// idleDoc is the _id of the document nudgeCluster writes in since_locks,
// outside the integer ids of the lock buckets.
const idleDoc = "feed_idle"

// lastWrite is the cluster time of the primary's last write, read right
// after the feed's own: an idle token not past it carries nothing new.
func (f *Feed) lastWrite(ctx context.Context) bson.Timestamp {
	var hello struct {
		LastWrite struct {
			OpTime struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"opTime"`
		} `bson:"lastWrite"`
	}
	if err := f.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return bson.Timestamp{}
	}
	return hello.LastWrite.OpTime.TS
}

// CaughtUp reports whether the last getMore returned no events and no
// group is pending.
func (f *Feed) CaughtUp() bool { return f.progress.CaughtUp() }

// OldestUnapplied is the wall time of the oldest event not yet applied, or
// the start of the rebuild while one runs.
func (f *Feed) OldestUnapplied() (time.Time, bool) { return f.progress.OldestUnapplied() }

// LastKeepalive is when the last getMore returned with nothing pending.
func (f *Feed) LastKeepalive() time.Time { return f.progress.LastKeepalive() }

// LastApplied is the commit time of the last applied group and when it was
// applied.
func (f *Feed) LastApplied() (commitAt, appliedAt time.Time) { return f.progress.LastApplied() }
