package sqlserver

// The SQL Server change feed (docs/design/sqlserver.md, section 4): Change
// Tracking polled every feed interval and turned into since_changes through
// the shared feed core (the lease, the start-of-session decisions, the
// applier, housekeeping and the progress gauges), as the MongoDB feed does.
//
// Each poll reads @to, then in one SNAPSHOT transaction the change list of
// every synced table since the previous poll's start (one poll of overlap,
// design 4.2), joined to the live rows through the primary key. A row that
// is there is an upsert with the row as the snapshot sees it, a row that
// is not is a delete; the operation letter is never trusted alone. The poll
// is one apply.Txn (design 4.3), applied with changed_at set to the time
// @to was read, and its position is recorded in the transaction that moves
// applied_through.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/apply"
	"github.com/since-sync/since/internal/changes/feedcore"
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	"github.com/since-sync/since/internal/connector/sqlserver/sqlval"
	"github.com/since-sync/since/internal/observe"
	"github.com/since-sync/since/internal/scope"
)

// Defaults of the poll (design 10.1 and 13.2).
const (
	// DefaultPollInterval is feed.pollMillis's default.
	DefaultPollInterval = time.Second
	// DefaultPollSnapshot is feed.pollSnapshotSeconds's default: how long
	// a poll's snapshot may stay open before the poll splits (design 4.4).
	DefaultPollSnapshot = 60 * time.Second
)

// HotRowPolls is how many polls in a row may postpone the same row because
// it changed again after the poll's @to (design 4.4): the poll after that
// many delivers it in the state its snapshot reads, newer than @to, and
// warns. A row updated faster than a poll can read it is then at most
// HotRowPolls poll intervals stale.
const HotRowPolls = 10

// historyLostReason starts the rebuild mark of tables whose Change Tracking
// history no longer reaches the recorded position (design 4.8).
const historyLostReason = "Change Tracking history lost: the minimum valid version of a synced table moved past the recorded feed position " +
	"(retention passed, a TRUNCATE, or Change Tracking turned off and on); rebuilding the tables it lost"

// restoredReason starts the rebuild mark of a start whose recorded position
// is ahead of the database's current version: the database went back.
const restoredReason = "the recorded feed position is ahead of Change Tracking's current version, possibly a restore; starting a new generation and rebuilding from the tables"

// errTableUntracked is a synced table whose minimum valid version is NULL:
// Change Tracking is off on it, or it is gone (design 4.7).
var errTableUntracked = errors.New("Change Tracking is off on a synced table, or the table is gone")

// ctPosition is a feed position: the version the last poll ended at and
// the version the poll after it reads from (design 4.2).
type ctPosition struct{ version, from int64 }

func (p ctPosition) String() string { return FeedPosition(p.version, p.from) }

func parsePosition(s string) (ctPosition, error) {
	v, f, err := ParseFeedPosition(s)
	return ctPosition{v, f}, err
}

// recordedPosition reads the feed position since_changes recorded,
// {"version": int, "from": int, "minValid": {table: int}}, as
// feedPositionText's text. A position of the first format has no
// minValid and reads as FeedPosition's text.
func recordedPosition(data json.RawMessage) (string, error) {
	var st struct {
		Version  *int64           `json:"version"`
		From     *int64           `json:"from"`
		MinValid map[string]int64 `json:"minValid"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return "", fmt.Errorf("since_changes feed position %s: %w", data, err)
	}
	if st.Version == nil || st.From == nil {
		return "", fmt.Errorf("since_changes feed position %s has no version and from", data)
	}
	pos := feedPositionText(*st.Version, *st.From, st.MinValid)
	if _, _, err := ParseFeedPosition(pos); err != nil {
		return "", fmt.Errorf("since_changes feed position %s: %w", data, err)
	}
	return pos, nil
}

// Feed polls Change Tracking into since_changes.
type Feed struct {
	cfg    *config.Config
	tables map[string]config.TableInfo
	log    *slog.Logger
	src    ctSource
	// order lists the configured tables, sorted; metaErr refuses the
	// configuration (a table without a primary key).
	order   []string
	metaErr error

	// PollInterval is the wait between polls (feed.pollMillis). Default
	// one second.
	PollInterval time.Duration
	// PollSnapshot bounds how long a poll's snapshot stays open before
	// the rest of the poll is read in fresh short snapshots
	// (feed.pollSnapshotSeconds, design 4.4). Default 60 seconds.
	PollSnapshot time.Duration
	// MinBackoff and MaxBackoff bound the reconnect delay. Defaults 1s and
	// feed.maxBackoffSeconds.
	MinBackoff, MaxBackoff time.Duration
	// StatusInterval paces the recording of a position that moved with no
	// synced change (design 4.6). Default feed.statusSeconds.
	StatusInterval time.Duration
	// Observe receives feed state and events. Optional.
	Observe *observe.Observer
	// DownAlert is how long the feed must be disconnected before it is
	// reported as down. Default 2 minutes.
	DownAlert time.Duration
	// after waits out a backoff or a poll interval; now is the clock of
	// the split. Tests replace both.
	after func(d time.Duration) <-chan time.Time
	now   func() time.Time
	// beforePage, when set, runs before each page of a poll or a rebuild
	// scan (tests slow a poll down with it).
	beforePage func()

	side     *feedcore.Side
	applier  *apply.Applier
	starter  *feedcore.Starter
	progress *feedcore.Progress
	wake     chan struct{}

	// pos is where the feed stands: the last poll's end and the version
	// the next poll reads from. recorded is what since_changes holds, and
	// keptAt when it was last written.
	pos, recorded ctPosition
	keptAt        time.Time
	// lastTo is the highest @to this process has read: a current version
	// below it means the database went back (design 4.8).
	lastTo int64
	// floors holds, per table rebuilt in this process, the version read
	// when its rebuild started. A table whose minimum valid version is
	// past the poll's start but not past its floor lost nothing the
	// rebuild did not cover: it is read from its minimum valid version
	// until the poll's start passes the floor.
	floors map[string]int64
	// minSeen holds, per table, the minimum valid version the last
	// successful poll (or the start) saw. A TRUNCATE sets the minimum valid
	// version to the current version without moving the current version
	// and without recording row deletes, so on a quiet database it can land
	// exactly on the poll's start, where the plain rule (lost only when past
	// the start) misses it. A minimum valid version that moved since it was
	// last seen and now equals the poll's start is therefore lost history
	// too. Retention cleanup also moves it, but to a version far below a
	// recent poll start; when it lands exactly there the cost is one
	// rebuild that writes nothing.
	//
	// It is recorded with every feed position (feedPositionText) and read
	// back at start, so a TRUNCATE or Change Tracking turned off and on
	// while Since was stopped is seen too: the minimum valid version then
	// moved past or onto the position the feed resumes from (design 4.8).
	// A poll compares it even when the current version did not move, since
	// on a quiet database the minimum valid version is the only thing that
	// does.
	minSeen map[string]int64
	// legacyStart is true while a start compares against a recorded
	// position of the first format, which has no minimum valid versions:
	// a table whose minimum valid version equals the resume point is then
	// taken as lost, at the cost of at most one rebuild of it.
	legacyStart bool
	// restoreNow and startLost are what streamStart found: the database
	// went back, or some tables lost their history. startSeen is the
	// minimum valid version of each table the start read.
	restoreNow bool
	startLost  []string
	startSeen  map[string]int64
	// hot counts, per row the last poll postponed, the polls in a row that
	// postponed it (HotRowPolls). It holds only the last poll's postponed
	// rows, so it stays as small as one poll.
	hot map[rowRef]int
	// splitWarned keeps the poll-split event to one per episode;
	// untracked holds the tables the untracked event was raised for.
	splitWarned bool
	untracked   map[string]bool

	// progressed is when the feed last applied a poll or recorded its
	// position; Run tells a recovery from a failure loop by it.
	progressed time.Time
	up         atomic.Bool
}

var (
	_ observe.FeedProgress = (*Feed)(nil)
	_ connector.FeedRunner = (*Feed)(nil)
)

// NewFeed builds a feed on db, the application database, for the
// configured tables as the catalog describes them. A table without a
// primary key, or with a key or column type the codec does not take, makes
// Run fail before it polls.
func NewFeed(db *sql.DB, cfg *config.Config, tables map[string]config.TableInfo, log *slog.Logger) *Feed {
	f := newFeed(nil, cfg, tables, log)
	metas := map[string]*tableMeta{}
	for _, name := range f.order {
		m, err := newTableMeta(cfg.SchemaOr("dbo"), name, cfg.Tables[name], tables[name])
		if err != nil {
			if f.metaErr == nil {
				f.metaErr = err
			}
			continue
		}
		metas[name] = m
	}
	f.src = &sqlSource{db: db, metas: metas}
	return f
}

// newFeed builds a feed on src.
func newFeed(src ctSource, cfg *config.Config, tables map[string]config.TableInfo, log *slog.Logger) *Feed {
	if log == nil {
		log = slog.Default()
	}
	f := &Feed{cfg: cfg, tables: tables, log: log, src: src, order: cfg.TableNames(),
		PollInterval: DefaultPollInterval, PollSnapshot: DefaultPollSnapshot,
		MinBackoff: time.Second, MaxBackoff: time.Duration(config.DefaultMaxBackoffSeconds) * time.Second,
		StatusInterval: 10 * time.Second, DownAlert: 2 * time.Minute,
		progress: feedcore.NewProgress(), wake: make(chan struct{}, 1),
		floors: map[string]int64{}, minSeen: map[string]int64{}, untracked: map[string]bool{}, hot: map[rowRef]int{}}
	slices.Sort(f.order)
	if cfg.Feed.MaxBackoffSeconds > 0 {
		f.MaxBackoff = time.Duration(cfg.Feed.MaxBackoffSeconds) * time.Second
	}
	if cfg.Feed.StatusSeconds > 0 {
		f.StatusInterval = time.Duration(cfg.Feed.StatusSeconds) * time.Second
	}
	return f
}

// WriteChanges gives the feed the store it writes since_changes through:
// Run takes the writer lease as owner once and holds it across
// reconnects, and every poll goes through the applier.
func (f *Feed) WriteChanges(store changes.Store, owner string) {
	c := f.cfg.Changes
	f.side = feedcore.NewSide(feedcore.SideOptions{Store: store, Owner: owner, Lease: c.Lease(), Renew: c.LeaseRenew(), TxLimit: c.Transaction(), Log: f.log})
	f.starter = &feedcore.Starter{
		Side: f.side, Config: f.cfg, Log: f.log,
		Position:   recordedPosition,
		LostPrefix: historyLostReason,
		Cause:      rebuildCause,
		LostReason: func(pos, recorded string) string {
			why := historyLostReason
			if f.restoreNow {
				why = restoredReason
			}
			return fmt.Sprintf("%s (recorded feed position %s, new position %s)", why, recorded, pos)
		},
	}
	f.applier = apply.New(f.cfg, f.tables, apply.Options{
		BatchRows:   c.BatchRows,
		ExtendEvery: c.Lease() / 2,
		Log:         f.log,
	})
}

// rebuildCause is the cause of a rebuild mark's reason, for the
// rebuild-needed event.
func rebuildCause(why string) string {
	switch {
	case strings.HasPrefix(why, historyLostReason):
		return feedcore.CauseTokenLost
	case strings.HasPrefix(why, restoredReason):
		return feedcore.CauseRestoreDetected
	}
	return ""
}

// Wake asks for a poll now rather than at the end of the interval (the
// on-demand polling of design 4.2). It never blocks.
func (f *Feed) Wake() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

func (f *Feed) clock() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func (f *Feed) wait(d time.Duration) <-chan time.Time {
	if f.after != nil {
		return f.after(d)
	}
	return time.After(d)
}

// batchRows is changes.batchRows, or the applier's default.
func (f *Feed) batchRows() int {
	if n := f.cfg.Changes.BatchRows; n > 0 {
		return n
	}
	return apply.DefaultBatchRows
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

// failover reports an error of a database that is failing over, restarting
// or throttling (design 4.6): it ends by itself, so it is retried every
// minimum interval without growing.
func failover(err error) bool {
	n := errorNumber(err)
	return unavailableNumbers[n] || (n == 0 && isNetwork(err))
}

// nextBackoff is the reconnect backoff: reset to min after a session that
// polled, stay at min during a failover, otherwise double, capped at max.
func nextBackoff(streamed, failingOver bool, current, lo, hi time.Duration) time.Duration {
	if streamed || failingOver {
		return lo
	}
	return min(current*2, hi)
}

// Run polls until ctx ends. It returns nil on cancellation, and an error
// only for conditions that cannot be retried; anything else reconnects
// with backoff while HTTP keeps serving from since_changes. It holds the
// writer lease for the life of the process (feedcore.Side).
func (f *Feed) Run(ctx context.Context) error {
	if f.side == nil {
		return &fatalError{errors.New("the feed has no since_changes store to write; call WriteChanges first")}
	}
	if f.metaErr != nil {
		return &fatalError{f.metaErr}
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
		f.Observe.ChangesSessionFailed()
		if errors.Is(err, changes.ErrRestored) {
			// The database went back: the next session starts a new
			// generation after the counter as it now stands, and decides
			// again from the restored feed position (design 4.8).
			f.side.NextCause(feedcore.CauseRestoreDetected)
			f.lastTo = 0
			clear(f.minSeen)
		}
		if errors.Is(err, changes.ErrLeaseLost) || errors.Is(err, changes.ErrRestored) {
			f.side.Lost()
		}
		if f.progressed.After(began) || downSince.IsZero() {
			downSince, alerted = time.Now(), false
		}
		if !alerted && time.Since(downSince) >= f.DownAlert {
			f.Observe.Critical(observe.FeedDown, "the change feed has been disconnected for "+time.Since(downSince).Round(time.Second).String(),
				"last error", fmt.Sprint(err))
			alerted = true
		}
		// since_changes or Change Tracking not set up is fatal when the
		// first session finds it so before polling; one that polled and
		// then lost it waits for the setup again.
		var fatal *fatalError
		var setup *feedcore.SetupError
		if errors.As(err, &fatal) || (first && !streamed && errors.As(err, &setup)) {
			return err
		}
		backoff = nextBackoff(streamed, failover(err), backoff, f.MinBackoff, f.MaxBackoff)
		f.log.Error("feed disconnected; reconnecting", "err", err, "in", observe.Seconds(backoff))
		select {
		case <-ctx.Done():
			return nil
		case <-f.wait(backoff):
		}
		first = false
	}
}

// session runs one session: the start decisions, a pending rebuild, then
// the polls until one fails or ctx ends.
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

	f.restoreNow, f.startLost = false, nil
	start, reason, err := f.starter.Start(ctx, f.Observe, f.cfg.Hash(f.tables), f.streamStart)
	if err != nil {
		return false, sideErr(err)
	}
	if f.restoreNow {
		// The recorded position is ahead of the database: it went back.
		// A new generation starts after the counter as it stands.
		f.side.NextCause(feedcore.CauseRestoreDetected)
		f.side.Release()
		if err := f.side.Hold(ctx); err != nil {
			return false, err
		}
	}
	pos, err := parsePosition(start)
	if err != nil {
		return false, err
	}
	f.pos, f.recorded, f.keptAt = pos, pos, time.Now()
	if len(f.startLost) > 0 {
		r, err := f.markLost(ctx, f.withChildren(f.startLost), f.positionText(pos, f.startSeen))
		if err != nil {
			return false, sideErr(err)
		}
		// The rebuild is marked: the lost tables' versions as now seen
		// are the reference from here on.
		maps.Copy(f.minSeen, f.startSeen)
		reason = r
	}
	if reason != "" {
		if _, err := f.runRebuild(ctx, reason); err != nil {
			return false, sideErr(fmt.Errorf("since_changes rebuild: %w", err))
		}
	}
	f.up.Store(true)
	defer f.up.Store(false)
	f.log.Info("feed polling Change Tracking", "from", f.pos.String(), "interval", observe.Seconds(f.PollInterval))
	f.Observe.FeedState(true)
	defer f.side.Housekeeping(ctx, f.cfg.Changes, f.Observe)()
	return true, f.stream(ctx)
}

// stream polls every PollInterval, or at once when woken.
func (f *Feed) stream(ctx context.Context) error {
	for {
		if err := f.poll(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.wake:
		case <-f.wait(f.PollInterval):
		}
	}
}

// streamStart is the feed core's StreamStart (design 4.1). With no
// position recorded it starts at the current version. A recorded position
// ahead of the current version means the database went back: it starts at
// the current version, lost, with a new generation. A position some
// tables can no longer serve is lost for those tables only, which the
// session marks for a rebuild after the start; when every table lost it,
// it is the whole-database lost path.
func (f *Feed) streamStart(ctx context.Context, recorded string, found bool) (string, bool, error) {
	cur, _, ok, err := f.src.current(ctx)
	if err != nil {
		return "", false, err
	}
	if !ok {
		return "", false, &feedcore.SetupError{Err: errChangeTrackingOff}
	}
	if f.lastTo > 0 && cur < f.lastTo {
		return "", false, fmt.Errorf("%w: Change Tracking's current version %d is below %d, which this feed has read: the database went back (a restore, or a failover that lost its tail)",
			changes.ErrRestored, cur, f.lastTo)
	}
	// here is the current version, with every table's minimum valid
	// version as it stands, for a start that rebuilds everything.
	here := func() (string, error) {
		seen, err := f.src.minValidAll(ctx, f.order)
		if err != nil {
			return "", err
		}
		return feedPositionText(cur, cur, seen), nil
	}
	if !found {
		h, err := here()
		return h, false, err
	}
	version, from, stored, err := parseFeedPositionText(recorded)
	if err != nil {
		return "", false, err
	}
	if version > cur {
		f.restoreNow = true
		clear(f.minSeen)
		h, err := here()
		return h, true, err
	}
	// What this process saw is at least as recent as what was recorded;
	// the recorded versions stand in for what it has not seen.
	for t, v := range stored {
		if _, known := f.minSeen[t]; !known && slices.Contains(f.order, t) {
			f.minSeen[t] = v
		}
	}
	f.legacyStart = stored == nil
	lost, err := f.tableStates(ctx, from)
	f.legacyStart = false
	if err != nil {
		return "", false, err
	}
	if len(lost) > 0 && len(lost) == len(f.order) {
		return feedPositionText(cur, cur, f.startSeen), true, nil
	}
	f.startLost = lost
	return recorded, false, nil
}

// tableStates reads, in one snapshot, which tables can no longer serve
// changes since from. A table Change Tracking no longer tracks ends the
// session (design 4.7).
func (f *Feed) tableStates(ctx context.Context, from int64) ([]string, error) {
	snap, err := f.src.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer snap.rollback()
	var lost, untracked []string
	seen := map[string]int64{}
	for _, t := range f.order {
		_, state, err := f.startOf(ctx, snap, t, from, seen)
		if err != nil {
			return nil, err
		}
		switch state {
		case tableLost:
			lost = append(lost, t)
		case tableUntracked:
			untracked = append(untracked, t)
		}
	}
	if err := f.reportUntracked(untracked); err != nil {
		return nil, err
	}
	if err := snap.commit(); err != nil {
		return nil, err
	}
	// The tables that lost history are rebuilt; the others start from what
	// was seen now. A lost table's version becomes the reference once its
	// rebuild is marked (session).
	for t, mv := range seen {
		if !slices.Contains(lost, t) {
			f.minSeen[t] = mv
		}
	}
	f.startSeen = seen
	return lost, nil
}

// The state of a table at a poll.
const (
	tableOK = iota
	tableLost
	tableUntracked
)

// startOf is the version a table's change list is read from, given the
// poll's start from: from itself while the table's minimum valid version
// is not past it. Past it, the table lost history (design 4.8), unless a
// rebuild of it in this process started at or after that minimum valid
// version: the change list is then read from there. A minimum valid
// version that moved since the last poll and now equals from is lost
// history as well: that is a TRUNCATE on a quiet database (Feed.minSeen),
// while running or while stopped. The version seen is put in seen, for the
// caller to keep once the poll has succeeded.
func (f *Feed) startOf(ctx context.Context, snap ctSnapshot, table string, from int64, seen map[string]int64) (int64, int, error) {
	mv, ok, err := snap.minValid(ctx, table)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, tableUntracked, nil
	}
	seen[table] = mv
	prev, known := f.minSeen[table]
	moved := (known && mv > prev) || (!known && f.legacyStart)
	if mv < from || (mv == from && !moved) {
		return from, tableOK, nil
	}
	if fl, has := f.floors[table]; has && mv <= fl && !moved {
		return mv, tableOK, nil
	}
	return 0, tableLost, nil
}

// reportUntracked raises the critical event for tables Change Tracking no
// longer tracks, once per episode, and ends the session. Once tracking is
// on again, the table's minimum valid version is past the feed's position
// and it is rebuilt.
func (f *Feed) reportUntracked(tables []string) error {
	if len(tables) == 0 {
		clear(f.untracked)
		return nil
	}
	for _, t := range tables {
		if f.untracked[t] {
			continue
		}
		f.untracked[t] = true
		feedcore.Critical(f.Observe, f.log, observe.SchemaChanged,
			"Change Tracking is off on a synced table, or the table is gone: the feed stops until it is tracked again, then rebuilds the table",
			"table", t, "fix", "ALTER TABLE "+ctIdent(f.cfg.SchemaOr("dbo"))+"."+ctIdent(t)+" ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);")
	}
	return fmt.Errorf("%w: %s", errTableUntracked, strings.Join(tables, ", "))
}

// pollRead is what one poll read.
type pollRead struct {
	rows []ctRow
	// lost are the tables whose history no longer reaches the poll's
	// start; untracked those Change Tracking does not track.
	lost, untracked []string
	// minValid is the minimum valid version seen per table.
	minValid map[string]int64
	// postponed lists the rows left to the next poll because they changed
	// after @to; delivered those taken in their newer state instead,
	// having been postponed HotRowPolls polls in a row. split is true when
	// the poll outlasted its snapshot.
	postponed []rowRef
	delivered []rowRef
	split     bool
}

// rowRef names a row of a configured table.
type rowRef struct{ table, key string }

// read reads the change lists of every table since from, up to to, in one
// snapshot (design 4.2, steps 3 to 6). Past PollSnapshot it commits the
// snapshot and reads each remaining page in a fresh one (design 4.4),
// checking the table's minimum valid version again in each.
func (f *Feed) read(ctx context.Context, from, to int64) (out pollRead, err error) {
	snap, err := f.src.snapshot(ctx)
	if err != nil {
		return out, err
	}
	defer func() { snap.rollback() }()
	started := f.clock()
	starts := map[string]int64{}
	out.minValid = map[string]int64{}
	for _, t := range f.order {
		st, state, err := f.startOf(ctx, snap, t, from, out.minValid)
		if err != nil {
			return out, err
		}
		switch state {
		case tableOK:
			starts[t] = st
		case tableLost:
			out.lost = append(out.lost, t)
		case tableUntracked:
			out.untracked = append(out.untracked, t)
		}
	}
	if len(out.untracked) > 0 {
		return out, nil
	}
	limit := f.batchRows()
	for _, t := range f.order {
		st, ok := starts[t]
		if !ok {
			continue
		}
		mark := len(out.rows)
		var after *string
	pages:
		for {
			if !out.split && f.clock().Sub(started) >= f.PollSnapshot {
				out.split = true
			}
			if out.split {
				if err := snap.commit(); err != nil {
					return out, err
				}
				if snap, err = f.src.snapshot(ctx); err != nil {
					snap = noSnapshot{}
					return out, err
				}
				_, state, err := f.startOf(ctx, snap, t, from, out.minValid)
				if err != nil {
					return out, err
				}
				switch state {
				case tableLost:
					out.rows = out.rows[:mark]
					out.lost = append(out.lost, t)
					break pages
				case tableUntracked:
					out.untracked = append(out.untracked, t)
					return out, nil
				}
			}
			if f.beforePage != nil {
				f.beforePage()
			}
			page, err := snap.changes(ctx, t, st, after, limit)
			if err != nil {
				return out, err
			}
			for _, r := range page {
				if r.version > to {
					// Changed again after @to: its state is not the one
					// as of @to, and the next poll reads it (design 4.4).
					// A row postponed by HotRowPolls polls in a row is
					// taken now in the state the snapshot reads, as the
					// split fallback reads one: the next poll reports it
					// again, so it settles.
					ref := rowRef{t, r.key}
					if f.hot[ref]+1 < HotRowPolls {
						out.postponed = append(out.postponed, ref)
						continue
					}
					out.delivered = append(out.delivered, ref)
				}
				r.table = t
				out.rows = append(out.rows, r)
			}
			if len(page) < limit {
				break
			}
			k := page[len(page)-1].key
			after = &k
		}
	}
	slices.Sort(out.lost)
	return out, snap.commit()
}

// noSnapshot stands in for a snapshot that failed to begin.
type noSnapshot struct{}

func (noSnapshot) minValid(context.Context, string) (int64, bool, error) {
	return 0, false, errors.New("no snapshot")
}
func (noSnapshot) changes(context.Context, string, int64, *string, int) ([]ctRow, error) {
	return nil, errors.New("no snapshot")
}
func (noSnapshot) commit() error { return nil }
func (noSnapshot) rollback()     {}

// pollChanges turns the rows of a poll into the changes of its one
// transaction (design 4.3). A row read twice (it cannot be, short of a
// split re-reading a page) counts once, the later read. A row that is
// there is an upsert with the row as read, whatever the operation letter
// says; one that is not is a delete. Changes are in version order, then
// table and key, so within each tier of the applier's order positions
// follow commit order where it is known.
func pollChanges(rows []ctRow) []apply.Change {
	type ref struct{ table, key string }
	last := make(map[ref]int, len(rows))
	for i, r := range rows {
		last[ref{r.table, r.key}] = i
	}
	kept := make([]ctRow, 0, len(last))
	for i, r := range rows {
		if last[ref{r.table, r.key}] == i {
			kept = append(kept, r)
		}
	}
	slices.SortStableFunc(kept, func(a, b ctRow) int {
		switch {
		case a.version != b.version:
			if a.version < b.version {
				return -1
			}
			return 1
		case a.table != b.table:
			return strings.Compare(a.table, b.table)
		}
		return strings.Compare(a.key, b.key)
	})
	out := make([]apply.Change, len(kept))
	for i, r := range kept {
		switch {
		case !r.present:
			out[i] = apply.Change{Table: r.table, Op: apply.Delete, OldKey: r.key}
		case r.op == "I":
			out[i] = apply.Change{Table: r.table, Op: apply.Insert, Key: r.key, Values: r.values}
		default:
			out[i] = apply.Change{Table: r.table, Op: apply.Update, Key: r.key, Values: r.values}
		}
	}
	return out
}

// keyTooLong is a key or scope text since_changes cannot hold: too long
// (design section 1) or containing U+0000 (design 2.2).
type keyTooLong struct {
	table string
	err   error
}

func (e *keyTooLong) Error() string { return "table " + e.table + ": " + e.err.Error() }

// fits refuses a row whose key text, or whose own scope text, is longer
// than since_changes holds (design section 1).
func (f *Feed) fits(r ctRow) error {
	if err := sqlval.KeyFits(r.key); err != nil {
		return err
	}
	t := f.cfg.Tables[r.table]
	if !r.present || t.Unscoped || len(t.Scopes) == 0 {
		return nil
	}
	if stamped, ok := scope.Stamp(t, scope.RowFrom(t, r.values)); ok {
		if err := sqlval.ScopeFits(changes.ScopeKey(stamped)); err != nil {
			return err
		}
	}
	return nil
}

// poll makes one poll (design 4.2).
func (f *Feed) poll(ctx context.Context) error {
	began := time.Now()
	to, at, ok, err := f.src.current(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return &feedcore.SetupError{Err: errChangeTrackingOff}
	}
	if to < f.lastTo || to < f.pos.version {
		return fmt.Errorf("%w: Change Tracking's current version %d is below %d, which this feed has read: the database went back (a restore, or a failover that lost its tail)",
			changes.ErrRestored, to, max(f.lastTo, f.pos.version))
	}
	f.lastTo = to
	if to == f.pos.version && f.pos.from == f.pos.version {
		// Idle: nothing committed in a tracked table since the last poll,
		// whose overlap has been read too. A poll after one that read
		// changes reads again from its start even when the version did not
		// move: a commit at or below @to that was not visible then is read
		// now, not at the next commit, whenever that comes. A TRUNCATE
		// moves no version but a table's minimum valid version, so that is
		// checked, in one statement, before the poll counts as idle.
		quiet, err := f.minValidQuiet(ctx)
		if err != nil {
			return err
		}
		if quiet {
			f.progress.Keepalive(true)
			return nil
		}
	}
	from := f.pos.from
	got, err := f.read(ctx, from, to)
	if err != nil {
		return err
	}
	if err := f.reportUntracked(got.untracked); err != nil {
		return err
	}
	for _, r := range got.rows {
		if err := f.fits(r); err != nil {
			feedcore.Critical(f.Observe, f.log, observe.UnsupportedKey, "a row's key or scope text is longer than since_changes holds, or contains U+0000; the feed stops before it until the row or the configuration is fixed",
				"table", r.table, "err", err.Error())
			return &keyTooLong{table: r.table, err: err}
		}
	}
	f.Observe.FeedPoll(time.Since(began), len(got.rows))
	f.Observe.FeedPostponed(len(got.postponed))
	if len(got.delivered) > 0 {
		f.Observe.FeedHotRows(len(got.delivered))
		tables := map[string]bool{}
		for _, r := range got.delivered {
			tables[r.table] = true
		}
		// The key is not logged: it may be personal data.
		f.log.Warn(fmt.Sprintf("rows changed again after every poll's end version were postponed %d polls in a row; this poll delivers them in their newest state, and later polls settle them", HotRowPolls),
			"event", "hot-rows", "rows", len(got.delivered), "tables", slices.Sorted(maps.Keys(tables)))
	}
	if got.split {
		f.Observe.FeedSplitPoll()
		if !f.splitWarned {
			f.splitWarned = true
			msg := "a Change Tracking poll outlasted feed.pollSnapshotSeconds: its remaining pages are read in fresh short snapshots, so some rows may be read in a newer state, which the next poll settles"
			f.log.Warn(msg, "event", "poll-split", "from", from, "to", to, "rows", len(got.rows))
			f.Observe.Warning(msg)
		}
	} else {
		f.splitWarned = false
	}

	next := ctPosition{version: to, from: f.pos.version}
	fresh := 0
	for _, r := range got.rows {
		if r.version > f.pos.version {
			fresh++
		}
	}
	if len(got.rows) > 0 {
		f.progress.Began(at)
		txn := apply.Txn{Changes: pollChanges(got.rows), CommitAt: at, FeedPosition: f.positionText(next, got.minValid)}
		applyBegan := time.Now()
		first, _, err := f.applier.Apply(ctx, f.side, txn)
		if err != nil {
			if took := time.Since(applyBegan); took >= f.side.Lease() && ctx.Err() == nil {
				f.log.Error("a poll failed to apply after running longer than the writer lease; if it fails the same way again the feed is stuck on it",
					"position", next.String(), "rows", len(got.rows), "elapsed", observe.Seconds(took), "lease", observe.Seconds(f.side.Lease()), "err", err)
			}
			return sideErr(fmt.Errorf("since_changes: %w", err))
		}
		if first == 0 {
			if err := f.side.CatchUpApplied(ctx); err != nil {
				return sideErr(fmt.Errorf("since_changes: %w", err))
			}
		}
		f.progress.Applied()
		f.recorded, f.keptAt, f.progressed = next, time.Now(), time.Now()
	}
	f.pos = next
	for t, fl := range f.floors {
		if f.pos.from >= fl {
			delete(f.floors, t)
		}
	}
	if len(got.lost) > 0 {
		reason, err := f.markLost(ctx, f.withChildren(got.lost), f.positionText(f.pos, got.minValid))
		if err != nil {
			return sideErr(err)
		}
		f.recorded, f.keptAt, f.progressed = f.pos, time.Now(), time.Now()
		if _, err := f.runRebuild(ctx, reason); err != nil {
			return sideErr(fmt.Errorf("since_changes rebuild: %w", err))
		}
	} else if len(got.rows) == 0 && f.recorded != f.pos && time.Since(f.keptAt) >= f.StatusInterval {
		// Writes to unsynced tables moved the version: record it now and
		// then, so retention is measured from a recent point (design 4.6).
		if err := f.side.SetFeedPosition(ctx, f.positionText(f.pos, got.minValid), ""); err != nil {
			return sideErr(err)
		}
		f.recorded, f.keptAt, f.progressed = f.pos, time.Now(), time.Now()
	}
	// The poll and any rebuild it needed are done: what it saw of each
	// table's minimum valid version is now the reference for the next,
	// and the rows it postponed count one more poll in a row.
	maps.Copy(f.minSeen, got.minValid)
	hot := make(map[rowRef]int, len(got.postponed))
	for _, r := range got.postponed {
		hot[r] = f.hot[r] + 1
	}
	f.hot = hot
	f.progress.Keepalive(fresh == 0)
	return nil
}

// positionText is the text of p as recorded: with the minimum valid
// version of each configured table as this feed knows it, updated by seen
// (what the poll being recorded read).
func (f *Feed) positionText(p ctPosition, seen map[string]int64) string {
	mv := make(map[string]int64, len(f.order))
	for _, t := range f.order {
		if v, ok := seen[t]; ok {
			mv[t] = v
		} else if v, ok := f.minSeen[t]; ok {
			mv[t] = v
		}
	}
	return feedPositionText(p.version, p.from, mv)
}

// minValidQuiet reports whether every table's minimum valid version is
// the one last seen, read in one statement: an idle poll is idle only
// then. Anything else (a moved version, a table no longer tracked, one
// not seen yet) makes the poll read, which decides what it means.
func (f *Feed) minValidQuiet(ctx context.Context) (bool, error) {
	now, err := f.src.minValidAll(ctx, f.order)
	if err != nil {
		return false, err
	}
	for _, t := range f.order {
		v, ok := now[t]
		prev, known := f.minSeen[t]
		if !ok || !known || v != prev {
			return false, nil
		}
	}
	return true, nil
}

// withChildren adds to tables every configured table whose scope comes
// from one of them through scopeFk, transitively: a child's scope is its
// parent's entry, which a rebuild of the parent may change (design 4.8).
func (f *Feed) withChildren(tables []string) []string {
	set := map[string]bool{}
	for _, t := range tables {
		set[t] = true
	}
	for grew := true; grew; {
		grew = false
		for _, name := range f.order {
			if set[name] {
				continue
			}
			if _, parent, ok := f.cfg.Tables[name].Fk(); ok && set[parent] {
				set[name], grew = true, true
			}
		}
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}

// markLost marks a partial rebuild of tables, which lost their Change
// Tracking history, recording pos as the feed position in the same
// transaction. A pending mark that covers them already stays as it is; one
// that covers other tables grows to cover these too. It returns the reason
// of the mark the rebuild runs.
func (f *Feed) markLost(ctx context.Context, tables []string, pos string) (string, error) {
	mark, err := rebuild.ReadMark(ctx, f.side)
	if err != nil {
		return "", err
	}
	if mark != nil && (len(mark.Tables) == 0 || subset(tables, mark.Tables)) {
		return mark.Reason, nil
	}
	reason := fmt.Sprintf("%s (tables %s)", historyLostReason, strings.Join(tables, ", "))
	union := tables
	if mark != nil {
		reason = mark.Reason
		union = slices.Clone(mark.Tables)
		for _, t := range tables {
			if !slices.Contains(union, t) {
				union = append(union, t)
			}
		}
		slices.Sort(union)
	}
	if len(union) >= len(f.order) && subset(f.order, union) {
		union = nil
	}
	// Since repairs this itself (the tables are rebuilt from their current
	// rows before the feed goes on), so it is a warning, not an error.
	f.log.Warn(fmt.Sprintf("Change Tracking history was lost for table(s) %s (a TRUNCATE of a synced table, Change Tracking turned off and on, or Since down for longer than the retention). "+
		"Since repairs it by rebuilding those tables from their current rows, and devices keep their cursors. Nothing needs doing; "+
		"if you did not expect it, check for a job that truncates or reloads a synced table. The rebuild's \"rows written\" and \"deleted\" follow when it finishes",
		strings.Join(tables, ", ")),
		"event", string(observe.RebuildNeeded), "why", reason, "cause", feedcore.CauseTokenLost, "tables", tables, "from", pos)
	if err := f.side.MarkRebuildAt(ctx, pos, reason, union); err != nil {
		return "", err
	}
	return reason, nil
}

// subset reports whether every element of a is in b.
func subset(a, b []string) bool {
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

// Streaming reports whether a session polls.
func (f *Feed) Streaming() bool { return f.up.Load() }

// CaughtUp reports whether the last poll found no synced change it had not
// read before, and everything it read is applied.
func (f *Feed) CaughtUp() bool { return f.progress.CaughtUp() }

// OldestUnapplied is when the poll being applied read its end version, or
// the start of the rebuild while one runs.
func (f *Feed) OldestUnapplied() (time.Time, bool) { return f.progress.OldestUnapplied() }

// LastKeepalive is when the last poll ended.
func (f *Feed) LastKeepalive() time.Time { return f.progress.LastKeepalive() }

// LastApplied is when the last applied poll read its end version and when
// it was applied.
func (f *Feed) LastApplied() (commitAt, appliedAt time.Time) { return f.progress.LastApplied() }
