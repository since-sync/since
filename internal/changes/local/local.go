package local

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	sqlite3 "github.com/mattn/go-sqlite3"

	"github.com/since-sync/since/internal/changes"
)

// Origin is the database side of the copy: where entries are copied from
// and what the copy is checked against. It is also the PageSource the
// journal falls back to. The Postgres store provides it.
type Origin interface {
	changes.PageSource
	// Identity is the identity of the database cluster.
	Identity(ctx context.Context) (string, error)
	// AppliedThrough is the last position pulls may serve.
	AppliedThrough(ctx context.Context) (int64, error)
	// PurgeHorizon is the highest position housekeeping has purged
	// through.
	PurgeHorizon(ctx context.Context) (int64, error)
	// Generations lists every recorded generation, oldest first.
	Generations(ctx context.Context) ([]changes.Generation, error)
	// EntriesAfter returns at most limit entries (never bookkeeping rows)
	// with a position above after and up to upTo, ordered by position,
	// then scope and doc_id compared as bytes. It may stop in the middle
	// of a position's entries; the copy allows for that.
	EntriesAfter(ctx context.Context, after, upTo int64, limit int) ([]changes.Entry, error)
}

// Options tunes a Journal. The zero value of each field takes its default.
type Options struct {
	// Poll is how often the tailer looks for a move of applied_through.
	// Default 250 ms.
	Poll time.Duration
	// BatchRows is the entries copied in one SQLite transaction. Default
	// 5000.
	BatchRows int
	// VerifyEvery is how often the copy's identity and generation rows are
	// compared with the database's, besides at open. Default 30 s.
	VerifyEvery time.Duration
	// OwnsFile lets a rebuild delete the file itself (a damaged or
	// replaced file). When false, the file is shared with another user and
	// a rebuild only drops this package's tables.
	OwnsFile bool
	// Log receives what the journal does that an operator may want to
	// know. Nil discards it.
	Log *slog.Logger
	// FailureLogEvery is the shortest time between two log lines about
	// failing copy cycles; the cycles in between are counted, and the next
	// line says how many. Default one minute.
	FailureLogEvery time.Duration
	// Retention is changes.retentionDays as a duration. The copy trims
	// with the purge's predicate: a deleted entry at or below the purge
	// horizon whose change is older than this. Default 90 days.
	Retention time.Duration
	// Now is the clock; nil means time.Now. Tests set it.
	Now func() time.Time
}

// defaultRetention is changes.retentionDays' default.
const defaultRetention = 90 * 24 * time.Hour

func (o Options) withDefaults() Options {
	if o.Poll <= 0 {
		o.Poll = 250 * time.Millisecond
	}
	if o.BatchRows <= 0 {
		o.BatchRows = 5000
	}
	if o.VerifyEvery <= 0 {
		o.VerifyEvery = 30 * time.Second
	}
	if o.FailureLogEvery <= 0 {
		o.FailureLogEvery = time.Minute
	}
	if o.Retention <= 0 {
		o.Retention = defaultRetention
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.New(slog.NewTextHandler(discard{}, nil))
	}
	return o
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// Journal is the local copy. It is a changes.PageSource that answers from
// the copy when it is current and from the origin otherwise. Safe for
// concurrent use.
type Journal struct {
	origin Origin
	path   string
	opt    Options

	// mu guards db: readers hold it shared, a rebuild that replaces the
	// handle holds it exclusively.
	mu sync.RWMutex
	db *sql.DB

	// copied mirrors copied_through for cheap reads; ready is false while
	// the copy is not trustworthy (before the first verification, during
	// a rebuild).
	copied atomic.Int64
	ready  atomic.Bool

	// Counters, for tests and for the operator's questions.
	fromCopy, fromOrigin, rebuilds atomic.Int64

	// appliedSeen is the last applied_through the tailer read, for Behind.
	appliedSeen atomic.Int64
	// damaged is set by a reader that met a corrupt file; the next cycle
	// replaces it.
	damaged atomic.Bool
	// suspect is set by a read of the copy that failed for a reason that is
	// not plainly damage (an I/O error, say): the next cycle runs the whole
	// integrity check, whatever the file's size, and replaces the file if it
	// fails.
	suspect atomic.Bool

	lastVerify time.Time

	// seenHorizon is the purge horizon as last read, and seenCopied the
	// copied_through read just before it: every entry up to seenCopied
	// was in the copy before the purge had gone past seenHorizon. Kept in
	// lj_meta as purge_horizon and purge_horizon_copied (see
	// checkHorizon). Only the tailer's goroutine (and Open) touch them.
	seenHorizon, seenCopied int64

	// replacing state: when the file may be replaced next, how long the
	// wait after the next replacement is, and when the last one was. Only
	// the tailer's goroutine touches them.
	nextReplace, lastReplace time.Time
	replaceWait              time.Duration

	// failing state of the copy cycles, for the once-a-minute log line.
	failures   int
	failLogged time.Time
	failing    bool
}

// schemaSQL is the copy's tables. An entry's columns other than its key,
// position and deleted flag live in one packed meta value (packMeta): page
// selection decodes three columns per row instead of ten, and each column
// a SQLite driver hands over costs a call into C. The scope index carries
// the packed value as well, so a page is read from that index alone, in
// the order it is asked for, without visiting the table.
const schemaSQL = `
CREATE TABLE IF NOT EXISTS lj_entries (
  source_table TEXT    NOT NULL,
  doc_id       TEXT    NOT NULL,
  scope        TEXT    NOT NULL,
  position     INTEGER NOT NULL,
  deleted      INTEGER NOT NULL,
  changed_at   INTEGER NOT NULL,
  meta         BLOB    NOT NULL,
  PRIMARY KEY (source_table, doc_id, scope)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS lj_entries_cover ON lj_entries (scope, position, doc_id, deleted, meta);
CREATE INDEX IF NOT EXISTS lj_entries_position ON lj_entries (position);
CREATE TABLE IF NOT EXISTS lj_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS lj_generations (
  number INTEGER PRIMARY KEY,
  id     TEXT    NOT NULL,
  start  INTEGER NOT NULL
);
`

// formatVersion changes whenever the layout above does; a file of another
// format is replaced.
const formatVersion = "3"

// Open opens the copy at path, creating it when it does not exist. A file
// that is damaged or belongs to another database is replaced, never
// repaired. It returns an error only when no usable file can be made; the
// caller then runs without a local journal. Nothing is copied until Run.
func Open(ctx context.Context, path string, origin Origin, opt Options) (*Journal, error) {
	j := &Journal{origin: origin, path: path, opt: opt.withDefaults()}
	db, err := j.openFile(ctx)
	if err != nil {
		return nil, err
	}
	j.db = db
	if err := j.verify(ctx); err != nil {
		// The database cannot be asked yet; the copy stays unready and
		// the next cycle tries again.
		j.opt.Log.Warn("local journal: not verified yet", "err", err)
	}
	return j, nil
}

// openFile opens the SQLite file and makes sure it is a copy this version
// can use, replacing it when it is not.
func (j *Journal) openFile(ctx context.Context) (*sql.DB, error) {
	db, err := openDB(ctx, j.path)
	if err == nil {
		if err = checkFile(ctx, db, j.path); err == nil {
			j.loadCopied(ctx, db)
			return db, nil
		}
		db.Close()
	}
	j.opt.Log.Warn("local journal: the file is not usable, rebuilding it", "path", j.path, "err", err)
	if !j.opt.OwnsFile {
		// A shared file is never deleted. If it cannot be opened at all
		// the caller is told.
		db, err2 := openShared(ctx, j.path)
		if err2 != nil {
			return nil, err2
		}
		j.copied.Store(0)
		return db, nil
	}
	removeFiles(j.path)
	db, err = openDB(ctx, j.path)
	if err != nil {
		return nil, err
	}
	j.copied.Store(0)
	return db, nil
}

// openShared opens a file another user shares (the old journal's): this
// package's tables are dropped and made again, nothing else is touched.
func openShared(ctx context.Context, path string) (*sql.DB, error) {
	db, err := openRaw(path)
	if err != nil {
		return nil, err
	}
	if err := dropTables(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("local journal schema: %w", err)
	}
	if err := resetTables(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	secure(path)
	return db, nil
}

// dropTables removes this package's tables, whatever layout they have.
func dropTables(ctx context.Context, db *sql.DB) error {
	for _, q := range []string{`DROP TABLE IF EXISTS lj_entries`, `DROP TABLE IF EXISTS lj_meta`, `DROP TABLE IF EXISTS lj_generations`} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// openRaw opens the file, creating it readable by its owner alone: the
// copy holds every scope's entries, doc ids included.
func openRaw(path string) (*sql.DB, error) {
	if f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600); err == nil {
		f.Close()
	}
	dsn := "file:" + path + "?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL"
	return sql.Open("sqlite3", dsn)
}

// secure sets the file and the files SQLite keeps beside it to 0600.
func secure(path string) {
	for _, suffix := range []string{"", "-wal", "-shm"} {
		os.Chmod(path+suffix, 0o600)
	}
}

func openDB(ctx context.Context, path string) (*sql.DB, error) {
	db, err := openRaw(path)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("local journal schema: %w", err)
	}
	secure(path)
	return db, nil
}

// damage reports whether err says the file is corrupt or is not a
// database at all (SQLITE_CORRUPT, SQLITE_NOTADB): the copy is derived
// data, so such a file is replaced like a missing one.
func damage(err error) bool {
	var se sqlite3.Error
	if errors.As(err, &se) {
		return se.Code == sqlite3.ErrCorrupt || se.Code == sqlite3.ErrNotADB
	}
	return false
}

// fullCheckLimit is the largest file whose whole is checked at open
// (PRAGMA quick_check reads every page). Measured on a 1.09 GB journal
// (2.45 million entries, the layout above): 9.4 s with a cold page cache, 0.83
// s warm, that is about 115 MB/s cold on the test machine. Two seconds of
// start-up is the budget, so files up to 128 MiB (about 1.1 s cold) are
// checked whole and larger ones are checked by their header alone; a bad
// page in a large file is found when a read meets it (see readFailed). A
// variable so a test can lower it.
var fullCheckLimit int64 = 128 << 20

// checkFile is the integrity gate of an existing file: the whole file when it
// is small enough to check quickly, its header otherwise.
func checkFile(ctx context.Context, db *sql.DB, path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if fi.Size() <= fullCheckLimit {
		if err := quickCheck(ctx, db); err != nil {
			return err
		}
	} else if err := checkHeader(path, fi.Size()); err != nil {
		return err
	}
	if v, ok, err := getMeta(ctx, db, "format"); err != nil {
		return err
	} else if ok && v != formatVersion {
		return fmt.Errorf("format %q is not %q", v, formatVersion)
	}
	return nil
}

// quickCheck runs PRAGMA quick_check, which reads the whole file.
func quickCheck(ctx context.Context, db *sql.DB) error {
	var res string
	if err := db.QueryRowContext(ctx, `PRAGMA quick_check(1)`).Scan(&res); err != nil {
		return err
	}
	if res != "ok" {
		return fmt.Errorf("integrity check: %s", res)
	}
	return nil
}

// sqliteMagic starts every SQLite database file.
const sqliteMagic = "SQLite format 3\x00"

// checkHeader reads the 100-byte header and refuses a file that is not a
// SQLite database, has an impossible page size, or is shorter than the
// header says it was (a truncated copy). It reads nothing else.
func checkHeader(path string, size int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := make([]byte, 100)
	if _, err := io.ReadFull(f, h); err != nil {
		return fmt.Errorf("header check: the file is %d bytes, shorter than a database header", size)
	}
	if string(h[:16]) != sqliteMagic {
		return errors.New("header check: not a SQLite database")
	}
	pageSize := int64(binary.BigEndian.Uint16(h[16:18]))
	if pageSize == 1 {
		pageSize = 65536
	}
	if pageSize < 512 || pageSize&(pageSize-1) != 0 {
		return fmt.Errorf("header check: page size %d is not valid", pageSize)
	}
	// The page count in the header counts only when it was written by the
	// last change (the change counter and "version valid for" agree);
	// otherwise SQLite itself works the size out from the file.
	counter, validFor := binary.BigEndian.Uint32(h[24:28]), binary.BigEndian.Uint32(h[92:96])
	pages := int64(binary.BigEndian.Uint32(h[28:32]))
	if pages > 0 && counter == validFor && size < pages*pageSize {
		return fmt.Errorf("header check: the file is %d bytes but its header says %d pages of %d", size, pages, pageSize)
	}
	return nil
}

func removeFiles(path string) {
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		os.Remove(path + suffix)
	}
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func getMeta(ctx context.Context, q querier, key string) (string, bool, error) {
	var v string
	err := q.QueryRowContext(ctx, `SELECT value FROM lj_meta WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return v, err == nil, err
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func setMeta(ctx context.Context, e execer, key, value string) error {
	_, err := e.ExecContext(ctx, `INSERT INTO lj_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

func (j *Journal) loadCopied(ctx context.Context, db *sql.DB) {
	v, ok, err := getMeta(ctx, db, "copied_through")
	n, _ := strconv.ParseInt(v, 10, 64)
	if err != nil || !ok {
		n = 0
	}
	j.copied.Store(n)
	// A file written before purge_horizon_copied was kept reads as 0 there:
	// any purge since its last verification then rebuilds it.
	j.seenHorizon, j.seenCopied = 0, 0
	if v, ok, err := getMeta(ctx, db, "purge_horizon"); err == nil && ok {
		j.seenHorizon, _ = strconv.ParseInt(v, 10, 64)
	}
	if v, ok, err := getMeta(ctx, db, "purge_horizon_copied"); err == nil && ok {
		j.seenCopied, _ = strconv.ParseInt(v, 10, 64)
	}
}

// resetTables empties the copy in one transaction: the entries, the
// generation rows and the meta rows, then writes the format.
func resetTables(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{`DELETE FROM lj_entries`, `DELETE FROM lj_generations`, `DELETE FROM lj_meta`} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	if err := setMeta(ctx, tx, "format", formatVersion); err != nil {
		return err
	}
	if err := setMeta(ctx, tx, "copied_through", "0"); err != nil {
		return err
	}
	return tx.Commit()
}

// Close stops serving from the copy and closes the file.
func (j *Journal) Close() error {
	j.ready.Store(false)
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.db == nil {
		return nil
	}
	err := j.db.Close()
	j.db = nil
	return err
}

// CopiedThrough is the position the copy holds every entry up to.
func (j *Journal) CopiedThrough() int64 { return j.copied.Load() }

// Ready reports whether the copy has been verified against the database
// and may be used when it is current.
func (j *Journal) Ready() bool { return j.ready.Load() }

// Served counts how many Page and HasChanges calls were answered from the
// copy and how many from the origin.
func (j *Journal) Served() (copy, origin int64) { return j.fromCopy.Load(), j.fromOrigin.Load() }

// Rebuilds counts the times the copy was thrown away and started again.
func (j *Journal) Rebuilds() int64 { return j.rebuilds.Load() }

// Run copies entries until ctx ends: after each move of applied_through it
// copies the entries in (copied_through, applied_through] in batches. It
// logs and carries on after any error; the copy is never the reason for a
// failure elsewhere.
func (j *Journal) Run(ctx context.Context) {
	t := time.NewTicker(j.opt.Poll)
	defer t.Stop()
	for {
		if err := j.Cycle(ctx); ctx.Err() == nil {
			j.noteCycle(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Behind is how many positions the copy lags applied_through, as of the
// last cycle that could read it: the figure the operator watches to see
// whether the copy keeps up.
func (j *Journal) Behind() int64 {
	return max(0, j.appliedSeen.Load()-j.copied.Load())
}

// Cycle is one pass of the tailer: check the file, verify when due, and
// copy what is new. Run calls it on every tick; tests call it directly. A
// corrupt file, or one that is not a database, is replaced like a missing
// one (see replaceFile for how often).
func (j *Journal) Cycle(ctx context.Context) error {
	j.checkSuspect(ctx)
	err := j.cycle(ctx)
	if err == nil && !j.damaged.Load() {
		return nil
	}
	if err != nil && !damage(err) && !j.damaged.Load() {
		return err
	}
	if rerr := j.replaceFile(ctx, "the file is damaged"); rerr != nil {
		return errors.Join(err, rerr)
	}
	return nil
}

// checkSuspect runs the whole integrity check after a read of the copy
// failed. A file that fails it is flagged, and replaced like a missing one;
// a check that cannot run leaves the copy as it is (it is tried again at the
// next failure). The check reads the file, so it runs here, on the tailer's
// goroutine, and not in the reader that met the error.
func (j *Journal) checkSuspect(ctx context.Context) {
	if !j.suspect.CompareAndSwap(true, false) {
		return
	}
	j.mu.RLock()
	db := j.db
	var err error
	if db != nil {
		err = quickCheck(ctx, db)
	}
	j.mu.RUnlock()
	switch {
	case err == nil:
		return
	case damage(err) || strings.HasPrefix(err.Error(), "integrity check"):
		j.ready.Store(false)
		j.damaged.Store(true)
		j.opt.Log.Warn("local journal: the integrity check found the file damaged", "err", err)
	default:
		j.opt.Log.Warn("local journal: the integrity check could not run", "err", err)
	}
}

func (j *Journal) cycle(ctx context.Context) error {
	if err := j.checkFilePresent(ctx); err != nil {
		return err
	}
	applied, err := j.origin.AppliedThrough(ctx)
	if err != nil {
		return err
	}
	j.appliedSeen.Store(applied)
	if applied < j.copied.Load() {
		// The database went back to an earlier point.
		if err := j.reset(ctx, "applied_through is behind the copy"); err != nil {
			return err
		}
	}
	if !j.ready.Load() || j.opt.Now().Sub(j.lastVerify) >= j.opt.VerifyEvery {
		if err := j.verify(ctx); err != nil {
			return err
		}
	}
	// Every cycle, not only before a copy: after a counter set back
	// under applied_through, the positions handed out again are at or
	// below it, so nothing moves while the copy answers for them.
	if err := j.checkNewGenerations(ctx); err != nil {
		return err
	}
	for j.copied.Load() < applied {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := j.checkFilePresent(ctx); err != nil {
			return err
		}
		if err := j.copyBatch(ctx, applied); err != nil {
			return err
		}
	}
	return nil
}

// noteCycle keeps the log of failing cycles to one line per
// FailureLogEvery: the first failure is logged at once, the ones after it
// are counted, and the next line after the interval says how many. A cycle
// that works again says so, once.
func (j *Journal) noteCycle(err error) {
	now := j.opt.Now()
	if err == nil {
		if j.failing {
			j.opt.Log.Info("local journal: copying again", "failed cycles", j.failures)
		}
		j.failing, j.failures = false, 0
		return
	}
	j.failures++
	if j.failing && now.Sub(j.failLogged) < j.opt.FailureLogEvery {
		return
	}
	j.opt.Log.Warn("local journal: copy failed, will retry", "err", err, "failed cycles since the last line", j.failures)
	j.failing, j.failLogged, j.failures = true, now, 0
}

// checkFilePresent notices a file deleted under the running process: the
// open handle would go on working on an unlinked file nobody can see.
func (j *Journal) checkFilePresent(ctx context.Context) error {
	if _, err := os.Stat(j.path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return j.replaceFile(ctx, "the file is gone")
}

// Replacements back off so a failing disk does not loop: the first one is
// at once, and after a replacement the next waits replaceWait, which
// starts at one second and doubles up to five minutes. A file that then
// stayed good for longer than twice the wait starts the wait over.
const (
	minReplaceWait = time.Second
	maxReplaceWait = 5 * time.Minute
)

// replaceFile throws the file away (its tables only, when the file is
// shared) and starts the copy again from position 0, serving from the
// origin meanwhile. It refuses, with an error, while the backoff holds.
func (j *Journal) replaceFile(ctx context.Context, why string) error {
	now := j.opt.Now()
	if now.Before(j.nextReplace) {
		return fmt.Errorf("local journal: %s; replacing it waits %v more (a failing disk is not retried in a loop)", why, j.nextReplace.Sub(now).Round(time.Second))
	}
	wait := j.replaceWait
	switch {
	case wait == 0:
		wait = minReplaceWait
	case !j.lastReplace.IsZero() && now.Sub(j.lastReplace) > 2*wait:
		wait = minReplaceWait
	default:
		wait = min(wait*2, maxReplaceWait)
	}
	j.replaceWait, j.lastReplace, j.nextReplace = wait, now, now.Add(wait)

	j.opt.Log.Warn("local journal: "+why+", rebuilding it", "path", j.path, "next rebuild no sooner than", wait.Seconds())
	j.ready.Store(false)
	j.damaged.Store(false)
	j.mu.Lock()
	if j.db != nil {
		j.db.Close()
		j.db = nil
	}
	var (
		db  *sql.DB
		err error
	)
	if j.opt.OwnsFile {
		removeFiles(j.path) // a deleted file may leave its -wal and -shm behind
		if db, err = openDB(ctx, j.path); err == nil {
			if err = resetTables(ctx, db); err != nil {
				db.Close()
			}
		}
	} else {
		db, err = openShared(ctx, j.path)
	}
	if err == nil {
		j.db = db
	}
	j.mu.Unlock()
	if err != nil {
		return err
	}
	j.copied.Store(0)
	j.rebuilds.Add(1)
	return nil
}

// reset throws the copy away and starts again from position 0, serving
// from the origin meanwhile.
func (j *Journal) reset(ctx context.Context, why string) error {
	j.opt.Log.Warn("local journal: rebuilding the copy", "reason", why)
	j.ready.Store(false)
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.db == nil {
		return errors.New("local journal: closed")
	}
	if err := resetTables(ctx, j.db); err != nil {
		return err
	}
	j.copied.Store(0)
	j.rebuilds.Add(1)
	return nil
}

// verify compares the copy's identity and generation rows with the
// database's, rebuilds on any difference, trims purged deleted entries,
// and marks the copy ready.
func (j *Journal) verify(ctx context.Context) error {
	identity, err := j.origin.Identity(ctx)
	if err != nil {
		return err
	}
	gens, err := j.origin.Generations(ctx)
	if err != nil {
		return err
	}
	horizon, err := j.origin.PurgeHorizon(ctx)
	if err != nil {
		return err
	}
	j.mu.RLock()
	db := j.db
	if db == nil {
		j.mu.RUnlock()
		return errors.New("local journal: closed")
	}
	stored, ok, err := getMeta(ctx, db, "identity")
	storedGens, gerr := readGenerations(ctx, db)
	j.mu.RUnlock()
	if err != nil || gerr != nil {
		return errors.Join(err, gerr)
	}
	switch {
	case ok && stored != identity:
		err = j.reset(ctx, "the database has another identity")
	case !ok && j.copied.Load() > 0:
		err = j.reset(ctx, "the copy has entries but no identity")
	case !generationsAgree(storedGens, gens, j.copied.Load()):
		err = j.reset(ctx, "the generation rows differ from the database's")
	case j.purgedPastCopy(j.copied.Load(), horizon):
		err = j.reset(ctx, purgedPastCopyWhy)
	}
	if err != nil {
		return err
	}
	// Nothing copies while verify runs (it runs on the tailer's goroutine,
	// or in Open before it starts), so every entry up to copied was in the
	// copy before horizon was read.
	copied := j.copied.Load()
	if err := j.writeVerified(ctx, identity, gens, horizon, copied); err != nil {
		return err
	}
	j.seenHorizon, j.seenCopied = horizon, copied
	j.lastVerify = j.opt.Now()
	j.ready.Store(true)
	return nil
}

func readGenerations(ctx context.Context, db *sql.DB) ([]changes.Generation, error) {
	rows, err := db.QueryContext(ctx, `SELECT number, id, start FROM lj_generations ORDER BY number`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []changes.Generation
	for rows.Next() {
		var g changes.Generation
		if err := rows.Scan(&g.Number, &g.ID, &g.Start); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// generationsAgree reports whether every stored generation that the
// database still lists is the same one. Stored generations older than the
// database's oldest are a purged prefix and are fine; a stored generation
// inside the database's range that the database lacks, or lists with
// another id or start, means the database is not the one that was copied.
//
// A generation the copy has not stored starts after every position handed
// out before it, so after copied, the last position the copy holds. One
// that starts at or below copied means the position counter went back (a
// restore) and the positions after its start are being handed out again:
// the copy holds entries of the lost history there and would never read
// the new ones, since they are at or below copied_through.
func generationsAgree(stored, db []changes.Generation, copied int64) bool {
	if len(db) == 0 {
		return len(stored) == 0
	}
	oldest := db[0].Number
	byNumber := make(map[int64]changes.Generation, len(db))
	for _, g := range db {
		byNumber[g.Number] = g
	}
	known := make(map[int64]bool, len(stored))
	for _, s := range stored {
		known[s.Number] = true
		if s.Number < oldest {
			continue
		}
		g, ok := byNumber[s.Number]
		if !ok || g.ID != s.ID || g.Start != s.Start {
			return false
		}
	}
	for _, g := range db {
		if !known[g.Number] && g.Start <= copied {
			return false
		}
	}
	return true
}

// checkNewGenerations runs on every cycle, before a copy moves
// copied_through: a generation the copy has not stored yet is checked against copied (see
// generationsAgree) and stored, so the check still holds once the copy
// has moved past its start. It reads the generation rows only; verify does
// the rest at its own interval.
func (j *Journal) checkNewGenerations(ctx context.Context) error {
	gens, err := j.origin.Generations(ctx)
	if err != nil {
		return err
	}
	j.mu.RLock()
	db := j.db
	if db == nil {
		j.mu.RUnlock()
		return errors.New("local journal: closed")
	}
	stored, err := readGenerations(ctx, db)
	j.mu.RUnlock()
	if err != nil {
		return err
	}
	if !generationsAgree(stored, gens, j.copied.Load()) {
		if err := j.reset(ctx, "a generation starts inside the copied positions: the position counter went back"); err != nil {
			return err
		}
		// Copied again from 0, verified first.
		return j.verify(ctx)
	}
	known := make(map[int64]bool, len(stored))
	for _, s := range stored {
		known[s.Number] = true
	}
	var fresh []changes.Generation
	for _, g := range gens {
		if !known[g.Number] {
			fresh = append(fresh, g)
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	return j.storeGenerations(ctx, fresh)
}

// storeGenerations records generation rows in the copy.
func (j *Journal) storeGenerations(ctx context.Context, gens []changes.Generation) error {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.db == nil {
		return errors.New("local journal: closed")
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, g := range gens {
		if _, err := tx.ExecContext(ctx, `INSERT INTO lj_generations (number, id, start) VALUES (?, ?, ?)
			ON CONFLICT(number) DO UPDATE SET id = excluded.id, start = excluded.start`, g.Number, g.ID, g.Start); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// writeVerified records what the copy was verified against and drops
// the deleted entries the database may have purged.
func (j *Journal) writeVerified(ctx context.Context, identity string, gens []changes.Generation, horizon, copied int64) error {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.db == nil {
		return errors.New("local journal: closed")
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setMeta(ctx, tx, "identity", identity); err != nil {
		return err
	}
	if err := setHorizonMeta(ctx, tx, horizon, copied); err != nil {
		return err
	}
	for _, g := range gens {
		if _, err := tx.ExecContext(ctx, `INSERT INTO lj_generations (number, id, start) VALUES (?, ?, ?)
			ON CONFLICT(number) DO UPDATE SET id = excluded.id, start = excluded.start`, g.Number, g.ID, g.Start); err != nil {
			return err
		}
	}
	// The purge's own predicate: deleted, changed longer ago than the
	// retention, at or below the horizon. A younger deleted entry below
	// the horizon is still in the database (the purge never revisits it),
	// so it stays in the copy.
	if _, err := tx.ExecContext(ctx, `DELETE FROM lj_entries WHERE deleted = 1 AND position <= ? AND changed_at < ?`, horizon, j.trimBefore()); err != nil {
		return err
	}
	return tx.Commit()
}

// purgedPastCopyWhy is the reason a rebuild for purgedPastCopy logs.
const purgedPastCopyWhy = "a purge went past entries the copy had not read yet"

// purgedPastCopy reports whether a purge may have removed entries the copy
// never read, while the copy, holding entries up to held, still has the
// entries they replaced. A row's entry moves to a new position on every
// change; when the purge removes the deleted entry at that position before
// the copy reads it (the tailer behind, or stopped with the server, when
// the purge runs), the copy keeps the row's earlier live entry for good:
// pages from it list a row that is gone, and a first sync that meets it
// waits on it forever.
//
// Every entry up to seenCopied was in the copy, or read from the database,
// before the horizon was read as seenHorizon. A purge since then removed
// entries at or below the horizon now read; only those above seenCopied
// may have gone unread. A copy holding nothing has nothing stale.
func (j *Journal) purgedPastCopy(held, horizon int64) bool {
	return held > 0 && horizon > j.seenHorizon && horizon > j.seenCopied
}

// setHorizonMeta records the purge horizon as read and the position the
// copy had read every entry up to before that read (see purgedPastCopy).
func setHorizonMeta(ctx context.Context, e execer, horizon, copied int64) error {
	if err := setMeta(ctx, e, "purge_horizon", strconv.FormatInt(horizon, 10)); err != nil {
		return err
	}
	return setMeta(ctx, e, "purge_horizon_copied", strconv.FormatInt(copied, 10))
}

// trimBefore is the changed_at (Unix nanoseconds) below which a deleted
// entry is old enough to purge. A retention too long for the clock's range
// trims nothing.
func (j *Journal) trimBefore() int64 {
	t := j.opt.Now().Add(-j.opt.Retention)
	if t.Year() < 1700 {
		return math.MinInt64
	}
	return t.UnixNano()
}

// changedAtNanos is the value stored in changed_at; an entry without a
// time is stored as 0, which is older than any retention.
func changedAtNanos(e *changes.Entry) int64 {
	if e.ChangedAt.IsZero() {
		return 0
	}
	return e.ChangedAt.UnixNano()
}

// copyBatch copies one batch of entries after copied_through, up to upTo,
// in one SQLite transaction, and advances copied_through.
func (j *Journal) copyBatch(ctx context.Context, upTo int64) error {
	after := j.copied.Load()
	limit := j.opt.BatchRows
	var batch []changes.Entry
	for {
		var err error
		batch, err = j.origin.EntriesAfter(ctx, after, upTo, limit)
		if err != nil {
			return err
		}
		// A full batch made of one position says nothing about where the
		// position ends; read more of it.
		if len(batch) == limit && batch[0].Position == batch[len(batch)-1].Position {
			limit *= 2
			continue
		}
		break
	}
	// The horizon is read after the entries, so the batch's entries count
	// as read before it. A purge since the last read that went past what
	// the copy had read then may have taken entries the copy never saw:
	// the copy starts again from position 0.
	horizon, err := j.origin.PurgeHorizon(ctx)
	if err != nil {
		return err
	}
	if j.purgedPastCopy(after, horizon) {
		return j.reset(ctx, purgedPastCopyWhy)
	}
	through := upTo
	if len(batch) > 0 && len(batch) == limit {
		// The batch may end inside a position: claim only the positions
		// before the last one. Its entries are stored anyway, and stored
		// again with the next batch, which is harmless.
		through = batch[len(batch)-1].Position - 1
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.db == nil {
		return errors.New("local journal: closed")
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT OR REPLACE INTO lj_entries
		(source_table, doc_id, scope, position, deleted, changed_at, meta)
		VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	var meta []byte
	for i := range batch {
		e := &batch[i]
		meta = appendMeta(meta[:0], e)
		if _, err := stmt.ExecContext(ctx, e.SourceTable, e.DocID, e.Scope, e.Position, boolInt(e.Deleted), changedAtNanos(e), meta); err != nil {
			return err
		}
	}
	if err := setMeta(ctx, tx, "copied_through", strconv.FormatInt(through, 10)); err != nil {
		return err
	}
	if err := setHorizonMeta(ctx, tx, horizon, through); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	j.copied.Store(through)
	j.seenHorizon, j.seenCopied = horizon, through
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Page implements changes.PageSource.
func (j *Journal) Page(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	out, ok := j.pageFromCopy(ctx, scopes, after, upTo, limit, skipDeleted)
	if ok {
		j.fromCopy.Add(1)
		return out, nil
	}
	j.fromOrigin.Add(1)
	return j.database(ctx).Page(ctx, scopes, after, upTo, limit, skipDeleted)
}

// HasChanges implements changes.PageSource.
func (j *Journal) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	out, ok := j.pageFromCopy(ctx, scopes, after, upTo, 1, false)
	if ok {
		j.fromCopy.Add(1)
		return len(out) > 0, nil
	}
	j.fromOrigin.Add(1)
	return j.database(ctx).HasChanges(ctx, scopes, after, upTo)
}

// database is where a page the copy cannot answer is read: the snapshot
// of the read transaction in ctx when it has one (a pull reads upTo, the
// entries and the rows there, so they agree), the origin otherwise.
func (j *Journal) database(ctx context.Context) changes.PageSource {
	if ps, ok := changes.ReadTxFrom(ctx).(changes.PageSource); ok {
		return ps
	}
	return j.origin
}

// chunkScopes is how many scope keys one merge reads at a time (a
// statement is open for each); more are read in several merges and merged
// again. A variable so a test can make a small number of keys cross it.
var chunkScopes = 500

// pageFromCopy answers from the copy. ok is false when the copy may not
// answer (not ready, not caught up to upTo, or any error), and the caller
// asks the origin.
func (j *Journal) pageFromCopy(ctx context.Context, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) (out []changes.Entry, ok bool) {
	if !j.ready.Load() || j.copied.Load() < upTo {
		return nil, false
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.db == nil {
		return nil, false
	}
	// One read transaction, so copied_through and the entries agree: a
	// copy that is behind upTo at this snapshot never answers.
	tx, err := j.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false
	}
	defer tx.Rollback()
	v, found, err := getMeta(ctx, tx, "copied_through")
	if err != nil || !found {
		return nil, false
	}
	if n, _ := strconv.ParseInt(v, 10, 64); n < upTo {
		return nil, false
	}
	var all []changes.Entry
	for chunk := range slices.Chunk(scopes, chunkScopes) {
		part, err := queryPage(ctx, tx, chunk, after, upTo, limit, skipDeleted)
		if err != nil {
			j.readFailed(err)
			return nil, false
		}
		all = append(all, part...)
	}
	if len(scopes) > chunkScopes {
		slices.SortFunc(all, compareEntries)
	}
	if len(all) > limit {
		all = all[:limit]
	}
	return all, true
}

func compareEntries(a, b changes.Entry) int {
	switch {
	case a.Position != b.Position:
		if a.Position < b.Position {
			return -1
		}
		return 1
	case a.Scope != b.Scope:
		return strings.Compare(a.Scope, b.Scope)
	}
	return strings.Compare(a.DocID, b.DocID)
}

// readFailed handles a failed read of the copy: the caller asks the
// database instead. A corrupt file is flagged so the next cycle replaces
// it; other failures are only logged.
func (j *Journal) readFailed(err error) {
	if damage(err) || errors.Is(err, errMeta) {
		j.ready.Store(false)
		j.damaged.Store(true)
		j.opt.Log.Warn("local journal: the file is damaged, using the database until it is rebuilt", "err", err)
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// A reader that gave up says nothing about the file.
		return
	}
	// Any other failed read: the database answers this one, and the next
	// cycle checks the whole file (a failing disk shows up here first).
	j.suspect.Store(true)
	j.opt.Log.Warn("local journal: read failed, using the database; the file is checked at the next cycle", "err", err)
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Meta layout: a flags byte, then edits and txn as varints, then the
// commit time in nanoseconds as a varint when flagged, then the source
// table, and the version and the parent when flagged, each as a uvarint
// length and its bytes. Everything but the doc id and the position, which
// are columns of their own because pages are ordered by them.
const (
	flagDeleted = 1 << iota
	flagVersion
	flagParent
	flagChangedAt
)

// appendMeta packs the parts of e that page selection returns besides its
// key, position and doc id.
func appendMeta(b []byte, e *changes.Entry) []byte {
	var flags byte
	if e.Deleted {
		flags |= flagDeleted
	}
	if e.Version != nil {
		flags |= flagVersion
	}
	if e.Parent != nil {
		flags |= flagParent
	}
	if !e.ChangedAt.IsZero() {
		flags |= flagChangedAt
	}
	b = append(b, flags)
	b = binary.AppendVarint(b, e.Edits)
	b = binary.AppendVarint(b, e.Txn)
	if flags&flagChangedAt != 0 {
		b = binary.AppendVarint(b, e.ChangedAt.UnixNano())
	}
	b = binary.AppendUvarint(b, uint64(len(e.SourceTable)))
	b = append(b, e.SourceTable...)
	if e.Version != nil {
		b = binary.AppendUvarint(b, uint64(len(*e.Version)))
		b = append(b, *e.Version...)
	}
	if e.Parent != nil {
		b = binary.AppendUvarint(b, uint64(len(*e.Parent)))
		b = append(b, *e.Parent...)
	}
	return b
}

// errMeta is a packed value that does not decode: the file is damaged.
var errMeta = errors.New("local journal: a packed entry does not decode")

// decodeEntry builds an entry from one allocation: row holds the doc id
// (its first docLen bytes) and then the packed meta, and the entry's
// strings are slices of it. strs gives the two string slots the version
// and the parent pointers need.
func decodeEntry(row string, docLen int, scope string, position int64, strs *[2]string) (changes.Entry, error) {
	e := changes.Entry{DocID: row[:docLen], Scope: scope, Position: position}
	m := row[docLen:]
	if len(m) < 1 {
		return e, errMeta
	}
	flags := m[0]
	m = m[1:]
	varint := func() (int64, bool) {
		v, n := binary.Varint(unsafeBytes(m))
		if n <= 0 {
			return 0, false
		}
		m = m[n:]
		return v, true
	}
	str := func() (string, bool) {
		l, n := binary.Uvarint(unsafeBytes(m))
		if n <= 0 || uint64(len(m)-n) < l {
			return "", false
		}
		v := m[n : n+int(l)]
		m = m[n+int(l):]
		return v, true
	}
	var ok bool
	if e.Edits, ok = varint(); !ok {
		return e, errMeta
	}
	if e.Txn, ok = varint(); !ok {
		return e, errMeta
	}
	if flags&flagChangedAt != 0 {
		ns, ok := varint()
		if !ok {
			return e, errMeta
		}
		e.ChangedAt = time.Unix(0, ns).UTC()
	}
	if e.SourceTable, ok = str(); !ok {
		return e, errMeta
	}
	if flags&flagVersion != 0 {
		if strs[0], ok = str(); !ok {
			return e, errMeta
		}
		e.Version = &strs[0]
	}
	if flags&flagParent != 0 {
		if strs[1], ok = str(); !ok {
			return e, errMeta
		}
		e.Parent = &strs[1]
	}
	e.Deleted = flags&flagDeleted != 0
	return e, nil
}

// unsafeBytes views s as bytes without copying; the callee only reads.
func unsafeBytes(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }

// pageSQL reads one scope key's next entries from the covering index, in
// the order a page needs them. The bound entries are position >= ? and
// (position > ? OR doc_id > ?): pageBounds sets them for the key's place
// relative to the cursor's scope, the same way the database's page query
// does.
const pageSQL = `SELECT position, doc_id, meta FROM lj_entries
	WHERE scope = ? AND position >= ? AND position <= ? AND (position > ? OR doc_id > ?)`

const (
	pageOrder = ` ORDER BY position, doc_id LIMIT ?`
	liveOnly  = ` AND deleted = 0`
)

// pageBounds gives the position bounds of key's next entries after the
// cursor: entries from position lo on, and past (gt, doc) in (position,
// doc_id) order. skip is true when the key has nothing after the cursor.
func pageBounds(key string, after changes.Position) (lo, gt int64, doc string, skip bool) {
	pos := max(after.Pos, math.MinInt64+1)
	switch c := strings.Compare(key, after.Scope); {
	case c > 0:
		// Every entry at the cursor's position or later comes after it.
		return pos, pos - 1, "", false
	case c < 0:
		// Entries at the cursor's own position belong to scopes before
		// this one; they are already sent.
		if pos == math.MaxInt64 {
			return 0, 0, "", true
		}
		return pos + 1, pos, "", false
	}
	return pos, pos, after.DocID, false
}

// cursor is one scope key's rows being merged: its current row is held
// as raw bytes until the merge takes it.
type cursor struct {
	scope string
	rows  *sql.Rows
	ok    bool
	pos   int64
	doc   sql.RawBytes
	meta  sql.RawBytes
}

func (c *cursor) advance() error {
	if !c.rows.Next() {
		c.ok = false
		return c.rows.Err()
	}
	c.ok = true
	return c.rows.Scan(&c.pos, &c.doc, &c.meta)
}

// before reports whether c's current row precedes d's in page order
// (position, scope, doc_id).
func (c *cursor) before(d *cursor) bool {
	if c.pos != d.pos {
		return c.pos < d.pos
	}
	if c.scope != d.scope {
		return c.scope < d.scope
	}
	return bytes.Compare(c.doc, d.doc) < 0
}

// pageKeys drops the scope key nobody holds ("") and repeats, and sorts
// what is left, as the database's page query does.
func pageKeys(scopes []string) []string {
	keys := make([]string, 0, len(scopes))
	for _, k := range scopes {
		if k != changes.ScopeNone {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// queryPage selects a page: one statement per scope key, each reading its
// key's next rows in order from the covering index, merged as far as the
// page needs, so no more than limit rows plus one per key are read, and
// none is decoded until the merge takes it.
func queryPage(ctx context.Context, q queryer, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	keys := pageKeys(scopes)
	if len(keys) == 0 || limit <= 0 {
		return nil, nil
	}
	query := pageSQL
	if skipDeleted {
		query += liveOnly
	}
	query += pageOrder
	cursors := make([]cursor, 0, len(keys))
	defer func() {
		for i := range cursors {
			cursors[i].rows.Close()
		}
	}()
	for _, k := range keys {
		lo, gt, doc, skip := pageBounds(k, after)
		if skip {
			continue
		}
		rows, err := q.QueryContext(ctx, query, k, lo, upTo, gt, doc, limit)
		if err != nil {
			return nil, err
		}
		cursors = append(cursors, cursor{scope: k, rows: rows})
		c := &cursors[len(cursors)-1]
		if err := c.advance(); err != nil {
			return nil, err
		}
	}
	out := make([]changes.Entry, 0, min(limit, 4096))
	// strs holds the version and parent strings of the entries, in blocks,
	// so each entry costs its one row string and no more.
	var (
		strs [][2]string
		buf  []byte
	)
	for len(out) < limit {
		var best *cursor
		for i := range cursors {
			c := &cursors[i]
			if c.ok && (best == nil || c.before(best)) {
				best = c
			}
		}
		if best == nil {
			break
		}
		if len(strs) == cap(strs) {
			strs = make([][2]string, 0, min(max(limit-len(out), 1), 512))
		}
		strs = append(strs, [2]string{})
		buf = append(append(buf[:0], best.doc...), best.meta...)
		e, err := decodeEntry(string(buf), len(best.doc), best.scope, best.pos, &strs[len(strs)-1])
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		if err := best.advance(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

var _ changes.PageSource = (*Journal)(nil)
