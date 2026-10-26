package local

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"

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
}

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

	lastVerify time.Time
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS lj_entries (
  source_table TEXT    NOT NULL,
  doc_id       TEXT    NOT NULL,
  scope        TEXT    NOT NULL,
  version      TEXT,
  edits        INTEGER NOT NULL,
  position     INTEGER NOT NULL,
  txn          INTEGER NOT NULL,
  changed_at   INTEGER,
  parent       TEXT,
  deleted      INTEGER NOT NULL,
  PRIMARY KEY (source_table, doc_id, scope)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS lj_entries_scope_position ON lj_entries (scope, position, doc_id);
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

const formatVersion = "1"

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
		if err = checkFile(ctx, db); err == nil {
			j.loadCopied(ctx, db)
			return db, nil
		}
		db.Close()
	}
	j.opt.Log.Warn("local journal: the file is not usable, rebuilding it", "path", j.path, "err", err)
	if !j.opt.OwnsFile {
		// A shared file is never deleted. If it cannot be opened at all
		// the caller is told.
		db, err2 := openDB(ctx, j.path)
		if err2 != nil {
			return nil, err2
		}
		if err2 = resetTables(ctx, db); err2 != nil {
			db.Close()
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

func openDB(ctx context.Context, path string) (*sql.DB, error) {
	dsn := "file:" + path + "?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("local journal schema: %w", err)
	}
	return db, nil
}

// checkFile is the integrity gate of an existing file.
func checkFile(ctx context.Context, db *sql.DB) error {
	var res string
	if err := db.QueryRowContext(ctx, `PRAGMA quick_check(1)`).Scan(&res); err != nil {
		return err
	}
	if res != "ok" {
		return fmt.Errorf("integrity check: %s", res)
	}
	if v, ok, err := getMeta(ctx, db, "format"); err != nil {
		return err
	} else if ok && v != formatVersion {
		return fmt.Errorf("format %q is not %q", v, formatVersion)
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
		if err := j.Cycle(ctx); err != nil && ctx.Err() == nil {
			j.opt.Log.Warn("local journal: copy failed, will retry", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Cycle is one pass of the tailer: check the file, verify when due, and
// copy what is new. Run calls it on every tick; tests call it directly.
func (j *Journal) Cycle(ctx context.Context) error {
	if err := j.checkFilePresent(ctx); err != nil {
		return err
	}
	applied, err := j.origin.AppliedThrough(ctx)
	if err != nil {
		return err
	}
	if applied < j.copied.Load() {
		// The database went back to an earlier point.
		if err := j.reset(ctx, "applied_through is behind the copy"); err != nil {
			return err
		}
	}
	if !j.ready.Load() || time.Since(j.lastVerify) >= j.opt.VerifyEvery {
		if err := j.verify(ctx); err != nil {
			return err
		}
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

// checkFilePresent notices a file deleted under the running process: the
// open handle would go on working on an unlinked file nobody can see.
func (j *Journal) checkFilePresent(ctx context.Context) error {
	if _, err := os.Stat(j.path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	j.opt.Log.Warn("local journal: the file is gone, rebuilding it", "path", j.path)
	j.ready.Store(false)
	j.mu.Lock()
	if j.db != nil {
		j.db.Close()
		j.db = nil
	}
	removeFiles(j.path) // a deleted file may leave its -wal and -shm behind
	db, err := openDB(ctx, j.path)
	if err == nil {
		err = resetTables(ctx, db)
		if err != nil {
			db.Close()
		}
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
	case !generationsAgree(storedGens, gens):
		err = j.reset(ctx, "the generation rows differ from the database's")
	}
	if err != nil {
		return err
	}
	if err := j.writeVerified(ctx, identity, gens, horizon); err != nil {
		return err
	}
	j.lastVerify = time.Now()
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
func generationsAgree(stored, db []changes.Generation) bool {
	if len(db) == 0 {
		return len(stored) == 0
	}
	oldest := db[0].Number
	byNumber := make(map[int64]changes.Generation, len(db))
	for _, g := range db {
		byNumber[g.Number] = g
	}
	for _, s := range stored {
		if s.Number < oldest {
			continue
		}
		g, ok := byNumber[s.Number]
		if !ok || g.ID != s.ID || g.Start != s.Start {
			return false
		}
	}
	return true
}

// writeVerified records what the copy was verified against and drops
// the deleted entries the database may have purged.
func (j *Journal) writeVerified(ctx context.Context, identity string, gens []changes.Generation, horizon int64) error {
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
	if err := setMeta(ctx, tx, "purge_horizon", strconv.FormatInt(horizon, 10)); err != nil {
		return err
	}
	for _, g := range gens {
		if _, err := tx.ExecContext(ctx, `INSERT INTO lj_generations (number, id, start) VALUES (?, ?, ?)
			ON CONFLICT(number) DO UPDATE SET id = excluded.id, start = excluded.start`, g.Number, g.ID, g.Start); err != nil {
			return err
		}
	}
	// A deleted entry at or below the horizon may be gone from the
	// database; no cursor that can be vouched for needs it.
	if _, err := tx.ExecContext(ctx, `DELETE FROM lj_entries WHERE deleted = 1 AND position <= ?`, horizon); err != nil {
		return err
	}
	return tx.Commit()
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
		(source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, e := range batch {
		var at any
		if !e.ChangedAt.IsZero() {
			at = e.ChangedAt.UnixNano()
		}
		if _, err := stmt.ExecContext(ctx, e.SourceTable, e.DocID, e.Scope, e.Version, e.Edits, e.Position, e.Txn, at, e.Parent, boolInt(e.Deleted)); err != nil {
			return err
		}
	}
	if err := setMeta(ctx, tx, "copied_through", strconv.FormatInt(through, 10)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	j.copied.Store(through)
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
	return j.origin.Page(ctx, scopes, after, upTo, limit, skipDeleted)
}

// HasChanges implements changes.PageSource.
func (j *Journal) HasChanges(ctx context.Context, scopes []string, after changes.Position, upTo int64) (bool, error) {
	out, ok := j.pageFromCopy(ctx, scopes, after, upTo, 1, false)
	if ok {
		j.fromCopy.Add(1)
		return len(out) > 0, nil
	}
	j.fromOrigin.Add(1)
	return j.origin.HasChanges(ctx, scopes, after, upTo)
}

// chunkScopes is how many scope keys one query names; more are read in
// several queries and merged.
const chunkScopes = 500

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
			j.opt.Log.Warn("local journal: read failed, using the database", "err", err)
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

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryPage(ctx context.Context, q queryer, scopes []string, after changes.Position, upTo int64, limit int, skipDeleted bool) ([]changes.Entry, error) {
	if len(scopes) == 0 || limit <= 0 {
		return nil, nil
	}
	var b strings.Builder
	b.WriteString(`SELECT source_table, doc_id, scope, version, edits, position, txn, changed_at, parent, deleted
		FROM lj_entries WHERE scope IN (`)
	args := make([]any, 0, len(scopes)+8)
	for i, s := range scopes {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args = append(args, s)
	}
	// position >= keeps the (scope, position) index in play; the row
	// comparison is the exact tiebreak. TEXT compares as bytes here.
	b.WriteString(`) AND position >= ? AND position <= ? AND (position, scope, doc_id) > (?, ?, ?)`)
	args = append(args, after.Pos, upTo, after.Pos, after.Scope, after.DocID)
	if skipDeleted {
		b.WriteString(` AND deleted = 0`)
	}
	b.WriteString(` ORDER BY position, scope, doc_id LIMIT ?`)
	args = append(args, limit)
	rows, err := q.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []changes.Entry
	for rows.Next() {
		var (
			e       changes.Entry
			version sql.NullString
			parent  sql.NullString
			at      sql.NullInt64
			deleted int
		)
		if err := rows.Scan(&e.SourceTable, &e.DocID, &e.Scope, &version, &e.Edits, &e.Position, &e.Txn, &at, &parent, &deleted); err != nil {
			return nil, err
		}
		if version.Valid {
			e.Version = &version.String
		}
		if parent.Valid {
			e.Parent = &parent.String
		}
		if at.Valid {
			e.ChangedAt = time.Unix(0, at.Int64).UTC()
		}
		e.Deleted = deleted != 0
		out = append(out, e)
	}
	return out, rows.Err()
}

var _ changes.PageSource = (*Journal)(nil)
