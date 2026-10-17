package journal

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// SQLite is a Store on one SQLite file in WAL mode. ":memory:" works for
// tests. All SQL goes through database/sql so the driver can be swapped
// for a pure-Go one without touching this file.
type SQLite struct {
	db *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS entries (
  seq       INTEGER PRIMARY KEY AUTOINCREMENT,
  tbl       TEXT    NOT NULL,
  key       TEXT    NOT NULL,
  op        TEXT    NOT NULL,
  scope_key TEXT    NOT NULL,
  version   TEXT    NOT NULL DEFAULT '',
  at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS entries_scope_seq ON entries (scope_key, seq);
CREATE INDEX IF NOT EXISTS entries_row_seq   ON entries (tbl, key, seq);
CREATE INDEX IF NOT EXISTS entries_at        ON entries (at);
CREATE TABLE IF NOT EXISTS deleted_keys (
  tbl TEXT    NOT NULL,
  key TEXT    NOT NULL,
  at  INTEGER NOT NULL,
  PRIMARY KEY (tbl, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS deleted_keys_at ON deleted_keys (at);
CREATE TABLE IF NOT EXISTS positions (
  connector TEXT PRIMARY KEY,
  pos       TEXT NOT NULL,
  seq       INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
`

// OpenSQLite opens or creates the journal at path.
func OpenSQLite(path string) (*SQLite, error) {
	dsn := path
	if path != ":memory:" {
		// Write transactions take the write lock when they begin, so one
		// waits its turn (busy timeout) rather than failing at once when
		// it upgrades from reading to writing while another writes.
		dsn = "file:" + path + "?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL&_foreign_keys=on&_txlock=immediate"
	} else {
		dsn = "file::memory:?cache=shared"
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	// One writer; SQLite serializes anyway and this avoids SQLITE_BUSY
	// surprises from the pool on an in-memory database.
	if path == ":memory:" {
		db.SetMaxOpenConns(1)
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("journal schema: %w", err)
	}
	if _, err := db.Exec(`INSERT OR IGNORE INTO meta (key, value) VALUES ('epoch', ?)`, newEpoch()); err != nil {
		db.Close()
		return nil, fmt.Errorf("journal epoch: %w", err)
	}
	return &SQLite{db: db}, nil
}

// Close implements Store.
func (s *SQLite) Close() error { return s.db.Close() }

// Append implements Store.
func (s *SQLite) Append(ctx context.Context, entries []Entry, pos Position) (uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var last uint64
	if len(entries) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO entries (tbl, key, op, scope_key, version, at) VALUES (?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, err
		}
		defer stmt.Close()
		// A delete remembers the key; a later insert or update of the same
		// key (a row restored, or a scope move's upsert after its revoking
		// delete) forgets it again.
		remember, err := tx.PrepareContext(ctx, `INSERT INTO deleted_keys (tbl, key, at) VALUES (?, ?, ?)
			ON CONFLICT (tbl, key) DO UPDATE SET at = excluded.at`)
		if err != nil {
			return 0, err
		}
		defer remember.Close()
		forget, err := tx.PrepareContext(ctx, `DELETE FROM deleted_keys WHERE tbl = ? AND key = ?`)
		if err != nil {
			return 0, err
		}
		defer forget.Close()
		for i := range entries {
			e := &entries[i]
			if e.At.IsZero() {
				e.At = time.Now()
			}
			res, err := stmt.ExecContext(ctx, e.Table, e.Key, string(e.Op), ScopeKey(e.Scopes), e.Version, e.At.UnixNano())
			if err != nil {
				return 0, err
			}
			id, err := res.LastInsertId()
			if err != nil {
				return 0, err
			}
			e.Seq = uint64(id)
			last = e.Seq
			if e.Op == Delete {
				_, err = remember.ExecContext(ctx, e.Table, e.Key, e.At.UnixNano())
			} else {
				_, err = forget.ExecContext(ctx, e.Table, e.Key)
			}
			if err != nil {
				return 0, err
			}
		}
	} else {
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM entries`).Scan(&last); err != nil {
			return 0, err
		}
	}
	if pos.Connector != "" {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO positions (connector, pos, seq) VALUES (?, ?, ?)
			 ON CONFLICT(connector) DO UPDATE SET pos = excluded.pos, seq = excluded.seq`,
			pos.Connector, pos.Pos, last); err != nil {
			return 0, err
		}
	}
	return last, tx.Commit()
}

// Head implements Store.
func (s *SQLite) Head(ctx context.Context) (uint64, error) {
	var n uint64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM entries`).Scan(&n)
	return n, err
}

// Oldest implements Store.
func (s *SQLite) Oldest(ctx context.Context) (uint64, error) {
	var n uint64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MIN(seq), 0) FROM entries`).Scan(&n)
	return n, err
}

// After implements Store. A cursor older than the oldest held entry
// (minus one) returns ErrCursorTooOld, because entries between it and the
// oldest have been pruned and the client would silently miss them.
func (s *SQLite) After(ctx context.Context, after uint64, scopeKeys []string, limit int) ([]Change, uint64, bool, error) {
	if len(scopeKeys) == 0 || limit <= 0 {
		return nil, after, false, nil
	}
	oldest, err := s.Oldest(ctx)
	if err != nil {
		return nil, after, false, err
	}
	if oldest > 0 && after+1 < oldest {
		return nil, after, false, ErrCursorTooOld
	}

	// Fetch limit+1 raw entries to learn whether more remain, then
	// coalesce to the newest per row within what we fetched.
	placeholders := strings.Repeat("?,", len(scopeKeys))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]any, 0, len(scopeKeys)+2)
	args = append(args, after)
	for _, k := range scopeKeys {
		args = append(args, k)
	}
	args = append(args, limit+1)
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, tbl, key, op, version FROM entries
		WHERE seq > ? AND scope_key IN (`+placeholders+`)
		ORDER BY seq LIMIT ?`, args...)
	if err != nil {
		return nil, after, false, err
	}
	defer rows.Close()

	type rk struct{ t, k string }
	index := map[rk]int{}
	var out []Change
	next := after
	n := 0
	for rows.Next() {
		var c Change
		var op string
		if err := rows.Scan(&c.Seq, &c.Table, &c.Key, &op, &c.Version); err != nil {
			return nil, after, false, err
		}
		n++
		if n > limit {
			if err := rows.Err(); err != nil {
				return nil, after, false, err
			}
			rows.Close()
			out, err := s.newestOnly(ctx, out, next, placeholders, scopeKeys)
			return out, next, true, err
		}
		c.Op = Op(op)
		next = c.Seq
		k := rk{c.Table, c.Key}
		if i, seen := index[k]; seen {
			out[i] = c
			continue
		}
		index[k] = len(out)
		out = append(out, c)
	}
	return out, next, false, rows.Err()
}

// newestOnly drops the rows that have a later entry beyond next. A row is
// read as it stands when its page is served, so delivered at an earlier
// entry it could already refer to a row journaled after the cut (a child
// moved to a parent created since), and a device enforcing foreign keys
// would hold the child without its parent. Delivered at its newest entry,
// every row it refers to was journaled first: in this page or an earlier
// one.
func (s *SQLite) newestOnly(ctx context.Context, out []Change, next uint64, placeholders string, scopeKeys []string) ([]Change, error) {
	stmt, err := s.db.PrepareContext(ctx, `SELECT 1 FROM entries
		WHERE tbl = ? AND key = ? AND seq > ? AND scope_key IN (`+placeholders+`) LIMIT 1`)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	args := make([]any, 3, 3+len(scopeKeys))
	for _, k := range scopeKeys {
		args = append(args, k)
	}
	kept := out[:0]
	for _, c := range out {
		args[0], args[1], args[2] = c.Table, c.Key, next
		var one int
		err := stmt.QueryRowContext(ctx, args...).Scan(&one)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			kept = append(kept, c)
		case err != nil:
			return nil, err
		}
	}
	return kept, nil
}

// Since implements Store.
func (s *SQLite) Since(ctx context.Context, table, key string, after uint64) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, op, scope_key, version, at FROM entries
		WHERE tbl = ? AND key = ? AND seq > ? ORDER BY seq`, table, key, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows, table, key)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Latest implements Store.
func (s *SQLite) Latest(ctx context.Context, table, key string) (Entry, bool, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, op, scope_key, version, at FROM entries
		WHERE tbl = ? AND key = ? ORDER BY seq DESC LIMIT 1`, table, key)
	if err != nil {
		return Entry{}, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return Entry{}, false, rows.Err()
	}
	e, err := scanEntry(rows, table, key)
	return e, err == nil, err
}

// Position implements Store.
func (s *SQLite) Position(ctx context.Context, connector string) (Position, bool, error) {
	p := Position{Connector: connector}
	err := s.db.QueryRowContext(ctx, `SELECT pos, seq FROM positions WHERE connector = ?`, connector).Scan(&p.Pos, &p.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	return p, err == nil, err
}

// Prune implements Store.
func (s *SQLite) Prune(ctx context.Context, cutoff time.Time) (int64, error) {
	// Prune a prefix of seq, up to the first entry still within retention:
	// the too-old check compares a cursor with the oldest seq held, so a
	// gap left inside the journal (an entry stamped earlier than the one
	// before it, after the clock moved back) would lose it unnoticed. The
	// newest entry always stays, so Head survives an idle journal.
	//
	// It deletes in batches, each its own short transaction, so the change
	// feed's appends never wait long for the write lock.
	var bound uint64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(
			(SELECT MIN(seq) FROM entries WHERE at >= ?),
			(SELECT MAX(seq) FROM entries), 0)`, cutoff.UnixNano()).Scan(&bound); err != nil {
		return 0, err
	}
	var total int64
	for {
		oldest, err := s.Oldest(ctx)
		if err != nil {
			return total, err
		}
		if oldest == 0 || oldest >= bound {
			return total, nil
		}
		hi := min(bound, oldest+pruneBatch)
		res, err := s.db.ExecContext(ctx, `DELETE FROM entries WHERE seq < ?`, hi)
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
	}
}

// pruneBatch bounds the rows one pruning transaction deletes.
const pruneBatch = 5000

// WasDeleted implements Store.
func (s *SQLite) WasDeleted(ctx context.Context, table, key string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM deleted_keys WHERE tbl = ? AND key = ?`, table, key).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// PruneDeletedKeys implements Store.
func (s *SQLite) PruneDeletedKeys(ctx context.Context, cutoff time.Time) (int64, error) {
	var total int64
	for {
		res, err := s.db.ExecContext(ctx, `DELETE FROM deleted_keys WHERE (tbl, key) IN
			(SELECT tbl, key FROM deleted_keys WHERE at < ? LIMIT ?)`, cutoff.UnixNano(), pruneBatch)
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < pruneBatch {
			return total, nil
		}
	}
}

// Epoch implements Store.
func (s *SQLite) Epoch(ctx context.Context) (string, error) {
	var e string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = 'epoch'`).Scan(&e)
	return e, err
}

// RotateEpoch implements Store.
func (s *SQLite) RotateEpoch(ctx context.Context) (string, error) {
	e := newEpoch()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO meta (key, value) VALUES ('epoch', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, e)
	return e, err
}

// newEpoch returns 8 random hex characters: unique enough that two
// journals, or two rotations, never collide in practice.
func newEpoch() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("journal: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

func scanEntry(rows *sql.Rows, table, key string) (Entry, error) {
	var e Entry
	var op, scopeKey string
	var at int64
	if err := rows.Scan(&e.Seq, &op, &scopeKey, &e.Version, &at); err != nil {
		return e, err
	}
	e.Table, e.Key, e.Op, e.At = table, key, Op(op), time.Unix(0, at)
	if scopeKey != "" {
		e.Scopes = strings.Split(scopeKey, "\x1f")
	}
	return e, nil
}
