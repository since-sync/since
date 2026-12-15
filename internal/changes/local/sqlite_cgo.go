//go:build cgo

package local

import (
	"errors"

	sqlite3 "github.com/mattn/go-sqlite3"
)

// Available is whether this binary can open a local journal: the SQLite
// driver needs cgo.
const Available = true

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
