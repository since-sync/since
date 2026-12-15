//go:build !cgo

package local

// Available is whether this binary can open a local journal: the SQLite
// driver needs cgo, and this binary was built without it (CGO_ENABLED=0).
// Open then fails with ErrNoCGO, and `since serve` runs with the local
// journal off, reading since_changes directly.
const Available = false

// damage is never true without the driver: no file is ever opened.
func damage(error) bool { return false }
