//go:build linux || darwin

package logfile

import (
	"os"
	"path/filepath"
	"testing"
)

// openAt starts a writer on path as it is, without creating it first.
func openAt(t *testing.T, path string) *Writer {
	t.Helper()
	w := New(Options{Path: path, MaxBytes: 1 << 20, MaxFiles: 2})
	w.begin(nil, nil)
	t.Cleanup(func() { w.Close() })
	return w
}

// An existing log file keeps the mode the operator gave it (a log shipper
// may need group read): opening it changes nothing.
func TestOpenKeepsAnExistingFilesMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "since.log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	w := openAt(t, path)
	w.Write(line(1))
	w.Close()
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o640 {
		t.Errorf("mode %v, want the operator's 0640", fi.Mode().Perm())
	}
}

// A symbolic link at the log path is refused, not followed: a link planted
// there cannot make Since write, or change the mode of, another file.
func TestOpenRefusesASymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "elsewhere")
	if err := os.WriteFile(target, []byte("keep\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "since.log")
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	w := openAt(t, path)
	w.Write(line(1))
	w.Close()
	if w.Healthy() {
		t.Error("a log path that is a symbolic link was opened")
	}
	b, _ := os.ReadFile(target)
	fi, _ := os.Stat(target)
	if string(b) != "keep\n" || fi.Mode().Perm() != 0o644 {
		t.Errorf("the link's target changed: %q %v", b, fi.Mode().Perm())
	}
}
