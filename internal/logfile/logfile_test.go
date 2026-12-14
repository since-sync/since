package logfile

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// line is a fixed-width log line so sizes are easy to reason about.
func line(i int) []byte { return []byte(fmt.Sprintf("line %05d xxxxxxxxxxxxxxxxxxxx\n", i)) } // 32 bytes

func newTest(t *testing.T, mut func(*Options)) (*Writer, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "log")
	o := Options{Path: filepath.Join(dir, "since.log"), MaxBytes: 32 * 10, MaxFiles: 3, Compress: true}
	if mut != nil {
		mut(&o)
	}
	w := New(o)
	w.begin(nil, nil)
	t.Cleanup(func() { w.Close() })
	return w, o.Path
}

func names(t *testing.T, path string) []string {
	t.Helper()
	ents, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func readAny(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(p, ".gz") {
		zr, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		b, err = io.ReadAll(zr)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
	return string(b)
}

// allLines reads every line from the current file and every rotated file.
func allLines(t *testing.T, path string) []string {
	t.Helper()
	var out []string
	for _, n := range names(t, path) {
		if strings.HasSuffix(n, ".part") || strings.HasSuffix(n, ".raw") {
			t.Fatalf("leftover %s", n)
		}
		out = append(out, strings.Split(strings.TrimSuffix(readAny(t, filepath.Join(filepath.Dir(path), n)), "\n"), "\n")...)
	}
	sort.Strings(out)
	return out
}

func TestRotatesAtTheSizeLimitAndCompresses(t *testing.T) {
	w, path := newTest(t, nil)
	for i := 0; i < 10; i++ { // exactly 320 bytes: still fits
		w.Write(line(i))
	}
	if got := names(t, path); len(got) != 1 {
		t.Fatalf("before the limit: %v", got)
	}
	w.Write(line(10)) // would pass the limit
	w.Close()
	got := names(t, path)
	if strings.Join(got, ",") != "since.log,since.log.1.gz" {
		t.Fatalf("files = %v", got)
	}
	if readAny(t, path+".1.gz") != string(bytes.Join(func() [][]byte {
		var l [][]byte
		for i := 0; i < 10; i++ {
			l = append(l, line(i))
		}
		return l
	}(), nil)) {
		t.Error("rotated file does not hold the first ten lines")
	}
	if readAny(t, path) != string(line(10)) {
		t.Error("the new file should hold only the line that caused the rotation")
	}
}

func TestPlainRotationWhenNotCompressing(t *testing.T) {
	w, path := newTest(t, func(o *Options) { o.Compress = false })
	for i := 0; i < 25; i++ {
		w.Write(line(i))
	}
	w.Close()
	if got := strings.Join(names(t, path), ","); got != "since.log,since.log.1,since.log.2" {
		t.Fatalf("files = %s", got)
	}
}

func TestKeepsOnlyMaxFiles(t *testing.T) {
	w, path := newTest(t, nil)
	for i := 0; i < 100; i++ {
		w.Write(line(i))
	}
	w.Close()
	if got := strings.Join(names(t, path), ","); got != "since.log,since.log.1.gz,since.log.2.gz,since.log.3.gz" {
		t.Fatalf("files = %s", got)
	}
	// Number 1 is the newest: it ends just before the current file starts.
	cur := readAny(t, path)
	first := strings.SplitN(cur, "\n", 2)[0]
	var n int
	fmt.Sscanf(first, "line %d", &n)
	last1 := strings.Split(strings.TrimSpace(readAny(t, path+".1.gz")), "\n")
	if last1[len(last1)-1] != strings.TrimSpace(string(line(n-1))) {
		t.Errorf("newest rotated file ends %q, current starts at %d", last1[len(last1)-1], n)
	}
	if !strings.HasPrefix(readAny(t, path+".3.gz"), "line") {
		t.Error("oldest file empty")
	}
}

func TestAgePruning(t *testing.T) {
	w, path := newTest(t, func(o *Options) { o.MaxFiles = 5; o.MaxAge = 48 * time.Hour })
	for i := 0; i < 45; i++ {
		w.Write(line(i))
	}
	w.rotWG.Wait()
	// Make .2.gz and .3.gz old, leave the rest.
	old := time.Now().Add(-72 * time.Hour)
	for _, n := range []string{"since.log.2.gz", "since.log.3.gz"} {
		if err := os.Chtimes(filepath.Join(filepath.Dir(path), n), old, old); err != nil {
			t.Fatal(err)
		}
	}
	w.mu.Lock()
	w.sweepLocked()
	w.mu.Unlock()
	if got := strings.Join(names(t, path), ","); got != "since.log,since.log.1.gz,since.log.4.gz" {
		t.Fatalf("after the age sweep: %s", got)
	}
}

func TestNoAgeLimitByDefault(t *testing.T) {
	w, path := newTest(t, nil)
	for i := 0; i < 25; i++ {
		w.Write(line(i))
	}
	w.rotWG.Wait()
	old := time.Now().Add(-1000 * 24 * time.Hour)
	os.Chtimes(path+".1.gz", old, old)
	w.mu.Lock()
	w.sweepLocked()
	w.mu.Unlock()
	if _, err := os.Stat(path + ".1.gz"); err != nil {
		t.Error("a file was deleted for age with maxAgeDays 0")
	}
}

func TestFileAndDirectoryModes(t *testing.T) {
	w, path := newTest(t, nil)
	w.Write(line(1))
	w.Close()
	fi, _ := os.Stat(path)
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("file mode %v", fi.Mode().Perm())
	}
	di, _ := os.Stat(filepath.Dir(path))
	if di.Mode().Perm() != 0o700 {
		t.Errorf("dir mode %v", di.Mode().Perm())
	}
}

func TestLinesAreBufferedUntilFlush(t *testing.T) {
	w, path := newTest(t, nil)
	w.Write(line(1))
	if b, _ := os.ReadFile(path); len(b) != 0 {
		t.Error("a line reached the file before any flush")
	}
	w.tick()
	if readAny(t, path) != string(line(1)) {
		t.Error("tick did not flush")
	}
	w.Write(line(2))
	w.Flush()
	if !strings.Contains(readAny(t, path), "line 00002") {
		t.Error("Flush did not flush")
	}
}

// crashAt returns a hook that fails at the n-th rotation step, as a crash
// would end the process there.
func crashAt(n int) (func(string) error, *int) {
	seen := 0
	return func(string) error {
		seen++
		if seen == n {
			return errors.New("crash")
		}
		return nil
	}, &seen
}

func TestCrashBetweenAnyTwoRenameStepsLosesNothing(t *testing.T) {
	// Count the steps of one full rotation first.
	steps := func() int {
		w, path := newTest(t, nil)
		for i := 0; i < 100; i++ {
			w.Write(line(i))
		}
		w.rotWG.Wait()
		hook, seen := crashAt(-1)
		w.step = hook
		for i := 100; i < 112; i++ {
			w.Write(line(i))
		}
		w.Flush()
		w.rotWG.Wait()
		_ = path
		return *seen
	}()
	if steps < 4 {
		t.Fatalf("expected several steps in a rotation, saw %d", steps)
	}
	for crash := 1; crash <= steps; crash++ {
		t.Run(fmt.Sprintf("crash at step %d", crash), func(t *testing.T) {
			w, path := newTest(t, func(o *Options) { o.MaxFiles = 3 })
			var written []string
			put := func(i int) {
				w.Write(line(i))
				written = append(written, strings.TrimSpace(string(line(i))))
			}
			for i := 0; i < 100; i++ {
				put(i)
			}
			w.rotWG.Wait()
			w.Flush()
			// Whatever rotation drops for MaxFiles is not "lost": work out
			// what exists before the crash and require all of it after.
			before := allLines(t, path)
			// The oldest file is meant to go when the rotation makes room.
			doomed := map[string]bool{}
			for _, l := range strings.Split(strings.TrimSpace(readAny(t, path+".3.gz")), "\n") {
				doomed[l] = true
			}

			hook, _ := crashAt(crash)
			w.step = hook
			w.Write(line(100)) // starts the rotation that crashes
			// The process is gone: nothing more from this writer, no Close.
			w.mu.Lock()
			if w.f != nil {
				w.f.Close()
			}
			w.mu.Unlock()
			w.rotWG.Wait()

			// Restart.
			w2 := New(Options{Path: path, MaxBytes: 32 * 10, MaxFiles: 3, Compress: true})
			w2.begin(nil, nil)
			defer w2.Close()
			w2.rotWG.Wait()

			after := allLines(t, path)
			have := map[string]int{}
			for _, l := range after {
				have[l]++
			}
			for _, l := range before {
				if have[l] == 0 && !doomed[l] {
					t.Fatalf("line %q was lost by a crash at step %d", l, crash)
				}
			}
			for l, c := range have {
				if c > 1 {
					t.Fatalf("line %q appears %d times", l, c)
				}
			}
			// One file per number, and the current file can be written.
			seen := map[string]bool{}
			for _, n := range names(t, path) {
				key := strings.TrimSuffix(n, ".gz")
				if seen[key] {
					t.Fatalf("two files claim %s: %v", key, names(t, path))
				}
				seen[key] = true
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("no current file after restart: %v", err)
			}
			for i := 200; i < 260; i++ {
				w2.Write(line(i))
			}
			w2.Flush()
			w2.rotWG.Wait()
			if got := names(t, path); len(got) > 4 {
				t.Errorf("more files than maxFiles+1 after the restart: %v", got)
			}
		})
	}
}

func TestCrashLeavesUncompressedFileThatIsFinishedOnStart(t *testing.T) {
	w, path := newTest(t, nil)
	hook := func(name string) error {
		if name == "compress-rename" {
			return errors.New("crash")
		}
		return nil
	}
	w.step = hook
	for i := 0; i < 11; i++ {
		w.Write(line(i))
	}
	w.rotWG.Wait()
	if _, err := os.Stat(path + ".1.raw"); err != nil {
		t.Fatalf("expected the raw file to be left: %v", err)
	}
	w2 := New(Options{Path: path, MaxBytes: 320, MaxFiles: 3, Compress: true})
	w2.begin(nil, nil)
	defer w2.Close()
	if got := strings.Join(names(t, path), ","); got != "since.log,since.log.1.gz" {
		t.Fatalf("after start: %s", got)
	}
	if !strings.Contains(readAny(t, path+".1.gz"), "line 00000") {
		t.Error("rotated content missing")
	}
}

func TestReopenAfterMoveAndAfterCopyTruncate(t *testing.T) {
	w, path := newTest(t, func(o *Options) { o.MaxBytes = 1 << 20 })
	w.Write(line(1))
	w.Flush()
	// move-and-HUP
	moved := path + ".old"
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	w.Write(line(2)) // goes to the moved file until the HUP
	w.Reopen()
	w.Write(line(3))
	w.Flush()
	if got := readAny(t, moved); !strings.Contains(got, "00001") || !strings.Contains(got, "00002") {
		t.Errorf("moved file = %q", got)
	}
	if got := readAny(t, path); got != string(line(3)) {
		t.Errorf("new file = %q", got)
	}
	// copytruncate-and-HUP
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	w.Reopen()
	w.Write(line(4))
	w.Flush()
	if got := readAny(t, path); got != string(line(4)) {
		t.Errorf("after truncate = %q (a hole or old data means the offset was wrong)", got)
	}
}

func TestSizeCountResyncsAfterAnOutsideTruncate(t *testing.T) {
	w, path := newTest(t, nil)
	for i := 0; i < 9; i++ {
		w.Write(line(i))
	}
	w.Flush()
	os.Truncate(path, 0) // copytruncate, no HUP
	w.Write(line(9))
	w.Write(line(10)) // our count says 11 lines, the disk says 1: no rotation
	w.Flush()
	if got := strings.Join(names(t, path), ","); got != "since.log" {
		t.Errorf("rotated although the file was small: %s", got)
	}
}

func TestReopenCreatesAFileThatWasDeleted(t *testing.T) {
	w, path := newTest(t, func(o *Options) { o.MaxBytes = 1 << 20 })
	w.Write(line(1))
	w.Flush()
	os.Remove(path)
	w.Reopen()
	w.Write(line(2))
	w.Flush()
	if got := readAny(t, path); got != string(line(2)) {
		t.Errorf("got %q", got)
	}
}

// limited is a file that runs out of space after limit bytes.
type limited struct {
	f     *os.File
	mu    *sync.Mutex
	left  *int
	spent *int
}

func (l limited) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if *l.left < len(p) {
		n := *l.left
		*l.left = 0
		if n > 0 {
			l.f.Write(p[:n])
		}
		return n, syscall.ENOSPC
	}
	*l.left -= len(p)
	return l.f.Write(p)
}
func (l limited) Close() error { return l.f.Close() }

func TestDiskFullFallsBackAndRecovers(t *testing.T) {
	var mu sync.Mutex
	left, spent := 100, 0
	w, path := newTest(t, func(o *Options) { o.MaxBytes = 1 << 20 })
	w.open = func(p string) (io.WriteCloser, error) {
		mu.Lock()
		defer mu.Unlock()
		if left <= 0 && spent < 0 {
			return nil, syscall.ENOSPC
		}
		f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
		return limited{f, &mu, &left, &spent}, err
	}
	var events []Event
	var lost int
	w.notify = func(e Event) { events = append(events, e) }
	w.count = func(n int) { lost += n }
	now := time.Now()
	w.now = func() time.Time { return now }
	w.Reopen() // use the limited opener

	// 100 bytes of room: three lines fit, the flush of the fourth fails.
	for i := 0; i < 6; i++ {
		w.Write(line(i))
	}
	w.Flush()
	if w.Healthy() {
		t.Fatal("the writer should have failed when the disk filled")
	}
	if len(events) != 1 || !events[0].Failed || !errors.Is(events[0].Err, syscall.ENOSPC) {
		t.Fatalf("events = %+v", events)
	}
	if lost == 0 {
		t.Error("no lost lines counted")
	}
	// While failed, writes are dropped and counted, and one failure is
	// not announced twice.
	before := lost
	w.Write(line(7))
	if lost != before+1 || len(events) != 1 {
		t.Errorf("lost %d -> %d, events %d", before, lost, len(events))
	}
	// Space comes back; nothing happens until a minute has passed.
	mu.Lock()
	left = 1 << 20
	mu.Unlock()
	now = now.Add(30 * time.Second)
	w.Write(line(8))
	if w.Healthy() {
		t.Error("retried too early")
	}
	now = now.Add(31 * time.Second)
	w.tick()
	if !w.Healthy() || len(events) != 2 || events[1].Failed {
		t.Fatalf("not recovered: healthy=%v events=%+v", w.Healthy(), events)
	}
	w.Write(line(9))
	w.Flush()
	got := readAny(t, path)
	if !strings.Contains(got, "line 00009") {
		t.Errorf("a line written after recovery is missing: %q", got)
	}
	// The half-written line was ended, so every line in the file is whole
	// or clearly a fragment on its own line.
	for _, l := range strings.Split(strings.TrimSpace(got), "\n") {
		if !strings.HasPrefix(l, "line") {
			t.Errorf("a line was glued to a fragment: %q", l)
		}
	}
}

func TestUnopenableFileStartsFailedAndRecovers(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "log") // a file where the directory should be
	os.WriteFile(blocker, []byte("x"), 0o600)
	path := filepath.Join(blocker, "since.log")
	w := New(Options{Path: path, MaxBytes: 1 << 20, MaxFiles: 3})
	var events []Event
	var lost int
	now := time.Now()
	w.now = func() time.Time { return now }
	w.begin(func(e Event) { events = append(events, e) }, func(n int) { lost += n })
	defer w.Close()
	if w.Healthy() || len(events) != 1 || !events[0].Failed || lost != 1 {
		t.Fatalf("healthy=%v events=%+v lost=%d", w.Healthy(), events, lost)
	}
	w.Write(line(1)) // must not panic or block
	os.Remove(blocker)
	now = now.Add(2 * time.Minute)
	w.Write(line(2))
	w.Flush()
	if !w.Healthy() || len(events) != 2 {
		t.Fatalf("healthy=%v events=%+v", w.Healthy(), events)
	}
	if !strings.Contains(readAny(t, path), "line 00002") {
		t.Error("line after recovery missing")
	}
}

func TestCheck(t *testing.T) {
	dir := t.TempDir()
	if _, err := Check(filepath.Join(dir, "a", "b", "since.log"), 1<<20, 3); err != nil {
		t.Errorf("a missing directory under a writable one should pass: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a")); err == nil {
		t.Error("Check created a directory")
	}
	f := filepath.Join(dir, "file")
	os.WriteFile(f, nil, 0o600)
	if _, err := Check(filepath.Join(f, "x", "since.log"), 1<<20, 3); err == nil {
		t.Error("a path under a regular file should be refused")
	}
	if _, err := Check(dir, 1<<20, 3); err == nil {
		t.Error("a directory as the log file should be refused")
	}
	if os.Geteuid() != 0 {
		ro := filepath.Join(dir, "ro")
		os.Mkdir(ro, 0o500)
		if _, err := Check(filepath.Join(ro, "since.log"), 1<<20, 3); err == nil {
			t.Error("a read-only directory should be refused")
		}
	}
	w, err := Check(filepath.Join(dir, "since.log"), 1<<60, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := freeBytes(dir); ok && len(w) != 1 {
		t.Errorf("expected a free-space warning, got %v", w)
	}
}
