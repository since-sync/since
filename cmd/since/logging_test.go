package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

func fileLog(path string) config.Log {
	return config.Log{File: path, MaxSizeMB: 1, MaxFiles: 2}
}

func TestNoLogFileChangesNothing(t *testing.T) {
	var got, want bytes.Buffer
	log, w := loggerFor(config.Log{Checks: true}, &got, false)
	if w != nil {
		t.Fatal("a writer was built without log.file")
	}
	log.Info("hello", "a", 1)
	log.Error("bad", "err", "x")
	ref := slog.New(slog.NewJSONHandler(&want, nil))
	ref.Info("hello", "a", 1)
	ref.Error("bad", "err", "x")
	// Same lines apart from the time.
	if strip(got.String()) != strip(want.String()) {
		t.Errorf("got %q want %q", got.String(), want.String())
	}
	var tgot, twant bytes.Buffer
	tl, _ := loggerFor(config.Log{}, &tgot, true)
	tl.Info("hello")
	slog.New(slog.NewTextHandler(&twant, nil)).Info("hello")
	if strip(tgot.String()) != strip(twant.String()) {
		t.Errorf("terminal: got %q want %q", tgot.String(), twant.String())
	}
	if logWriter != nil {
		t.Error("package writer set")
	}
}

func strip(s string) string {
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		if i := strings.Index(l, "level="); i >= 0 && strings.HasPrefix(l, "time=") {
			l = l[i:]
		}
		if i := strings.Index(l, `"level"`); i >= 0 && strings.HasPrefix(l, `{"time"`) {
			l = l[i:]
		}
		out = append(out, l)
	}
	return strings.Join(out, "\n")
}

func TestLogFileGetsJSONEvenOnATerminalAndStderrKeepsText(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log", "since.log")
	var errOut bytes.Buffer
	log, w := loggerFor(fileLog(path), &errOut, true)
	log.Info("hello", "a", 1)
	w.Close()
	if !strings.Contains(errOut.String(), "level=INFO msg=hello") {
		t.Errorf("stderr should stay text on a terminal: %q", errOut.String())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(b), &m); err != nil || m["msg"] != "hello" || m["a"].(float64) != 1 {
		t.Errorf("file line = %q (%v)", b, err)
	}
}

func TestStderrFalseKeepsStderrQuietUntilTheFileFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "since.log")
	l := fileLog(path)
	off := false
	l.Stderr = &off
	var errOut bytes.Buffer
	log, w := loggerFor(l, &errOut, false)
	defer w.Close()
	log.Info("only in the file")
	if errOut.Len() != 0 {
		t.Errorf("stderr got %q", errOut.String())
	}
	// Break the file: put a directory where the next open needs the file,
	// then reopen on SIGHUP.
	os.Remove(path)
	os.Mkdir(path, 0o700)
	w.Reopen()
	log.Info("now on stderr")
	out := errOut.String()
	if !strings.Contains(out, "cannot be written") || !strings.Contains(out, "now on stderr") {
		t.Errorf("stderr = %q", out)
	}
	if strings.Count(out, "cannot be written") != 1 {
		t.Errorf("the failure was announced more than once: %q", out)
	}
	if logCount.pending < 1 {
		t.Errorf("the failure was not counted (%v)", logCount.pending)
	}
}

func TestErrorLinesAreFlushedAtOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "since.log")
	log, w := loggerFor(fileLog(path), &bytes.Buffer{}, false)
	defer w.Close()
	log.Info("buffered")
	if b, _ := os.ReadFile(path); len(b) != 0 {
		t.Fatalf("an info line was written at once: %q", b)
	}
	log.Error("boom")
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), "buffered") || !strings.Contains(string(b), "boom") {
		t.Errorf("file = %q", b)
	}
}

func TestSIGHUPReopensTheLogFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "since.log")
	log, w := loggerFor(fileLog(path), &bytes.Buffer{}, false)
	logWriter = w
	defer func() { logWriter = nil; w.Close() }()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGHUP)
	defer signal.Stop(sigs)

	log.Error("before")
	if err := os.Rename(path, path+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-sigs:
		if !reopenLogOnHUP(s, log) {
			t.Fatal("SIGHUP was not handled as a reopen")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no signal")
	}
	log.Error("after")
	b, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(b), "after") || strings.Contains(string(b), "before") {
		t.Errorf("new file = %q (%v)", b, err)
	}
	moved, _ := os.ReadFile(path + ".moved")
	if !strings.Contains(string(moved), "before") {
		t.Errorf("moved file = %q", moved)
	}
}

func TestSIGHUPStillStopsWithoutALogFile(t *testing.T) {
	logWriter = nil
	if reopenLogOnHUP(syscall.SIGHUP, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))) {
		t.Error("SIGHUP must keep meaning stop when log.file is not set")
	}
}

func TestWriteErrorsReachTheMetric(t *testing.T) {
	var c logCounter
	c.add(2)
	m := observe.NewMetrics()
	c.attach(m)
	c.add(3)
	if v := m.Value(logWriteErrors); v != 5 {
		t.Errorf("metric = %v", v)
	}
	if !strings.Contains(m.Render(), "# TYPE since_log_write_errors_total counter") {
		t.Errorf("not a counter:\n%s", m.Render())
	}
}

func TestCheckLogFile(t *testing.T) {
	if w, err := checkLogFile(config.Log{}); w != nil || err != nil {
		t.Error("nothing to check without log.file")
	}
	dir := t.TempDir()
	blocker := filepath.Join(dir, "f")
	os.WriteFile(blocker, nil, 0o600)
	if _, err := checkLogFile(fileLog(filepath.Join(blocker, "sub", "since.log"))); err == nil {
		t.Error("a log directory that cannot be created must be refused")
	}
	if _, err := checkLogFile(fileLog(filepath.Join(dir, "new", "since.log"))); err != nil {
		t.Errorf("a creatable directory was refused: %v", err)
	}
	big := fileLog(filepath.Join(dir, "since.log"))
	big.MaxSizeMB, big.MaxFiles = 1<<40, 9
	w, err := checkLogFile(big)
	if err != nil {
		t.Errorf("err = %v", err)
	}
	// Free space is measured on Linux and macOS only; elsewhere there is no
	// warning to expect.
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		if len(w) != 1 {
			t.Errorf("expected one free-space warning, got %v", w)
		}
	}
}
