package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/logfile"
	"github.com/since-sync/since/internal/observe"
)

// logWriteErrors is the metric that counts what the log file lost.
const logWriteErrors = "since_log_write_errors_total"

var (
	// logWriter is the log file, when log.file is set; serve closes it on
	// the way out and SIGHUP reopens it.
	logWriter *logfile.Writer

	logCount logCounter
)

// logCounter counts failures of the log file from the moment the file is
// opened, before the metrics exist, and hands the total over once they do.
type logCounter struct {
	mu      sync.Mutex
	pending float64
	metrics *observe.Metrics
}

func (c *logCounter) add(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.metrics != nil {
		c.metrics.Add(logWriteErrors, float64(n))
		return
	}
	c.pending += float64(n)
}

func (c *logCounter) attach(m *observe.Metrics) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.metrics = m
	m.Add(logWriteErrors, c.pending)
	c.pending = 0
}

// stderrHandler writes text to a terminal and JSON to anything else, which
// is what log shippers want.
func stderrHandler(w io.Writer, terminal bool) slog.Handler {
	if terminal {
		return slog.NewTextHandler(w, nil)
	}
	return slog.NewJSONHandler(w, nil)
}

// newLogger is the logger every command starts with: stderr only.
func newLogger() *slog.Logger {
	terminal := false
	if fi, err := os.Stderr.Stat(); err == nil && fi.Mode()&os.ModeCharDevice != 0 {
		terminal = true
	}
	return slog.New(stderrHandler(os.Stderr, terminal))
}

// loggerFor builds the serve logger from the log section. With no log.file
// it is exactly the stderr logger and the writer is nil. With one, every
// line also goes to the file as JSON, whether or not stderr is a terminal.
func loggerFor(l config.Log, stderr io.Writer, terminal bool) (*slog.Logger, *logfile.Writer) {
	base := stderrHandler(stderr, terminal)
	if l.File == "" {
		return slog.New(base), nil
	}
	w := logfile.New(logfile.Options{
		Path:     l.File,
		MaxBytes: int64(l.MaxSizeMB) << 20,
		MaxFiles: l.MaxFiles,
		MaxAge:   time.Duration(l.MaxAgeDays) * 24 * time.Hour,
		Compress: l.GzipRotated(),
	})
	log := slog.New(&teeHandler{stderr: base, file: slog.NewJSONHandler(w, nil), w: w, always: l.ToStderr()})
	w.Start(func(e logfile.Event) {
		if e.Failed {
			log.Error("the log file cannot be written; logging to stderr until it can, trying again every minute",
				"path", l.File, "err", e.Err, "metric", logWriteErrors)
			return
		}
		log.Info("the log file can be written again", "path", l.File)
	}, logCount.add)
	return log, w
}

// useLogFile switches serve's logger to the one the config asks for.
func useLogFile(log *slog.Logger, cfg *config.Config) *slog.Logger {
	terminal := false
	if fi, err := os.Stderr.Stat(); err == nil && fi.Mode()&os.ModeCharDevice != 0 {
		terminal = true
	}
	next, w := loggerFor(cfg.Log, os.Stderr, terminal)
	if w == nil {
		return log
	}
	logWriter = w
	abs, err := filepath.Abs(cfg.Log.File)
	if err != nil {
		abs = cfg.Log.File
	}
	next.Info("logging to a file", "path", abs, "max_size_mb", cfg.Log.MaxSizeMB, "max_files", cfg.Log.MaxFiles,
		"max_age_days", cfg.Log.MaxAgeDays, "compress", cfg.Log.GzipRotated(), "stderr", cfg.Log.ToStderr())
	return next
}

// closeLogFile flushes and closes the log file, if there is one.
func closeLogFile() {
	if logWriter != nil {
		logWriter.Close()
	}
}

// teeHandler sends each record to stderr and to the log file. The file
// copy is flushed at once for error lines; other lines wait for the
// writer's once-a-second flush.
type teeHandler struct {
	stderr slog.Handler
	file   slog.Handler
	w      *logfile.Writer
	// always keeps stderr on while the file works. When false, stderr is
	// only the fallback for a file that cannot be written.
	always bool
}

func (t *teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return t.stderr.Enabled(ctx, l) || t.file.Enabled(ctx, l)
}

func (t *teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var err error
	if t.always || !t.w.Healthy() {
		err = t.stderr.Handle(ctx, r.Clone())
	}
	if ferr := t.file.Handle(ctx, r); err == nil {
		err = ferr
	}
	if r.Level >= slog.LevelError {
		t.w.Flush()
	}
	return err
}

func (t *teeHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &teeHandler{stderr: t.stderr.WithAttrs(a), file: t.file.WithAttrs(a), w: t.w, always: t.always}
}

func (t *teeHandler) WithGroup(name string) slog.Handler {
	return &teeHandler{stderr: t.stderr.WithGroup(name), file: t.file.WithGroup(name), w: t.w, always: t.always}
}

// checkLogFile is the check-config look at log.file: an error when the
// file could not be written where it is meant to go, a warning when the
// rotated files could fill the disk.
func checkLogFile(l config.Log) (warnings []string, err error) {
	if l.File == "" {
		return nil, nil
	}
	return logfile.Check(l.File, int64(l.MaxSizeMB)<<20, l.MaxFiles)
}

// reopenLogOnHUP handles SIGHUP when a log file is open: it reopens the
// file and says so. It reports whether it handled the signal; false means
// the signal is a stop request as before.
func reopenLogOnHUP(s os.Signal, log *slog.Logger) bool {
	if s != syscall.SIGHUP || logWriter == nil {
		return false
	}
	logWriter.Reopen()
	log.Info("log file reopened", "path", logWriter.Path())
	return true
}
