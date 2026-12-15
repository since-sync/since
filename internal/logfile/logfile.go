// Package logfile keeps Since's own log on disk, for edge boxes where
// stderr is not kept. It is a small size-based rotating writer written for
// flash storage: lines are buffered and handed to the operating system
// about once a second (never once per line), a failing disk never stops
// the caller, and a rotation that is cut short by a crash loses nothing.
package logfile

import (
	"bufio"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// FlushEvery is how often buffered lines are handed to the system.
	FlushEvery = time.Second
	// RetryEvery is how often a file that failed is opened again.
	RetryEvery = time.Minute
	// bufferSize is the write buffer. Lines are flushed when it fills, so
	// a burst is written in a few large writes.
	bufferSize = 32 << 10
	// ageSweepEvery is how often old rotated files are looked for when no
	// rotation happens.
	ageSweepEvery = time.Hour
)

// Options says where the log goes and how it is rotated.
type Options struct {
	// Path is the current log file. Rotated files sit next to it as
	// Path.1.gz, Path.2.gz, and so on (Path.1 when Compress is false).
	// Number 1 is the newest.
	Path string
	// MaxBytes rotates when a line would take the file past this size.
	MaxBytes int64
	// MaxFiles is how many rotated files are kept.
	MaxFiles int
	// MaxAge deletes rotated files last written longer ago than this.
	// Zero means no age limit.
	MaxAge time.Duration
	// Compress gzips rotated files.
	Compress bool
}

// Event tells the owner that the file stopped working or works again. It is
// delivered outside the writer's lock, so the receiver may log.
type Event struct {
	// Failed is true when the file became unusable (lines now go nowhere
	// but the caller's other outputs) and false when it is usable again.
	Failed bool
	// Err is why it failed.
	Err error
}

// Writer is an io.Writer that appends lines to a rotating file. Write never
// returns an error: a log that cannot be written must not stop the program.
type Writer struct {
	opts Options

	mu      sync.Mutex
	f       io.WriteCloser
	bw      *bufio.Writer
	size    int64 // bytes in the file, buffered ones included
	pending int   // lines in the buffer, not yet handed to the system
	failed  bool
	lastTry time.Time
	closed  bool
	swept   time.Time
	rotWG   sync.WaitGroup // background compressions

	healthy atomic.Bool
	notify  func(Event)
	count   func(n int)

	stop    chan struct{}
	done    chan struct{}
	started bool

	// Seams for tests.
	now  func() time.Time
	open func(path string) (io.WriteCloser, error)
	step func(name string) error // called before each rotation step
}

// New builds a writer. Nothing is opened until Start.
func New(opts Options) *Writer {
	if opts.MaxFiles < 1 {
		opts.MaxFiles = 1
	}
	w := &Writer{opts: opts, now: time.Now, stop: make(chan struct{}), done: make(chan struct{})}
	w.open = func(path string) (io.WriteCloser, error) {
		// A new file is created 0600 (less under a stricter umask). An
		// existing file keeps the mode its owner gave it, so a log
		// shipper granted group read keeps it. O_NOFOLLOW, where the
		// platform has it, refuses a symbolic link at the path instead of
		// writing to whatever it points at.
		return os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|oNoFollow, 0o600)
	}
	return w
}

// Path is the current log file.
func (w *Writer) Path() string { return w.opts.Path }

// Healthy is false while the file cannot be written. The caller then keeps
// its other outputs (stderr) on.
func (w *Writer) Healthy() bool { return w.healthy.Load() }

// Start opens the file and starts the once-a-second flush. notify hears
// about the file failing and recovering; count is told how many failures
// and lost lines to add to the write-errors counter. Either may be nil. A
// file that cannot be opened is not an error: the writer starts failed and
// retries every minute.
func (w *Writer) Start(notify func(Event), count func(n int)) {
	w.begin(notify, count)
	w.mu.Lock()
	w.started = true
	w.mu.Unlock()
	go w.loop()
}

// begin opens the file for the first time.
func (w *Writer) begin(notify func(Event), count func(n int)) {
	w.mu.Lock()
	w.notify, w.count = notify, count
	w.finishRawLocked()
	o := w.openLocked()
	if !w.failed {
		w.sweepLocked()
	}
	w.mu.Unlock()
	w.deliver(o)
}

// outcome is what a locked step wants reported once the lock is released.
type outcome struct {
	ev   *Event
	lost int
}

func (w *Writer) deliver(o outcome) {
	if o.lost > 0 && w.count != nil {
		w.count(o.lost)
	}
	if o.ev != nil && w.notify != nil {
		w.notify(*o.ev)
	}
}

// Write appends p, one whole line, to the file. It rotates first when p
// would take the file past MaxBytes. It always reports success.
func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	o := w.writeLocked(p)
	w.mu.Unlock()
	w.deliver(o)
	return len(p), nil
}

func (w *Writer) writeLocked(p []byte) (o outcome) {
	if w.closed {
		return
	}
	if w.failed {
		if w.now().Sub(w.lastTry) >= RetryEvery {
			o = w.openLocked()
		}
		if w.failed {
			o.lost++
			return o
		}
	}
	if w.size > 0 && w.size+int64(len(p)) > w.opts.MaxBytes {
		if err := w.rotateLocked(int64(len(p))); err != nil {
			f := w.failLocked(err)
			f.lost++
			return f
		}
	}
	if _, err := w.bw.Write(p); err != nil {
		f := w.failLocked(err)
		f.lost++
		return f
	}
	w.size += int64(len(p))
	w.pending++
	return o
}

// Flush hands buffered lines to the operating system. It does not force
// them to the disk: that would wear flash with every call.
func (w *Writer) Flush() {
	w.mu.Lock()
	o := w.flushLocked()
	w.mu.Unlock()
	w.deliver(o)
}

func (w *Writer) flushLocked() outcome {
	if w.failed || w.closed || w.bw == nil || w.bw.Buffered() == 0 {
		return outcome{}
	}
	if err := w.bw.Flush(); err != nil {
		return w.failLocked(err)
	}
	w.pending = 0
	return outcome{}
}

// Reopen closes the file and opens the path again, for SIGHUP: after an
// outside logrotate moved the file, or truncated it in place.
func (w *Writer) Reopen() {
	w.mu.Lock()
	var o outcome
	if !w.closed {
		o = w.flushLocked()
		w.closeFileLocked(false)
		if o2 := w.openLocked(); o2.ev != nil {
			o = o2
		}
	}
	w.mu.Unlock()
	w.deliver(o)
}

// Close flushes, forces the file to disk once, and stops the writer.
func (w *Writer) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	started := w.started
	w.mu.Unlock()
	close(w.stop)
	if started {
		<-w.done
	}
	w.mu.Lock()
	if w.bw != nil && !w.failed {
		w.bw.Flush()
	}
	w.closeFileLocked(true)
	w.mu.Unlock()
	w.rotWG.Wait()
	return nil
}

func (w *Writer) loop() {
	defer close(w.done)
	t := time.NewTicker(FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
			w.tick()
		}
	}
}

// tick is one beat of the once-a-second timer.
func (w *Writer) tick() {
	w.mu.Lock()
	var o outcome
	if w.closed {
		w.mu.Unlock()
		return
	}
	if w.failed {
		if w.now().Sub(w.lastTry) >= RetryEvery {
			o = w.openLocked()
		}
	} else {
		o = w.flushLocked()
		if w.now().Sub(w.swept) >= ageSweepEvery {
			w.sweepLocked()
		}
	}
	w.mu.Unlock()
	w.deliver(o)
}

// openLocked opens the current file, creating the directory when needed.
// On success after a failure it reports the recovery.
func (w *Writer) openLocked() (o outcome) {
	w.lastTry = w.now()
	f, size, err := w.openFile()
	if err != nil {
		if w.failed {
			return o
		}
		return w.failLocked(err)
	}
	w.f = f
	w.bw = bufio.NewWriterSize(f, bufferSize)
	w.size = size
	w.pending = 0
	w.healthy.Store(true)
	if w.failed {
		w.failed = false
		o.ev = &Event{}
	}
	return o
}

func (w *Writer) openFile() (io.WriteCloser, int64, error) {
	if err := os.MkdirAll(filepath.Dir(w.opts.Path), 0o700); err != nil {
		return nil, 0, err
	}
	f, err := w.open(w.opts.Path)
	if err != nil {
		return nil, 0, err
	}
	var st os.FileInfo
	if sf, ok := f.(interface{ Stat() (os.FileInfo, error) }); ok {
		st, err = sf.Stat()
	} else {
		st, err = os.Stat(w.opts.Path)
	}
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	size := st.Size()
	// A write that failed half way can leave a line without its end.
	// Start the next line on a fresh one.
	if size > 0 && !endsWithNewline(w.opts.Path, size) {
		if _, err := f.Write([]byte("\n")); err != nil {
			f.Close()
			return nil, 0, err
		}
		size++
	}
	return f, size, nil
}

func endsWithNewline(path string, size int64) bool {
	f, err := os.Open(path)
	if err != nil {
		return true
	}
	defer f.Close()
	var b [1]byte
	if _, err := f.ReadAt(b[:], size-1); err != nil {
		return true
	}
	return b[0] == '\n'
}

// failLocked drops the file and starts the fallback. Lines in the buffer
// are lost; that and the failure itself are counted. Only the first failure
// of a run of them is reported.
func (w *Writer) failLocked(err error) (o outcome) {
	w.closeFileLocked(false)
	w.lastTry = w.now()
	o.lost = w.pending
	w.pending = 0
	if !w.failed {
		w.failed = true
		w.healthy.Store(false)
		o.lost++
		o.ev = &Event{Failed: true, Err: err}
	}
	return o
}

func (w *Writer) closeFileLocked(sync bool) {
	if w.f != nil {
		if s, ok := w.f.(interface{ Sync() error }); ok && sync {
			_ = s.Sync()
		}
		_ = w.f.Close()
	}
	w.f, w.bw = nil, nil
}

// numbered matches the rotated files of this log: base.N or base.N.gz.
func (w *Writer) numbered() map[int][]string {
	dir, base := filepath.Split(w.opts.Path)
	if dir == "" {
		dir = "."
	}
	re := regexp.MustCompile("^" + regexp.QuoteMeta(base) + `\.([0-9]+)(\.gz)?$`)
	out := map[int][]string{}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if m := re.FindStringSubmatch(e.Name()); m != nil {
			n, err := strconv.Atoi(m[1])
			if err == nil {
				out[n] = append(out[n], filepath.Join(dir, e.Name()))
			}
		}
	}
	return out
}

func (w *Writer) hook(name string) error {
	if w.step != nil {
		return w.step(name)
	}
	return nil
}

func (w *Writer) rawPath() string { return w.opts.Path + ".1.raw" }

// rotateLocked moves the current file aside and starts a new one. The order
// is chosen so that a crash at any point loses nothing and never leaves two
// files with one number:
//
//  1. delete the files that would pass MaxFiles, oldest first;
//  2. rename the rest up by one, highest first, so a name is always free
//     before it is taken;
//  3. rename the current file to a name nothing else uses (.1.raw, or .1
//     when not compressing);
//  4. open a new current file;
//  5. gzip .1.raw to .1.gz.part, force it to disk, rename it to .1.gz and
//     only then delete .1.raw.
//
// What a crash leaves behind is finished by finishRawLocked on the next
// start (or the next rotation).
func (w *Writer) rotateLocked(incoming int64) error {
	if o := w.flushLocked(); o.ev != nil {
		return o.ev.Err
	}
	// An outside tool may have emptied or moved the file since we last
	// looked. Believe the disk, not our count.
	st, err := os.Stat(w.opts.Path)
	switch {
	case err == nil && st.Size()+incoming <= w.opts.MaxBytes:
		w.size = st.Size()
		return nil
	case errors.Is(err, os.ErrNotExist):
		w.closeFileLocked(false)
		if o := w.openLocked(); w.failed {
			return w.reopenFailed(o, "log file could not be created")
		}
		return nil
	}

	w.closeFileLocked(true)
	w.rotWG.Wait()
	w.finishRawLocked()

	files := w.numbered()
	var nums []int
	for n := range files {
		nums = append(nums, n)
	}
	sort.Sort(sort.Reverse(sort.IntSlice(nums)))
	// Step 1: nothing at or past MaxFiles survives the shift.
	for _, n := range nums {
		if n >= w.opts.MaxFiles {
			if err := w.hook("delete-oldest"); err != nil {
				return err
			}
			for _, p := range files[n] {
				if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
			delete(files, n)
		}
	}
	// Step 2: highest first.
	for n := w.opts.MaxFiles - 1; n >= 1; n-- {
		names := files[n]
		if len(names) == 0 {
			continue
		}
		if err := w.hook("shift"); err != nil {
			return err
		}
		// Two files claiming one number should not happen; if it does,
		// the compressed one is the finished one.
		keep := names[0]
		for _, p := range names {
			if filepath.Ext(p) == ".gz" {
				keep = p
			}
		}
		for _, p := range names {
			if p != keep {
				_ = os.Remove(p)
			}
		}
		dst := w.opts.Path + "." + strconv.Itoa(n+1)
		if filepath.Ext(keep) == ".gz" {
			dst += ".gz"
		}
		if err := os.Rename(keep, dst); err != nil {
			return err
		}
	}
	// Step 3.
	if err := w.hook("current"); err != nil {
		return err
	}
	moved := w.opts.Path + ".1"
	if w.opts.Compress {
		moved = w.rawPath()
	}
	if err := os.Rename(w.opts.Path, moved); err != nil {
		return err
	}
	// Step 4.
	if o := w.openLocked(); w.failed {
		return w.reopenFailed(o, "new log file could not be created")
	}
	// Step 5, off the logging path.
	if w.opts.Compress {
		w.rotWG.Add(1)
		go func() {
			defer w.rotWG.Done()
			_ = w.compressRaw()
		}()
	}
	w.sweepLocked()
	return nil
}

// reopenFailed turns a failed open inside a rotation into the error the
// caller reports, so the failure is announced once, by the caller.
func (w *Writer) reopenFailed(o outcome, fallback string) error {
	w.failed = false
	if o.ev != nil {
		return o.ev.Err
	}
	return errors.New(fallback)
}

// finishRawLocked completes what an interrupted rotation left: leftover
// partial files are removed, and a .1.raw is gzipped (or, when that fails,
// renamed to a plain .1 so it is still a rotated file in its place).
func (w *Writer) finishRawLocked() {
	dir := filepath.Dir(w.opts.Path)
	if parts, _ := filepath.Glob(filepath.Join(dir, filepath.Base(w.opts.Path)+".*.part")); len(parts) > 0 {
		for _, p := range parts {
			_ = os.Remove(p)
		}
	}
	raw := w.rawPath()
	if _, err := os.Stat(raw); err != nil {
		return
	}
	for _, done := range []string{w.opts.Path + ".1.gz", w.opts.Path + ".1"} {
		if _, err := os.Stat(done); err == nil {
			// The finished copy exists; the raw one is the leftover.
			_ = os.Remove(raw)
			return
		}
	}
	if w.compressRaw() != nil {
		_ = os.Rename(raw, w.opts.Path+".1")
	}
}

// compressRaw turns .1.raw into .1.gz without ever showing a half-written
// .1.gz.
func (w *Writer) compressRaw() error {
	raw, gz := w.rawPath(), w.opts.Path+".1.gz"
	part := gz + ".part"
	in, err := os.Open(raw)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	fail := func(err error) error {
		out.Close()
		_ = os.Remove(part)
		return err
	}
	zw := gzip.NewWriter(out)
	if _, err := io.Copy(zw, in); err != nil {
		return fail(err)
	}
	if err := zw.Close(); err != nil {
		return fail(err)
	}
	if err := out.Sync(); err != nil {
		return fail(err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(part)
		return err
	}
	if err := w.hook("compress-rename"); err != nil {
		return err
	}
	if err := os.Rename(part, gz); err != nil {
		_ = os.Remove(part)
		return err
	}
	// Keep the age of the log: the gzip file's date is the raw file's.
	if st, err := os.Stat(raw); err == nil {
		_ = os.Chtimes(gz, st.ModTime(), st.ModTime())
	}
	return os.Remove(raw)
}

// sweepLocked deletes rotated files older than MaxAge.
func (w *Writer) sweepLocked() {
	w.swept = w.now()
	if w.opts.MaxAge <= 0 {
		return
	}
	cutoff := w.now().Add(-w.opts.MaxAge)
	for _, names := range w.numbered() {
		for _, p := range names {
			if st, err := os.Stat(p); err == nil && st.ModTime().Before(cutoff) {
				_ = os.Remove(p)
			}
		}
	}
}
