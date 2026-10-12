package observe

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"
)

// Stats samples the server's own resource use and the journal's storage,
// and reports both in every alert email and as gauges on /metrics.
type Stats struct {
	journalPath string
	// entries returns the journal's entry count; optional.
	entries func(ctx context.Context) (int64, error)
	metrics *Metrics

	mu        sync.Mutex
	since     time.Time
	cpuPeak   float64 // fraction of available cores, over one sample interval
	cpuSum    float64
	cpuN      int
	memPeak   uint64
	lastCPU   time.Duration
	lastAt    time.Time
	diskLow   bool
	onDiskLow func(free, total uint64)
}

// Interval between samples.
const statsInterval = 15 * time.Second

// Disk-low thresholds: alert when free space falls under either, and again
// only after it has recovered above diskRecover.
const (
	diskLowRatio = 0.10
	diskLowBytes = 1 << 30
	diskRecover  = 0.15
)

func newStats(journalPath string, entries func(context.Context) (int64, error), m *Metrics) *Stats {
	s := &Stats{journalPath: journalPath, entries: entries, metrics: m, since: time.Now()}
	s.lastCPU, s.lastAt = processCPU(), time.Now()
	return s
}

func (s *Stats) run(ctx context.Context) {
	t := time.NewTicker(statsInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sample()
		}
	}
}

// sample records one CPU and memory reading and refreshes the storage
// gauges.
func (s *Stats) sample() {
	now := time.Now()
	cpu := processCPU()
	mem := processMemory()
	s.mu.Lock()
	if wall := now.Sub(s.lastAt); wall > 0 && cpu >= s.lastCPU {
		share := float64(cpu-s.lastCPU) / float64(wall) / availableCores()
		s.cpuSum += share
		s.cpuN++
		if share > s.cpuPeak {
			s.cpuPeak = share
		}
		s.metrics.Set("since_process_cpu_ratio", share)
	}
	s.lastCPU, s.lastAt = cpu, now
	if mem > s.memPeak {
		s.memPeak = mem
	}
	s.mu.Unlock()
	if mem > 0 {
		s.metrics.Set("since_process_memory_bytes", float64(mem))
	}

	s.metrics.Set("since_journal_bytes", float64(journalBytes(s.journalPath)))
	free, total, ok := diskSpaceOf(s.journalPath)
	if !ok || total == 0 {
		return
	}
	s.metrics.Set("since_disk_free_bytes", float64(free))
	s.metrics.Set("since_disk_total_bytes", float64(total))
	ratio := float64(free) / float64(total)
	s.mu.Lock()
	low := ratio < diskLowRatio || free < diskLowBytes
	fire := low && !s.diskLow
	if low {
		s.diskLow = true
	} else if ratio > diskRecover && free >= diskLowBytes {
		s.diskLow = false
	}
	cb := s.onDiskLow
	s.mu.Unlock()
	if fire && cb != nil {
		cb(free, total)
	}
}

// report renders the stats section of an email and starts a new window
// for the peaks when reset is true.
func (s *Stats) report(reset bool) string {
	if s == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.mu.Lock()
	since, peak, n, sum, mem := s.since, s.cpuPeak, s.cpuN, s.cpuSum, s.memPeak
	if reset {
		s.since, s.cpuPeak, s.cpuN, s.cpuSum, s.memPeak = time.Now(), 0, 0, 0, 0
	}
	s.mu.Unlock()

	var b []string
	if n > 0 {
		b = append(b, fmt.Sprintf("  CPU: peak %s, average %s of %s available (15-second samples since %s UTC)",
			pct(peak), pct(sum/float64(n)), coresText(), since.UTC().Format("15:04")))
	} else {
		b = append(b, "  CPU: no samples yet")
	}
	if mem > 0 {
		b = append(b, "  Memory: peak "+bytesText(mem))
	}
	jb := journalBytes(s.journalPath)
	line := "  Journal: " + bytesText(uint64(jb))
	if s.entries != nil {
		if n, err := s.entries(ctx); err == nil {
			line += fmt.Sprintf(", %d entries", n)
		}
	}
	b = append(b, line+" ("+s.journalPath+")")
	if free, total, ok := diskSpaceOf(s.journalPath); ok && total > 0 {
		used := 1 - float64(free)/float64(total)
		b = append(b, fmt.Sprintf("  Disk: %s free of %s (%s used)", bytesText(free), bytesText(total), pct(used)))
	}
	host, _ := os.Hostname()
	out := "Server (" + host + ", " + runtime.GOOS + "/" + runtime.GOARCH + "):\n\n"
	for _, l := range b {
		out += l + "\n"
	}
	return out
}

// diskSpaceOf is diskSpace, replaceable in tests.
var diskSpaceOf = diskSpace

// journalBytes is the journal file plus its WAL and shared-memory files.
func journalBytes(path string) int64 {
	var n int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if fi, err := os.Stat(path + suffix); err == nil {
			n += fi.Size()
		}
	}
	return n
}

func pct(f float64) string { return fmt.Sprintf("%.0f%%", f*100) }

func coresText() string {
	c := availableCores()
	if c == float64(int(c)) {
		if c == 1 {
			return "1 core"
		}
		return fmt.Sprintf("%d cores", int(c))
	}
	return fmt.Sprintf("%.1f cores", c)
}

func bytesText(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
