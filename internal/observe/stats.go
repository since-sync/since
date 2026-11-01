package observe

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"
)

// Stats samples the server's own resource use and the disks Since keeps
// files on, and reports both in every alert email and as gauges on
// /metrics.
type Stats struct {
	// extraDisks are the directories Since keeps files in (the local
	// journal's), checked for free space.
	extraDisks []string
	// low is the free space under which a disk of the given total counts
	// as nearly full.
	low     func(total uint64) uint64
	metrics *Metrics

	mu      sync.Mutex
	since   time.Time
	cpuPeak float64 // fraction of available cores, over one sample interval
	cpuSum  float64
	cpuN    int
	memPeak uint64
	lastCPU time.Duration
	lastAt  time.Time
	// diskWarned is when each disk path was last reported low.
	diskWarned map[string]time.Time
	onDiskLow  func(path string, free, total uint64)
}

// Interval between samples.
const statsInterval = 15 * time.Second

// diskWarnEvery is the shortest time between two disk-low warnings for
// one disk: while a disk stays low it is reported once an hour.
const diskWarnEvery = time.Hour

// defaultLow is the disk-low threshold when none is set: 5% of the disk
// or 1 GiB, whichever is smaller (the configuration's disk defaults).
func defaultLow(total uint64) uint64 { return min(total/100*5, 1<<30) }

func newStats(m *Metrics) *Stats {
	s := &Stats{metrics: m, since: time.Now(), low: defaultLow, diskWarned: map[string]time.Time{}}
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

	for _, dir := range s.extraDisks {
		if free, total, ok := diskSpaceOf(dir); ok && total > 0 {
			s.metrics.Set("since_disk_free_bytes", float64(free), "path", dir)
			s.metrics.Set("since_disk_total_bytes", float64(total), "path", dir)
			s.checkDisk(now, dir, free, total)
		}
	}
}

// checkDisk reports a disk that is under its threshold, at most once an
// hour for each path.
func (s *Stats) checkDisk(now time.Time, path string, free, total uint64) {
	s.mu.Lock()
	low := free < s.low(total)
	fire := low && (s.diskWarned[path].IsZero() || now.Sub(s.diskWarned[path]) >= diskWarnEvery)
	if fire {
		s.diskWarned[path] = now
	} else if !low {
		delete(s.diskWarned, path)
	}
	cb := s.onDiskLow
	s.mu.Unlock()
	if fire && cb != nil {
		cb(path, free, total)
	}
}

// report renders the stats section of an email and starts a new window
// for the peaks when reset is true.
func (s *Stats) report(reset bool) string {
	if s == nil {
		return ""
	}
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
	s.mu.Lock()
	dirs := append([]string(nil), s.extraDisks...)
	s.mu.Unlock()
	for _, dir := range dirs {
		if free, total, ok := diskSpaceOf(dir); ok && total > 0 {
			used := 1 - float64(free)/float64(total)
			b = append(b, fmt.Sprintf("  Disk %s: %s free of %s (%s used)", dir, bytesText(free), bytesText(total), pct(used)))
		}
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
