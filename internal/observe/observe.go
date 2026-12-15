// Package observe tells operators what devices cannot: pushes the server
// refused or resolved against them, and events that affect every device.
// One Observer feeds three outputs from the same events: a structured log
// line, Prometheus counters, and email (a digest, plus immediate notices).
// Nothing here ever carries row values; keys, reasons, and names only.
package observe

import (
	"context"
	"log/slog"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// Kind names an event that affects every device and is mailed at once.
type Kind string

const (
	// FeedDown: the change feed has been disconnected long enough that
	// devices are not seeing changes.
	FeedDown Kind = "feed-down"
	// FeedStopped: the feed hit an error it cannot retry; the server exits.
	FeedStopped Kind = "feed-stopped"
	// SchemaChanged: a configured table's columns changed under a running
	// server.
	SchemaChanged Kind = "schema-changed"
	// SlotAtRisk: the replication slot holds more WAL than
	// max_slot_wal_keep_size allows (unreserved), or Postgres invalidated
	// it (lost).
	SlotAtRisk Kind = "slot-at-risk"
	// DiskLow: the disk holding the local journal is nearly full; a full
	// disk stops the local journal copy.
	DiskLow Kind = "disk-low"
	// RebuildNeeded: since_changes no longer matches the source (the
	// replication slot was lost, or the table was never fed) and is marked
	// for a rebuild. Reported once per start while the mark exists.
	RebuildNeeded Kind = "rebuild-needed"
	// SourceUnavailable: requests fail because the source database refused
	// or did not answer a read or write (unreachable, a revoked grant, a
	// read-only server). Devices get 503 and retry.
	SourceUnavailable Kind = "source-unavailable"
	// UnsupportedKey: a MongoDB document's _id has a type the collection
	// does not declare (or no key text); the feed does not move past it.
	UnsupportedKey Kind = "unsupported-key"
)

// SnapshotWindow is the warning event of a MongoDB feed close to, or past,
// the server's snapshot history window: its documents are read at a
// later state than their commit (docs/design/mongodb.md 4.4). It is logged
// at WARN and goes in the digest; it is not mailed at once.
const SnapshotWindow = "snapshot-window"

// PushOutcome is one change's result, as seen by an operator.
type PushOutcome struct {
	Table  string
	Key    string
	Status string
	Reason string
	Detail string
	// Subject is the token's sub claim. Device identifies the device;
	// DeviceSource says where it came from: "token" (the configured
	// deviceClaim, signed) or "header" (Since-Device, as the app reported).
	Subject      string
	Device       string
	DeviceSource string
}

// noteworthy reports whether an operator should hear about this outcome:
// anything except a clean apply or a server-side delete.
func (o PushOutcome) noteworthy() bool {
	switch o.Status {
	case "rejected", "conflict":
		return true
	}
	return false
}

// Observer records events. A nil Observer records nothing, so callers never
// check.
type Observer struct {
	log     *slog.Logger
	metrics *Metrics
	mail    *Mailer
	stats   *Stats
	changes *changesState
	// logChecks lifts the check line from debug to info (log.checks).
	logChecks bool

	// refMu guards ref, the per-address state of the refused token rate
	// rule (refusals.go). refClock replaces the clock in tests.
	refMu    sync.Mutex
	ref      refusals
	refClock func() time.Time

	devMu     sync.Mutex
	devSeen   map[string]time.Time // devices with push problems, last seen
	devPruned time.Time
}

// problemWindow is how far back since_push_problem_devices looks.
const problemWindow = time.Hour

// maxProblemDevices bounds the devices tracked for the gauge.
const maxProblemDevices = 10000

// New builds an Observer. mail may be nil when no email is configured.
func New(log *slog.Logger, mail *Mailer) *Observer {
	if log == nil {
		log = slog.Default()
	}
	return &Observer{log: log, metrics: NewMetrics(), mail: mail, devSeen: map[string]time.Time{}}
}

// TrackStats samples CPU and memory while the server runs, for /metrics
// and every email. Disks are added with TrackDisks.
func (o *Observer) TrackStats() {
	if o == nil {
		return
	}
	o.stats = newStats(o.metrics)
	o.stats.onDiskLow = func(path string, free, total uint64) {
		o.DiskLow(path, free, total)
	}
	if o.mail != nil {
		o.mail.stats = o.stats
	}
}

// TrackDisks sets when a disk counts as nearly full (low returns the free
// space under which a disk of the given size does) and names the
// directories whose disks are watched: the local journal's. Directories
// already watched are ignored. Call it after TrackStats.
func (o *Observer) TrackDisks(low func(total uint64) uint64, dirs ...string) {
	if o == nil || o.stats == nil {
		return
	}
	s := o.stats
	s.mu.Lock()
	defer s.mu.Unlock()
	if low != nil {
		s.low = low
	}
	for _, d := range dirs {
		d = filepath.Clean(d)
		if slices.Contains(s.extraDisks, d) {
			continue
		}
		s.extraDisks = append(s.extraDisks, d)
	}
}

// DiskLow reports that the disk holding path is nearly full. It is a
// warning: logged, counted and listed in the next report, and repeated
// at most once an hour while the disk stays low.
func (o *Observer) DiskLow(path string, free, total uint64) {
	if o == nil {
		return
	}
	o.log.Warn("the disk holding the local journal is nearly full; a full disk stops the local journal",
		"event", string(DiskLow), "path", path, "free", bytesText(free), "total", bytesText(total))
	o.Warning("disk-low: the disk holding " + path + " is nearly full; free space or move the local journal to a larger volume")
}

// Metrics returns the counters, for the /metrics handler.
func (o *Observer) Metrics() *Metrics {
	if o == nil {
		return nil
	}
	return o.metrics
}

// Push records one change's outcome.
func (o *Observer) Push(p PushOutcome) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_push_changes_total", "table", p.Table, "status", p.Status, "reason", p.Reason)
	if !p.noteworthy() {
		return
	}
	attrs := []any{"table", p.Table, "key", p.Key, "status", p.Status}
	if p.Reason != "" {
		attrs = append(attrs, "reason", p.Reason)
	}
	if p.Detail != "" {
		attrs = append(attrs, "detail", p.Detail)
	}
	attrs = append(attrs, "subject", p.Subject)
	if p.Device != "" {
		attrs = append(attrs, "device", p.Device, "device_source", p.DeviceSource)
		o.problemDevice(p.Device)
	}
	if p.Status == "rejected" {
		o.log.Warn("push "+p.Status, attrs...)
	} else {
		o.log.Info("push "+p.Status, attrs...)
	}
	if o.mail != nil {
		o.mail.digest.push(p)
	}
}

// problemDevice keeps the since_push_problem_devices gauge: how many
// distinct devices had a push problem in the last hour. One series, however
// many devices there are.
func (o *Observer) problemDevice(id string) {
	now := time.Now()
	o.devMu.Lock()
	defer o.devMu.Unlock()
	if _, known := o.devSeen[id]; known || len(o.devSeen) < maxProblemDevices {
		o.devSeen[id] = now
	}
	if now.Sub(o.devPruned) > time.Minute {
		for d, at := range o.devSeen {
			if now.Sub(at) > problemWindow {
				delete(o.devSeen, d)
			}
		}
		o.devPruned = now
	}
	o.metrics.Set("since_push_problem_devices", float64(len(o.devSeen)))
}

// CleanDevice makes a device id safe to log and mail: at most 64
// characters of letters, digits, and - _ . : (anything else is dropped), so
// a hostile header cannot forge log lines or bloat reports.
func CleanDevice(s string) string {
	var b strings.Builder
	for _, r := range s {
		if b.Len() >= 64 {
			break
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.', r == ':':
			b.WriteRune(r)
		}
	}
	return b.String()
}

// Critical records an event that affects every device: logged as an error,
// counted, and mailed at once (rate limited per kind).
func (o *Observer) Critical(kind Kind, message string, attrs ...any) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_critical_events_total", "kind", string(kind))
	o.log.Error(message, append([]any{"event", string(kind)}, attrs...)...)
	if o.mail != nil {
		o.mail.immediate(kind, message, attrs)
	}
}

// Warning records something an operator should fix that affects no device
// yet, such as a missing index. It goes in the next digest.
func (o *Observer) Warning(message string) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_warnings_total")
	if o.mail != nil {
		o.mail.digest.warn(message)
	}
}

// FeedState records whether the feed is streaming.
func (o *Observer) FeedState(up bool) {
	if o == nil {
		return
	}
	v := 0.0
	if up {
		v = 1
	}
	o.metrics.Set("since_feed_up", v)
}

// SlotRetained records how many bytes of WAL the replication slot holds
// back on the database server.
func (o *Observer) SlotRetained(bytes float64) {
	if o == nil {
		return
	}
	o.metrics.Set("since_feed_slot_retained_bytes", bytes)
}

// FeedImageLag records how far behind the commit the MongoDB feed reads
// the documents of the group in hand (now minus its cluster time).
func (o *Observer) FeedImageLag(d time.Duration) {
	if o == nil {
		return
	}
	o.metrics.Set("since_feed_image_lag_seconds", d.Seconds())
}

// FeedSnapshotWindow records the server's snapshot history window
// (minSnapshotHistoryWindowInSeconds) the image reads must stay inside.
func (o *Observer) FeedSnapshotWindow(d time.Duration) {
	if o == nil {
		return
	}
	o.metrics.Set("since_feed_snapshot_window_seconds", d.Seconds())
}

// FeedLateImages counts documents the MongoDB feed read at the current
// state because their commit had left the snapshot history window.
func (o *Observer) FeedLateImages(n int) {
	if o == nil {
		return
	}
	o.metrics.Add("since_feed_late_images_total", float64(n))
}

// FeedPoll records one poll of the SQL Server feed: how long it took and
// how many changed rows it read.
func (o *Observer) FeedPoll(d time.Duration, rows int) {
	if o == nil {
		return
	}
	o.metrics.Set("since_feed_poll_seconds", d.Seconds())
	o.metrics.Set("since_feed_poll_rows", float64(rows))
}

// FeedSplitPoll counts a SQL Server poll that outlasted
// feed.pollSnapshotSeconds and read its remaining pages in fresh
// snapshots.
func (o *Observer) FeedSplitPoll() {
	if o == nil {
		return
	}
	o.metrics.Inc("since_feed_split_polls_total")
}

// FeedPostponed records how many changed rows the last SQL Server poll left
// to the next one because they changed again after its end version: a
// value that stays high shows rows updated so often they are never read.
func (o *Observer) FeedPostponed(n int) {
	if o == nil {
		return
	}
	o.metrics.Set("since_feed_postponed_rows", float64(n))
}

// FeedHotRows counts rows a SQL Server poll delivered in a state newer than
// its end version because they had been postponed feed poll after poll
// (since_feed_hot_rows_total): rows updated faster than the poll can read
// them, whose staleness this bounds.
func (o *Observer) FeedHotRows(n int) {
	if o == nil || n <= 0 {
		return
	}
	o.metrics.Add("since_feed_hot_rows_total", float64(n))
}

// PushContended counts a push turned away for contention (a lost
// serialization race, a lock wait past its limit, too many pushes in flight)
// in since_push_contended_total, by reason (contended, locked, busy). It is
// not a source-unavailable event: the database is up.
func (o *Observer) PushContended(reason string) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_push_contended_total", "reason", reason)
}

// RequestCancelled counts a request its client cancelled while it ran (a
// device that went offline) in since_requests_cancelled_total, by route. It
// is not an error and not a source-unavailable event.
func (o *Observer) RequestCancelled(route string) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_requests_cancelled_total", "route", route)
}

// HTTP counts one API response.
func (o *Observer) HTTP(route string, code int) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_http_requests_total", "route", route, "code", itoa(code))
}

// PullProtocol counts a pull by the protocol version its client speaks.
func (o *Observer) PullProtocol(protocol string) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_pull_protocol_total", "protocol", protocol)
}

// Start runs the stats sampler and the report timer until ctx ends.
func (o *Observer) Start(ctx context.Context) {
	if o == nil {
		return
	}
	if o.stats != nil {
		o.stats.sample()
		go o.stats.run(ctx)
	}
	if o.mail != nil {
		go o.mail.run(ctx, o.log, o.metrics)
	}
}

// Close sends what is pending (immediate notices still queued, and a
// digest if anything happened) and waits up to the deadline in ctx.
func (o *Observer) Close(ctx context.Context) {
	if o == nil || o.mail == nil {
		return
	}
	o.mail.flush(ctx, o.log, o.metrics)
}

// digest accumulates push problems and warnings between sends.
type digest struct {
	mu       sync.Mutex
	since    time.Time
	counts   map[string]int // "table\x00status\x00reason"
	keys     map[string]int // "table key"
	devices  map[string]int // subject or device
	warnings map[string]bool
}

func newDigest() *digest {
	return &digest{since: time.Now(), counts: map[string]int{}, keys: map[string]int{}, devices: map[string]int{}, warnings: map[string]bool{}}
}

// maxTracked bounds the key and device maps between sends.
const maxTracked = 2000

func (d *digest) push(p PushOutcome) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.counts[p.Table+"\x00"+p.Status+"\x00"+p.Reason]++
	if k := p.Table + " " + p.Key; len(d.keys) < maxTracked || d.keys[k] > 0 {
		d.keys[k]++
	}
	who := p.Subject
	if p.Device != "" {
		who += " / " + p.Device
	}
	if len(d.devices) < maxTracked || d.devices[who] > 0 {
		d.devices[who]++
	}
}

func (d *digest) warn(msg string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.warnings[msg] = true
}

// take returns the scheduled report and starts a new window. stats is the
// server section, rendered by the caller. The report is produced whether
// or not anything happened: its arrival is the sign the server is alive.
func (d *digest) take(now time.Time, stats string) (subject, body string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var b strings.Builder
	total := 0
	for _, n := range d.counts {
		total += n
	}
	b.WriteString("Since report, " + d.since.UTC().Format("2006-01-02 15:04") + " to " + now.UTC().Format("15:04") + " UTC\n\n")
	if stats != "" {
		b.WriteString(stats + "\n")
	}
	if total == 0 {
		b.WriteString("No push problems: every change devices sent was applied.\n")
	} else {
		b.WriteString("Push problems by table, outcome and reason:\n\n")
		for _, k := range sortedByCount(d.counts) {
			parts := strings.SplitN(k, "\x00", 3)
			line := "  " + parts[0] + ": " + parts[1]
			if parts[2] != "" {
				line += " (" + parts[2] + ")"
			}
			b.WriteString(line + " x" + itoa(d.counts[k]) + "\n")
		}
		b.WriteString("\nRows involved most often:\n\n")
		for _, k := range top(sortedByCount(d.keys), 10) {
			b.WriteString("  " + k + " x" + itoa(d.keys[k]) + "\n")
		}
		b.WriteString("\nWho sent them (token subject / device):\n\n")
		for _, k := range top(sortedByCount(d.devices), 10) {
			b.WriteString("  " + k + " x" + itoa(d.devices[k]) + "\n")
		}
		b.WriteString("\n\"overridden\" means a device's value lost to a conflict rule; the device was told. Details for each event are in the server log.\n")
	}
	if len(d.warnings) > 0 {
		b.WriteString("\nWarnings:\n\n")
		ws := make([]string, 0, len(d.warnings))
		for w := range d.warnings {
			ws = append(ws, w)
		}
		sort.Strings(ws)
		for _, w := range ws {
			b.WriteString("  " + w + "\n")
		}
	}
	switch {
	case total == 0 && len(d.warnings) == 0:
		subject = "[since] report: all clear"
	case len(d.warnings) == 0:
		subject = "[since] report: " + itoa(total) + " push problems"
	case total == 0:
		subject = "[since] report: " + itoa(len(d.warnings)) + " warnings"
	default:
		subject = "[since] report: " + itoa(total) + " push problems, " + itoa(len(d.warnings)) + " warnings"
	}
	d.since = now
	d.counts, d.keys, d.devices, d.warnings = map[string]int{}, map[string]int{}, map[string]int{}, map[string]bool{}
	return subject, b.String()
}

// pending reports whether anything happened since the last report.
func (d *digest) pending() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.counts) > 0 || len(d.warnings) > 0
}

func sortedByCount(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if m[keys[i]] != m[keys[j]] {
			return m[keys[i]] > m[keys[j]]
		}
		return keys[i] < keys[j]
	})
	return keys
}

func top(s []string, n int) []string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
