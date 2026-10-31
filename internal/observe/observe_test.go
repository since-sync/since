package observe

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSMTP is just enough of an SMTP server to receive messages: no TLS,
// no AUTH, which is what a local relay looks like.
type fakeSMTP struct {
	addr string
	mu   sync.Mutex
	got  []string
}

func startSMTP(t *testing.T) *fakeSMTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &fakeSMTP{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

func (f *fakeSMTP) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	say := func(s string) { c.Write([]byte(s + "\r\n")) }
	say("220 fake")
	var data strings.Builder
	inData := false
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if inData {
			if line == ".\r\n" {
				inData = false
				f.mu.Lock()
				f.got = append(f.got, data.String())
				f.mu.Unlock()
				data.Reset()
				say("250 ok")
				continue
			}
			data.WriteString(line)
			continue
		}
		switch cmd := strings.ToUpper(strings.TrimSpace(line)); {
		case strings.HasPrefix(cmd, "EHLO"), strings.HasPrefix(cmd, "HELO"):
			say("250 fake")
		case strings.HasPrefix(cmd, "DATA"):
			inData = true
			say("354 go")
		case strings.HasPrefix(cmd, "QUIT"):
			say("221 bye")
			return
		default:
			say("250 ok")
		}
	}
}

func (f *fakeSMTP) messages() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.got...)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)) }

func mailer(f *fakeSMTP) *Mailer {
	return NewMailer(MailConfig{SMTP: "smtp://" + f.addr, From: "Since <since@example.com>",
		To: []string{"ops@example.com"}, Digest: time.Hour, Server: "db.internal/app"})
}

func TestNilObserverIsSafe(t *testing.T) {
	var o *Observer
	o.Push(PushOutcome{Status: "rejected"})
	o.Critical(FeedDown, "x")
	o.Warning("x")
	o.FeedState(true)
	o.FeedEntries(3)
	o.HTTP("/sync/pull", 200)
	o.Start(context.Background())
	o.Close(context.Background())
	if o.Metrics() != nil {
		t.Error("nil observer has no metrics")
	}
}

func TestPushLogsOnlyNoteworthyAndNeverValues(t *testing.T) {
	var buf bytes.Buffer
	o := New(slog.New(slog.NewJSONHandler(&buf, nil)), nil)
	o.Push(PushOutcome{Table: "work_orders", Key: "k1", Status: "applied", Subject: "ana"})
	o.Push(PushOutcome{Table: "work_orders", Key: "k2", Status: "gone", Subject: "ana"})
	if buf.Len() != 0 {
		t.Fatalf("clean outcomes must not log: %s", buf.String())
	}
	o.Push(PushOutcome{Table: "work_orders", Key: "k4", Status: "rejected", Reason: "scope", Detail: "site_id=9 is outside the token's scope", Subject: "ana", Device: "tablet-7"})
	o.Push(PushOutcome{Table: "work_orders", Key: "k5", Status: "conflict", Subject: "ben"})
	out := buf.String()
	for _, want := range []string{`"level":"WARN"`, `"msg":"push rejected"`, `"reason":"scope"`, `"device":"tablet-7"`, `"msg":"push conflict"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %s:\n%s", want, out)
		}
	}
	m := o.Metrics()
	if m.Value("since_push_changes_total", "table", "work_orders", "status", "applied", "reason", "") != 1 ||
		m.Value("since_push_changes_total", "table", "work_orders", "status", "rejected", "reason", "scope") != 1 ||
		m.Value("since_push_changes_total", "table", "work_orders", "status", "conflict", "reason", "") != 1 {
		t.Errorf("counters:\n%s", m.Render())
	}
}

func TestMetricsRender(t *testing.T) {
	m := NewMetrics()
	m.Inc("since_http_requests_total", "route", "/sync/pull", "code", "200")
	m.Inc("since_http_requests_total", "route", "/sync/pull", "code", "200")
	m.Set("since_feed_up", 1)
	m.Inc("since_push_changes_total", "table", `we"ird`, "status", "rejected", "reason", "scope")
	got := m.Render()
	for _, want := range []string{
		"# TYPE since_feed_up gauge\nsince_feed_up 1\n",
		"# TYPE since_http_requests_total counter\nsince_http_requests_total{route=\"/sync/pull\",code=\"200\"} 2\n",
		`table="we\"ird"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("render missing %q:\n%s", want, got)
		}
	}
}

func TestReportEveryIntervalEvenWhenQuiet(t *testing.T) {
	f := startSMTP(t)
	m := mailer(f)
	o := New(quiet(), m)
	o.TrackStats(filepath.Join(t.TempDir(), "since.db"), func(context.Context) (int64, error) { return 1234, nil })

	// A quiet interval still sends a report: its arrival is the liveness
	// signal, and it carries the server stats.
	m.report(time.Now())
	m.drain(context.Background(), quiet(), o.metrics)
	msgs := f.messages()
	if len(msgs) != 1 {
		t.Fatalf("one report per interval, got %d", len(msgs))
	}
	for _, want := range []string{"Subject: [since db.internal/app] report: all clear", "No push problems", "Journal: ", "1234 entries", "CPU: "} {
		if !strings.Contains(msgs[0], want) {
			t.Errorf("quiet report missing %q:\n%s", want, msgs[0])
		}
	}

	// Shutting down with nothing pending sends nothing extra.
	o.Close(context.Background())
	if len(f.messages()) != 1 {
		t.Fatal("a routine restart must not add an email")
	}

	// Problems are counted into the next report.
	for i := 0; i < 3; i++ {
		o.Push(PushOutcome{Table: "work_orders", Key: "k1", Status: "rejected", Reason: "scope", Subject: "ana", Device: "tablet-7"})
	}
	o.Push(PushOutcome{Table: "work_orders", Key: "k2", Status: "conflict", Subject: "ben"})
	o.Push(PushOutcome{Table: "work_orders", Key: "k3", Status: "applied", Subject: "ben"})
	o.Warning("tables.shift_types: scope columns (tenant_id) have no covering index")
	// And pending problems are not lost on shutdown.
	o.Close(context.Background())
	msgs = f.messages()
	if len(msgs) != 2 {
		t.Fatalf("pending problems are reported at shutdown, got %d emails", len(msgs))
	}
	d := msgs[1]
	for _, want := range []string{
		"Subject: [since db.internal/app] report: 4 push problems, 1 warnings",
		"work_orders: rejected (scope) x3",
		"work_orders: conflict x1",
		"work_orders k1 x3",
		"ana / tablet-7 x3",
		"no covering index",
	} {
		if !strings.Contains(d, want) {
			t.Errorf("report missing %q:\n%s", want, d)
		}
	}
	if strings.Contains(d, "k3") {
		t.Error("a clean push does not belong in the report")
	}
}

func TestStatsGaugesAndDiskLow(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "since.db")
	os.WriteFile(path, make([]byte, 4096), 0o600)
	os.WriteFile(path+"-wal", make([]byte, 1024), 0o600)

	free, total := uint64(50<<30), uint64(100<<30)
	diskSpaceOf = func(string) (uint64, uint64, bool) { return free, total, true }
	defer func() { diskSpaceOf = diskSpace }()

	f := startSMTP(t)
	o := New(quiet(), mailer(f))
	o.TrackStats(path, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o.Start(ctx) // samples once immediately

	m := o.Metrics()
	if m.Value("since_journal_bytes") != 5120 || m.Value("since_disk_free_bytes") != float64(50<<30) {
		t.Errorf("gauges:\n%s", m.Render())
	}
	report := o.stats.report(false)
	for _, want := range []string{"Journal: 5.0 KiB", "Disk: 50.0 GiB free of 100.0 GiB (50% used)"} {
		if !strings.Contains(report, want) {
			t.Errorf("stats section missing %q:\n%s", want, report)
		}
	}

	// Under the threshold (the smaller of 5% and 1 GiB: 1 GiB of 100)
	// warns once an hour; staying low does not repeat before the hour is
	// up; the warning is in the next report, not an immediate mail.
	free = 5 << 30
	o.stats.sample()
	free = 512 << 20
	o.stats.sample()
	o.stats.sample()
	if n := len(f.messages()); n != 0 {
		t.Fatalf("disk-low is a warning, not an immediate notice: %d mails", n)
	}
	if got := o.Metrics().Value("since_warnings_total"); got != 1 {
		t.Fatalf("warnings = %v, want 1 (once for a disk that stays low)", got)
	}
	o.stats.mu.Lock()
	for k := range o.stats.diskWarned {
		o.stats.diskWarned[k] = time.Now().Add(-61 * time.Minute)
	}
	o.stats.mu.Unlock()
	o.stats.sample()
	if got := o.Metrics().Value("since_warnings_total"); got != 2 {
		t.Fatalf("warnings = %v, want 2 an hour later", got)
	}
	o.digestLines(t, "disk-low")
}

// digestLines checks that the next report lists a warning with want.
func (o *Observer) digestLines(t *testing.T, want string) {
	t.Helper()
	_, body := o.mail.digest.take(time.Now(), "")
	if !strings.Contains(body, want) {
		t.Errorf("report does not list %q:\n%s", want, body)
	}
}

// The local journal's directory is watched like the journal's own; the
// threshold is the smaller of the percent and the byte count.
func TestDiskLowWatchesTheLocalJournalDirectory(t *testing.T) {
	dir := t.TempDir()
	local := filepath.Join(dir, "local")
	space := map[string][2]uint64{} // path -> free, total
	diskSpaceOf = func(p string) (uint64, uint64, bool) { v, ok := space[p]; return v[0], v[1], ok }
	defer func() { diskSpaceOf = diskSpace }()
	journal := filepath.Join(dir, "since.db")
	space[journal] = [2]uint64{900 << 30, 1000 << 30}
	space[local] = [2]uint64{3 << 30, 100 << 30}

	f := startSMTP(t)
	o := New(quiet(), mailer(f))
	o.TrackStats(journal, nil)
	o.TrackDisks(func(total uint64) uint64 { return min(total/100*5, 1<<30) }, dir, local, local)
	if got := o.stats.extraDisks; len(got) != 1 || got[0] != local {
		t.Fatalf("extra disks = %v (the journal's own directory and repeats are not watched twice)", got)
	}
	o.stats.sample()
	if got := o.Metrics().Value("since_warnings_total"); got != 0 {
		t.Fatalf("3 GiB free of 100 GiB is above 1 GiB, warned %v", got)
	}
	space[local] = [2]uint64{900 << 20, 100 << 30}
	o.stats.sample()
	if got := o.Metrics().Value("since_warnings_total"); got != 1 {
		t.Fatalf("900 MiB free is low, warned %v", got)
	}
	if v := o.Metrics().Value("since_disk_free_bytes", "path", local); v != float64(900<<20) {
		t.Errorf("gauge for the local journal's disk = %v", v)
	}
	// A small disk is judged by its share: 5% of 10 GiB is 512 MiB.
	space[local] = [2]uint64{600 << 20, 10 << 30}
	o.stats.mu.Lock()
	delete(o.stats.diskWarned, local)
	o.stats.mu.Unlock()
	o.stats.sample()
	if got := o.Metrics().Value("since_warnings_total"); got != 1 {
		t.Fatalf("600 MiB of 10 GiB is above 5%%, warned %v", got)
	}
}

type fakeLocal struct{ n int64 }

func (f *fakeLocal) Behind() int64 { return f.n }

func TestLocalJournalBehindGauge(t *testing.T) {
	o := New(quiet(), nil)
	p := &fakeLocal{n: 12}
	o.TrackLocalJournal(p)
	if got := o.Metrics().Value(GaugeLocalJournalBehind); got != 12 {
		t.Fatalf("gauge = %v", got)
	}
	p.n = 0
	if got := o.Metrics().Value(GaugeLocalJournalBehind); got != 0 {
		t.Fatalf("gauge = %v", got)
	}
	if !strings.Contains(o.Metrics().Render(), "since_local_journal_behind_positions 0") {
		t.Errorf("render:\n%s", o.Metrics().Render())
	}
}

func TestBytesText(t *testing.T) {
	for n, want := range map[uint64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 5 << 20: "5.0 MiB", 3 << 30: "3.0 GiB"} {
		if got := bytesText(n); got != want {
			t.Errorf("bytesText(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestCriticalMailsAtOnceAndRateLimits(t *testing.T) {
	f := startSMTP(t)
	m := mailer(f)
	o := New(quiet(), m)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o.Start(ctx)

	o.Critical(EpochRotated, "journal epoch rotated", "why", "the replication slot was dropped")
	waitFor(t, func() bool { return len(f.messages()) == 1 })
	first := f.messages()[0]
	for _, want := range []string{"Subject: [since db.internal/app] epoch-rotated: journal epoch rotated", "why: the replication slot was dropped", "downloads its whole scope again"} {
		if !strings.Contains(first, want) {
			t.Errorf("notice missing %q:\n%s", want, first)
		}
	}

	// Repeats inside the window are counted, not mailed.
	o.Critical(EpochRotated, "journal epoch rotated")
	o.Critical(EpochRotated, "journal epoch rotated")
	time.Sleep(200 * time.Millisecond)
	if n := len(f.messages()); n != 1 {
		t.Fatalf("rate limit: %d messages", n)
	}
	// A different kind is not held back.
	o.Critical(FeedDown, "feed down for 2m0s")
	waitFor(t, func() bool { return len(f.messages()) == 2 })

	// After the window, the next notice says how many were suppressed.
	m.mu.Lock()
	m.lastSent[EpochRotated] = time.Now().Add(-time.Hour)
	m.mu.Unlock()
	o.Critical(EpochRotated, "journal epoch rotated")
	waitFor(t, func() bool { return len(f.messages()) == 3 })
	if !strings.Contains(f.messages()[2], "This happened 2 more times") {
		t.Errorf("suppressed count missing:\n%s", f.messages()[2])
	}
	if got := o.Metrics().Value("since_alert_emails_total", "result", "sent"); got != 3 {
		t.Errorf("sent counter = %v", got)
	}
}

func TestSendFailureIsLoggedNotFatal(t *testing.T) {
	var buf bytes.Buffer
	m := NewMailer(MailConfig{SMTP: "smtp://127.0.0.1:1", From: "s@example.com", To: []string{"o@example.com"}, Digest: time.Hour})
	o := New(slog.New(slog.NewTextHandler(&buf, nil)), m)
	o.Push(PushOutcome{Table: "t", Key: "k", Status: "rejected", Reason: "scope"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o.Close(ctx)
	if !strings.Contains(buf.String(), "alert email not sent") {
		t.Errorf("failure should be logged: %s", buf.String())
	}
	if o.Metrics().Value("since_alert_emails_total", "result", "failed") != 1 {
		t.Error("failure should be counted")
	}
}

func TestCredentialsNeverSentInClear(t *testing.T) {
	f := startSMTP(t)
	// The fake server offers neither STARTTLS nor AUTH: a URL with
	// credentials must refuse rather than send the password in clear.
	m := NewMailer(MailConfig{SMTP: "smtp://user:secret@" + f.addr, From: "s@example.com", To: []string{"o@example.com"}, Digest: time.Hour})
	err := m.Send(context.Background(), "x", "y")
	if err == nil || !strings.Contains(err.Error(), "AUTH") {
		t.Errorf("expected a refusal, got %v", err)
	}
	if len(f.messages()) != 0 {
		t.Error("nothing should have been delivered")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func TestCleanDevice(t *testing.T) {
	for in, want := range map[string]string{
		"tablet-7":                             "tablet-7",
		"3f2a9c1e-77b0-4d2e-9a51-2c6d0f8b4e13": "3f2a9c1e-77b0-4d2e-9a51-2c6d0f8b4e13",
		"site:7/tab.1_a":                       "site:7tab.1_a",
		"evil\n{\"level\":\"ERROR\"}":          "evillevel:ERROR",
		"":                                     "",
		strings.Repeat("a", 100):               strings.Repeat("a", 64),
	} {
		if got := CleanDevice(in); got != want {
			t.Errorf("CleanDevice(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestProblemDevicesGaugeIsOneSeries(t *testing.T) {
	var buf bytes.Buffer
	o := New(slog.New(slog.NewJSONHandler(&buf, nil)), nil)
	for i := 0; i < 50; i++ {
		o.Push(PushOutcome{Table: "t", Key: "k", Status: "rejected", Reason: "scope", Subject: "u", Device: "dev-" + itoa(i%5), DeviceSource: "header"})
	}
	o.Push(PushOutcome{Table: "t", Key: "k", Status: "applied", Device: "dev-clean"})
	m := o.Metrics()
	if got := m.Value("since_push_problem_devices"); got != 5 {
		t.Errorf("distinct problem devices = %v, want 5", got)
	}
	if strings.Contains(m.Render(), "dev-") {
		t.Error("device ids must never become metric labels")
	}
	if !strings.Contains(buf.String(), `"device_source":"header"`) {
		t.Errorf("log must say where the device id came from:\n%s", buf.String())
	}
}
