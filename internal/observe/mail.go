package observe

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/smtp"
	"net/url"
	"strings"
	"sync"
	"time"
)

// MailConfig is what the Mailer needs from the config file.
type MailConfig struct {
	SMTP   string
	From   string
	To     []string
	Digest time.Duration
	// Server names this Since instance in subjects, so one inbox can
	// receive several servers' mail.
	Server string
}

// Mailer sends the digest on a timer and critical notices at once, over
// SMTP. Sending happens on its own goroutine; a slow or failing mail
// server never holds up a push.
type Mailer struct {
	cfg    MailConfig
	digest *digest
	stats  *Stats

	mu         sync.Mutex
	queue      []message
	wake       chan struct{}
	lastSent   map[Kind]time.Time
	suppressed map[Kind]int
	// Every bounds how often one kind of immediate notice is mailed.
	// Default 15 minutes; repeats in between are counted into the next.
	Every time.Duration
}

type message struct{ subject, body string }

// NewMailer builds a Mailer. It does not connect until it sends.
func NewMailer(cfg MailConfig) *Mailer {
	return &Mailer{cfg: cfg, digest: newDigest(), wake: make(chan struct{}, 1),
		lastSent: map[Kind]time.Time{}, suppressed: map[Kind]int{}, Every: 15 * time.Minute}
}

func (m *Mailer) immediate(kind Kind, text string, attrs []any) {
	m.mu.Lock()
	now := time.Now()
	if last, ok := m.lastSent[kind]; ok && now.Sub(last) < m.Every {
		m.suppressed[kind]++
		m.mu.Unlock()
		return
	}
	m.lastSent[kind] = now
	extra := m.suppressed[kind]
	m.suppressed[kind] = 0
	var b strings.Builder
	b.WriteString(text + "\n\n")
	for i := 0; i+1 < len(attrs); i += 2 {
		fmt.Fprintf(&b, "  %v: %v\n", attrs[i], attrs[i+1])
	}
	if extra > 0 {
		fmt.Fprintf(&b, "\nThis happened %d more times since the last notice.\n", extra)
	}
	b.WriteString("\n" + whatItMeans(kind) + "\n")
	if st := m.stats.report(false); st != "" {
		b.WriteString("\n" + st)
	}
	m.queue = append(m.queue, message{subject: "[since] " + string(kind) + ": " + firstLine(text), body: b.String()})
	m.mu.Unlock()
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func whatItMeans(k Kind) string {
	switch k {
	case FeedDown:
		return "Devices keep working from their local data and can still push, but they will not see changes made elsewhere until the feed reconnects. Postgres is holding WAL for the slot meanwhile."
	case FeedStopped:
		return "The server has stopped. Devices cannot sync until it is restarted and the cause above is fixed."
	case EpochRotated:
		return "Every device's cursor is now from the old epoch: on its next pull or push it gets 409 and downloads its whole scope again. Nothing is lost, but expect a burst of bootstrap traffic."
	case JournalDamaged:
		return "The damaged file was kept for inspection and a fresh journal started, which also rotates the epoch: every device bootstraps."
	case DiskLow:
		return "When the disk is full the journal cannot be written and the feed stops. Free space, or move the journal to a larger volume; the journal itself is bounded by retention, so check what else is on the disk."
	case SlotAtRisk:
		return "Postgres is keeping WAL for Since's replication slot beyond max_slot_wal_keep_size. If it invalidates the slot, the server recreates it and rotates the epoch, so every device downloads its scope again. Find out why the feed is behind (see feed-down) or raise the limit."
	case SourceUnavailable:
		return "Devices get 503 and retry, so nothing is lost, but nothing syncs until the cause above is fixed. A permission error (SQLSTATE 42501) means a grant was revoked: run since check-config. 25006 means the server is connected to a read-only database or replica."
	case SchemaChanged:
		return "Rows of this table may hash differently from what devices hold until the server restarts with the new catalog, so some pushes can come back as conflicts. Restart Since after a schema change, and run since check-config first."
	}
	return ""
}

func firstLine(s string) string {
	if i := strings.IndexAny(s, ".\n;"); i > 0 {
		return s[:i]
	}
	return s
}

func (m *Mailer) run(ctx context.Context, log *slog.Logger, metrics *Metrics) {
	t := time.NewTicker(m.cfg.Digest)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
			m.drain(ctx, log, metrics)
		case now := <-t.C:
			m.report(now)
			m.drain(ctx, log, metrics)
		}
	}
}

// report queues the scheduled report, sent every interval whatever
// happened.
func (m *Mailer) report(now time.Time) {
	subject, body := m.digest.take(now, m.stats.report(true))
	m.enqueue(subject, body)
}

// flush runs at shutdown: queued notices go out, and a report only when
// problems are pending, so a routine restart adds no email but loses no
// events.
func (m *Mailer) flush(ctx context.Context, log *slog.Logger, metrics *Metrics) {
	if m.digest.pending() {
		m.report(time.Now())
	}
	m.drain(ctx, log, metrics)
}

func (m *Mailer) enqueue(subject, body string) {
	m.mu.Lock()
	m.queue = append(m.queue, message{subject, body})
	m.mu.Unlock()
}

func (m *Mailer) drain(ctx context.Context, log *slog.Logger, metrics *Metrics) {
	m.mu.Lock()
	q := m.queue
	m.queue = nil
	m.mu.Unlock()
	for _, msg := range q {
		err := m.Send(ctx, msg.subject, msg.body)
		result := "sent"
		if err != nil {
			result = "failed"
			log.Error("alert email not sent", "subject", msg.subject, "err", err)
		}
		metrics.Inc("since_alert_emails_total", "result", result)
	}
}

// SendTest sends a sample of the scheduled report with live stats, so an
// operator sees both that mail arrives and what it will look like.
func (m *Mailer) SendTest(ctx context.Context, journalPath string) error {
	st := newStats(journalPath, nil, NewMetrics())
	time.Sleep(time.Second) // one CPU interval to measure
	st.sample()
	body := "This is a test from since alert-test.\n\n" +
		"Every " + itoa(int(m.cfg.Digest/time.Minute)) + " minutes this address gets a report like the one below, whether or not anything happened; if reports stop arriving, the server or its mail path is down. " +
		"Immediate notices arrive when the feed is down, the journal epoch rotates, the journal is damaged, a table's schema changes, or the journal's disk is nearly full.\n\n" +
		st.report(false) + "\nNo push problems: this is a test.\n"
	return m.Send(ctx, "[since] alert test", body)
}

// Send delivers one message now.
func (m *Mailer) Send(ctx context.Context, subject, body string) error {
	u, err := url.Parse(m.cfg.SMTP)
	if err != nil {
		return fmt.Errorf("smtp url: %w", err)
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "587"
		if u.Scheme == "smtps" {
			port = "465"
		}
	}
	addr := net.JoinHostPort(host, port)
	dialer := &net.Dialer{Timeout: 15 * time.Second}
	tlsCfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}

	var conn net.Conn
	if u.Scheme == "smtps" {
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, tlsCfg)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return err
	}
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	} else {
		conn.SetDeadline(time.Now().Add(60 * time.Second))
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return err
	}
	defer c.Close()
	if u.Scheme == "smtp" {
		if ok, _ := c.Extension("STARTTLS"); ok {
			if err := c.StartTLS(tlsCfg); err != nil {
				return fmt.Errorf("starttls: %w", err)
			}
		}
	}
	if u.User != nil {
		if ok, _ := c.Extension("AUTH"); !ok {
			return errors.New("the SMTP server does not offer AUTH, but the URL carries credentials")
		}
		pass, _ := u.User.Password()
		// PlainAuth refuses to send credentials over an unencrypted
		// connection to anything but localhost.
		if err := c.Auth(smtp.PlainAuth("", u.User.Username(), pass, host)); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}
	if err := c.Mail(bareAddress(m.cfg.From)); err != nil {
		return err
	}
	for _, to := range m.cfg.To {
		if err := c.Rcpt(bareAddress(to)); err != nil {
			return err
		}
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(m.render(subject, body)); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}

func (m *Mailer) render(subject, body string) []byte {
	if m.cfg.Server != "" {
		subject = strings.Replace(subject, "[since]", "[since "+m.cfg.Server+"]", 1)
	}
	id := make([]byte, 12)
	rand.Read(id)
	var b strings.Builder
	b.WriteString("From: " + m.cfg.From + "\r\n")
	b.WriteString("To: " + strings.Join(m.cfg.To, ", ") + "\r\n")
	b.WriteString("Subject: " + subject + "\r\n")
	b.WriteString("Date: " + time.Now().Format(time.RFC1123Z) + "\r\n")
	b.WriteString("Message-ID: <" + hex.EncodeToString(id) + "@since>\r\n")
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: text/plain; charset=utf-8\r\n")
	b.WriteString("Content-Transfer-Encoding: 8bit\r\n\r\n")
	b.WriteString(strings.ReplaceAll(body, "\n", "\r\n"))
	return []byte(b.String())
}

// bareAddress strips a display name: "Ops <ops@x.com>" becomes ops@x.com.
func bareAddress(a string) string {
	if i := strings.LastIndexByte(a, '<'); i >= 0 {
		if j := strings.IndexByte(a[i:], '>'); j > 0 {
			return a[i+1 : i+j]
		}
	}
	return strings.TrimSpace(a)
}
