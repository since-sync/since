package observe

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"time"
)

// Refusal limits: a flood of refused tokens from one address logs at most
// refusalBurst lines a minute, then one summary line a minute.
const (
	refusalBurst  = 20
	refusalWindow = time.Minute
	// maxRefusalAddrs bounds the addresses tracked; the oldest go first.
	maxRefusalAddrs = 1024
)

// Refusal is a request the server turned away for its token or its tier
// (a 401 or a 403 on a sync route). Everything in it is text the sender
// controls, so it is cleaned and cut short before it is logged.
type Refusal struct {
	// Reason is why: the verifier's error kind, or "missing" when no
	// bearer token came, "tier-refused" for a 403, or "unverifiable" when
	// the server could not check the token at all.
	Reason string
	// RemoteAddr is the TCP peer as the server saw it (host:port).
	RemoteAddr string
	// ForwardedFor and RealIP are the X-Forwarded-For and X-Real-IP
	// headers as received. Anyone can send them; only the TCP peer is
	// certain.
	ForwardedFor string
	RealIP       string
	UserAgent    string
	// Device is the Since-Device header, cleaned like the request log.
	Device string
	Path   string
	Method string
	// Protocol is the Since-Protocol header, when the client sent one.
	Protocol string
	// Subject and Expires come from the token's payload, read without
	// trusting it. Zero when the token did not parse.
	Subject string
	Expires time.Time
	// Token is the raw token. It is only fingerprinted, never logged.
	Token string
}

// TokenFingerprint is the first 12 hex characters of the SHA-256 of a
// token: enough to tell repeated attempts with one token from attempts
// with different tokens, and not enough to recover or use the token.
func TokenFingerprint(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])[:12]
}

// CleanText makes text from a request safe to log: printable characters
// only, at most max of them.
func CleanText(s string, max int) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if n >= max {
			break
		}
		if r < 0x20 || r == 0x7f || r == 0xfffd {
			continue
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}

// refusalState is what one address has done in its current window.
type refusalState struct {
	addr    string
	start   time.Time
	logged  int // lines written in this window
	dropped int // refusals counted but not logged in this window
	// flooding is set once the address passed the burst: its lines stay
	// off until a window ends with no more than the burst in it.
	flooding bool
	total    int // every refusal in this window
	timer    *time.Timer
	elem     *list.Element
}

// refusals keeps the per-address state. Guarded by Observer.refMu.
type refusals struct {
	byAddr map[string]*refusalState
	order  *list.List // oldest window first
}

// TokenRefused counts a refused request and logs it at warn level, with
// the rate rule: after 20 lines from one address within a minute, that
// address gets one summary line a minute with a count, until it quiets.
func (o *Observer) TokenRefused(r Refusal) {
	if o == nil {
		return
	}
	o.metrics.Inc("since_auth_refused_total", "reason", r.Reason)
	addr := r.RemoteAddr
	if host, _, err := net.SplitHostPort(addr); err == nil {
		addr = host
	}
	addr = CleanText(addr, 64)

	now := o.refNow()
	o.refMu.Lock()
	if o.ref.byAddr == nil {
		o.ref.byAddr = map[string]*refusalState{}
		o.ref.order = list.New()
	}
	st := o.ref.byAddr[addr]
	if st != nil && now.Sub(st.start) >= refusalWindow {
		// The window ended and its timer has not run yet: close it first.
		o.closeWindowLocked(st, now)
		st = o.ref.byAddr[addr]
	}
	if st == nil {
		for o.ref.order.Len() >= maxRefusalAddrs {
			oldest := o.ref.order.Front().Value.(*refusalState)
			o.dropLocked(oldest)
		}
		st = &refusalState{addr: addr, start: now}
		st.elem = o.ref.order.PushBack(st)
		o.ref.byAddr[addr] = st
	}
	st.total++
	line := !st.flooding && st.logged < refusalBurst
	if line {
		st.logged++
	} else {
		st.dropped++
		st.flooding = true
		if st.timer == nil {
			st.timer = time.AfterFunc(st.start.Add(refusalWindow).Sub(now), func() { o.windowEnded(st) })
		}
	}
	o.refMu.Unlock()
	if !line {
		return
	}

	attrs := []any{"reason", r.Reason, "remote_addr", addr}
	if r.ForwardedFor != "" {
		attrs = append(attrs, "forwarded_for", CleanText(r.ForwardedFor, 256))
	}
	if r.RealIP != "" {
		attrs = append(attrs, "real_ip", CleanText(r.RealIP, 64))
	}
	attrs = append(attrs, "user_agent", CleanText(r.UserAgent, 200))
	if r.Device != "" {
		attrs = append(attrs, "device", CleanDevice(r.Device))
	}
	attrs = append(attrs, "path", CleanText(r.Path, 128), "method", CleanText(r.Method, 16))
	if r.Protocol != "" {
		attrs = append(attrs, "protocol", CleanText(r.Protocol, 16))
	}
	if r.Subject != "" {
		attrs = append(attrs, "token_sub", CleanText(r.Subject, 128))
	}
	if !r.Expires.IsZero() {
		attrs = append(attrs, "token_exp", r.Expires.UTC().Format(time.RFC3339))
	}
	if r.Token != "" {
		attrs = append(attrs, "token_fingerprint", TokenFingerprint(r.Token))
	}
	o.log.Warn("token refused", attrs...)
}

// refNow is the clock for the rate rule; tests replace it.
func (o *Observer) refNow() time.Time {
	if o.refClock != nil {
		return o.refClock()
	}
	return time.Now()
}

// windowEnded runs when a flooding address's minute is over.
func (o *Observer) windowEnded(st *refusalState) {
	now := o.refNow()
	o.refMu.Lock()
	if o.ref.byAddr[st.addr] != st {
		o.refMu.Unlock()
		return
	}
	o.closeWindowLocked(st, now)
	o.refMu.Unlock()
}

// closeWindowLocked ends an address's window. A flooding address gets its
// summary line; if it stayed above the burst, it stays in summary-only
// mode for another minute, otherwise it is forgotten.
func (o *Observer) closeWindowLocked(st *refusalState, now time.Time) {
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	if st.dropped > 0 {
		o.summaryLocked(st)
	}
	if st.total > refusalBurst {
		st.start = now
		st.logged, st.dropped, st.total = 0, 0, 0
		st.flooding = true
		o.ref.order.MoveToBack(st.elem)
		st.timer = time.AfterFunc(refusalWindow, func() { o.windowEnded(st) })
		return
	}
	o.removeLocked(st)
}

// dropLocked forgets an address to make room, writing its summary first.
func (o *Observer) dropLocked(st *refusalState) {
	if st.dropped > 0 {
		o.summaryLocked(st)
	}
	o.removeLocked(st)
}

func (o *Observer) removeLocked(st *refusalState) {
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	o.ref.order.Remove(st.elem)
	delete(o.ref.byAddr, st.addr)
}

// summaryLocked writes the one line a flooding address gets a minute.
func (o *Observer) summaryLocked(st *refusalState) {
	o.log.Warn("token refused, lines held back", "remote_addr", st.addr, "count", st.total, "held_back", st.dropped, "window_seconds", int(refusalWindow.Seconds()))
}
