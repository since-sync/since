package observe

import (
	"container/list"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"slices"
	"strings"
	"time"
)

// Refusal limits: a flood of refused tokens from one address logs at most
// refusalBurst lines a minute, then one summary line a minute. Across all
// addresses at most refusalGlobalBurst lines a minute are written, then
// one summary line for the minute: many addresses (IPv6, a botnet) cannot
// write lines without bound either.
const (
	refusalBurst       = 20
	refusalGlobalBurst = 100
	refusalWindow      = time.Minute
	// maxRefusalAddrs bounds the addresses tracked; the oldest go first.
	maxRefusalAddrs = 1024
	// maxForwardedKept bounds the X-Forwarded-For values an address's
	// summary names.
	maxForwardedKept = 8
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

// fingerprintKey is the HMAC key of TokenFingerprint, random for each
// process: fingerprints compare only within one run of the server.
var fingerprintKey = func() (k [32]byte) {
	if _, err := rand.Read(k[:]); err != nil {
		panic("token fingerprint key: " + err.Error())
	}
	return k
}()

// TokenFingerprint is the first 12 hex characters of HMAC-SHA-256 of a
// token under a key made at process start: enough to tell repeated
// attempts with one token from attempts with different tokens within one
// server run, and not enough to recover or use the token. An unkeyed hash
// would let anyone holding the logs test guesses of a low-entropy secret
// sent as a bearer token by mistake; the key never leaves the process.
func TokenFingerprint(token string) string {
	mac := hmac.New(sha256.New, fingerprintKey[:])
	mac.Write([]byte(token))
	return hex.EncodeToString(mac.Sum(nil))[:12]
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
	// forwarded holds the distinct X-Forwarded-For values of this
	// window, at most maxForwardedKept; more is set when others came.
	// Behind a reverse proxy every client shares the proxy's address,
	// which stays the bucket (anyone can send the header), and the
	// summary names the clients the proxy reported.
	forwarded []string
	more      bool
	timer     *time.Timer
	elem      *list.Element
}

// refusals keeps the per-address state and the global window. Guarded by
// Observer.refMu.
type refusals struct {
	byAddr map[string]*refusalState
	order  *list.List // oldest window first
	// The global window: its start, the lines written in it, and the
	// refusals in it that the global cap held back.
	gStart   time.Time
	gLogged  int
	gDropped int
	gTotal   int
	gTimer   *time.Timer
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
	if r.ForwardedFor != "" {
		fw := CleanText(r.ForwardedFor, 256)
		switch {
		case slices.Contains(st.forwarded, fw):
		case len(st.forwarded) < maxForwardedKept:
			st.forwarded = append(st.forwarded, fw)
		default:
			st.more = true
		}
	}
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
	if line && !o.globalLineLocked(now) {
		// The address is within its own limit but the minute's lines
		// across all addresses are spent: counted in the global summary.
		line = false
		st.logged--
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

// globalLineLocked reports whether a line may be written under the global
// cap, counting it. A window that has ended is closed first, with its
// summary.
func (o *Observer) globalLineLocked(now time.Time) bool {
	g := &o.ref
	if !g.gStart.IsZero() && now.Sub(g.gStart) >= refusalWindow {
		o.closeGlobalLocked()
	}
	if g.gStart.IsZero() {
		g.gStart = now
	}
	g.gTotal++
	if g.gLogged < refusalGlobalBurst {
		g.gLogged++
		return true
	}
	g.gDropped++
	if g.gTimer == nil {
		g.gTimer = time.AfterFunc(g.gStart.Add(refusalWindow).Sub(now), o.globalEnded)
	}
	return false
}

// globalEnded runs when a minute the global cap held lines back in is over.
func (o *Observer) globalEnded() {
	now := o.refNow()
	o.refMu.Lock()
	defer o.refMu.Unlock()
	if !o.ref.gStart.IsZero() && now.Sub(o.ref.gStart) >= refusalWindow {
		o.closeGlobalLocked()
	}
}

// closeGlobalLocked ends the global window, writing its summary when the
// cap held lines back.
func (o *Observer) closeGlobalLocked() {
	g := &o.ref
	if g.gTimer != nil {
		g.gTimer.Stop()
		g.gTimer = nil
	}
	if g.gDropped > 0 {
		o.log.Warn("token refused, lines held back across addresses", "count", g.gTotal, "held_back", g.gDropped,
			"addresses_tracked", len(g.byAddr), "window_seconds", int(refusalWindow.Seconds()))
	}
	g.gStart, g.gLogged, g.gDropped, g.gTotal = time.Time{}, 0, 0, 0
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
		st.forwarded, st.more = nil, false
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
	attrs := []any{"remote_addr", st.addr, "count", st.total, "held_back", st.dropped, "window_seconds", int(refusalWindow.Seconds())}
	if len(st.forwarded) > 0 {
		attrs = append(attrs, "forwarded_for", st.forwarded)
		if st.more {
			attrs = append(attrs, "forwarded_for_more", true)
		}
	}
	o.log.Warn("token refused, lines held back", attrs...)
}
