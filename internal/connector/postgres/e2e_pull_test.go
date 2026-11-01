package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	mathrand "math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/since-sync/since/internal/api"
	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/changes/local"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
)

// Pull and cursor correctness against the real database: pages that agree
// with the snapshot through lease handovers and a lost slot, a first sync
// below the purge horizon, a parent back in scope before the feed, sealed
// cursors.

// verifierFor builds the token verifier the e2e harness signs for.
func verifierFor(t *testing.T, key *rsa.PrivateKey) *auth.Verifier {
	t.Helper()
	enc := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "k1", "use": "sig", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}})
	keys, err := auth.ParseJWKS(jwks)
	if err != nil {
		t.Fatal(err)
	}
	v, err := auth.New("https://auth.example.com", "scope", keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// doAt sends one request to srv and decodes the answer; code 0 is a
// request that got no answer.
func doAt(srv *httptest.Server, method, path, token string) (int, map[string]any) {
	req, _ := http.NewRequest(method, srv.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// instance is one Since process on the test database: a catalog of its
// own, a feed writing since_changes under the lease as owner, a local
// journal, and the HTTP surface reading pages from that journal.
type instance struct {
	t     *testing.T
	name  string
	cfg   *config.Config
	dbc   *config.Database
	cat   *Catalog
	pg    *Store
	j     *local.Journal
	srv   *httptest.Server
	mu    sync.Mutex
	stopF context.CancelFunc
	done  chan error
}

func newInstance(t *testing.T, name string, dbc *config.Database, cfg *config.Config, v *auth.Verifier) *instance {
	t.Helper()
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	in := &instance{t: t, name: name, cfg: cfg, dbc: dbc, cat: cat, pg: cat.ChangeStore(cfg.Changes.Lease())}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	in.j, err = local.Open(ctx, filepath.Join(t.TempDir(), name+".db"), in.pg, local.Options{Poll: 30 * time.Millisecond, OwnsFile: true})
	if err != nil {
		t.Fatal(err)
	}
	jdone := make(chan struct{})
	go func() { in.j.Run(ctx); close(jdone) }()
	t.Cleanup(func() { cancel(); <-jdone; in.j.Close() })
	r := NewReader(cat, cfg)
	puller := engine.NewPuller(cfg, cat.tables, r, in.pg, in.j)
	in.srv = httptest.NewServer(api.New(cfg, v, puller, nil, quietLog()).Handler())
	t.Cleanup(in.srv.Close)
	return in
}

// start runs the instance's feed; it writes since_changes once it holds
// the lease.
func (in *instance) start() {
	in.mu.Lock()
	defer in.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	f := NewFeed(in.cat, in.cfg, in.dbc, NewReader(in.cat, in.cfg), openStore(in.t), quietLog())
	f.StatusInterval = 200 * time.Millisecond
	f.MinBackoff = 20 * time.Millisecond
	f.MaxBackoff = 200 * time.Millisecond
	f.WriteChanges(in.pg, in.name)
	in.stopF, in.done = cancel, make(chan error, 1)
	go func(done chan error) { done <- f.Run(ctx) }(in.done)
}

// stop ends the feed the way a clean exit does.
func (in *instance) stop() {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.stopF == nil {
		return
	}
	in.stopF()
	select {
	case <-in.done:
	case <-time.After(20 * time.Second):
		in.t.Errorf("%s: the feed did not stop", in.name)
	}
	in.stopF = nil
}

// leaseOwner is the owner of a live lease, "" when none.
func leaseOwner(su *sql.DB) string {
	var owner sql.NullString
	su.QueryRow(`SELECT data->>'owner' FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease'
		AND (data->>'expires')::timestamptz > clock_timestamp()`).Scan(&owner)
	return owner.String
}

// syncOnce pulls from srv until more is false. A server that does not
// answer, or answers 503, is retried; anything else but 200 is an error,
// a 409 above all: no step of the test may cost a device its cursor.
func (d *sqliteDevice) syncOnce(srv *httptest.Server, tok string, limit int, deadline time.Time) error {
	for time.Now().Before(deadline) {
		path := "/sync/pull?cursor=" + url.QueryEscape(d.cursor)
		if limit > 0 {
			path += fmt.Sprintf("&limit=%d", limit)
		}
		code, page := doAt(srv, "GET", path, tok)
		switch {
		case code == 0 || code == http.StatusServiceUnavailable:
			time.Sleep(50 * time.Millisecond)
			continue
		case code != http.StatusOK:
			return fmt.Errorf("pull: %d %v", code, page)
		}
		if len(page["changes"].([]any)) == 0 && page["more"] == true && page["cursor"] == d.cursor {
			d.waits++
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err := d.applyErr(page); err != nil {
			return err
		}
		if page["more"] != true {
			return nil
		}
	}
	return errors.New("the pull did not end in time")
}

// applyErr stores one page as apply does and returns what failed.
func (d *sqliteDevice) applyErr(page map[string]any) error {
	tx, err := d.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`PRAGMA defer_foreign_keys = ON`); err != nil {
		return err
	}
	for _, c := range page["changes"].([]any) {
		ch := c.(map[string]any)
		table := ch["table"].(string)
		id := ch["key"].(map[string]any)["id"].(string)
		if ch["op"] == "delete" {
			if _, err := tx.Exec(`DELETE FROM `+table+` WHERE id = ?`, id); err != nil {
				return err
			}
			continue
		}
		row := ch["row"].(map[string]any)
		data, _ := json.Marshal(row)
		cols, vals := []string{"id", "version", "data"}, []any{id, ch["version"], string(data)}
		switch table {
		case "training_records":
			cols, vals = append(cols, "employee_id"), append(vals, row["employee_id"])
		case "crew_members":
			cols, vals = append(cols, "crew_id"), append(vals, row["crew_id"])
		}
		var set []string
		for _, c := range cols[1:] {
			set = append(set, c+" = excluded."+c)
		}
		q := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (?%s) ON CONFLICT (id) DO UPDATE SET %s`,
			table, strings.Join(cols, ", "), strings.Repeat(", ?", len(cols)-1), strings.Join(set, ", "))
		if _, err := tx.Exec(q, vals...); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("page %d does not apply under foreign keys: %v\n%v", d.pages, err, page["changes"])
	}
	d.cursor = page["cursor"].(string)
	d.pages++
	return nil
}

// Two instances share the database, each with its local journal and two
// devices (page size 1 and the default), while the source churns: the
// lease passes from one to the other, the slot is lost under the holder
// (a rebuild follows), and the lease passes again. Every page applies
// under foreign keys, no device gets a 409, and once the churn stops each
// device holds exactly what its token can see.
//
// Seed 21 is the chaos run (item 12) that left a stale row: a row that
// moved back into the device's site while the feed was behind went out
// ahead of its entry, the move was lost with the slot, and nothing took
// the row back.
func TestHandoverAndSlotLossKeepDevicesExact(t *testing.T) {
	for _, seed := range []int64{3, 21} {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) { handoverAndSlotLoss(t, seed) })
	}
}

func handoverAndSlotLoss(t *testing.T, seed int64) {
	dbc, su := changesDatabase(t)
	for _, q := range crewSchema {
		if _, err := su.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	slot := fmt.Sprintf("since_e2e_%d", mathrand.Int63())
	src := strings.Replace(crewCfg, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q }, "changes": { "leaseSeconds": 3, "leaseRenewSeconds": 1 },`, slot), 1)
	cfg := testConfig(t, src)
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	v := verifierFor(t, key)
	a := newInstance(t, "since-a", dbc, cfg, v)
	b := newInstance(t, "since-b", dbc, cfg, v)
	byName := map[string]*instance{a.name: a, b.name: b}
	e := &e2e{t: t, key: key, su: su, cfg: cfg, cat: a.cat, reader: NewReader(a.cat, cfg), dbc: dbc, pg: a.pg}
	a.start()
	t.Cleanup(a.stop)
	waitFor(t, "the first setup", 60*time.Second, func() bool {
		var n int
		su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'setup_end'`).Scan(&n)
		return n == 1
	})
	b.start()
	t.Cleanup(b.stop)
	tok := e.token("tenant_id:42", "site_id:7")

	type dev struct {
		d     *sqliteDevice
		in    *instance
		limit int
	}
	var devs []dev
	for _, in := range []*instance{a, b} {
		for _, limit := range []int{1, 0} {
			devs = append(devs, dev{newSQLiteDevice(t), in, limit})
		}
	}
	stopChurn := make(chan struct{})
	var churned sync.WaitGroup
	churned.Add(1)
	go func() { defer churned.Done(); churn(t, su, seed, stopChurn) }()
	haltChurn := sync.OnceFunc(func() { close(stopChurn); churned.Wait() })
	defer haltChurn()

	stopSync := make(chan struct{})
	var synced sync.WaitGroup
	errs := make(chan error, len(devs))
	for _, x := range devs {
		synced.Add(1)
		go func(x dev) {
			defer synced.Done()
			for {
				select {
				case <-stopSync:
					return
				default:
				}
				if err := x.d.syncOnce(x.in.srv, tok, x.limit, time.Now().Add(60*time.Second)); err != nil {
					errs <- fmt.Errorf("%s/limit %d: %w", x.in.name, x.limit, err)
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}(x)
	}
	holder := func() *instance {
		var in *instance
		waitFor(t, "a lease holder", 30*time.Second, func() bool { in = byName[leaseOwner(su)]; return in != nil })
		return in
	}
	pause := func() { time.Sleep(1500 * time.Millisecond) }

	pause()
	h := holder()
	t.Logf("handover: %s stops", h.name)
	h.stop()
	pause()
	h.start()
	pause()
	h = holder()
	t.Logf("slot lost under %s", h.name)
	for i := 0; i < 100; i++ {
		su.Exec(`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active_pid IS NOT NULL`, slot)
		if _, err := su.Exec(`SELECT pg_drop_replication_slot($1)`, slot); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	pause()
	pause()
	h = holder()
	t.Logf("handover: %s stops", h.name)
	h.stop()
	pause()
	h.start()
	pause()

	haltChurn()
	close(stopSync)
	synced.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	holder()
	e.settleWithin(60 * time.Second)
	want := expected(t, e)
	if len(want) < 20 {
		t.Fatalf("the churn made too little: %d rows", len(want))
	}
	for _, x := range devs {
		if err := x.d.syncOnce(x.in.srv, tok, x.limit, time.Now().Add(60*time.Second)); err != nil {
			t.Fatalf("%s/limit %d: %v", x.in.name, x.limit, err)
		}
		sameContents(t, fmt.Sprintf("%s/limit %d", x.in.name, x.limit), x.d.contents(), want)
		t.Logf("%s/limit %d: %d pages, %d waits, %d rows", x.in.name, x.limit, x.d.pages, x.d.waits, len(want))
	}
	for _, in := range []*instance{a, b} {
		copied, database := in.j.Served()
		t.Logf("%s: %d page selections from its local journal, %d from the database", in.name, copied, database)
		if copied == 0 {
			t.Errorf("%s: its local journal served nothing", in.name)
		}
	}
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s: not reached in %v", what, within)
}

// freezeFeed holds the lease row's lock, as a running write transaction
// does, so the feed writes nothing until the returned function is called;
// the source moves on meanwhile and pulls go on reading.
func freezeFeed(t *testing.T, su *sql.DB) func() {
	t.Helper()
	tx, err := su.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SELECT 1 FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'lease' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	return sync.OnceFunc(func() { tx.Rollback() })
}

// pullPage pulls and applies one page.
func (d *sqliteDevice) pullPage(e *e2e, tok string, limit int) map[string]any {
	d.t.Helper()
	code, page := e.do("GET", fmt.Sprintf("/sync/pull?cursor=%s&limit=%d", url.QueryEscape(d.cursor), limit), tok, nil)
	if code != 200 {
		d.t.Fatalf("pull: %d %v", code, page)
	}
	d.apply(page)
	return page
}

// The chaos item 13 page: a training record whose employee the device
// lacks. The employee is new to the device; it leaves the device's site
// and comes back while the feed is behind, so its entry, behind the
// device's cursor, still matches its scope. While it is away its page
// waits (the cursor never passes a row in flight); the page with the
// record must bring the employee too, as it changed since its entry.
func TestPullParentBackInScopeBeforeTheFeed(t *testing.T) {
	e := newCrewE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	d := newSQLiteDevice(t)
	d.pullAll(e, tok, 1)
	e.su.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(700), 42, 7, 'p')`)
	e.su.Exec(`INSERT INTO training_records (id, employee_id, course) VALUES (u(701), u(700), 'c')`)
	e.settle()
	thaw := freezeFeed(t, e.su)
	defer thaw()
	e.su.Exec(`UPDATE employees SET site_id = 8, notes = 'away' WHERE id = u(700)`)
	before := d.cursor
	page := d.pullPage(e, tok, 1) // the employee's entry, its row at site 8: in flight
	if len(page["changes"].([]any)) != 0 || page["cursor"] != before {
		t.Errorf("the employee's page sends %v, or its cursor moves; want a waiting page", page["changes"])
	}
	e.su.Exec(`UPDATE employees SET site_id = 7, notes = 'back' WHERE id = u(700)`)
	page = d.pullPage(e, tok, 1) // the employee's entry again, its row back in site 7
	if ch := page["changes"].([]any); len(ch) != 1 || ch[0].(map[string]any)["table"] != "employees" {
		t.Errorf("the employee's page holds %v, want the employee", ch)
	}
	page = d.pullPage(e, tok, 1) // the record's entry: applies under foreign keys
	var tables []string
	for _, c := range page["changes"].([]any) {
		tables = append(tables, c.(map[string]any)["table"].(string))
	}
	if strings.Join(tables, " ") != "employees training_records" {
		t.Errorf("the record's page holds %v, want the employee ahead of the record", tables)
	}
	thaw()
	e.settle()
	d.pullAll(e, tok, 1)
	sameContents(t, "after the feed caught up", d.contents(), expected(t, e))
}

// A first sync whose rows all lie below the purge horizon completes at
// page size 50: its cursors carry A0 and are not purged.
func TestE2EFirstSyncBelowPurgeHorizon(t *testing.T) {
	e := newCrewE2E(t)
	if _, err := e.su.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) SELECT u(10000 + g), 42, 7, 'x' FROM generate_series(1, 115) g`); err != nil {
		t.Fatal(err)
	}
	e.su.Exec(`DELETE FROM employees WHERE id = u(10001)`)
	e.settle()
	if _, err := e.su.Exec(`UPDATE since.since_changes SET data = jsonb_build_object('n',
		(SELECT (data->>'n')::bigint FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'applied_through'))
		WHERE source_table = '~since' AND doc_id = 'purge_horizon'`); err != nil {
		t.Fatal(err)
	}
	tok := e.token("tenant_id:42", "site_id:7")
	d := newSQLiteDevice(t)
	d.pullAll(e, tok, 50)
	if d.pages < 3 {
		t.Errorf("%d pages, want several at page size 50", d.pages)
	}
	sameContents(t, "first sync below the horizon", d.contents(), expected(t, e))
	// A cursor of an ordinary sync below the horizon is still purged.
	c, _ := changes.DecodeCursor(d.cursor)
	c.FirstSync, c.Pos, c.Scope, c.DocID = 0, 1, "", ""
	if code, body := e.do("GET", "/sync/pull?cursor="+url.QueryEscape(changes.EncodeCursor(c)), tok, nil); code != 409 || body["reason"] != changes.ReasonPurged {
		t.Errorf("an incremental cursor below the horizon: %d %v", code, body)
	}
}

// With scopeCipher set, cursors are sealed (nothing of the scope or the
// rows shows), check and a waiting page answer the very string sent, and
// after a key rotation the old cursors still open; without it they are
// plain base64.
func TestE2ESealedCursors(t *testing.T) {
	e := newCrewE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	server := func(keys ...[]byte) *httptest.Server {
		p := engine.NewPuller(e.cfg, e.cat.tables, e.reader, e.pg, nil)
		s := api.New(e.cfg, verifierFor(t, e.key), p, nil, quietLog())
		if err := s.CursorKeys(keys...); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(s.Handler())
		t.Cleanup(srv.Close)
		return srv
	}
	syncAll := func(srv *httptest.Server, cursor string) string {
		for i := 0; i < 100; i++ {
			code, page := doAt(srv, "GET", "/sync/pull?limit=2&cursor="+url.QueryEscape(cursor), tok)
			if code != 200 {
				t.Fatalf("pull: %d %v", code, page)
			}
			cursor = page["cursor"].(string)
			if page["more"] != true {
				return cursor
			}
		}
		t.Fatal("the pull never ended")
		return ""
	}
	plain := syncAll(server(), "")
	if c, err := changes.DecodeCursor(plain); err != nil || c.Identity == "" {
		t.Errorf("without scopeCipher the cursor is plain: %q %v", plain, err)
	}
	k1, k2 := bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{9}, 32)
	sealing := server(k1)
	sealed := syncAll(sealing, "")
	parts := strings.Split(sealed, ".")
	if len(parts) != 3 || parts[0] != "v2" {
		t.Fatalf("sealed cursor %q", sealed)
	}
	if _, err := changes.DecodeCursor(sealed); err == nil {
		t.Error("a sealed cursor reads as a plain one")
	}
	if code, body := doAt(sealing, "GET", "/sync/check?cursor="+url.QueryEscape(sealed), tok); code != 200 || body["cursor"] != sealed || body["hasChanges"] != false {
		t.Errorf("check: %d %v", code, body)
	}
	// A plain cursor from before sealing was turned on is still read.
	if code, body := doAt(sealing, "GET", "/sync/pull?cursor="+url.QueryEscape(plain), tok); code != 200 || !strings.HasPrefix(body["cursor"].(string), "v2."+parts[1]+".") {
		t.Errorf("a plain cursor on a sealing server: %d %v", code, body)
	}
	rotated := server(k2, k1)
	if code, body := doAt(rotated, "GET", "/sync/pull?cursor="+url.QueryEscape(sealed), tok); code != 200 || strings.Split(body["cursor"].(string), ".")[1] == parts[1] {
		t.Errorf("after rotation: %d %v", code, body)
	}
	if code, body := doAt(server(k2), "GET", "/sync/pull?cursor="+url.QueryEscape(sealed), tok); code != 409 || body["reason"] != changes.ReasonMalformed {
		t.Errorf("a key no longer held: %d %v", code, body)
	}
	if code, body := doAt(server(), "GET", "/sync/pull?cursor="+url.QueryEscape(sealed), tok); code != 409 || body["reason"] != changes.ReasonMalformed {
		t.Errorf("sealed cursor, no scopeCipher: %d %v", code, body)
	}
}
