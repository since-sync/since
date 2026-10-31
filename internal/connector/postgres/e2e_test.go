package postgres

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/klauspost/compress/zstd"
	"github.com/since-sync/since/internal/scope"
	"io"
	"log/slog"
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
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
)

// End to end over HTTP: tokens, bootstrap, incremental pull from journal
// entries, and a push round-trip, against the real database.

type e2e struct {
	t      *testing.T
	srv    *httptest.Server
	key    *rsa.PrivateKey
	store  *journal.SQLite
	logs   *syncBuffer
	obs    *observe.Observer
	reader *Reader
	// su is a superuser connection to the test's database, pg its change
	// store.
	su  *sql.DB
	pg  *Store
	cfg *config.Config
	cat *Catalog
	dbc *config.Database
}

func newE2E(t *testing.T) *e2e {
	return newE2EWith(t, pushCfg)
}

// newE2EWith builds the harness from the given config source, with the
// feed slot injected.
func newE2EWith(t *testing.T, src string) *e2e {
	t.Helper()
	// A database of its own: the feed writes since_changes under the
	// writer lease, which a shared database would hand to one test only.
	dbc, su := changesDatabase(t)
	return newE2EOn(t, dbc, su, src)
}

// newE2EOn is newE2EWith on a database from changesDatabase that the test
// has prepared further.
func newE2EOn(t *testing.T, dbc *config.Database, su *sql.DB, src string) *e2e {
	t.Helper()
	slot := fmt.Sprintf("since_e2e_%d", mathrand.Int63())
	// Each run gets its own slot. A config that already has a feed object
	// (another publication) gets the slot inside it: a second "feed" key
	// would win over the first and leave the run on the default slot name,
	// which may exist on a shared server at an old position.
	var withSlot string
	if strings.Contains(src, `"feed": {`) {
		withSlot = strings.Replace(src, `"feed": {`, fmt.Sprintf(`"feed": { "slot": %q,`, slot), 1)
	} else {
		withSlot = strings.Replace(src, `"mode": "pull-push",`, fmt.Sprintf(`"mode": "pull-push", "feed": { "slot": %q },`, slot), 1)
	}
	cfg := testConfig(t, withSlot)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	store, err := journal.OpenSQLite(filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	r := NewReader(cat, cfg)
	feedCtx, stopFeed := context.WithCancel(context.Background())
	feed := NewFeed(cat, cfg, dbc, r, store, quietLog())
	feed.StatusInterval = time.Second
	pg := cat.ChangeStore(cfg.Changes.Lease())
	feed.WriteChanges(pg, "e2e")
	done := make(chan error, 1)
	go func() { done <- feed.Run(feedCtx) }()
	t.Cleanup(func() {
		stopFeed()
		<-done
		for i := 0; i < 20; i++ {
			if _, err := cat.db.Exec(`SELECT pg_drop_replication_slot($1)`, slot); err == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	live := false
	for i := 0; i < 300; i++ {
		if _, ok, _ := store.Position(context.Background(), connectorName); ok {
			live = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !live {
		t.Fatal("feed did not persist a start position in time")
	}
	// Pull reads since_changes: wait for the first setup to fill it.
	fed := false
	for i := 0; i < 600 && !fed; i++ {
		var n int
		su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since' AND doc_id IN ('setup_end', 'rebuild')`).Scan(&n)
		var end int
		su.QueryRow(`SELECT count(*) FROM since.since_changes WHERE source_table = '~since' AND doc_id = 'setup_end'`).Scan(&end)
		fed = end == 1 && n == 1
		if !fed {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !fed {
		t.Fatal("the first setup did not fill since_changes in time")
	}

	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	enc := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "k1", "use": "sig", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}})
	keys, _ := auth.ParseJWKS(jwks)
	verifier, _ := auth.New("https://auth.example.com", "scope", keys, nil)
	verifier.DeviceClaim = "did"

	puller := engine.NewPuller(cfg, cat.tables, r, pg, nil)
	pusher := engine.NewPusher(cfg, cat.tables, r, r)
	s := api.New(cfg, verifier, puller, pusher, nil)
	logs := &syncBuffer{}
	s.Observe = observe.New(slog.New(slog.NewJSONHandler(logs, nil)), nil)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return &e2e{t: t, srv: srv, key: key, store: store, reader: r, logs: logs, obs: s.Observe, su: su, pg: pg, cfg: cfg, cat: cat, dbc: dbc}
}

func (e *e2e) token(scopes ...string) string { return e.tokenWith(nil, scopes...) }

// tokenWith signs a token carrying extra claims besides iss, sub, exp and
// scope.
func (e *e2e) tokenWith(extra map[string]any, scopes ...string) string {
	h, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "k1"})
	claims := map[string]any{"iss": "https://auth.example.com", "sub": "ana", "exp": time.Now().Add(time.Hour).Unix(), "scope": scopes}
	for k, v := range extra {
		claims[k] = v
	}
	p, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding.EncodeToString
	signed := enc(h) + "." + enc(p)
	d := sha256.Sum256([]byte(signed))
	sig, _ := rsa.SignPKCS1v15(rand.Reader, e.key, crypto.SHA256, d[:])
	return signed + "." + enc(sig)
}

func (e *e2e) do(method, path, token string, body any) (int, map[string]any) {
	e.t.Helper()
	return e.doWith(method, path, token, body, nil)
}

func (e *e2e) doWith(method, path, token string, body any, headers map[string]string) (int, map[string]any) {
	e.t.Helper()
	var buf bytes.Buffer
	if raw, ok := body.([]byte); ok {
		buf.Write(raw) // already encoded, for instance compressed
	} else if body != nil {
		json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, &buf)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	dec.Decode(&out)
	return resp.StatusCode, out
}

func TestE2EAuth(t *testing.T) {
	e := newE2E(t)
	if code, _ := e.do("GET", "/sync/check", "", nil); code != 401 {
		t.Errorf("no token: %d", code)
	}
	if code, _ := e.do("GET", "/sync/check", "not.a.token", nil); code != 401 {
		t.Errorf("bad token: %d", code)
	}
	if code, body := e.do("GET", "/sync/check", e.token("site_id:7", "site_id:8", "tenant_id:42"), nil); code != 401 || !strings.Contains(fmt.Sprint(body["detail"]), `token scope claim is invalid: scope carries more than one value for a dimension: site_id has "7" and "8"`) {
		t.Errorf("two sites in one token: %d %v", code, body)
	}
	// The reason is in the response, so a developer can see why.
	expired := e.tokenWith(map[string]any{"exp": time.Now().Add(-time.Hour).Unix()}, "tenant_id:42")
	if code, body := e.do("GET", "/sync/check", expired, nil); code != 401 || body["detail"] != "token has expired" {
		t.Errorf("expired token: %d %v", code, body)
	}
	wrongIss := e.tokenWith(map[string]any{"iss": "https://auth.example.com/"}, "tenant_id:42")
	if code, body := e.do("GET", "/sync/check", wrongIss, nil); code != 401 || body["detail"] != "token issuer does not match" {
		t.Errorf("wrong issuer: %d %v", code, body)
	}
	if code, _ := e.do("GET", "/sync/check", e.token("tenant_id:42", "site_id:7"), nil); code != 200 {
		t.Errorf("good token: %d", code)
	}
	// No version in the path; the build version is a header on every
	// response, errors included.
	resp, err := http.Get(e.srv.URL + "/sync/check")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Header.Get("Since-Version") == "" {
		t.Error("Since-Version header missing")
	}
	if resp, _ := http.Get(e.srv.URL + "/v1/sync/check"); resp != nil && resp.StatusCode != http.StatusNotFound {
		t.Errorf("/v1 paths are gone, got %d", resp.StatusCode)
	}
}

func TestE2EBootstrapThenIncremental(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")

	// Bootstrap in pages of 2 until the cursor goes steady.
	cursor := ""
	var all []map[string]any
	pages := 0
	for {
		code, body := e.do("GET", "/sync/pull?limit=2&cursor="+cursor, tok, nil)
		if code != 200 {
			t.Fatalf("pull: %d %v", code, body)
		}
		pages++
		for _, c := range body["changes"].([]any) {
			all = append(all, c.(map[string]any))
		}
		cursor = body["cursor"].(string)
		if body["more"] != true {
			// Its cursor has passed the end of the first setup scan.
			if body["bootstrap"] != false {
				t.Errorf("the last page of a first sync says bootstrap=true: %v", body)
			}
			break
		}
	}
	// Site 7 of tenant 42: employees 1,2; their training records 1,2; shift
	// types 1,2. A training record's page carries its employee again, ahead
	// of it, so distinct rows are counted.
	distinct := map[string]bool{}
	for _, c := range all {
		distinct[c["table"].(string)+fmt.Sprint(c["key"])] = true
	}
	if len(distinct) != 6 || pages < 3 {
		t.Fatalf("bootstrap delivered %d distinct rows in %d pages", len(distinct), pages)
	}
	tables := map[string]int{}
	counted := map[string]bool{}
	for _, c := range all {
		if id := c["table"].(string) + fmt.Sprint(c["key"]); !counted[id] {
			counted[id] = true
			tables[c["table"].(string)]++
		}
		if c["op"] != "upsert" || c["version"] == nil || c["row"] == nil {
			t.Errorf("bad change %v", c)
		}
		if row := c["row"].(map[string]any); row["password_hash"] != nil {
			t.Error("excluded column delivered")
		}
	}
	if tables["employees"] != 2 || tables["training_records"] != 2 || tables["shift_types"] != 2 {
		t.Errorf("tables = %v", tables)
	}
	if !strings.HasPrefix(cursor, "v2.") {
		t.Errorf("cursor after the first sync = %q", cursor)
	}

	// Nothing has changed: check says no, pull is empty.
	if _, body := e.do("GET", "/sync/check?cursor="+cursor, tok, nil); body["hasChanges"] != false {
		t.Errorf("check on quiet journal = %v", body)
	}

	// Two changes at site 7, one at site 8, through the database.
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := e.reader.db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE employees SET title = 'Tech II' WHERE id = u(1)`)
	defer exec(`UPDATE employees SET title = 'Tech' WHERE id = u(1)`)
	exec(`UPDATE employees SET title = 'Tech II' WHERE id = u(3)`)
	defer exec(`UPDATE employees SET title = 'Tech' WHERE id = u(3)`)
	exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(61), 42, 7, 'Zed')`)
	exec(`DELETE FROM employees WHERE id = u(61)`)
	caught := false
	for i := 0; i < 300; i++ {
		if h, _ := e.store.Head(context.Background()); h >= 4 {
			caught = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !caught {
		t.Fatal("feed did not catch up to the expected journal head in time")
	}

	if _, body := e.do("GET", "/sync/check?cursor="+cursor, tok, nil); body["hasChanges"] != true {
		t.Errorf("check after append = %v", body)
	}
	code, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	if code != 200 {
		t.Fatalf("incremental pull: %d %v", code, body)
	}
	changes := body["changes"].([]any)
	if len(changes) != 2 {
		t.Fatalf("site 7 should see 2 changes, got %v", changes)
	}
	// Changes go out in position order.
	up := changes[0].(map[string]any)
	del := changes[1].(map[string]any)
	if up["op"] != "upsert" || up["key"].(map[string]any)["id"] != uid(1) || up["row"].(map[string]any)["first_name"] != "Ana" {
		t.Errorf("upsert = %v", up)
	}
	if del["op"] != "delete" || del["key"].(map[string]any)["id"] != uid(61) {
		t.Errorf("delete = %v", del)
	}
	if c, _ := body["cursor"].(string); !strings.HasPrefix(c, "v2.") || c == cursor || body["more"] != false {
		t.Errorf("cursor/more = %v %v", body["cursor"], body["more"])
	}

	// A cursor that cannot be read is 409 malformed.
	if code, body := e.do("GET", "/sync/pull?cursor=zzz", tok, nil); code != 409 || body["error"] != "cursor-too-old" || body["reason"] != "malformed" {
		t.Errorf("bad cursor: %d %v", code, body)
	}
}

func TestE2EPushRoundTrip(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	rows, _ := e.reader.Fetch(context.Background(), "employees", []string{uid(1)})
	before := rows[0].Version
	origTitle := rows[0].Values["title"]

	code, body := e.do("POST", "/sync/push", tok, map[string]any{
		"cursor": "",
		"changes": []any{map[string]any{
			"table": "employees", "key": map[string]any{"id": uid(1)},
			"values": map[string]any{"title": "Supervisor"},
		}},
	})
	defer e.reader.db.Exec(`UPDATE employees SET title = $1 WHERE id = u(1)`, origTitle)
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	results := body["results"].([]any)
	r0 := results[0].(map[string]any)
	if r0["status"] != "applied" || r0["version"] == before {
		t.Errorf("result = %v", r0)
	}
	// Wrong site: rejected, no existence leak.
	code, body = e.do("POST", "/sync/push", e.token("tenant_id:42", "site_id:8"), map[string]any{
		"cursor": "",
		"changes": []any{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)},
			"values": map[string]any{"title": "X"}}},
	})
	r0 = body["results"].([]any)[0].(map[string]any)
	if code != 200 || r0["status"] != "rejected" || r0["reason"] != "scope" || r0["current"] != nil {
		t.Errorf("cross-site push = %d %v", code, r0)
	}
	// Malformed body and missing changes.
	if code, _ := e.do("POST", "/sync/push", tok, map[string]any{"cursor": ""}); code != 400 {
		t.Errorf("missing changes: %d", code)
	}
}

// A change round-trips both ways through the real feed. A push lands in
// the database, re-enters through logical replication, and the pushing
// client sees its own version on pull. A server-side write then races the
// client, whose push is decided by the strategy alone.
func TestE2EPushEchoAndMissed(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := e.reader.db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	defer exec(`UPDATE employees SET title = 'Tech', notes = '', pay_rate = 31.50 WHERE id = u(1)`)
	waitHead := func(n uint64) {
		t.Helper()
		for i := 0; i < 300; i++ {
			if h, _ := e.store.Head(ctx); h >= n {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("feed did not reach journal head %d in time", n)
	}
	pullOne := func(cursor string) (map[string]any, string) {
		t.Helper()
		code, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
		if code != 200 {
			t.Fatalf("pull: %d %v", code, body)
		}
		changes := body["changes"].([]any)
		if len(changes) != 1 {
			t.Fatalf("expected one change, got %v", changes)
		}
		return changes[0].(map[string]any), body["cursor"].(string)
	}
	push := func(set map[string]any, cursor string) map[string]any {
		t.Helper()
		code, body := e.do("POST", "/sync/push", tok, map[string]any{
			"cursor": cursor,
			"changes": []any{map[string]any{
				"table": "employees", "key": map[string]any{"id": uid(1)}, "values": set,
			}},
		})
		if code != 200 {
			t.Fatalf("push: %d %v", code, body)
		}
		return body["results"].([]any)[0].(map[string]any)
	}

	cursor := e.steady(tok)

	// 1. Push, then see the echo with the same version the push returned.
	r := push(map[string]any{"title": "Supervisor"}, cursor)
	if r["status"] != "applied" {
		t.Fatalf("push = %v", r)
	}
	pushed := r["version"].(string)
	waitHead(1)
	echo, cursor := pullOne(cursor)
	if echo["op"] != "upsert" || echo["version"] != pushed || echo["row"].(map[string]any)["title"] != "Supervisor" {
		t.Fatalf("echo = %v, want version %s", echo, pushed)
	}
	if _, body := e.do("GET", "/sync/check?cursor="+cursor, tok, nil); body["hasChanges"] != false {
		t.Errorf("check after consuming the echo = %v", body)
	}

	// 2. The same change sent again returns the identical result and
	// writes nothing: the journal head does not move.
	if again := push(map[string]any{"title": "Supervisor"}, cursor); again["version"] != pushed || again["status"] != "applied" {
		t.Errorf("retry = %v", again)
	}
	time.Sleep(300 * time.Millisecond)
	if h, _ := e.store.Head(ctx); h != 1 {
		t.Errorf("retry moved the journal head to %d", h)
	}

	// 3. The server changes the row behind the client's back.
	exec(`UPDATE employees SET title = 'Lead', notes = 'server note', pay_rate = 35.00 WHERE id = u(1)`)
	waitHead(2)

	// The client, still holding the cursor from before the server write,
	// pushes three fields. Under the client strategy every column that
	// differs is written.
	r = push(map[string]any{"title": "Foreman", "notes": "client note", "pay_rate": 33.00}, cursor)
	if r["status"] != "applied" {
		t.Fatalf("push after a server write = %v", r)
	}
	// The cursor is accepted and ignored: there is no missed list.
	if r["missed"] != nil {
		t.Errorf("missed = %v, want none", r["missed"])
	}
	rows, _ := e.reader.Fetch(ctx, "employees", []string{uid(1)})
	got := rows[0].Values
	if got["title"] != "Foreman" || got["notes"] != "client note" || (fmt.Sprint(got["pay_rate"]) != "33.00" && fmt.Sprint(got["pay_rate"]) != "33") {
		t.Errorf("row = %v", got)
	}
	if r["version"] != rows[0].Version {
		t.Errorf("pushed version %v does not match the stored row %v", r["version"], rows[0].Version)
	}

	// 4. That write echoes too, and the client's next pull is clean after it.
	waitHead(3)
	code, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	if code != 200 {
		t.Fatalf("pull after the second push: %d %v", code, body)
	}
	changes := body["changes"].([]any)
	if len(changes) != 1 || changes[0].(map[string]any)["version"] != rows[0].Version {
		t.Errorf("two journal entries for one row should coalesce into one change at the stored version: %v", changes)
	}
}

// A global "schema" points every table at another namespace. The table
// keeps its plain name on the wire; the client never learns where it lives.
const hrCfg = `{
  "mode": "pull-push",
  "schema": "hr",
  "feed": { "publication": "since_hr_pub" },
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client", "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "badges": {} }
}`

func TestE2ETableInAnotherSchema(t *testing.T) {
	e := newE2EWith(t, hrCfg)
	tok := e.token("tenant_id:42", "site_id:7")
	ctx := context.Background()

	// Bootstrap delivers hr.badges as "badges", scoped by the default scopes.
	code, body := e.do("GET", "/sync/pull?cursor=", tok, nil)
	if code != 200 {
		t.Fatalf("bootstrap: %d %v", code, body)
	}
	changes := body["changes"].([]any)
	if len(changes) != 1 || changes[0].(map[string]any)["table"] != "badges" ||
		changes[0].(map[string]any)["row"].(map[string]any)["label"] != "forklift" {
		t.Fatalf("site 7 should see exactly its forklift badge, got %v", changes)
	}
	cursor := body["cursor"].(string)

	// The feed journals a change in hr, and pull fetches it from hr.
	if _, err := e.reader.db.Exec(`UPDATE hr.badges SET label = 'forklift-2' WHERE id = u(1)`); err != nil {
		t.Fatal(err)
	}
	defer e.reader.db.Exec(`UPDATE hr.badges SET label = 'forklift' WHERE id = u(1)`)
	for i := 0; i < 300; i++ {
		if h, _ := e.store.Head(ctx); h >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	code, body = e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	changes, _ = body["changes"].([]any)
	if code != 200 || len(changes) != 1 || changes[0].(map[string]any)["row"].(map[string]any)["label"] != "forklift-2" {
		t.Fatalf("incremental pull from hr: %d %v", code, body)
	}
	cursor = body["cursor"].(string)

	// Push writes to hr.badges by its client-facing name.
	code, body = e.do("POST", "/sync/push", tok, map[string]any{
		"cursor": cursor,
		"changes": []any{map[string]any{
			"table": "badges", "key": map[string]any{"id": uid(1)},
			"values": map[string]any{"label": "forklift-3"},
		}},
	})
	r := body["results"].([]any)[0].(map[string]any)
	if code != 200 || r["status"] != "applied" {
		t.Fatalf("push to hr table: %d %v", code, r)
	}
	var label string
	if err := e.reader.db.QueryRow(`SELECT label FROM hr.badges WHERE id = u(1)`).Scan(&label); err != nil || label != "forklift-3" {
		t.Errorf("hr.badges after push: %q %v", label, err)
	}
}

// Without the schema setting, badges is looked up in public, where it does
// not exist: a missing table, not a silent match on the name.
func TestCatalogSchemaMismatchIsMissingTable(t *testing.T) {
	dbc := testDB(t)
	cfg := testConfig(t, strings.Replace(hrCfg, `"schema": "hr",`, ``, 1))
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if _, ok := cat.Table("badges"); ok {
		t.Fatal("badges resolved in public, but it lives in hr")
	}
	_, err = cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err == nil || !strings.Contains(err.Error(), "badges") {
		t.Errorf("catalog validation should report badges missing from public, got %v", err)
	}
}

// What a device was refused is visible to operators, not only in the
// response the device may never read.
func TestE2EPushOutcomesReachMetrics(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:8")
	code, body := e.do("POST", "/sync/push", tok, map[string]any{
		"cursor":  "",
		"changes": []any{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"title": "X"}}},
	})
	if code != 200 || body["results"].([]any)[0].(map[string]any)["status"] != "rejected" {
		t.Fatalf("cross-site push = %d %v", code, body)
	}
	resp, err := http.Get(e.srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	m, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		`since_push_changes_total{table="employees",status="rejected",reason="scope"} 1`,
		`since_http_requests_total{route="/sync/push",code="200"} 1`,
	} {
		if !strings.Contains(string(m), want) {
			t.Errorf("/metrics missing %s:\n%s", want, m)
		}
	}
}

// A device is named by the signed claim when the token carries one, and by
// the Since-Device header otherwise; logs say which. A forged header never
// overrides the claim.
func TestE2EDeviceAttribution(t *testing.T) {
	e := newE2E(t)
	outOfScope := map[string]any{"cursor": "", "changes": []any{map[string]any{
		"table": "employees", "key": map[string]any{"id": uid(1)}, "values": map[string]any{"title": "X"}}}}

	// No claim: the header, cleaned of anything that could confuse a log
	// reader. (Go's client refuses CR and LF in headers outright; other
	// clients may not, and CleanDevice drops them too.)
	e.doWith("POST", "/sync/push", e.token("tenant_id:42", "site_id:8"), outOfScope,
		map[string]string{"Since-Device": `tablet-7 {"level":"ERROR"}`})
	// A claim: trusted, and the header is ignored.
	e.doWith("POST", "/sync/push", e.tokenWith(map[string]any{"did": "phone-1"}, "tenant_id:42", "site_id:8"), outOfScope,
		map[string]string{"Since-Device": "spoofed"})

	logs := e.logs.String()
	for _, want := range []string{
		`"device":"tablet-7level:ERROR","device_source":"header"`,
		`"device":"phone-1","device_source":"token"`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs missing %s:\n%s", want, logs)
		}
	}
	if strings.Contains(logs, "spoofed") {
		t.Error("a header must not override the signed device claim")
	}
	if got := e.obs.Metrics().Value("since_push_problem_devices"); got != 2 {
		t.Errorf("problem devices = %v", got)
	}
}

// Every cursor Since cannot vouch for answers 409 with its reason, on
// pull and on check; push accepts and ignores it.
func TestE2ECursorRefusals(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	good := e.steady(tok)
	c, err := changes.DecodeCursor(good)
	if err != nil {
		t.Fatal(err)
	}
	unknown := c
	unknown.Generation = "00000000000000ff"
	ahead := c
	ahead.Pos += 1000
	refused := func(what, cursor, token, reason string) {
		t.Helper()
		for _, path := range []string{"/sync/pull?cursor=", "/sync/check?cursor="} {
			code, body := e.do("GET", path+url.QueryEscape(cursor), token, nil)
			if code != 409 || body["error"] != "cursor-too-old" || body["reason"] != reason || body["detail"] == "" {
				t.Errorf("%s on %s: %d %v, want 409 %s", what, path, code, body, reason)
			}
		}
	}
	refused("a cursor of the protocol before v2", "c:3f2a.12345678:5", tok, changes.ReasonMalformed)
	refused("a first-sync cursor of the protocol before v2", "b:3f2a:0:1:", tok, changes.ReasonMalformed)
	refused("garbage", "v2.%%%", tok, changes.ReasonMalformed)
	refused("another token's scope", good, e.token("tenant_id:42", "site_id:8"), changes.ReasonScope)
	refused("an unknown generation", changes.EncodeCursor(unknown), tok, changes.ReasonRestored)
	refused("a position past the counter", changes.EncodeCursor(ahead), tok, changes.ReasonRestored)
	if _, err := e.su.Exec(`UPDATE since.since_changes SET data = '{"n": 1000000}' WHERE source_table = '~since' AND doc_id = 'purge_horizon'`); err != nil {
		t.Fatal(err)
	}
	refused("a cursor below the purge horizon", good, tok, changes.ReasonPurged)

	// Push ignores the cursor; the device's next pull starts over.
	if code, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": good, "changes": []any{}}); code != 200 {
		t.Errorf("push with a refused cursor: %d %v", code, body)
	}
	if code, _ := e.do("GET", "/sync/pull?cursor=", tok, nil); code != 200 {
		t.Errorf("first sync after a refusal: %d", code)
	}
}

// A row whose parent is in flight (in the device's scope, with no live
// entry yet) waits: an empty page, the same cursor, more, and Retry-After.
func TestE2EWaitingPage(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)
	h0, _ := e.store.Head(context.Background())
	if _, err := e.reader.db.Exec(`UPDATE training_records SET comment = 'later' WHERE id = u(1)`); err != nil {
		t.Fatal(err)
	}
	e.waitHead(h0, 1)
	// The parent's entry as if the feed had not written it yet.
	if _, err := e.su.Exec(`DELETE FROM since.since_changes WHERE source_table = 'employees' AND doc_id = $1`, uid(1)); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("GET", e.srv.URL+"/sync/pull?cursor="+cursor, nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var page engine.PullResult
	json.NewDecoder(resp.Body).Decode(&page)
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Retry-After") != "2" || len(page.Changes) != 0 || page.Cursor != cursor || !page.More {
		t.Fatalf("waiting page: %d Retry-After %q %+v", resp.StatusCode, resp.Header.Get("Retry-After"), page)
	}
	// The parent's entry arrives: both rows go out, in position order.
	h1, _ := e.store.Head(context.Background())
	if _, err := e.reader.db.Exec(`UPDATE employees SET notes = 'back' WHERE id = u(1)`); err != nil {
		t.Fatal(err)
	}
	e.waitHead(h1, 1)
	_, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	var got []string
	for _, c := range body["changes"].([]any) {
		ch := c.(map[string]any)
		got = append(got, ch["table"].(string)+":"+ch["op"].(string))
	}
	if strings.Join(got, " ") != "training_records:upsert employees:upsert" || body["more"] != false {
		t.Errorf("after the parent's entry: %v more %v", got, body["more"])
	}
}

// syncBuffer is a bytes.Buffer safe for the server's log writes and the
// test's reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// steady bootstraps a token's scope and returns the steady cursor.
func (e *e2e) steady(tok string) string {
	e.t.Helper()
	cursor := ""
	for {
		code, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
		if code != 200 {
			e.t.Fatalf("bootstrap: %d %v", code, body)
		}
		cursor = body["cursor"].(string)
		if body["more"] != true {
			return cursor
		}
	}
}

// waitFor pulls from cursor until every key in want has arrived with the
// given op, and returns them. A key that never arrives fails the test.
func (e *e2e) waitFor(tok, cursor, op string, want ...string) {
	e.t.Helper()
	missing := map[string]bool{}
	for _, k := range want {
		missing[k] = true
	}
	for i := 0; i < 200 && len(missing) > 0; i++ {
		_, body := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
		for _, c := range body["changes"].([]any) {
			ch := c.(map[string]any)
			if ch["op"] == op {
				delete(missing, ch["key"].(map[string]any)["id"].(string))
			}
		}
		if len(missing) > 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if len(missing) > 0 {
		e.t.Errorf("never received %s for %v", op, missing)
	}
}

// waitHead waits until the journal holds at least n more entries than at.
func (e *e2e) waitHead(at uint64, n uint64) {
	e.t.Helper()
	for i := 0; i < 300; i++ {
		if h, _ := e.store.Head(context.Background()); h >= at+n {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatalf("feed did not journal %d entries in time", n)
}

// Access revocation: when a parent moves to another site, every device
// that loses access is told to drop it and its scopeFk children, and every
// device that gains access receives them all.
func TestE2EAccessRevocationOnMove(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	emp, tr1, tr2 := uid(300), uid(301), uid(302)
	t.Cleanup(func() {
		db.Exec(`DELETE FROM training_records WHERE employee_id = $1`, emp)
		db.Exec(`DELETE FROM employees WHERE id = $1`, emp)
	})
	h0, _ := e.store.Head(context.Background())
	for _, q := range []string{
		`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(300), 42, 7, 'Mover')`,
		`INSERT INTO training_records (id, employee_id, course) VALUES (u(301), u(300), 'Lockout'), (u(302), u(300), 'Confined space')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	site7, site8 := e.token("tenant_id:42", "site_id:7"), e.token("tenant_id:42", "site_id:8")
	e.waitHead(h0, 3)
	c7, c8 := e.steady(site7), e.steady(site8)

	if _, err := db.Exec(`UPDATE employees SET site_id = 8 WHERE id = u(300)`); err != nil {
		t.Fatal(err)
	}
	e.waitFor(site7, c7, "delete", emp, tr1, tr2)
	e.waitFor(site8, c8, "upsert", emp, tr1, tr2)
}

// Access revocation on a cascade delete: the children's deletes are
// stamped with the scope of the parent deleted in the same transaction.
func TestE2EAccessRevocationOnCascadeDelete(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	su := e.su
	for _, q := range []string{
		`ALTER TABLE training_records DROP CONSTRAINT training_records_employee_id_fkey`,
		`ALTER TABLE training_records ADD CONSTRAINT training_records_employee_id_fkey FOREIGN KEY (employee_id) REFERENCES employees (id) ON DELETE CASCADE`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		su.Exec(`DELETE FROM training_records WHERE employee_id = u(310)`)
		su.Exec(`DELETE FROM employees WHERE id = u(310)`)
		su.Exec(`ALTER TABLE training_records DROP CONSTRAINT training_records_employee_id_fkey`)
		su.Exec(`ALTER TABLE training_records ADD CONSTRAINT training_records_employee_id_fkey FOREIGN KEY (employee_id) REFERENCES employees (id)`)
	})
	h0, _ := e.store.Head(context.Background())
	for _, q := range []string{
		`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(310), 42, 7, 'Leaver')`,
		`INSERT INTO training_records (id, employee_id, course) VALUES (u(311), u(310), 'a'), (u(312), u(310), 'b')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	site7 := e.token("tenant_id:42", "site_id:7")
	e.waitHead(h0, 3)
	c7 := e.steady(site7)

	if _, err := su.Exec(`DELETE FROM employees WHERE id = u(310)`); err != nil {
		t.Fatal(err)
	}
	e.waitFor(site7, c7, "delete", uid(310), uid(311), uid(312))
}

// A device that accepts zstd gets the same bootstrap page compressed.
func TestE2EPullCompressed(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	_, plain := e.do("GET", "/sync/pull", tok, nil)

	req, _ := http.NewRequest("GET", e.srv.URL+"/sync/pull", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept-Encoding", "zstd")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Encoding") != "zstd" {
		t.Fatalf("status %d, Content-Encoding %q", resp.StatusCode, resp.Header.Get("Content-Encoding"))
	}
	d, err := zstd.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var got map[string]any
	dec := json.NewDecoder(d)
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got["changes"].([]any)) != len(plain["changes"].([]any)) || got["cursor"] != plain["cursor"] {
		t.Errorf("compressed page differs from plain: %v vs %v", got["cursor"], plain["cursor"])
	}
}

// Pulls arrive in an order a device can apply under foreign keys, even
// when the child table sorts before its parent by name: parents first in
// the bootstrap, and within a page deletes of children before parents and
// upserts of parents before children.
func TestE2EPullAppliesUnderForeignKeys(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.zz_orders (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.aa_lines (id uuid PRIMARY KEY, order_id uuid NOT NULL REFERENCES public.zz_orders (id) ON DELETE CASCADE, note text)`,
		`CREATE INDEX IF NOT EXISTS aa_lines_order_id_idx ON public.aa_lines (order_id)`,
		`CREATE INDEX IF NOT EXISTS zz_orders_scope_idx ON public.zz_orders (tenant_id, site_id)`,
		`ALTER TABLE public.zz_orders REPLICA IDENTITY FULL`,
		`ALTER TABLE public.aa_lines REPLICA IDENTITY FULL`,
		`GRANT SELECT, INSERT, UPDATE ON public.zz_orders, public.aa_lines TO since_rw`,
		inPublication("public.zz_orders", "public.aa_lines"),
		`INSERT INTO public.zz_orders VALUES (u(400), 42, 7)`,
		`INSERT INTO public.aa_lines VALUES (u(401), u(400), 'x'), (u(402), u(400), 'y')`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.aa_lines, public.zz_orders`) })

	e := newE2EOn(t, dbc, su, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client", "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "zz_orders": {}, "aa_lines": { "scopeFk": { "order_id": "zz_orders" } } }
}`)
	tok := e.token("tenant_id:42", "site_id:7")
	order := func(body map[string]any) []string {
		var out []string
		for _, c := range body["changes"].([]any) {
			ch := c.(map[string]any)
			out = append(out, ch["op"].(string)+":"+ch["table"].(string))
		}
		return out
	}

	// Bootstrap: the parent table first, though "aa_lines" sorts before it.
	_, body := e.do("GET", "/sync/pull", tok, nil)
	if got := strings.Join(order(body), " "); got != "upsert:zz_orders upsert:aa_lines upsert:aa_lines" {
		t.Errorf("bootstrap order = %s", got)
	}
	cursor := e.steady(tok)

	// A cascade delete: the children's deletes come before the parent's.
	h0, _ := e.store.Head(context.Background())
	if _, err := su.Exec(`DELETE FROM public.zz_orders WHERE id = u(400)`); err != nil {
		t.Fatal(err)
	}
	e.waitHead(h0, 3)
	_, body = e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	if got := strings.Join(order(body), " "); got != "delete:aa_lines delete:aa_lines delete:zz_orders" {
		t.Errorf("cascade order = %s", got)
	}
	// And across pages: one entry per page still never deletes the parent
	// before its children.
	var seen []string
	for c := cursor; ; {
		_, b := e.do("GET", "/sync/pull?limit=1&cursor="+c, tok, nil)
		seen = append(seen, order(b)...)
		c = b["cursor"].(string)
		if b["more"] != true {
			break
		}
	}
	// A child's delete can be journaled twice (by the parent's revocation,
	// when the feed reads the children before the cascade is visible, and
	// by its own delete); a repeated delete is harmless. The order is what
	// matters: the parent last.
	if n := len(seen); n < 3 || seen[n-1] != "delete:zz_orders" || strings.Count(strings.Join(seen, " "), "zz_orders") != 1 {
		t.Errorf("cascade order across pages = %s", strings.Join(seen, " "))
	}
}

// Audit: a trigger can record who made each change, from settings the push
// sets for its own transaction only.
func TestE2EPushActorReachesTriggers(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.aud_items (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
		   note text, changed_by text, changed_device text, device_source text)`,
		`CREATE INDEX IF NOT EXISTS aud_items_scope_idx ON public.aud_items (tenant_id, site_id)`,
		`ALTER TABLE public.aud_items REPLICA IDENTITY FULL`,
		`CREATE OR REPLACE FUNCTION public.aud_stamp() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   NEW.changed_by := current_setting('since.sub', true);
		   NEW.changed_device := current_setting('since.device', true);
		   NEW.device_source := current_setting('since.device_source', true);
		   RETURN NEW;
		 END $$`,
		`DROP TRIGGER IF EXISTS aud_stamp ON public.aud_items`,
		`CREATE TRIGGER aud_stamp BEFORE INSERT OR UPDATE ON public.aud_items FOR EACH ROW EXECUTE FUNCTION public.aud_stamp()`,
		`GRANT SELECT, INSERT, UPDATE ON public.aud_items TO since_rw`,
		inPublication("public.aud_items"),
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		su.Exec(`DROP TABLE public.aud_items`)
		su.Exec(`DROP FUNCTION public.aud_stamp()`)
	})
	e := newE2EOn(t, dbc, su, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client", "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "aud_items": { "exclude": ["changed_by", "changed_device", "device_source"] } }
}`)
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)
	push := func(id, note string) {
		t.Helper()
		code, body := e.doWith("POST", "/sync/push", tok, map[string]any{"cursor": cursor, "changes": []any{
			map[string]any{"table": "aud_items", "key": map[string]any{"id": id}, "values": map[string]any{"tenant_id": 42, "site_id": 7, "note": note}},
		}}, map[string]string{"Since-Device": "tablet-7"})
		if code != 200 || body["results"].([]any)[0].(map[string]any)["status"] != "applied" {
			t.Fatalf("push: %d %v", code, body)
		}
	}
	push(uid(410), "first")
	var by, dev, src sql.NullString
	if err := su.QueryRow(`SELECT changed_by, changed_device, device_source FROM public.aud_items WHERE id = u(410)`).Scan(&by, &dev, &src); err != nil {
		t.Fatal(err)
	}
	if by.String != "ana" || dev.String != "tablet-7" || src.String != "header" {
		t.Errorf("trigger saw sub=%q device=%q source=%q", by.String, dev.String, src.String)
	}

	// Transaction-local: a later write on the same pooled connection with no
	// actor sees nothing of the previous push.
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		res := e.reader.pushWithoutActor(t, ctx, uid(int64(411+i)))
		if res != "applied" {
			t.Fatalf("push without actor: %s", res)
		}
	}
	var leaked int
	su.QueryRow(`SELECT count(*) FROM public.aud_items WHERE id IN (u(411), u(412), u(413)) AND coalesce(changed_by, '') <> ''`).Scan(&leaked)
	if leaked != 0 {
		t.Errorf("the actor leaked into %d later writes", leaked)
	}
}

// pushWithoutActor inserts one aud_items row through the batch writer with a
// context that carries no actor, as an internal caller would.
func (r *Reader) pushWithoutActor(t *testing.T, ctx context.Context, id string) string {
	t.Helper()
	set, _ := scope.Parse([]string{"tenant_id:42", "site_id:7"})
	p := engine.NewPusher(r.cfg, r.tables, r, r)
	return string(mustPush(t, p, ctx, set, []engine.PushChange{{Table: "aud_items", Key: map[string]any{"id": id},
		Values: map[string]any{"tenant_id": 42, "site_id": 7, "note": "internal"}}})[0].Status)
}

// Column-level grants make columns read-only to devices: check-config
// accepts the role, and a push that changes a protected column is
// rejected as read-only while the rest of the push still applies.
func TestE2EColumnGrantsProtectColumns(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.prot_items (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
		   note text, deleted_at timestamptz)`,
		`CREATE INDEX IF NOT EXISTS prot_items_scope_idx ON public.prot_items (tenant_id, site_id)`,
		`ALTER TABLE public.prot_items REPLICA IDENTITY FULL`,
		`GRANT SELECT ON public.prot_items TO since_rw`,
		`GRANT INSERT (id, tenant_id, site_id, note) ON public.prot_items TO since_rw`,
		`GRANT UPDATE (note) ON public.prot_items TO since_rw`,
		inPublication("public.prot_items"),
		`INSERT INTO public.prot_items VALUES (u(420), 42, 7, 'a', now()), (u(421), 42, 7, 'b', NULL)`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.prot_items`) })
	src := `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client", "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "prot_items": {} }
}`
	// check-config accepts a role with column-level UPDATE.
	cfg := testConfig(t, src)
	cat, err := Open(context.Background(), dbc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.ValidateCatalog(cat, cat.IndexStatement); err != nil {
		t.Fatalf("column grants refused by check-config: %v", err)
	}
	cat.Close()

	e := newE2EOn(t, dbc, su, src)
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)
	code, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": cursor, "changes": []any{
		// Undo the office's soft delete: refused.
		map[string]any{"table": "prot_items", "key": map[string]any{"id": uid(420)},
			"values": map[string]any{"deleted_at": nil}},
		// An edit to a writable column in the same push: applied.
		map[string]any{"table": "prot_items", "key": map[string]any{"id": uid(421)},
			"values": map[string]any{"note": "b2"}},
		// A new row that sets a column it may not insert: refused.
		map[string]any{"table": "prot_items", "key": map[string]any{"id": uid(422)},
			"values": map[string]any{"tenant_id": 42, "site_id": 7, "note": "c", "deleted_at": "2026-10-01T00:00:00Z"}},
		// A new row that sends that column empty: applied, the database
		// fills it in.
		map[string]any{"table": "prot_items", "key": map[string]any{"id": uid(423)},
			"values": map[string]any{"tenant_id": 42, "site_id": 7, "note": "d", "deleted_at": nil}},
	}})
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	res := body["results"].([]any)
	r0, r1 := res[0].(map[string]any), res[1].(map[string]any)
	if r0["status"] != "rejected" || r0["reason"] != "read-only" || r0["detail"] != `column "deleted_at" is read-only to devices` {
		t.Errorf("protected column = %v", r0)
	}
	if r1["status"] != "applied" {
		t.Errorf("writable column = %v", r1)
	}
	if r2 := res[2].(map[string]any); r2["status"] != "rejected" || r2["reason"] != "read-only" || !strings.Contains(fmt.Sprint(r2["detail"]), "deleted_at") {
		t.Errorf("insert of a protected column = %v", r2)
	}
	if r3 := res[3].(map[string]any); r3["status"] != "applied" {
		t.Errorf("insert leaving the protected column empty = %v", r3)
	}
	var deleted bool
	su.QueryRow(`SELECT deleted_at IS NOT NULL FROM public.prot_items WHERE id = u(420)`).Scan(&deleted)
	if !deleted {
		t.Error("the soft delete was undone")
	}
}

// TestE2EPushCompressed sends push bodies compressed, as a device uploading
// days of offline work would.
func TestE2EPushCompressed(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)
	defer e.reader.db.Exec(`DELETE FROM employees WHERE id IN (u(430), u(431))`)
	body := func(id int64) []byte {
		b, _ := json.Marshal(map[string]any{"cursor": cursor, "changes": []any{map[string]any{
			"table": "employees", "key": map[string]any{"id": uid(id)},
			"values": map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Zip"}}}})
		return b
	}
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(body(430))
	zw.Close()
	enc, _ := zstd.NewWriter(nil)
	zs := enc.EncodeAll(body(431), nil)
	for name, req := range map[string]struct {
		body []byte
		enc  string
	}{"gzip": {gz.Bytes(), "gzip"}, "zstd": {zs, "zstd"}} {
		code, out := e.doWith("POST", "/sync/push", tok, req.body, map[string]string{"Content-Encoding": req.enc})
		if code != 200 {
			t.Fatalf("%s: %d %v", name, code, out)
		}
		if r := out["results"].([]any)[0].(map[string]any); r["status"] != "applied" {
			t.Errorf("%s: %v", name, r)
		}
	}
	if code, out := e.doWith("POST", "/sync/push", tok, body(432), map[string]string{"Content-Encoding": "br"}); code != 415 {
		t.Errorf("brotli: %d %v", code, out)
	}
}

// TestE2EDeletedRowStaysDeletedAfterRetention is a device whose create
// landed but whose response was lost, offline past the journal's
// retention while the office deletes the row. Its retry must not bring
// the row back.
func TestE2EDeletedRowStaysDeletedAfterRetention(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	e.steady(tok)
	create := map[string]any{"cursor": "", "changes": []any{map[string]any{
		"table": "employees", "key": map[string]any{"id": uid(440)},
		"values": map[string]any{"tenant_id": 42, "site_id": 7, "first_name": "Lost"}}}}
	defer e.reader.db.Exec(`DELETE FROM employees WHERE id = u(440)`)
	if code, body := e.do("POST", "/sync/push", tok, create); code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	e.reader.db.Exec(`DELETE FROM employees WHERE id = u(440)`)
	for i := 0; ; i++ {
		if gone, _ := e.store.WasDeleted(context.Background(), "employees", uid(440)); gone {
			break
		}
		if i == 300 {
			t.Fatal("the delete was never journaled")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Every entry past retention.
	e.store.Append(context.Background(), []journal.Entry{{Table: "other", Key: "x", Op: journal.Insert, Scopes: []string{"tenant_id:1"}}}, journal.Position{})
	if _, err := e.store.Prune(context.Background(), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	_, body := e.do("POST", "/sync/push", tok, create)
	if r := body["results"].([]any)[0].(map[string]any); r["status"] != "gone" {
		t.Errorf("retried create = %v", r)
	}
	var n int
	e.reader.db.QueryRow(`SELECT count(*) FROM employees WHERE id = u(440)`).Scan(&n)
	if n != 0 {
		t.Error("the deleted row came back")
	}
}

// TestE2EPullNeverSendsRowsOutOfScope pages, one change at a time, through
// edits made while a row still belonged to site 7 and then its move to site
// 8. The journal entries are site 7's, but the rows are site 8's by the time
// they are fetched: site 7 must get deletes, never the rows.
func TestE2EPullNeverSendsRowsOutOfScope(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	emp, tr := uid(460), uid(461)
	t.Cleanup(func() {
		db.Exec(`DELETE FROM training_records WHERE employee_id = $1`, emp)
		db.Exec(`DELETE FROM employees WHERE id = $1`, emp)
	})
	h0, _ := e.store.Head(context.Background())
	db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(460), 42, 7, 'Leaky')`)
	db.Exec(`INSERT INTO training_records (id, employee_id, course) VALUES (u(461), u(460), 'Lockout')`)
	e.waitHead(h0, 2)
	site7 := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(site7)

	h1, _ := e.store.Head(context.Background())
	db.Exec(`UPDATE employees SET notes = 'seen at 7' WHERE id = u(460)`)
	db.Exec(`UPDATE training_records SET course = 'Lockout 2' WHERE id = u(461)`)
	db.Exec(`UPDATE employees SET site_id = 8, notes = 'site 8 private' WHERE id = u(460)`)
	e.waitHead(h1, 6) // two edits, then a delete and an upsert each for the move

	last := map[string]string{}
	for i := 0; i < 20; i++ {
		_, page := e.do("GET", "/sync/pull?limit=1&cursor="+cursor, site7, nil)
		for _, c := range page["changes"].([]any) {
			ch := c.(map[string]any)
			id := ch["key"].(map[string]any)["id"].(string)
			if (id == emp || id == tr) && ch["op"] == "upsert" {
				t.Errorf("site 7 received %s as it stands at site 8: %v", ch["table"], ch["row"])
			}
			last[id] = ch["op"].(string)
		}
		cursor = page["cursor"].(string)
		if page["more"] != true {
			break
		}
	}
	if last[emp] != "delete" || last[tr] != "delete" {
		t.Errorf("site 7 ends with employee %q, training record %q; want delete for both", last[emp], last[tr])
	}
}

// TestE2ETriggerRefusalsAreRejectedPerChange: a business rule enforced by a
// trigger (plain RAISE EXCEPTION, or returning NULL to skip the row) and a
// value of the wrong type refuse that one change. The rest of the push
// still lands, the device is told why, and the logs never carry the
// values involved.
func TestE2ETriggerRefusalsAreRejectedPerChange(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range []string{
		`DO $$ BEGIN CREATE TYPE trig_state AS ENUM ('open', 'done'); EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
		`CREATE TABLE IF NOT EXISTS public.trig_items (id uuid PRIMARY KEY, tenant_id int NOT NULL, site_id int NOT NULL,
		   title text, state trig_state)`,
		`ALTER TABLE public.trig_items REPLICA IDENTITY FULL`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON public.trig_items TO since_rw`,
		inPublication("public.trig_items"),
		`CREATE OR REPLACE FUNCTION trig_items_rule() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF NEW.title LIKE 'refuse%' THEN RAISE EXCEPTION 'cannot close without a meter reading (title=%)', NEW.title; END IF;
		   IF NEW.title LIKE 'skip%' THEN RETURN NULL; END IF;
		   RETURN NEW;
		 END $$`,
		`DROP TRIGGER IF EXISTS trig_items_rule ON public.trig_items`,
		`CREATE TRIGGER trig_items_rule BEFORE INSERT OR UPDATE ON public.trig_items FOR EACH ROW EXECUTE FUNCTION trig_items_rule()`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.trig_items`) })
	e := newE2EOn(t, dbc, su, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client", "scopes": { "tenant_id": true, "site_id": true } },
  "tables": { "trig_items": {} }
}`)
	tok := e.token("tenant_id:42", "site_id:7")
	cursor := e.steady(tok)
	change := func(id int64, title string, state any) map[string]any {
		return map[string]any{"table": "trig_items", "key": map[string]any{"id": uid(id)},
			"values": map[string]any{"tenant_id": 42, "site_id": 7, "title": title, "state": state}}
	}
	code, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": cursor, "changes": []any{
		change(480, "refuse SECRET-A", "open"),
		change(481, "fine", "open"),
		change(482, "skip SECRET-B", "open"),
		change(483, "bad enum", "SECRET-C"),
	}})
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	res := body["results"].([]any)
	get := func(i int) map[string]any { return res[i].(map[string]any) }
	if r := get(0); r["status"] != "rejected" || r["reason"] != "constraint" || !strings.Contains(fmt.Sprint(r["detail"]), "cannot close without a meter reading") {
		t.Errorf("trigger exception = %v", r)
	}
	if r := get(1); r["status"] != "applied" {
		t.Errorf("sibling change = %v", r)
	}
	if r := get(2); r["status"] != "rejected" || !strings.Contains(fmt.Sprint(r["detail"]), "skipped this write") {
		t.Errorf("trigger skip = %v", r)
	}
	if r := get(3); r["status"] != "rejected" || r["reason"] != "constraint" {
		t.Errorf("bad enum value = %v", r)
	}
	var n int
	su.QueryRow(`SELECT count(*) FROM public.trig_items`).Scan(&n)
	if n != 1 {
		t.Errorf("%d rows written, want only the valid one", n)
	}
	logs := e.logs.String()
	for _, secret := range []string{"SECRET-A", "SECRET-B", "SECRET-C"} {
		if strings.Contains(logs, secret) {
			t.Errorf("logs carry the value %s:\n%s", secret, logs)
		}
	}
	if !strings.Contains(logs, "P0001") {
		t.Errorf("logs do not say where the refusal came from:\n%s", logs)
	}
}

// TestE2EBadScopeIsRejectedWithItsReason: a token whose scope cannot match
// any table gets 401 naming the claim, on every endpoint, instead of an
// empty sync or a "database unavailable" error from a failed query.
func TestE2EBadScopeIsRejectedWithItsReason(t *testing.T) {
	e := newE2E(t)
	for _, c := range []struct {
		scopes []string
		want   string
	}{
		{[]string{"tenant_id:42", "site_id:red"}, `token scope site_id:"red" is not an integer`},
		{[]string{"tenant_id:42", "site:7"}, `token scope dimension "site" is not a scope column of any table`},
	} {
		tok := e.token(c.scopes...)
		for _, req := range [][2]string{{"GET", "/sync/check?cursor="}, {"GET", "/sync/pull"}, {"POST", "/sync/push"}} {
			var body any
			if req[0] == "POST" {
				body = map[string]any{"cursor": "", "changes": []any{}}
			}
			code, out := e.do(req[0], req[1], tok, body)
			if code != 401 || !strings.Contains(fmt.Sprint(out["detail"]), c.want) {
				t.Errorf("%v %s: %d %v", c.scopes, req[1], code, out)
			}
		}
	}
}

// TestE2EPushRefusesUnknownFields: a field push does not know is refused
// by name, never silently ignored.
func TestE2EPushRefusesUnknownFields(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	for _, c := range []struct {
		change map[string]any
		want   string
	}{
		{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "op": "delete", "values": map[string]any{"notes": "x"}}, `unknown field "op"`},
		{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "base": "h:x", "values": map[string]any{"notes": "x"}}, `with "version": the version the device last received`},
		{map[string]any{"table": "employees", "key": map[string]any{"id": uid(1)}, "prev": map[string]any{"notes": ""}, "values": map[string]any{"notes": "x"}}, `with "version": the version the device last received`},
	} {
		code, out := e.do("POST", "/sync/push", tok, map[string]any{"cursor": "", "changes": []any{c.change}})
		if code != 400 || !strings.Contains(fmt.Sprint(out["detail"]), c.want) {
			t.Errorf("%v: %d %v", c.change, code, out)
		}
	}
	if code, out := e.do("POST", "/sync/push", tok, map[string]any{"cursor": "", "changes": []any{}, "extra": 1}); code != 400 {
		t.Errorf("unknown top-level field: %d %v", code, out)
	}
}

// TestE2EReadOnlyTableWithIntegerKey: a lookup table devices only read may
// keep its serial key. It bootstraps page by page, its changes arrive,
// and a push to it is refused as read-only.
func TestE2EReadOnlyTableWithIntegerKey(t *testing.T) {
	dbc, su := changesDatabase(t)
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS public.int_lookup (id bigserial PRIMARY KEY, tenant_id int NOT NULL, name text)`,
		`ALTER TABLE public.int_lookup REPLICA IDENTITY FULL`,
		`GRANT SELECT ON public.int_lookup TO since_rw`,
		inPublication("public.int_lookup"),
		`INSERT INTO public.int_lookup (id, tenant_id, name) VALUES (1, 42, 'a'), (2, 42, 'b'), (10, 42, 'c'), (3, 43, 'other')`,
	} {
		if _, err := su.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { su.Exec(`DROP TABLE public.int_lookup`) })
	e := newE2EOn(t, dbc, su, `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": { "int_lookup": { "scopes": { "tenant_id": true }, "writable": false } }
}`)
	tok := e.token("tenant_id:42")
	var keys []string
	cursor := ""
	for i := 0; i < 10; i++ {
		_, page := e.do("GET", "/sync/pull?limit=1&cursor="+cursor, tok, nil)
		for _, c := range page["changes"].([]any) {
			keys = append(keys, fmt.Sprint(c.(map[string]any)["key"].(map[string]any)["id"]))
		}
		cursor = page["cursor"].(string)
		if page["more"] != true {
			break
		}
	}
	if strings.Join(keys, ",") != "1,2,10" {
		t.Fatalf("bootstrap keys = %v, want 1,2,10 in key order", keys)
	}
	head, _ := e.store.Head(context.Background())
	su.Exec(`UPDATE public.int_lookup SET name = 'b2' WHERE id = 2`)
	e.waitHead(head, 1)
	_, page := e.do("GET", "/sync/pull?cursor="+cursor, tok, nil)
	ch := page["changes"].([]any)
	if len(ch) != 1 || ch[0].(map[string]any)["row"].(map[string]any)["name"] != "b2" {
		t.Errorf("incremental = %v", ch)
	}
	_, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": cursor, "changes": []any{map[string]any{
		"table": "int_lookup", "key": map[string]any{"id": "2"}, "values": map[string]any{"name": "x"}}}})
	if r := body["results"].([]any)[0].(map[string]any); r["reason"] != "read-only" {
		t.Errorf("push to a read-only table = %v", r)
	}
}

// TestE2ERevocationOfManyChildrenKeepsParentOrder moves a parent with more
// children than one revocation page holds. Every child is revoked and
// granted, and the journal keeps the order a device applies under foreign
// keys: the site that gains them gets the parent before its children, the
// site that loses them gets the children's deletes before the parent's.
func TestE2ERevocationOfManyChildrenKeepsParentOrder(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	const n = 2*childPage + 300
	t.Cleanup(func() {
		db.Exec(`DELETE FROM training_records WHERE employee_id = u(490)`)
		db.Exec(`DELETE FROM employees WHERE id = u(490)`)
	})
	h0, _ := e.store.Head(context.Background())
	db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(490), 42, 7, 'Many')`)
	if _, err := db.Exec(`INSERT INTO training_records (id, employee_id, course)
	    SELECT gen_random_uuid(), u(490), 'c' || g FROM generate_series(1, $1) g`, n); err != nil {
		t.Fatal(err)
	}
	e.waitHead(h0, n+1)
	h1, _ := e.store.Head(context.Background())
	db.Exec(`UPDATE employees SET site_id = 8 WHERE id = u(490)`)
	e.waitHead(h1, 2*(n+1))

	order := func(scopes ...string) (parent int, firstChild, lastChild int, children int) {
		set, _ := scope.Parse(scopes)
		changes, _, _, err := e.store.After(context.Background(), h1, journal.ScopeKeysFor(e.reader.cfg, set), 3*n)
		if err != nil {
			t.Fatal(err)
		}
		parent, firstChild, lastChild = -1, -1, -1
		for i, c := range changes {
			switch c.Table {
			case "employees":
				parent = i
			case "training_records":
				if firstChild < 0 {
					firstChild = i
				}
				lastChild = i
				children++
			}
		}
		return
	}
	if p, first, _, k := order("tenant_id:42", "site_id:8"); k != n || p < 0 || p > first {
		t.Errorf("gaining site: parent at %d, first child at %d, %d children of %d", p, first, k, n)
	}
	if p, _, last, k := order("tenant_id:42", "site_id:7"); k != n || p < last {
		t.Errorf("losing site: parent delete at %d, last child delete at %d, %d children of %d", p, last, k, n)
	}
}

// TestE2EFirstSyncKeepsParentFirstForRowsCreatedDuringIt: a work order and
// its checklist created while a device is part way through its first sync,
// after the parent table has been read. The parent arrives through the
// first sync's catch-up, since the snapshot has passed its table, and
// before its child.
func TestE2EFirstSyncKeepsParentFirstForRowsCreatedDuringIt(t *testing.T) {
	e := newE2E(t)
	db := e.reader.db
	t.Cleanup(func() {
		db.Exec(`DELETE FROM training_records WHERE id = u(501)`)
		db.Exec(`DELETE FROM employees WHERE id = u(500)`)
	})
	tok := e.token("tenant_id:42", "site_id:7")
	var seen []string
	cursor := ""
	inserted := false
	for i := 0; i < 200; i++ {
		_, page := e.do("GET", "/sync/pull?limit=1&cursor="+cursor, tok, nil)
		for _, c := range page["changes"].([]any) {
			ch := c.(map[string]any)
			seen = append(seen, ch["op"].(string)+":"+ch["table"].(string)+":"+ch["key"].(map[string]any)["id"].(string))
			// Once the device has moved past the parent table, the office
			// creates a parent and its child.
			if !inserted && ch["table"] != "employees" {
				inserted = true
				h, _ := e.store.Head(context.Background())
				db.Exec(`INSERT INTO employees (id, tenant_id, site_id, first_name) VALUES (u(500), 42, 7, 'Mid-sync')`)
				db.Exec(`INSERT INTO training_records (id, employee_id, course) VALUES (u(501), u(500), 'Created during sync')`)
				e.waitHead(h, 2)
			}
		}
		cursor = page["cursor"].(string)
		if page["more"] != true && page["bootstrap"] != true && inserted {
			break
		}
	}
	parent, child := -1, -1
	for i, s := range seen {
		switch s {
		case "upsert:employees:" + uid(500):
			if parent < 0 {
				parent = i
			}
		case "upsert:training_records:" + uid(501):
			if child < 0 {
				child = i
			}
		}
	}
	if !inserted || parent < 0 || child < 0 || child < parent {
		t.Errorf("parent at %d, child at %d (inserted %v): %v", parent, child, inserted, seen)
	}
}
