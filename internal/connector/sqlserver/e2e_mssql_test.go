package sqlserver

// End to end over HTTP against a real SQL Server, in the style of the
// Postgres end-to-end tests: tokens, bootstrap, incremental pull from the
// polling feed, and push round trips, with every device read coming from
// since_changes. Needs SINCE_TEST_MSSQL and skips without it.

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/api"
	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/observe"
)

type e2e struct {
	*connFixture
	srv *httptest.Server
	key *rsa.PrivateKey
	obs *observe.Observer
}

// newE2E sets up the fixture database with a few rows, starts the feed on
// the real store and serves the API over HTTP.
func newE2E(t *testing.T) *e2e {
	t.Helper()
	x := newConnFixture(t, fixtureDDL...)
	exec(t, x.admin,
		fmt.Sprintf("INSERT INTO dbo.sites (id, tenant_id, name, qty) VALUES ('%s', 42, N'Main', 1.50), ('%s', 43, N'Other', NULL)", idA, idB),
		fmt.Sprintf("INSERT INTO dbo.rooms (id, site_id, label) VALUES ('%s', '%s', 'room-1')", idC, idA))

	obs := observe.New(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), nil)
	runner, err := x.c.Feed(obs, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	feed := runner.(*Feed)
	feed.PollInterval = 100 * time.Millisecond
	store := x.c.ChangeStore(x.cfg.Changes.Lease())
	feed.WriteChanges(store, "e2e")
	feedCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- feed.Run(feedCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
	})
	e := x.serveAPI(store)
	e.obs = obs
	return e
}

// serveAPI serves the API over HTTP on the fixture's connector and store,
// with no feed of its own.
func (x *connFixture) serveAPI(store changes.Store) *e2e {
	t := x.t
	t.Helper()
	obs := observe.New(quietLog(), nil)
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	enc := base64.RawURLEncoding.EncodeToString
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "k1", "use": "sig", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}})
	keys, _ := auth.ParseJWKS(jwks)
	verifier, _ := auth.New("https://auth.example.com", "scope", keys, nil)
	verifier.DeviceClaim = "did"

	puller := engine.NewPuller(x.cfg, x.c.Tables(), x.c, store, nil)
	pusher := engine.NewPusher(x.cfg, x.c.Tables(), x.c, x.c)
	s := api.New(x.cfg, verifier, puller, pusher, nil)
	s.Observe = obs
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return &e2e{connFixture: x, srv: srv, key: key, obs: obs}
}

func (e *e2e) token(scopes ...string) string {
	h, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "k1"})
	p, _ := json.Marshal(map[string]any{"iss": "https://auth.example.com", "sub": "ana", "exp": time.Now().Add(time.Hour).Unix(), "scope": scopes})
	enc := base64.RawURLEncoding.EncodeToString
	signed := enc(h) + "." + enc(p)
	d := sha256.Sum256([]byte(signed))
	sig, _ := rsa.SignPKCS1v15(rand.Reader, e.key, crypto.SHA256, d[:])
	return signed + "." + enc(sig)
}

func (e *e2e) do(method, path, token string, body any) (int, map[string]any) {
	e.t.Helper()
	var buf bytes.Buffer
	if body != nil {
		json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, &buf)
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

// pull pages from cursor to the end and returns every change and the last
// cursor. A waiting page (the feed is catching up) is asked again.
func (e *e2e) pull(tok, cursor string) ([]map[string]any, string) {
	e.t.Helper()
	var all []map[string]any
	for i := 0; i < 400; i++ {
		code, body := e.do("GET", "/sync/pull?limit=2&cursor="+cursor, tok, nil)
		if code != 200 {
			e.t.Fatalf("pull: %d %v", code, body)
		}
		for _, c := range body["changes"].([]any) {
			all = append(all, c.(map[string]any))
		}
		cursor = body["cursor"].(string)
		if body["more"] != true {
			return all, cursor
		}
		if len(body["changes"].([]any)) == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	e.t.Fatal("pull never ended")
	return nil, ""
}

// waitChange pulls from cursor until a change satisfies want, and returns
// it with the cursor after it.
func (e *e2e) waitChange(tok, cursor string, want func(map[string]any) bool) (map[string]any, string) {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		got, next := e.pull(tok, cursor)
		for _, c := range got {
			if want(c) {
				return c, next
			}
		}
		cursor = next
		time.Sleep(100 * time.Millisecond)
	}
	e.t.Fatal("the change never reached the device")
	return nil, ""
}

func keyOf(c map[string]any) string {
	k, _ := c["key"].(map[string]any)
	s, _ := k["id"].(string)
	return s
}

func TestE2EAuth(t *testing.T) {
	e := newE2E(t)
	if code, _ := e.do("GET", "/sync/check", "", nil); code != 401 {
		t.Errorf("no token: %d", code)
	}
	if code, _ := e.do("GET", "/sync/check", e.token("tenant_id:42"), nil); code != 200 {
		t.Errorf("good token: %d", code)
	}
}

func TestE2EBootstrapThenIncremental(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42")

	// The first sync: site A and its room, never tenant 43's site.
	var all []map[string]any
	var cursor string
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		all, cursor = e.pull(tok, "")
		if len(all) >= 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	seen := map[string]map[string]any{}
	for _, c := range all {
		seen[c["table"].(string)+"/"+keyOf(c)] = c
	}
	if len(seen) != 2 || seen["sites/"+idA] == nil || seen["rooms/"+idC] == nil {
		t.Fatalf("bootstrap = %v", all)
	}
	site := seen["sites/"+idA]
	row := site["row"].(map[string]any)
	if site["op"] != "upsert" || row["name"] != "Main" || row["qty"] != json.Number("1.50") || site["version"] == nil {
		t.Errorf("site = %v", site)
	}
	if _, body := e.do("GET", "/sync/check?cursor="+cursor, tok, nil); body["hasChanges"] != false {
		t.Errorf("check on a quiet database = %v", body)
	}

	// Changes made in the database reach the device through the feed: an
	// update, a new child row, and a delete.
	exec(t, e.admin, "UPDATE dbo.sites SET name = N'Renamed' WHERE id = '"+idA+"'")
	c, cursor := e.waitChange(tok, cursor, func(c map[string]any) bool {
		return c["table"] == "sites" && keyOf(c) == idA && c["op"] == "upsert"
	})
	if c["row"].(map[string]any)["name"] != "Renamed" {
		t.Errorf("update = %v", c)
	}
	exec(t, e.admin, fmt.Sprintf("INSERT INTO dbo.rooms (id, site_id, label) VALUES ('%s', '%s', 'room-2')", idD, idA))
	c, cursor = e.waitChange(tok, cursor, func(c map[string]any) bool { return c["table"] == "rooms" && keyOf(c) == idD })
	if c["op"] != "upsert" || c["row"].(map[string]any)["label"] != "room-2" {
		t.Errorf("new child = %v", c)
	}
	exec(t, e.admin, "DELETE FROM dbo.rooms WHERE id = '"+idD+"'")
	c, cursor = e.waitChange(tok, cursor, func(c map[string]any) bool { return c["table"] == "rooms" && keyOf(c) == idD && c["op"] == "delete" })

	// A site moved to another tenant is taken back from this device, and its
	// room with it.
	exec(t, e.admin, "UPDATE dbo.sites SET tenant_id = 43 WHERE id = '"+idA+"'")
	e.waitChange(tok, cursor, func(c map[string]any) bool { return c["table"] == "sites" && keyOf(c) == idA && c["op"] == "delete" })
}

func TestE2EPushRoundTrip(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42")
	_, cursor := e.waitChange(tok, "", func(c map[string]any) bool { return c["table"] == "rooms" && keyOf(c) == idC })

	push := func(changes ...any) []any {
		t.Helper()
		code, body := e.do("POST", "/sync/push", tok, map[string]any{"cursor": cursor, "changes": changes})
		if code != 200 {
			t.Fatalf("push: %d %v", code, body)
		}
		return body["results"].([]any)
	}

	// An edit applies, lands in the database, and returns through the feed
	// with the version the push answered.
	r := push(map[string]any{"table": "sites", "key": map[string]any{"id": idA}, "values": map[string]any{"name": "Pushed", "qty": json.Number("2.25")}})[0].(map[string]any)
	if r["status"] != "applied" {
		t.Fatalf("push = %v", r)
	}
	if got := e.scalar("SELECT name FROM dbo.sites WHERE id = '" + idA + "'"); got != "Pushed" {
		t.Errorf("name in the database = %v", got)
	}
	echo, _ := e.waitChange(tok, cursor, func(c map[string]any) bool {
		return c["table"] == "sites" && keyOf(c) == idA && c["row"].(map[string]any)["name"] == "Pushed"
	})
	if echo["version"] != r["version"] {
		t.Errorf("echo version %v, push answered %v", echo["version"], r["version"])
	}

	// A new row with a key the device minted, a child of it, a row of
	// another tenant (refused), and a duplicate label (refused alone).
	results := push(
		map[string]any{"table": "sites", "key": map[string]any{"id": idD}, "values": map[string]any{"tenant_id": 42, "name": "Minted"}},
		map[string]any{"table": "rooms", "key": map[string]any{"id": idB}, "values": map[string]any{"site_id": idD, "label": "fresh"}},
		map[string]any{"table": "sites", "key": map[string]any{"id": "4f8fad5b-d9cb-469f-a165-70867728950e"}, "values": map[string]any{"tenant_id": 43, "name": "Not mine"}},
		map[string]any{"table": "rooms", "key": map[string]any{"id": "5f8fad5b-d9cb-469f-a165-70867728950e"}, "values": map[string]any{"site_id": idD, "label": "room-1"}},
	)
	status := func(i int) string { return fmt.Sprint(results[i].(map[string]any)["status"]) }
	reason := func(i int) string { return fmt.Sprint(results[i].(map[string]any)["reason"]) }
	if status(0) != "applied" || status(1) != "applied" {
		t.Fatalf("new rows = %v", results)
	}
	if status(2) != "rejected" || reason(2) != "scope" {
		t.Errorf("another tenant's row = %v", results[2])
	}
	if status(3) != "rejected" || reason(3) != "constraint" || strings.Contains(fmt.Sprint(results[3]), "room-1") {
		t.Errorf("duplicate label = %v", results[3])
	}
	if got := e.scalar("SELECT COUNT(*) FROM dbo.rooms WHERE label = 'fresh'"); got.(int64) != 1 {
		t.Errorf("the child row is missing")
	}
	if got := e.scalar("SELECT COUNT(*) FROM dbo.sites WHERE id = '4f8fad5b-d9cb-469f-a165-70867728950e'"); got.(int64) != 0 {
		t.Errorf("a row of another tenant was written")
	}
}
