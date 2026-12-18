package mongodb

// End to end over HTTP on MongoDB: the change stream feeds since_changes, a
// device pulls its first sync, pushes an edit and a new document, and
// pulls its own writes back with the versions the push answered.

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/api"
	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/engine"
)

type e2e struct {
	t   *testing.T
	r   *feedRun
	srv *httptest.Server
	key *rsa.PrivateKey
}

func newE2E(t *testing.T) *e2e {
	t.Helper()
	r := newFeedRun(t, "")
	r.start()
	r.settle()
	p := newPullSide(r)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	enc := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "k1", "use": "sig", "n": enc(key.N.Bytes()), "e": enc(big.NewInt(int64(key.E)).Bytes())}}})
	keys, err := auth.ParseJWKS(jwks)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.New("https://auth.example.com", "scope", keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	pusher := engine.NewPusher(r.cfg, p.conn.Tables(), p.conn, p.conn)
	srv := httptest.NewServer(api.New(r.cfg, verifier, p.puller, pusher, quietLog()).Handler())
	t.Cleanup(srv.Close)
	return &e2e{t: t, r: r, srv: srv, key: key}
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
	req.Header.Set("Authorization", "Bearer "+token)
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

// pullAll pulls from cursor to the end and returns the last row per
// table/key (nil for a delete) with its version, and the final cursor.
func (e *e2e) pullAll(tok, cursor string) (map[string]map[string]any, map[string]string, string) {
	e.t.Helper()
	rows, versions := map[string]map[string]any{}, map[string]string{}
	deadline := time.Now().Add(60 * time.Second)
	for pages := 0; pages < 50 && time.Now().Before(deadline); {
		code, body := e.do("GET", "/sync/pull?limit=2&cursor="+url.QueryEscape(cursor), tok, nil)
		if code != 200 {
			e.t.Fatalf("pull: %d %v", code, body)
		}
		// A waiting page: nothing, the same cursor, more. The next rows
		// depend on a change still in flight, and the server asks the
		// device to come back shortly, as a device does.
		if len(body["changes"].([]any)) == 0 && body["cursor"] == cursor && body["more"] == true {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		pages++
		for _, c := range body["changes"].([]any) {
			ch := c.(map[string]any)
			k := ch["table"].(string) + "/" + ch["key"].(map[string]any)["_id"].(string)
			if ch["op"] == "delete" {
				rows[k], versions[k] = nil, ""
				continue
			}
			rows[k], versions[k] = ch["row"].(map[string]any), ch["version"].(string)
		}
		cursor = body["cursor"].(string)
		if body["more"] != true {
			return rows, versions, cursor
		}
	}
	e.t.Fatal("the pull did not end")
	return nil, nil, ""
}

func TestE2EFeedPullPushPullBack(t *testing.T) {
	e := newE2E(t)
	tok := e.token("tenant_id:42", "site_id:7")
	rows, versions, cursor := e.pullAll(tok, "")
	ann := rows["employees/"+uid(1)]
	if ann == nil || ann["first_name"] != "Ann" || versions["employees/"+uid(1)] != e.r.version("employees", oid(1)) {
		t.Fatalf("first sync: %v %v", rows, versions)
	}
	if _, ok := rows["employees/"+uid(2)]; ok {
		t.Error("first sync: a document of another site")
	}

	// The device edits Ann (sending her whole row back, as pulled) and
	// creates a training record under her.
	ann["title"] = "Supervisor"
	newID := oid(500).Hex()
	code, body := e.do("POST", "/sync/push", tok, map[string]any{"changes": []any{
		map[string]any{"table": "employees", "key": map[string]any{"_id": uid(1)}, "values": ann, "version": versions["employees/"+uid(1)]},
		map[string]any{"table": "training_records", "key": map[string]any{"_id": newID},
			"values": map[string]any{"employee_id": uid(1), "course": "First aid", "hours": 4}},
	}})
	if code != 200 {
		t.Fatalf("push: %d %v", code, body)
	}
	results := body["results"].([]any)
	edit, created := results[0].(map[string]any), results[1].(map[string]any)
	if edit["status"] != "applied" || created["status"] != "applied" {
		t.Fatalf("push results: %v", results)
	}
	if got := edit["applied"].([]any); len(got) != 1 || got[0] != "title" {
		t.Errorf("columns written: %v", got)
	}
	// The stored types are kept: tenant_id is still an int32.
	raw, err := e.r.db.Collection("employees").FindOne(t.Context(), bson.D{{Key: "_id", Value: oid(1)}}).Raw()
	if err != nil {
		t.Fatal(err)
	}
	if raw.Lookup("tenant_id").Type != bson.TypeInt32 || raw.Lookup("title").StringValue() != "Supervisor" {
		t.Errorf("stored: %v", raw)
	}

	// The feed carries both back; the device pulls them with the
	// versions the push gave.
	e.r.settle()
	rows, versions, _ = e.pullAll(tok, cursor)
	if rows["employees/"+uid(1)]["title"] != "Supervisor" || versions["employees/"+uid(1)] != edit["version"] {
		t.Errorf("echo of the edit: %v %v, push version %v", rows["employees/"+uid(1)], versions["employees/"+uid(1)], edit["version"])
	}
	if rows["training_records/"+newID]["course"] != "First aid" || versions["training_records/"+newID] != created["version"] {
		t.Errorf("echo of the insert: %v %v, push version %v", rows["training_records/"+newID], versions["training_records/"+newID], created["version"])
	}

	// The same push again changes nothing and answers applied.
	code, body = e.do("POST", "/sync/push", tok, map[string]any{"changes": []any{
		map[string]any{"table": "employees", "key": map[string]any{"_id": uid(1)}, "values": rows["employees/"+uid(1)], "version": versions["employees/"+uid(1)]},
	}})
	if r0 := body["results"].([]any)[0].(map[string]any); code != 200 || r0["status"] != "applied" || r0["applied"] != nil || r0["version"] != edit["version"] {
		t.Errorf("the row sent back unchanged: %d %v", code, r0)
	}

	// Another site's token cannot touch Ann, and learns nothing about her.
	code, body = e.do("POST", "/sync/push", e.token("tenant_id:42", "site_id:8"), map[string]any{"changes": []any{
		map[string]any{"table": "employees", "key": map[string]any{"_id": uid(1)}, "values": map[string]any{"title": "X"}},
	}})
	if r0 := body["results"].([]any)[0].(map[string]any); code != 200 || r0["status"] != "rejected" || r0["reason"] != "scope" || r0["current"] != nil {
		t.Errorf("cross-site push: %d %v", code, r0)
	}
}
