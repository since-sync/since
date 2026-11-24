package clienttest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestScriptedPullCheckPush(t *testing.T) {
	s := NewServer()
	defer s.Close()

	s.Script(PathCheck, CheckAnswer(true, "v2.a"))
	s.Script(PathPull,
		WaitingPage("v2.a", false, 2),
		PageAnswer(Page{Cursor: "v2.b", Changes: []Change{
			Upsert("t", "1", "h:1", Row("id", `"1"`, "n", `1.50`)),
			Upsert("t", "2", "h:2", Row("id", `"2"`)),
			Delete("t", "3"),
		}}),
	)
	s.Script(PathPush, Response{Answer: ApplyAll})

	get := func(path string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, s.URL+path, nil)
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	if r := get(PathCheck + "?cursor=v2.a"); r.StatusCode != 200 || r.Header.Get("Since-Protocol") != "3" {
		t.Fatalf("check: %d %v", r.StatusCode, r.Header)
	}
	r := get(PathPull + "?cursor=v2.a&limit=500")
	if r.Header.Get("Retry-After") != "2" {
		t.Fatalf("waiting page lacks Retry-After: %v", r.Header)
	}
	r = get(PathPull + "?cursor=v2.a&limit=500")
	body, _ := io.ReadAll(r.Body)
	var p Page
	if err := json.Unmarshal(body, &p); err != nil || len(p.Changes) != 3 || p.Cursor != "v2.b" {
		t.Fatalf("page: %v %s", err, body)
	}
	if !bytes.Contains(body, []byte(`1.50`)) {
		t.Fatalf("number text changed: %s", body)
	}

	enc, _ := zstd.NewWriter(nil)
	raw := enc.EncodeAll([]byte(`{"changes":[{"table":"t","key":{"id":"1"},"values":{"id":"1"}}]}`), nil)
	req, _ := http.NewRequest(http.MethodPost, s.URL+PathPush, bytes.NewReader(raw))
	req.Header.Set("Content-Encoding", "zstd")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var pr PushResponse
	if err := json.NewDecoder(resp.Body).Decode(&pr); err != nil || len(pr.Results) != 1 || pr.Results[0].Status != StatusApplied {
		t.Fatalf("push: %v %+v", err, pr)
	}
	if got := s.Requests(PathPush); len(got) != 1 || !bytes.HasPrefix(got[0].Body, []byte(`{"changes"`)) {
		t.Fatalf("push body not recorded decompressed: %+v", got)
	}
	if n := len(s.Exchanges()); n != 4 {
		t.Fatalf("exchanges: %d", n)
	}
	if r := get(PathPull + "?limit=0"); r.StatusCode != 400 {
		t.Fatalf("limit 0: %d", r.StatusCode)
	}
}

func TestSameJSONKeepsNumberText(t *testing.T) {
	ok, _ := SameJSON([]byte(`{"a":1.50,"b":[1,2]}`), []byte(`{ "b":[1,2], "a":1.50 }`))
	if !ok {
		t.Fatal("key order should not matter")
	}
	ok, _ = SameJSON([]byte(`{"a":1.50}`), []byte(`{"a":1.5}`))
	if ok {
		t.Fatal("1.50 must not match 1.5")
	}
	if !SameCodings("zstd, gzip", "gzip,zstd") {
		t.Fatal("codings are a set")
	}
}
