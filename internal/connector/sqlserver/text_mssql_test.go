package sqlserver

// Text outside ASCII in char, varchar and text columns, against a real SQL
// Server (design 7.3): pushed values are stored as sent in every code
// page, a character a code page cannot hold is refused for its row, values
// read from any code page arrive as the right Go strings, and keys with
// such text are found by push, pull, the feed, the rebuild's existence
// probe and the key paging of the poll and the rebuild scan. These tests
// need SINCE_TEST_MSSQL and skip without it.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/connector"
)

const textConfig = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "push": { "lockTimeoutSeconds": 1 },
  "changes": { "batchRows": 7, "probeRows": 7 },
  "tables": {
    "vals": { "scopes": { "id": true }, "conflictResolution": "client" },
    "kv":   { "scopes": { "k": true }, "conflictResolution": "client" },
    "kn":   { "scopes": { "k": true }, "conflictResolution": "client" },
    "kc":   { "scopes": false }
  }
}`

var textDDL = []string{
	`CREATE TABLE dbo.vals (id int NOT NULL PRIMARY KEY,
		l varchar(40) COLLATE Latin1_General_CI_AS NULL,
		s varchar(40) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
		c varchar(40) COLLATE Cyrillic_General_CI_AS NULL,
		j varchar(40) COLLATE Japanese_CI_AS NULL,
		u varchar(40) COLLATE Latin1_General_100_CI_AS_SC_UTF8 NULL,
		ch char(12) COLLATE Latin1_General_CI_AS NULL,
		tx text COLLATE Cyrillic_General_CI_AS NULL,
		n nvarchar(40) NULL)`,
	`CREATE TABLE dbo.kv (k varchar(20) COLLATE Latin1_General_CS_AS NOT NULL PRIMARY KEY, v varchar(20) COLLATE Latin1_General_CS_AS NULL)`,
	`CREATE TABLE dbo.kn (k nvarchar(20) COLLATE Latin1_General_CS_AS NOT NULL PRIMARY KEY, v nvarchar(20) NULL)`,
	`CREATE TABLE dbo.kc (k char(6) COLLATE Latin1_General_CS_AS NOT NULL PRIMARY KEY, v int NULL)`,
}

// nlit is s as an N” literal.
func nlit(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// storedText reads a column back through nvarchar, so the driver's own
// decoding of code pages is not what the test relies on.
func (x *connFixture) storedText(table, col, where string) any {
	x.t.Helper()
	return x.scalar("SELECT CAST(" + col + " AS nvarchar(max)) FROM dbo." + table + " WHERE " + where)
}

var textValues = map[string]string{
	"l": "café ñ Ünïcode €", "s": "crème brûlée ß œ", "c": "Жук ёж Щука", "j": "日本語 ｶﾀｶﾅ ひらがな",
	"u": "😀 café Жук 日本", "ch": "naïve", "tx": "Пример текста", "n": "ʘ‿ʘ ā 😀",
}

// A pushed text is stored as sent in every code page, and the row push
// reads back is the row as stored.
func TestTextPushStoresEveryCodePage(t *testing.T) {
	x := newConnFixtureCfg(t, textConfig, textDDL...)
	ctx := context.Background()
	values := map[string]any{"id": int64(1)}
	for k, v := range textValues {
		values[k] = v
	}
	b := x.batch()
	res, err := b.Apply(ctx, []connector.Write{{Table: "vals", Key: "1", Insert: true, Values: values}})
	if err != nil || res[0].Err != nil {
		t.Fatalf("insert = %+v %v", res, err)
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for col, want := range textValues {
		if col == "ch" {
			want += strings.Repeat(" ", 12-len([]rune(want)))
		}
		if got := x.storedText("vals", col, "id = 1"); got != want {
			t.Errorf("column %s stored %q, want %q", col, got, want)
		}
		if got := res[0].Row.Values[col]; got != want {
			t.Errorf("column %s read back as %q, want %q", col, got, want)
		}
	}
}

// A character the column's code page cannot hold, which SQL Server would
// store as '?' or a look-alike, refuses that change with the column named;
// the push's other changes stand.
func TestTextPushRefusesWhatTheCodePageCannotHold(t *testing.T) {
	x := newConnFixtureCfg(t, textConfig, textDDL...)
	ctx := context.Background()
	exec(t, x.admin, "INSERT INTO dbo.vals (id, l, c) VALUES (1, N'old', N'старый'), (2, N'two', NULL)")
	b := x.batch()
	res, err := b.Apply(ctx, []connector.Write{
		{Table: "vals", Key: "1", Values: map[string]any{"l": "Жук"}},             // Cyrillic in CP1252: '?'
		{Table: "vals", Key: "1", Values: map[string]any{"l": "ā"}},               // best fit in CP1252: 'a'
		{Table: "vals", Key: "1", Values: map[string]any{"c": "Ёлка", "n": "ok"}}, // fits CP1251
		{Table: "vals", Key: "2", Values: map[string]any{"j": "日本 é"}},            // é is not in CP932
		{Table: "vals", Key: "2", Values: map[string]any{"ch": "naïve!"}},
		{Table: "vals", Key: "3", Insert: true, Values: map[string]any{"id": int64(3), "u": "😀", "tx": "ü"}}, // ü is not in CP1251
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 1, 3, 5} {
		var ce *connector.ConstraintError
		if !errors.As(res[i].Err, &ce) || ce.Constraint != "22P02" || !strings.Contains(ce.Detail, "code page") {
			t.Errorf("write %d = %+v, want a refusal naming the code page", i, res[i].Err)
		}
	}
	var ce *connector.ConstraintError
	if errors.As(res[0].Err, &ce) && (!strings.Contains(ce.Detail, "column l") || strings.Contains(ce.Detail, "Жук")) {
		t.Errorf("the refusal must name the column and not quote the value: %s", ce.Detail)
	}
	if errors.As(res[5].Err, &ce) && !strings.Contains(ce.Detail, "column tx") {
		t.Errorf("the refusal names %s, want column tx", ce.Detail)
	}
	for _, i := range []int{2, 4} {
		if res[i].Err != nil {
			t.Errorf("write %d = %v", i, res[i].Err)
		}
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := x.storedText("vals", "l", "id = 1"); got != "old" {
		t.Errorf("l = %q: a refused change was stored", got)
	}
	if got := x.storedText("vals", "c", "id = 1"); got != "Ёлка" {
		t.Errorf("c = %q", got)
	}
	if got := x.scalar("SELECT COUNT(*) FROM dbo.vals WHERE id = 3"); got.(int64) != 0 {
		t.Error("a refused insert stands")
	}
	if got := x.storedText("vals", "ch", "id = 2"); got != "naïve!      " {
		t.Errorf("ch = %q", got)
	}
}

// Values in varchar columns of a Latin, a Cyrillic, a Japanese and a UTF-8
// collation, and in char and text columns, arrive as the right Go strings:
// the driver decodes by the column's collation.
func TestTextReadsEveryCodePage(t *testing.T) {
	x := newConnFixtureCfg(t, textConfig, textDDL...)
	var cols, lits []string
	for k, v := range textValues {
		cols, lits = append(cols, k), append(lits, nlit(v))
	}
	exec(t, x.admin, "INSERT INTO dbo.vals (id, "+strings.Join(cols, ", ")+") VALUES (1, "+strings.Join(lits, ", ")+")")
	rows, err := x.c.Fetch(context.Background(), "vals", []string{"1"})
	if err != nil || len(rows) != 1 {
		t.Fatalf("Fetch = %+v %v", rows, err)
	}
	for col, want := range textValues {
		if col == "ch" {
			want += strings.Repeat(" ", 12-len([]rune(want)))
		}
		if got := rows[0].Values[col]; got != want {
			t.Errorf("column %s read as %q, want %q", col, got, want)
		}
	}
}

// textFeed is a feed on the connector, with the store holding the lease.
func (x *connFixture) textFeed() *feedFixture {
	x.t.Helper()
	fr, err := x.c.Feed(nil, quietLog())
	if err != nil {
		x.t.Fatal(err)
	}
	f := fr.(*Feed)
	store := x.c.ChangeStore(x.cfg.Changes.Lease()).(*Store)
	f.WriteChanges(store, "w")
	return &feedFixture{t: x.t, name: x.name, admin: x.admin, store: store, f: f, cfg: x.cfg}
}

// Keys with text outside ASCII, in varchar, nvarchar and char(n) key
// columns: push finds and writes them and pull fetches them. A key the
// code page cannot hold names no row, even where SQL Server's conversion
// would turn it into the key of another row.
func TestTextKeysInPushAndPull(t *testing.T) {
	x := newConnFixtureCfg(t, textConfig, textDDL...)
	ctx := context.Background()
	exec(t, x.admin,
		"INSERT INTO dbo.kv VALUES (N'???', N'q'), (N'a', N'plain a'), (N'naïve', N'n')",
		"INSERT INTO dbo.kn VALUES (N'Жук', N'beetle')",
		"INSERT INTO dbo.kc VALUES (N'café', 1), (N'x', 2)")

	// Push: insert, find under lock, update and read back.
	b := x.batch()
	res, err := b.Apply(ctx, []connector.Write{
		{Table: "kv", Key: "café", Insert: true, Values: map[string]any{"k": "café", "v": "crème"}},
		{Table: "kn", Key: "日本", Insert: true, Values: map[string]any{"k": "日本", "v": "😀"}},
	})
	if err != nil || res[0].Err != nil || res[1].Err != nil || res[0].Row.Key != "café" || res[1].Row.Key != "日本" {
		t.Fatalf("insert = %+v %v", res, err)
	}
	locked, err := b.Lock(ctx, "kv", []string{"café", "naïve", "Жук", "ā"})
	if err != nil || len(locked) != 2 || locked["café"].Values["v"] != "crème" || locked["naïve"].Values["v"] != "n" {
		t.Fatalf("Lock = %+v %v", locked, err)
	}
	res, err = b.Apply(ctx, []connector.Write{{Table: "kv", Key: "naïve", Values: map[string]any{"v": "ü"}}})
	if err != nil || res[0].Err != nil || res[0].Row.Values["v"] != "ü" {
		t.Fatalf("update = %+v %v", res, err)
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := x.storedText("kv", "k", "v = N'crème'"); got != "café" {
		t.Errorf("key stored as %q", got)
	}

	// Pull: every key is found by its text; "Жук" would be "???" in CP1252
	// and "ā" would be "a", but neither names a row.
	rows, err := x.c.Fetch(ctx, "kv", []string{"café", "naïve", "Жук", "ā", "CAFÉ"})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	slices.Sort(keys)
	if strings.Join(keys, "|") != "café|naïve" {
		t.Errorf("Fetch kv = %q", keys)
	}
	if rows, err := x.c.Fetch(ctx, "kn", []string{"Жук", "日本"}); err != nil || len(rows) != 2 {
		t.Errorf("Fetch kn = %+v %v", rows, err)
	}
	// A char(6) key's text is the stored value, padding included (design
	// 7.1); the text without the padding finds the row too, as SQL
	// Server's = ignores trailing spaces, and the row comes back under its
	// padded key.
	rows, err = x.c.Fetch(ctx, "kc", []string{"café  ", "x"})
	if err != nil || len(rows) != 2 || rows[0].Key != "café  " || rows[1].Key != "x     " {
		t.Errorf("Fetch kc = %+v %v", rows, err)
	}

}

// The feed polls keys outside ASCII with their key text, and a rebuild's
// existence probe keeps every live one: a key it cannot find would be
// marked deleted while its row is still there.
func TestTextKeysInTheFeedAndTheRebuild(t *testing.T) {
	x := newConnFixtureCfg(t, textConfig, textDDL...)
	ctx := context.Background()
	exec(t, x.admin,
		"INSERT INTO dbo.kv VALUES (N'???', N'q'), (N'a', N'plain a'), (N'naïve', N'n'), (N'café', N'crème')",
		"INSERT INTO dbo.kn VALUES (N'Жук', N'beetle'), (N'日本', N'😀')",
		"INSERT INTO dbo.kc VALUES (N'café', 1), (N'x', 2)")
	// The first start rebuilds, a poll reads new changes, and a second
	// rebuild's existence probe keeps every live key.
	ff := x.textFeed()
	ff.begin()
	exec(t, x.admin, "UPDATE dbo.kv SET v = N'é' WHERE k = N'café'", "INSERT INTO dbo.kc VALUES (N'ñ', 3)")
	ff.poll()
	want := map[string][]string{"kv": {"???", "a", "café", "naïve"}, "kn": {"Жук", "日本"}, "kc": {"café  ", "x     ", "ñ     "}}
	check := func(when string) {
		t.Helper()
		for table, ks := range want {
			for _, k := range ks {
				if _, ok := ff.entry(table, k); !ok {
					t.Errorf("%s: no live entry for %s %q", when, table, k)
				}
			}
		}
	}
	check("after a poll")
	if _, err := ff.f.runRebuild(ctx, "a test rebuild"); err != nil {
		t.Fatal(err)
	}
	check("after a second rebuild")

	src := ff.f.src.(*sqlSource)
	got, err := src.exists(ctx, "kv", []string{"café", "naïve", "Жук", "ā", "cafe"})
	if err != nil || len(got) != 2 || !got["café"] || !got["naïve"] {
		t.Errorf("exists kv = %v %v", got, err)
	}
	got, err = src.exists(ctx, "kc", []string{"café  ", "ñ     "})
	if err != nil || len(got) != 2 {
		t.Errorf("exists kc = %v %v", got, err)
	}
}

// pagingKeys are n distinct keys mixing ASCII, accented letters (all in
// CP1252), upper and lower case, punctuation and digits, none ending in a
// space. Each holds its own number, so no two are equal in any collation.
func pagingKeys(n int) []string {
	parts := []string{"a", "A", "é", "É", "z", "Z", "ñ", "Ñ", "ü", "ß", "œ", "Œ", "-", "_", ".", "!", "~", "'", "¡", "¿",
		"0", "9", "ø", "Å", "æ", "€", "b c", "x-y", "Ça", "ça"}
	out := make([]string, n)
	for i := range out {
		p, q := parts[i%len(parts)], parts[(i/len(parts))%len(parts)]
		switch i % 3 {
		case 0:
			out[i] = p + strconv.Itoa(i) + q
		case 1:
			out[i] = strconv.Itoa(i) + p
		default:
			out[i] = q + p + strconv.Itoa(i)
		}
	}
	return out
}

// Key paging visits every key exactly once, in the poll's change list and
// in the rebuild's scan, at page sizes 1 and 7, for varchar, nvarchar and
// char(n) keys under a case-insensitive and a binary collation: the
// resume predicate compares in the column's collation, as the ORDER BY
// does.
func TestTextKeyPagingVisitsEveryKeyOnce(t *testing.T) {
	type tc struct{ name, typ, coll string }
	var cases []tc
	for _, typ := range []string{"varchar(30)", "nvarchar(30)", "char(30)"} {
		for _, coll := range []string{"SQL_Latin1_General_CP1_CI_AS", "Latin1_General_BIN2"} {
			cases = append(cases, tc{fmt.Sprintf("p%d", len(cases)), typ, coll})
		}
	}
	var ddl, tables []string
	for _, c := range cases {
		ddl = append(ddl, fmt.Sprintf("CREATE TABLE dbo.%s (k %s COLLATE %s NOT NULL PRIMARY KEY, v int NULL)", c.name, c.typ, c.coll))
		tables = append(tables, fmt.Sprintf(`"%s": { "scopes": false }`, c.name))
	}
	conf := `{ "mode": "pull", "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
	  "tables": { ` + strings.Join(tables, ", ") + ` } }`
	x := newConnFixtureCfg(t, conf, ddl...)
	ctx := context.Background()
	var from int64
	if err := x.admin.QueryRow("SELECT CHANGE_TRACKING_CURRENT_VERSION()").Scan(&from); err != nil {
		t.Fatal(err)
	}
	keys := pagingKeys(300)
	for _, c := range cases {
		var lits []string
		for i, k := range keys {
			lits = append(lits, "("+nlit(k)+", "+strconv.Itoa(i)+")")
		}
		exec(t, x.admin, "INSERT INTO dbo."+c.name+" VALUES "+strings.Join(lits, ", "))
	}
	ff := x.textFeed()
	src := ff.f.src.(*sqlSource)

	for _, c := range cases {
		want := map[string]bool{}
		for _, k := range keys {
			if strings.HasPrefix(c.typ, "char") {
				k += strings.Repeat(" ", 30-len([]rune(k)))
			}
			want[k] = true
		}
		for _, limit := range []int{1, 7} {
			walk := func(what string, page func(after *string) ([]string, error)) {
				t.Helper()
				seen := map[string]int{}
				var after *string
				for steps := 0; ; steps++ {
					if steps > 2*len(keys)+2 {
						t.Errorf("%s %s %s limit %d: the walk does not end", c.typ, c.coll, what, limit)
						return
					}
					got, err := page(after)
					if err != nil {
						t.Fatalf("%s %s %s: %v", c.typ, c.coll, what, err)
					}
					for _, k := range got {
						seen[k]++
					}
					if len(got) < limit {
						break
					}
					last := got[len(got)-1]
					after = &last
				}
				for k := range want {
					if seen[k] != 1 {
						t.Errorf("%s %s %s limit %d: key %q visited %d times", c.typ, c.coll, what, limit, k, seen[k])
					}
				}
				if len(seen) != len(want) {
					t.Errorf("%s %s %s limit %d: %d keys visited, want %d", c.typ, c.coll, what, limit, len(seen), len(want))
				}
			}
			walk("scan", func(after *string) ([]string, error) {
				rows, err := src.scan(ctx, c.name, after, limit)
				var out []string
				for _, r := range rows {
					out = append(out, r.Key)
				}
				return out, err
			})
			walk("change list", func(after *string) ([]string, error) {
				snap, err := src.snapshot(ctx)
				if err != nil {
					return nil, err
				}
				defer snap.rollback()
				rows, err := snap.changes(ctx, c.name, from, after, limit)
				var out []string
				for _, r := range rows {
					out = append(out, r.key)
				}
				return out, err
			})
		}
	}
}
