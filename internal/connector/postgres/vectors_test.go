package postgres

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/lib/pq"

	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/version"
)

// vectorCase is one value of the spec's type table: the column it goes
// in and the SQL that produces it.
type vectorCase struct {
	label, col, literal string
}

// vectorSchema has a column per type of the table in spec-version.md.
// Each case fills one column of its own row and leaves the others NULL.
const vectorSchema = `
CREATE TYPE wp4_mood AS ENUM ('sad', 'happy');
CREATE DOMAIN wp4_posint AS integer CHECK (VALUE > 0);
CREATE TABLE vectors (
  id integer PRIMARY KEY, tenant text NOT NULL DEFAULT 't',
  c_smallint smallint, c_integer integer, c_bigint bigint, c_numeric numeric,
  c_real real, c_float8 double precision, c_money money, c_bool boolean,
  c_text text, c_varchar varchar(20), c_char char(3), c_uuid uuid, c_bytea bytea,
  c_date date, c_ts timestamp, c_tstz timestamptz, c_time time, c_timetz timetz,
  c_interval interval, c_json json, c_jsonb jsonb, c_text_arr text[], c_enum wp4_mood,
  c_inet inet, c_domain wp4_posint, c_oid oid
);
ALTER TABLE vectors REPLICA IDENTITY FULL;
CREATE PUBLICATION wp4_pub FOR TABLE vectors;
`

var vectorCases = []vectorCase{
	{"smallint", "c_smallint", "-32768"},
	{"integer", "c_integer", "42"},
	{"bigint", "c_bigint", "9223372036854775807"},
	{"numeric", "c_numeric", "1"},
	{"numeric", "c_numeric", "1.0"},
	{"numeric", "c_numeric", "1.50"},
	{"numeric (40 digits)", "c_numeric", "1234567890123456789012345678901234567890"},
	{"numeric", "c_numeric", "-0.000123"},
	{"numeric NaN", "c_numeric", "'NaN'"},
	{"numeric Infinity", "c_numeric", "'Infinity'"},
	{"numeric -Infinity", "c_numeric", "'-Infinity'"},
	{"real", "c_real", "0.1"},
	{"real", "c_real", "(1.0/3)"},
	{"real -0", "c_real", "'-0'"},
	{"double precision -0", "c_float8", "'-0'"},
	{"double precision", "c_float8", "0.1"},
	{"double precision", "c_float8", "0.1234567890123456789"},
	{"double precision", "c_float8", "100"},
	{"double precision 1e15", "c_float8", "1e15"},
	{"double precision NaN", "c_float8", "'NaN'"},
	{"double precision Infinity", "c_float8", "'Infinity'"},
	{"double precision -Infinity", "c_float8", "'-Infinity'"},
	{"money", "c_money", "1234.56"},
	{"boolean", "c_bool", "true"},
	{"boolean", "c_bool", "false"},
	{"text (empty)", "c_text", "''"},
	{"text NULL", "c_text", "NULL"},
	{"text", "c_text", "'héllo'"},
	{"text (1 MB)", "c_text", "repeat('x', 1048576)"},
	{"varchar(20)", "c_varchar", "'Ana'"},
	{"char(3)", "c_char", "'ab'"},
	{"uuid", "c_uuid", "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"},
	{"bytea", "c_bytea", `'\x00de5c'`},
	{"date", "c_date", "'2026-10-20'"},
	{"date (before 1970)", "c_date", "'1969-07-20'"},
	{"timestamp", "c_ts", "'2026-10-17 10:00:00.123456'"},
	{"timestamp (before 1970)", "c_ts", "'1969-12-31 23:59:59.999999'"},
	{"timestamptz", "c_tstz", "'2026-10-17 15:30:00.123456+05:30'"},
	{"timestamptz (before 1970)", "c_tstz", "'1965-03-01 00:00:00.000001+00'"},
	{"time", "c_time", "'10:30:00.5'"},
	{"timetz", "c_timetz", "'10:30:00+05:30'"},
	{"interval", "c_interval", "'1 day 02:03:04.5'"},
	{"json", "c_json", `'{"b": 1, "a": [1.50, 2]}'`},
	{"jsonb", "c_jsonb", `'{"b": {"y": 12345678901234567890, "x": 0.10}, "a": null}'`},
	{"jsonb (keys reordered)", "c_jsonb", `'{"a": null, "b": {"x": 0.1, "y": 12345678901234567890}}'`},
	{"text[]", "c_text_arr", `ARRAY['a', 'b c', 'd"e']`},
	{"enum", "c_enum", "'happy'"},
	{"inet", "c_inet", "'10.0.0.1'"},
	{"domain over integer", "c_domain", "5"},
}

// chaosCases are values beyond the spec's table that the beta found
// pushes rewriting or refusing: they take every path the vectors take and
// the push round trip.
var chaosCases = []vectorCase{
	{"oid", "c_oid", "16384"},
	{"numeric 1e15", "c_numeric", "1e15"},
	{"real 1e15", "c_real", "1e15"},
	{"double precision 4949593300000000", "c_float8", "4949593300000000"},
	{"double precision 2^53", "c_float8", "9007199254740992"},
	{"bigint 2^53", "c_bigint", "9007199254740992"},
	{"real NaN", "c_real", "'NaN'"},
	{"real Infinity", "c_real", "'Infinity'"},
	{"real -Infinity", "c_real", "'-Infinity'"},
	{"real -2.30691e+08 (integral, printed with more digits)", "c_real", "'-2.30691e+08'"},
	{"money negative", "c_money", "-0.5"},
	{"date BC", "c_date", "'0044-03-15 BC'"},
	{"date year 10000", "c_date", "'10000-01-01'"},
	{"date infinity", "c_date", "'infinity'"},
	{"date -infinity", "c_date", "'-infinity'"},
	{"timestamp infinity", "c_ts", "'infinity'"},
	{"timestamp BC", "c_ts", "'0044-03-15 10:00:00 BC'"},
	{"timestamp year 10000", "c_ts", "'10000-01-01 00:00:00'"},
	{"timestamptz infinity", "c_tstz", "'infinity'"},
	{"timestamptz -infinity", "c_tstz", "'-infinity'"},
	{"timestamptz BC", "c_tstz", "'0044-03-15 10:00:00+00 BC'"},
	{"timestamptz year 10000", "c_tstz", "'10000-01-01 00:00:00+00'"},
	{"jsonb null", "c_jsonb", "'null'"},
	{"jsonb string", "c_jsonb", `'"x"'`},
}

// allCases is the vectors, then the chaos cases.
func allCases() []vectorCase { return append(append([]vectorCase(nil), vectorCases...), chaosCases...) }

// randomReals are n random real values, integral and fractional, for the
// round trip: the beta found an integral real that a push rewrote. The
// seed is logged so a failure can be repeated.
func randomReals(t *testing.T, n int) []vectorCase {
	seed := rand.Int63()
	t.Logf("random reals: seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	out := make([]vectorCase, n)
	for i := range out {
		var f float64
		switch i % 4 {
		case 0, 1:
			// Integers between 2^24 and 2^28 round to a float32, and
			// about one in eight lands where Postgres prints more digits
			// than the shortest text Go would choose (the beta's
			// -2.30691e+08 prints as -2.3069101e+08).
			f = float64(1<<24 + rng.Int63n(1<<28-1<<24))
			if i%2 == 1 {
				f = -f
			}
		case 2:
			f = rng.NormFloat64() * math.Pow(10, float64(rng.Intn(16)-8))
		default:
			if i%8 == 3 {
				f = float64(rng.Int63n(1<<24) - 1<<23)
			} else {
				f = rng.NormFloat64() * math.Pow(10, float64(rng.Intn(70)-35))
			}
		}
		text := strconv.FormatFloat(f, 'g', -1, 64)
		out[i] = vectorCase{"random real " + text, "c_real", "'" + text + "'::real"}
	}
	return out
}

const vectorsCfg = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "tables": { "vectors": { "scopes": { "tenant": true }, "conflictResolution": "client" } }
}`

// vectorRead is what one path made of one case's row.
type vectorRead struct {
	value   any    // the case column's decoded value
	row     string // the whole row's version
	rawText []byte // the text pgoutput sent, feed path only
}

// TestVectorsAgreeOnEveryPath is the spec's cross-path check. In a
// throwaway database it inserts every case of the type table, then reads
// each row three ways: a SELECT through the reader (pull and rebuild), a
// text-format read on a push connection, and the tuple pgoutput streams
// to a replication connection (the feed). All three must give the same
// version, and they must keep giving it after the database's defaults for
// DateStyle, TimeZone, extra_float_digits, IntervalStyle and bytea_output
// are changed, since every connection pins its own.
//
// Each row is also pulled and pushed back unchanged, as a device sends
// it: every push must come back applied with nothing written, and the
// change stream must carry no change for it, so the feed journals
// nothing and no device receives the row again.
func TestVectorsAgreeOnEveryPath(t *testing.T) {
	base := testDB(t)
	su := superDB(t, base)
	dropStragglers(t, su)
	name := vectorsDBName(os.Getpid())
	if _, err := su.Exec("CREATE DATABASE " + pq.QuoteIdentifier(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dropDatabase(su, name); err != nil {
			t.Errorf("the throwaway database %s is left on the server: %v", name, err)
		}
	})
	d := *base
	d.Name, d.User, d.Password = name, "postgres", "postgres"
	owner, err := sql.Open("postgres", DSN(&d))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if _, err := owner.Exec(vectorSchema); err != nil {
		t.Fatal(err)
	}

	cases := append(allCases(), randomReals(t, 200)...)
	first := readVectors(t, &d, owner, cases, 0)
	pushBackUnchanged(t, &d, owner, cases, 0)

	flipped := []string{"DateStyle = 'SQL, DMY'", "TimeZone = 'Asia/Kolkata'", "extra_float_digits = 0",
		"IntervalStyle = 'sql_standard'", "bytea_output = 'escape'"}
	// A locale whose money text differs from C's, when the server has one.
	for _, loc := range []string{"de_DE.UTF-8", "de_DE.utf8", "fr_FR.UTF-8", "en_GB.UTF-8"} {
		if _, err := su.Exec("SET lc_monetary = " + pq.QuoteLiteral(loc)); err == nil {
			flipped = append(flipped, "lc_monetary = "+pq.QuoteLiteral(loc))
			break
		}
	}
	su.Exec("RESET lc_monetary")
	if len(flipped) == 5 {
		t.Log("no locale other than C on the server: lc_monetary is not flipped")
	}
	for _, set := range flipped {
		if _, err := su.Exec("ALTER DATABASE " + pq.QuoteIdentifier(name) + " SET " + set); err != nil {
			t.Fatal(err)
		}
	}
	// The new defaults are real: a session that does not set its own
	// prints in them.
	plain := (&url.URL{Scheme: "postgres", User: url.UserPassword("postgres", "postgres"),
		Host: fmt.Sprintf("%s:%d", d.Host, d.Port), Path: "/" + name, RawQuery: "sslmode=disable"}).String()
	pc, err := pgconn.Connect(context.Background(), plain)
	if err != nil {
		t.Fatal(err)
	}
	res, err := pc.Exec(context.Background(), `SELECT current_setting('TimeZone'), '2026-10-20'::date::text, 0.1::float8::text`).ReadAll()
	pc.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if row := res[0].Rows[0]; string(row[0]) != "Asia/Kolkata" || string(row[1]) != "20/10/2026" || string(row[2]) != "0.1" {
		t.Fatalf("the flipped defaults did not take: %q", row)
	}

	second := readVectors(t, &d, owner, cases, 1000)
	pushBackUnchanged(t, &d, owner, cases, 1000)

	for i, c := range cases {
		a, b := first[i], second[i]
		if oneColumn(a.value) != oneColumn(b.value) || string(a.rawText) != string(b.rawText) {
			t.Errorf("%s %s: under the flipped defaults the feed sent %q (%s), before %q (%s)",
				c.label, c.literal, short(b.rawText), oneColumn(b.value), short(a.rawText), oneColumn(a.value))
		}
	}

	// Spot checks of the rules the vectors are meant to show.
	byLabel := map[string][]vectorRead{}
	for i, c := range vectorCases {
		byLabel[c.label] = append(byLabel[c.label], first[i])
	}
	if j := byLabel["jsonb"][0]; oneColumn(j.value) != oneColumn(byLabel["jsonb (keys reordered)"][0].value) {
		t.Error("jsonb with its keys reordered must hash the same")
	}
	if oneColumn(byLabel["text (empty)"][0].value) == oneColumn(byLabel["text NULL"][0].value) {
		t.Error("an empty string must not hash as NULL")
	}
	if n := byLabel["numeric"]; oneColumn(n[0].value) != oneColumn(n[1].value) || oneColumn(n[0].value) == oneColumn(n[2].value) {
		t.Error("numeric 1 and 1.0 must hash the same, and 1.50 differently")
	}

	if out := os.Getenv("SINCE_VECTORS_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(vectorTable(first[:len(vectorCases)])), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// readVectors inserts every case under ids offset+1 and up, and reads each
// row back on all three paths, failing the test where they disagree. It
// returns the feed's reading of each case.
func readVectors(t *testing.T, d *config.Database, owner *sql.DB, cases []vectorCase, offset int) []vectorRead {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := testConfig(t, vectorsCfg)
	cat, err := Open(ctx, d, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	info := r.tables["vectors"]
	if got := info.Columns["c_domain"].Base; got != "integer" {
		t.Fatalf("the domain column's base type is %q, want integer", got)
	}

	// The feed: a temporary slot on a replication connection opened as
	// the feed opens it, created before the inserts so it streams them.
	repl, err := pgconn.Connect(ctx, DSN(d)+"&replication=database")
	if err != nil {
		t.Fatal(err)
	}
	defer repl.Close(context.Background())
	if err := checkConnSession(ctx, repl); err != nil {
		t.Fatalf("replication connection: %v", err)
	}
	slot, err := pglogrepl.CreateReplicationSlot(ctx, repl, fmt.Sprintf("since_wp4_%d", rand.Int63()), "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: true, Mode: pglogrepl.LogicalReplication})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, len(cases))
	for i, c := range cases {
		id := offset + i + 1
		keys[i] = fmt.Sprint(id)
		if _, err := owner.Exec(fmt.Sprintf("INSERT INTO vectors (id, %s) VALUES (%d, %s)", pq.QuoteIdentifier(c.col), id, c.literal)); err != nil {
			t.Fatalf("%s: %v", c.label, err)
		}
	}
	feed := streamInserts(t, ctx, repl, slot.SlotName, slot.ConsistentPoint, info, len(cases))

	// Pull and rebuild: the reader's SELECT.
	pulled, err := r.Fetch(ctx, "vectors", keys)
	if err != nil {
		t.Fatal(err)
	}
	pull := map[string]vectorRead{}
	for _, row := range pulled {
		pull[row.Key] = vectorRead{row: row.Version, value: row.Values}
	}

	// Push: the rows a push locks, read in text format on its connection.
	b, err := r.BeginBatch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	locked, err := b.Lock(ctx, "vectors", keys)
	b.Rollback(ctx)
	if err != nil {
		t.Fatal(err)
	}

	out := make([]vectorRead, len(cases))
	for i, c := range cases {
		key := keys[i]
		f, ok := feed[key]
		p, pok := pull[key]
		l, lok := locked[key]
		if !ok || !pok || !lok {
			t.Fatalf("%s: row %s missing (feed %v, pull %v, push %v)", c.label, key, ok, pok, lok)
		}
		pv := p.value.(version.Row)[c.col]
		lv := l.Values[c.col]
		f.value = f.value.(map[string]any)[c.col]
		if f.row != p.row || f.row != l.Version {
			t.Errorf("%s %s: row versions differ: feed %s, pull %s, push %s", c.label, c.literal, f.row, p.row, l.Version)
		}
		if oneColumn(f.value) != oneColumn(pv) || oneColumn(f.value) != oneColumn(lv) {
			t.Errorf("%s %s: values differ: feed %v (%T), pull %v (%T), push %v (%T)", c.label, c.literal, f.value, f.value, pv, pv, lv, lv)
		}
		out[i] = f
	}
	return out
}

// streamInserts reads n inserts of the vectors table from pgoutput on
// repl, starting slot at from, and decodes them as the feed does (with
// tupleValues), by key.
func streamInserts(t *testing.T, ctx context.Context, repl *pgconn.PgConn, slot, from string, info config.TableInfo, n int) map[string]vectorRead {
	t.Helper()
	lsn, err := pglogrepl.ParseLSN(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := pglogrepl.StartReplication(ctx, repl, slot, lsn, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names 'wp4_pub'"},
	}); err != nil {
		t.Fatal(err)
	}
	rels := map[uint32]*pglogrepl.RelationMessage{}
	out := map[string]vectorRead{}
	for len(out) < n {
		raw, err := repl.ReceiveMessage(ctx)
		if err != nil {
			t.Fatalf("after %d of %d inserts: %v", len(out), n, err)
		}
		cd, ok := raw.(*pgproto3.CopyData)
		if !ok || len(cd.Data) == 0 || cd.Data[0] != pglogrepl.XLogDataByteID {
			if er, isErr := raw.(*pgproto3.ErrorResponse); isErr {
				t.Fatalf("replication error: %s", er.Message)
			}
			continue
		}
		xld, err := pglogrepl.ParseXLogData(cd.Data[1:])
		if err != nil {
			t.Fatal(err)
		}
		msg, err := pglogrepl.Parse(xld.WALData)
		if err != nil {
			t.Fatal(err)
		}
		switch m := msg.(type) {
		case *pglogrepl.RelationMessage:
			rels[m.RelationID] = m
		case *pglogrepl.InsertMessage:
			rel := rels[m.RelationID]
			vals, toasted := tupleValues(rel, m.Tuple, info)
			if len(toasted) > 0 {
				t.Fatalf("an insert carries every value, got unchanged TOAST for %v", toasted)
			}
			synced := version.Row{}
			for c := range info.Columns {
				synced[c] = vals[c]
			}
			key := asText(vals["id"])
			// The raw text of the one non-NULL column besides id and tenant.
			var text []byte
			for k, col := range m.Tuple.Columns {
				if name := rel.Columns[k].Name; name != "id" && name != "tenant" && col.DataType == 't' {
					text = col.Data
				}
			}
			out[key] = vectorRead{value: map[string]any(vals), row: version.Of(synced), rawText: text}
		}
	}
	return out
}

// oneColumn is the version of the one-column row {"v": value}.
func oneColumn(v any) string { return version.Of(version.Row{"v": v}) }

func short(b []byte) string {
	if len(b) > 60 {
		return string(b[:60]) + fmt.Sprintf("... (%d bytes)", len(b))
	}
	return string(b)
}

// vectorTable renders the cases as the Markdown table spec-version.md
// carries: the canonical bytes are those of the one-column row
// {"v": value}, grouped as the spec groups them.
func vectorTable(reads []vectorRead) string {
	var sb strings.Builder
	sb.WriteString("| Type | Postgres text | Tag | Canonical bytes of {\"v\": value} (hex) | Version of {\"v\": value} |\n")
	sb.WriteString("| --- | --- | --- | --- | --- |\n")
	for i, c := range vectorCases {
		r := reads[i]
		canon := version.Canonical(version.Row{"v": r.value})
		tag := canon[5]
		val := canon[10:]
		text := "NULL"
		if r.rawText != nil {
			text = "`" + strings.ReplaceAll(string(r.rawText), "|", `\|`) + "`"
		}
		if r.rawText != nil && len(r.rawText) == 0 {
			text = "(empty)"
		}
		groups := []string{hex.EncodeToString(canon[0:4]), hex.EncodeToString(canon[4:5]),
			fmt.Sprintf("%02x", tag), hex.EncodeToString(canon[6:10])}
		switch {
		case len(val) > 64:
			text = fmt.Sprintf("`x` repeated %d times", len(r.rawText))
			groups = append(groups, fmt.Sprintf("78 repeated %d times", len(val)))
		case len(val) > 0:
			groups = append(groups, hex.EncodeToString(val))
		}
		fmt.Fprintf(&sb, "| %s | %s | %d | `%s` | `%s` |\n", c.label, text, tag, strings.Join(groups, " "), oneColumn(r.value))
	}
	return sb.String()
}
