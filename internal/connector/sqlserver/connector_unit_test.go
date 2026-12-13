package sqlserver

import (
	"database/sql"
	"net/url"
	"strings"
	"testing"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/since-sync/since/internal/config"
)

func TestDSN(t *testing.T) {
	d := &config.Database{Type: config.SQLServer, Host: "db.example.com", Port: 1433, Name: "app", User: "since", Password: "p@ss/word", TLS: true,
		Params: map[string]string{"TrustServerCertificate": "true"}}
	u, err := url.Parse(DSN(d, "since app"))
	if err != nil {
		t.Fatal(err)
	}
	pw, _ := u.User.Password()
	q := u.Query()
	if u.Scheme != "sqlserver" || u.Host != "db.example.com:1433" || u.User.Username() != "since" || pw != "p@ss/word" ||
		q.Get("database") != "app" || q.Get("app name") != "since app" || q.Get("encrypt") != "true" || q.Get("TrustServerCertificate") != "true" {
		t.Errorf("DSN = %s", u.Redacted())
	}
	d.TLS = false
	u, _ = url.Parse(DSN(d, "x"))
	if u.Query().Get("encrypt") != "disable" {
		t.Errorf("TLS off: %s", u.Redacted())
	}
	d.Host = "::1"
	if u, _ = url.Parse(DSN(d, "x")); u.Host != "[::1]:1433" {
		t.Errorf("IPv6 host = %s", u.Host)
	}
}

func testMeta(t *testing.T, keyTypes ...string) *tableMeta {
	t.Helper()
	info := config.TableInfo{Columns: map[string]config.Column{"name": {Type: "nvarchar(50)"}}}
	var pk []string
	for i, typ := range keyTypes {
		name := []string{"a", "b", "c"}[i]
		info.Columns[name] = config.Column{Type: typ}
		pk = append(pk, name)
	}
	info.PrimaryKey = pk
	m, err := newTableMeta("dbo", "t", config.Table{}, info)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// Rows are selected by plain comparisons on the key columns, so the engine
// seeks the key and HOLDLOCK locks the range of a key that is not there.
func TestKeysQuery(t *testing.T) {
	m := testMeta(t, "int")
	q := m.keysQuery(3, "UPDLOCK, HOLDLOCK, ROWLOCK")
	for _, want := range []string{"FROM [dbo].[t] AS t WITH (UPDLOCK, HOLDLOCK, ROWLOCK) WHERE t.[a] IN (@p0, @p1, @p2)", "ORDER BY t.[a]"} {
		if !strings.Contains(q, want) {
			t.Errorf("query lacks %q:\n%s", want, q)
		}
	}
	if q := m.keysQuery(1, ""); strings.Contains(q, "WITH (") {
		t.Errorf("a read without a hint has one: %s", q)
	}
	m = testMeta(t, "int", "uniqueidentifier")
	q = m.keysQuery(2, shareHint)
	if !strings.Contains(q, "WHERE (t.[a] = @p0 AND t.[b] = @p1) OR (t.[a] = @p2 AND t.[b] = @p3)") || strings.Contains(q, "JOIN") {
		t.Errorf("composite query:\n%s", q)
	}
}

// Keys are sorted and unique, so two pushes lock in one order; a key that
// is not a key of the table names no row.
func TestKeyParams(t *testing.T) {
	m := testMeta(t, "int")
	got, err := m.keyParams([]string{"10", "9", "10", "abc", "-3", "1.5", "007"})
	if err != nil {
		t.Fatal(err)
	}
	var texts []int64
	for _, p := range got {
		texts = append(texts, p[0].(int64))
	}
	if len(texts) != 3 || texts[0] != -3 || texts[1] != 10 || texts[2] != 9 {
		// Sorted as key text: "-3" < "10" < "9".
		t.Errorf("params = %v", texts)
	}
	m = testMeta(t, "varchar(10)")
	got, _ = m.keyParams([]string{"b", "a"})
	if len(got) != 2 || got[0][0] != mssql.VarChar("a") {
		t.Errorf("a varchar key must go as a varchar parameter, got %#v", got)
	}
}

func TestCastTypeKeepsTheTableInCharge(t *testing.T) {
	for typ, want := range map[string]string{
		"nvarchar(50)": "nvarchar(max)", "varchar(10)": "varchar(max)", "char(3)": "varchar(max)", "nchar(3)": "nvarchar(max)",
		"varbinary(16)": "varbinary(max)", "binary(4)": "varbinary(max)", "int": "int", "decimal(9,2)": "decimal(9,2)",
		"datetime2(7)": "datetime2(7)", "uniqueidentifier": "uniqueidentifier", "xml": "xml",
	} {
		if got := castType(typ); got != want {
			t.Errorf("castType(%s) = %s, want %s", typ, got, want)
		}
	}
}

func TestColumnParams(t *testing.T) {
	info := config.TableInfo{Columns: map[string]config.Column{
		"id": {Type: "uniqueidentifier"}, "name": {Type: "varchar(20)"}, "qty": {Type: "decimal(9,2)"},
	}}
	m := &tableMeta{}
	cols, exprs, args, err := m.columnParams(info, map[string]any{"qty": "1.50", "id": "0f8fad5b-d9cb-469f-a165-70867728950e", "name": "x"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cols, ",") != "id,name,qty" ||
		strings.Join(exprs, "|") != "CAST(@p0 AS uniqueidentifier)|CAST(@p1 AS varchar(max))|CAST(@p2 AS decimal(9,2))" {
		t.Errorf("cols %v exprs %v", cols, exprs)
	}
	if v := args[1].(sql.NamedArg).Value; v != mssql.VarChar("x") {
		t.Errorf("a varchar column must get a varchar parameter, got %#v", v)
	}
	if _, _, _, err := m.columnParams(info, map[string]any{"nope": 1}); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("unknown column: %v", err)
	}
}

func TestKeyWhere(t *testing.T) {
	m := testMeta(t, "int", "uniqueidentifier")
	where, args, err := m.keyWhere("5\x1f0f8fad5b-d9cb-469f-a165-70867728950e")
	if err != nil || where != "[a] = @k0 AND [b] = @k1" || len(args) != 2 {
		t.Errorf("keyWhere = %q %v %v", where, args, err)
	}
	if _, _, err := m.keyWhere("nope"); err == nil {
		t.Error("a key that does not fit must be refused")
	}
}
