package sqlserver

import (
	"database/sql"
	"net/url"
	"strings"
	"testing"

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
	got, _ = m.keyParams([]string{"b", "café"})
	if len(got) != 2 || got[0][0] != "b" || got[1][0] != "café" {
		// The driver sends an mssql.VarChar as raw UTF-8, which the
		// server reads in the column's code page: a key goes as nvarchar.
		t.Errorf("a varchar key must go as a plain string, got %#v", got)
	}
}

// Every key comparison converts the nvarchar parameter on the server to
// the key column's own type and collation, and to NULL when the column's
// code page cannot hold it.
func TestKeyComparisonsUseTheColumnsCollation(t *testing.T) {
	info := config.TableInfo{PrimaryKey: []string{"a", "b"}, Columns: map[string]config.Column{
		"a": {Type: "varchar(20)", Collation: "Latin1_General_CS_AS"}, "b": {Type: "nvarchar(10)", Collation: "Latin1_General_BIN2"}}}
	m, err := newTableMeta("dbo", "t", config.Table{}, info)
	if err != nil {
		t.Fatal(err)
	}
	a := func(p string) string {
		return "(CASE WHEN CAST(CAST(" + p + " COLLATE Latin1_General_CS_AS AS varchar(20)) AS nvarchar(max)) COLLATE Latin1_General_BIN2 = " + p +
			" COLLATE Latin1_General_BIN2 THEN CAST(" + p + " COLLATE Latin1_General_CS_AS AS varchar(20)) END)"
	}
	b := func(p string) string { return "(" + p + " COLLATE Latin1_General_BIN2)" }
	where, _, err := m.keyWhere("x\x1fy")
	if err != nil || where != "[a] = "+a("@k0")+" AND [b] = "+b("@k1") {
		t.Errorf("keyWhere = %s %v", where, err)
	}
	if q := m.keysQuery(1, ""); !strings.Contains(q, "(t.[a] = "+a("@p0")+" AND t.[b] = "+b("@p1")+")") {
		t.Errorf("keysQuery = %s", q)
	}
	if q := m.afterCondition("ct."); q != "((ct.[a] > "+a("@a0")+") OR (ct.[a] = "+a("@a0")+" AND ct.[b] > "+b("@a1")+"))" {
		t.Errorf("afterCondition = %s", q)
	}
	if q := m.existsQuery(1); !strings.Contains(q, "(VALUES ("+a("@p0")+", "+b("@p1")+"))") {
		t.Errorf("existsQuery = %s", q)
	}
}

func TestColumnParams(t *testing.T) {
	info := config.TableInfo{Columns: map[string]config.Column{
		"id": {Type: "uniqueidentifier"}, "name": {Type: "varchar(20)", Collation: "Cyrillic_General_CI_AS"}, "qty": {Type: "decimal(9,2)"},
		"note": {Type: "nvarchar(20)", Collation: "Latin1_General_CI_AS"},
	}}
	m := &tableMeta{}
	cols, exprs, args, guard, err := m.columnParams(info, map[string]any{"qty": "1.50", "id": "0f8fad5b-d9cb-469f-a165-70867728950e", "name": "x", "note": "y"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cols, ",") != "id,name,note,qty" ||
		strings.Join(exprs, "|") != "CAST(@p0 AS uniqueidentifier)|CAST(@p1 COLLATE Cyrillic_General_CI_AS AS varchar(max))|CAST(@p2 AS nvarchar(max))|CAST(@p3 AS decimal(9,2))" {
		t.Errorf("cols %v exprs %v", cols, exprs)
	}
	if v := args[1].(sql.NamedArg).Value; v != "x" {
		t.Errorf("a varchar column must get a plain string (nvarchar) parameter, got %#v", v)
	}
	want := "IF NOT (CAST(CAST(@p1 COLLATE Cyrillic_General_CI_AS AS varchar(max)) AS nvarchar(max)) COLLATE Latin1_General_BIN2 = @p1 COLLATE Latin1_General_BIN2) THROW 50601, N'1', 1;\n"
	if guard != want {
		t.Errorf("guard = %q, want %q", guard, want)
	}
	if _, _, _, _, err := m.columnParams(info, map[string]any{"nope": 1}); err == nil || !strings.Contains(err.Error(), "does not exist") {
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
