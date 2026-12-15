package sqlserver

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// fakeSource is a SQL Server described in memory, so each rule of check-config
// is tested without one.
type fakeSource struct {
	server Server
	tables map[string]TableDef
	since  SinceInfo
}

func (f *fakeSource) Server(context.Context) (Server, error)   { return f.server, nil }
func (f *fakeSource) Since(context.Context) (SinceInfo, error) { return f.since, nil }
func (f *fakeSource) Table(_ context.Context, _, name string) (TableDef, error) {
	if t, ok := f.tables[name]; ok {
		return t, nil
	}
	return TableDef{Name: name}, nil
}

func col(name, typ string) ColumnDef {
	return ColumnDef{Name: name, Type: typ, CanSelect: true, CanInsert: true, CanUpdate: true}
}

// healthyTable is employees(id int PK, tenant_id int, name nvarchar(50),
// updated_at datetime2(3)) with Change Tracking on and every right.
func healthyTable() TableDef {
	return TableDef{
		Name: "employees", Exists: true, Tracked: true,
		Columns:    []ColumnDef{col("id", "int"), col("tenant_id", "int"), col("name", "nvarchar(50)"), col("updated_at", "datetime2(3)")},
		PrimaryKey: []string{"id"}, Indexes: [][]string{{"id"}, {"tenant_id"}},
		ViewChangeTracking: true, ViewDefinition: true,
	}
}

// healthySince is since.since_changes as setup creates it.
func healthySince() SinceInfo {
	s := SinceInfo{Exists: true, Select: true, Insert: true, Update: true, Delete: true, Seeds: append([]string(nil), changes.SQLServerSeedDocs...)}
	for _, w := range wantSinceColumns {
		s.Columns = append(s.Columns, SinceColumn{Name: w.name, Type: w.typ, Length: w.length})
	}
	for _, d := range changes.SQLServerIndexes {
		s.Indexes = append(s.Indexes, SinceIndex{Name: d.Name, Keys: d.Keys, Include: d.Include, Unique: d.Unique, Filtered: d.Filter != ""})
	}
	return s
}

func healthyServer() Server {
	return Server{Version: "16.0.4135.4", Major: 16, Edition: "Developer Edition", EngineEdition: 3, Database: "app", User: "since",
		CompatLevel: 160, SnapshotIsolation: true, ChangeTracking: true, Retention: 48 * time.Hour, RetentionKnown: true, AutoCleanup: true,
		ViewDatabaseState: true}
}

func newFake() *fakeSource {
	return &fakeSource{server: healthyServer(), tables: map[string]TableDef{"employees": healthyTable()}, since: healthySince()}
}

const catalogConfig = `{
  "mode": %q,
  "auth": { "issuer": "https://auth.example.com", "jwks": "secret:0123456789abcdef0123456789abcdef" },
  "defaults": { "scopes": { "tenant_id": true } },
  "tables": { "employees": { "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }%s } }%s
}`

func parse(t *testing.T, mode, table, extra string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(fmt.Sprintf(catalogConfig, mode, table, extra)), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// check loads the fake and runs the shared catalog check, as check-config
// does; it returns the error text and the warnings.
func check(t *testing.T, f *fakeSource, cfg *config.Config, params map[string]string) (string, []config.Warning) {
	t.Helper()
	cat, err := Load(context.Background(), f, cfg, "dbo", params)
	if err != nil {
		t.Fatal(err)
	}
	warnings, err := cfg.ValidateCatalog(cat, cat.IndexStatement)
	if err != nil {
		return err.Error(), warnings
	}
	return "", warnings
}

func wantProblem(t *testing.T, got string, wants ...string) {
	t.Helper()
	if got == "" {
		t.Fatalf("no error; want one with %q", wants)
	}
	for _, w := range wants {
		if !strings.Contains(got, w) {
			t.Errorf("error lacks %q:\n%s", w, got)
		}
	}
}

func warned(ws []config.Warning, sub string) bool {
	for _, w := range ws {
		if strings.Contains(w.String(), sub) {
			return true
		}
	}
	return false
}

func TestCheckHealthy(t *testing.T) {
	if got, _ := check(t, newFake(), parse(t, "pull", "", ""), nil); got != "" {
		t.Errorf("a healthy database failed: %s", got)
	}
	f := newFake()
	d := f.tables["employees"]
	d.Columns[0] = col("id", "uniqueidentifier")
	f.tables["employees"] = d
	if got, _ := check(t, f, parse(t, "pull-push", "", ""), nil); got != "" {
		t.Errorf("a healthy writable database failed: %s", got)
	}
}

func TestCheckServer(t *testing.T) {
	cfg := parse(t, "pull", "", "")
	cases := []struct {
		name  string
		edit  func(*fakeSource)
		wants []string
	}{
		{"SQL Server 2014", func(f *fakeSource) { f.server.Major, f.server.Version = 12, "12.0.6024.0" }, []string{"SQL Server 12.0.6024.0 is older than 2016"}},
		{"compatibility level", func(f *fakeSource) { f.server.CompatLevel = 120 }, []string{"compatibility level is 120", "SET COMPATIBILITY_LEVEL = 130"}},
		{"snapshot isolation off", func(f *fakeSource) { f.server.SnapshotIsolation = false },
			[]string{"snapshot isolation is off", "ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON", "14 bytes per row version"}},
		{"Change Tracking off", func(f *fakeSource) { f.server.ChangeTracking = false }, []string{"Change Tracking is off on the database", "CHANGE_TRACKING = ON"}},
		{"retention shorter than an hour", func(f *fakeSource) { f.server.Retention = 30 * time.Minute },
			[]string{"shorter than one hour", "CHANGE_RETENTION = 2 DAYS", "Raise CHANGE_RETENTION to 7 days"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			c.edit(f)
			got, _ := check(t, f, cfg, nil)
			wantProblem(t, got, c.wants...)
		})
	}
	t.Run("Azure SQL Database is not judged by its version number", func(t *testing.T) {
		f := newFake()
		f.server.EngineEdition, f.server.Major = engineAzureSQLDatabase, 12
		if got, ws := check(t, f, cfg, nil); got != "" {
			t.Errorf("failed: %s", got)
		} else if !warned(ws, "serverless") {
			t.Errorf("no serverless note with the one second poll: %v", ws)
		}
	})
	t.Run("retention shorter than ten polls", func(t *testing.T) {
		f := newFake()
		f.server.Retention = 90 * time.Minute
		c2 := parse(t, "pull", "", `, "feed": { "pollSeconds": 60 }`)
		if got, _ := check(t, f, c2, nil); got != "" {
			t.Errorf("ten polls of 60 s is ten minutes, and 90 minutes is longer: %s", got)
		}
	})
	t.Run("ApplicationIntent=ReadOnly", func(t *testing.T) {
		got, _ := check(t, newFake(), cfg, map[string]string{"ApplicationIntent": "ReadOnly"})
		wantProblem(t, got, "ApplicationIntent=ReadOnly")
	})
}

func TestCheckTable(t *testing.T) {
	cfg := parse(t, "pull", "", "")
	cases := []struct {
		name  string
		edit  func(*TableDef)
		wants []string
	}{
		{"Change Tracking off on the table", func(d *TableDef) { d.Tracked = false },
			[]string{"tables.employees: Change Tracking is not enabled on this table", "ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)", "schema-modify lock"}},
		{"no primary key", func(d *TableDef) { d.PrimaryKey = nil },
			[]string{"tables.employees: table has no primary key", "remove the table from the config"}},
		{"a view", func(d *TableDef) { d.Kind = "view" }, []string{"is a view; Change Tracking cannot follow it"}},
		{"a temporal history table", func(d *TableDef) { d.Kind = "temporal history table" }, []string{"is a temporal history table"}},
		{"an unsupported column", func(d *TableDef) { d.Columns = append(d.Columns, col("area", "geometry")) },
			[]string{"column area is of type geometry", "add it to exclude"}},
		{"a key of no supported type", func(d *TableDef) {
			d.Columns[0] = col("id", "datetime2(7)")
		}, []string{"key column id is of type datetime2, which has no key text"}},
		{"missing SELECT on a column", func(d *TableDef) { d.Columns[2].CanSelect = false },
			[]string{"cannot read column(s) name", "GRANT SELECT ON OBJECT::[dbo].[employees] TO [since_sync]"}},
		{"missing VIEW CHANGE TRACKING", func(d *TableDef) { d.ViewChangeTracking = false },
			[]string{"lacks VIEW CHANGE TRACKING", "GRANT VIEW CHANGE TRACKING ON OBJECT::[dbo].[employees]"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			d := f.tables["employees"]
			c.edit(&d)
			f.tables["employees"] = d
			got, _ := check(t, f, cfg, nil)
			wantProblem(t, got, c.wants...)
		})
	}
	t.Run("no primary key is the only problem for the table", func(t *testing.T) {
		f := newFake()
		d := f.tables["employees"]
		d.PrimaryKey = nil
		d.Tracked = false
		f.tables["employees"] = d
		got, _ := check(t, f, cfg, nil)
		var mine []string
		for _, p := range strings.Split(got, "\n") {
			if strings.Contains(p, "tables.employees") {
				mine = append(mine, p)
			}
		}
		if len(mine) != 1 || !strings.Contains(mine[0], "has no primary key") || !strings.Contains(mine[0], "Add a primary key to the table, or remove the table from the config") {
			t.Fatalf("want one no-primary-key problem with its fix, got %q", mine)
		}
		if strings.Contains(mine[0], "ENABLE CHANGE_TRACKING") {
			t.Errorf("must not advise enabling Change Tracking: %s", mine[0])
		}
	})
	t.Run("an unsupported column that is excluded", func(t *testing.T) {
		f := newFake()
		d := f.tables["employees"]
		d.Columns = append(d.Columns, col("area", "geometry"))
		f.tables["employees"] = d
		if got, _ := check(t, f, parse(t, "pull", `, "exclude": ["area"]`, ""), nil); got != "" {
			t.Errorf("failed: %s", got)
		}
	})
	t.Run("a table that does not exist", func(t *testing.T) {
		f := newFake()
		delete(f.tables, "employees")
		got, _ := check(t, f, cfg, nil)
		wantProblem(t, got, "tables.employees: ", "does not exist in schema dbo")
	})
	t.Run("rowversion and computed columns", func(t *testing.T) {
		f := newFake()
		d := f.tables["employees"]
		d.Columns = append(d.Columns, col("rv", "timestamp"), ColumnDef{Name: "full_name", Type: "nvarchar(100)", Computed: true, CanSelect: true})
		f.tables["employees"] = d
		got, ws := check(t, f, cfg, nil)
		if got != "" {
			t.Fatalf("failed: %s", got)
		}
		if !warned(ws, "rowversion column(s) rv are left out") || !warned(ws, "computed column(s) full_name are synced and read-only") {
			t.Errorf("warnings = %v", ws)
		}
	})
}

// The key rule (design 7.1, the Postgres rule): a table devices write
// needs a single uniqueidentifier key, because devices create rows offline
// and must mint the key themselves; a read-only table may have any single
// column key with a key text; a composite key is refused either way. Each
// refusal is the shared rule's, naming the column, and the connector
// suggests no other key type.
func TestCheckKeyShapes(t *testing.T) {
	push := parse(t, "pull-push", "", "")
	pull := parse(t, "pull", "", "")
	readOnly := parse(t, "pull-push", `, "writable": false`, "")
	rw := func(name, typ, collation string) ColumnDef {
		return ColumnDef{Name: name, Type: typ, Collation: collation, CanSelect: true, CanInsert: true, CanUpdate: true}
	}
	const uuidRule = "Since requires a single-column UUID primary key on every table devices write"
	cases := []struct {
		name     string
		key      []ColumnDef
		writable string // "" when allowed, else what the refusal says
		readable string // "" when allowed read-only, else what the refusal says
	}{
		{"uniqueidentifier", []ColumnDef{rw("id", "uniqueidentifier", "")}, "", ""},
		{"int", []ColumnDef{rw("id", "int", "")}, `primary key "id" is int; ` + uuidRule, ""},
		{"bigint identity", []ColumnDef{{Name: "id", Type: "bigint", Identity: true, CanSelect: true}}, `primary key "id" is bigint; ` + uuidRule, ""},
		{"composite", []ColumnDef{rw("id", "uniqueidentifier", ""), rw("n", "int", "")}, "primary key is composite (id, n)", "primary key is composite (id, n)"},
		{"nvarchar, binary collation", []ColumnDef{rw("id", "nvarchar(20)", "Latin1_General_100_BIN2")}, `primary key "id" is nvarchar(20); ` + uuidRule, ""},
		{"nvarchar, case and accent sensitive", []ColumnDef{rw("id", "nvarchar(20)", "Latin1_General_CS_AS")}, `primary key "id" is nvarchar(20); ` + uuidRule, ""},
		{"nvarchar, case insensitive", []ColumnDef{rw("id", "nvarchar(20)", "SQL_Latin1_General_CP1_CI_AS")}, `primary key "id" is nvarchar(20); ` + uuidRule, ""},
		{"char(n)", []ColumnDef{rw("id", "char(10)", "Latin1_General_CS_AS")}, `primary key "id" is char(10); ` + uuidRule, ""},
		{"decimal(p,0)", []ColumnDef{rw("id", "decimal(9,0)", "")}, `primary key "id" is decimal(9,0); ` + uuidRule, ""},
		{"no key text", []ColumnDef{rw("id", "varbinary(16)", "")}, "key column id is of type varbinary, which has no key text", "key column id is of type varbinary, which has no key text"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			d := f.tables["employees"]
			d.Columns[0] = c.key[0]
			d.Columns = append(d.Columns, c.key[1:]...)
			d.PrimaryKey = nil
			for _, k := range c.key {
				d.PrimaryKey = append(d.PrimaryKey, k.Name)
			}
			f.tables["employees"] = d
			for _, mode := range []struct {
				what string
				cfg  *config.Config
				want string
			}{{"writable", push, c.writable}, {"read-only", readOnly, c.readable}, {"pull-only", pull, c.readable}} {
				got, ws := check(t, f, mode.cfg, nil)
				switch {
				case mode.want == "" && got != "":
					t.Errorf("%s: refused: %s", mode.what, got)
				case mode.want != "" && !strings.Contains(got, mode.want):
					t.Errorf("%s: the refusal lacks %q:\n%s", mode.what, mode.want, got)
				}
				// Nothing points at a key type that would still be refused.
				for _, text := range append([]string{got}, fmt.Sprint(ws)) {
					for _, bad := range []string{"use varchar or nvarchar", "accent-sensitive or binary collation", "would need a case- and accent-sensitive key"} {
						if strings.Contains(text, bad) {
							t.Errorf("%s: suggests %q:\n%s", mode.what, bad, text)
						}
					}
				}
			}
		})
	}
	t.Run("the role cannot write", func(t *testing.T) {
		f := newFake()
		d := f.tables["employees"]
		d.Columns[0] = rw("id", "uniqueidentifier", "")
		for i := range d.Columns {
			d.Columns[i].CanInsert, d.Columns[i].CanUpdate = false, false
		}
		f.tables["employees"] = d
		got, _ := check(t, f, push, nil)
		wantProblem(t, got, "GRANT INSERT, UPDATE ON OBJECT::[dbo].[employees] TO [since_sync]")
	})
}

func TestCheckSinceChanges(t *testing.T) {
	cfg := parse(t, "pull", "", "")
	cases := []struct {
		name  string
		edit  func(*SinceInfo)
		wants []string
	}{
		{"not set up", func(s *SinceInfo) { *s = SinceInfo{} }, []string{"table since.since_changes does not exist", "since setup"}},
		{"a column of the wrong type", func(s *SinceInfo) { s.Columns[2] = SinceColumn{Name: "doc_id", Type: "nvarchar", Length: 200} },
			[]string{"column doc_id of since.since_changes is nvarchar", "varbinary(1000)"}},
		{"a missing column", func(s *SinceInfo) { s.Columns = s.Columns[:len(s.Columns)-1] }, []string{"column data is missing"}},
		{"a missing index", func(s *SinceInfo) { s.Indexes = s.Indexes[1:] }, []string{"index " + changes.SQLServerIndexes[0].Name + " is missing"}},
		{"a wrong index", func(s *SinceInfo) { s.Indexes[2].Keys = []string{"scope", "doc_id"} },
			[]string{"index " + changes.SQLServerIndexes[2].Name + " differs", "has the keys (scope, doc_id)"}},
		{"an index that lost its filter", func(s *SinceInfo) { s.Indexes[1].Filtered = false }, []string{"has no filter where Since needs WHERE deleted = 0"}},
		{"a missing seed row", func(s *SinceInfo) { s.Seeds = s.Seeds[1:] }, []string{"bookkeeping row(s) " + changes.SQLServerSeedDocs[0] + " are missing"}},
		{"Change Tracking on since_changes", func(s *SinceInfo) { s.Tracked = true }, []string{"Change Tracking is on for since.since_changes", "DISABLE CHANGE_TRACKING"}},
		{"missing grants", func(s *SinceInfo) { s.Delete, s.Update = false, false },
			[]string{"lacks UPDATE, DELETE on since.since_changes", "GRANT UPDATE, DELETE ON SCHEMA::[since] TO [since_sync]"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			c.edit(&f.since)
			got, _ := check(t, f, cfg, nil)
			wantProblem(t, got, c.wants...)
		})
	}
}

func TestCheckWarnings(t *testing.T) {
	cfg := parse(t, "pull", "", "")
	cases := []struct {
		name string
		edit func(*fakeSource)
		want string
	}{
		{"retention below a day", func(f *fakeSource) { f.server.Retention = 12 * time.Hour }, "keeps changes for 12h0m0s; an outage or a rebuild longer than that costs a rebuild"},
		{"auto cleanup off", func(f *fakeSource) { f.server.AutoCleanup = false }, "AUTO_CLEANUP is off"},
		{"RCSI on", func(f *fakeSource) { f.server.RCSI = true }, "READ_COMMITTED_SNAPSHOT is on"},
		{"RCSI off", func(f *fakeSource) {}, "READ_COMMITTED_SNAPSHOT is off"},
		{"Express", func(f *fakeSource) {
			f.server.EngineEdition, f.server.DatabaseBytes, f.since.Bytes = engineExpress, 3<<30, 1<<30
		}, "SQL Server Express: Change Tracking and snapshot isolation work, with a 10 GB limit per database, since_changes included; the data files are 3.0 GB now, 1.0 GB of it since_changes"},
		{"no VIEW DATABASE STATE", func(f *fakeSource) { f.server.ViewDatabaseState = false }, "optional VIEW DATABASE STATE"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			c.edit(f)
			got, ws := check(t, f, cfg, nil)
			if got != "" {
				t.Fatalf("failed: %s", got)
			}
			if !warned(ws, c.want) {
				t.Errorf("no warning with %q in %v", c.want, ws)
			}
		})
	}
	t.Run("ignored keys", func(t *testing.T) {
		c2 := parse(t, "pull", "", `, "feed": { "publication": "p", "slot": "s", "maxAwaitMillis": 100, "killHungWriter": true }`)
		_, ws := check(t, newFake(), c2, nil)
		for _, want := range []string{"feed.publication: is ignored on SQL Server", "feed.slot: is ignored on SQL Server", "feed.maxAwaitMillis: is ignored on SQL Server", "feed.killHungWriter: needs VIEW SERVER STATE"} {
			if !warned(ws, want) {
				t.Errorf("no warning %q in %v", want, ws)
			}
		}
	})
}

func TestCatalogTableInfo(t *testing.T) {
	f := newFake()
	d := f.tables["employees"]
	d.Columns = append(d.Columns,
		ColumnDef{Name: "seq", Type: "int", Identity: true, CanSelect: true, CanInsert: true, CanUpdate: true},
		ColumnDef{Name: "locked", Type: "bit", CanSelect: true, CanInsert: true},
	)
	d.ForeignKeys = []config.ForeignKey{{Columns: []string{"tenant_id"}, TargetTable: "tenants", TargetColumns: []string{"id"}}}
	f.tables["employees"] = d
	cat, err := Load(context.Background(), f, parse(t, "pull", "", ""), "dbo", nil)
	if err != nil {
		t.Fatal(err)
	}
	info, ok := cat.Table("employees")
	if !ok || len(info.PrimaryKey) != 1 || info.PrimaryKey[0] != "id" || len(info.ForeignKeys) != 1 {
		t.Fatalf("info = %+v", info)
	}
	for name, want := range map[string]struct {
		kind               config.Kind
		noInsert, noUpdate bool
	}{
		"id": {config.KindNumber, false, false}, "name": {config.KindString, false, false}, "updated_at": {config.KindTime, false, false},
		"seq": {config.KindNumber, true, true}, "locked": {config.KindBool, false, true},
	} {
		got := info.Columns[name]
		if got.Kind != want.kind || got.NoInsert != want.noInsert || got.NoUpdate != want.noUpdate {
			t.Errorf("%s = %+v, want %+v", name, got, want)
		}
	}
	if !cat.DeclaresForeignKeys() {
		t.Error("SQL Server declares foreign keys")
	}
	if got := cat.IndexStatement("employees", []string{"tenant_id", "site_id"}); got != "CREATE INDEX [ix_employees_tenant_id_site_id] ON [dbo].[employees] ([tenant_id], [site_id]);" {
		t.Errorf("IndexStatement = %s", got)
	}
}

// Type text of a column as the DDL spells it.
func TestDeclaredType(t *testing.T) {
	for _, c := range []struct {
		name                string
		maxLen, prec, scale int
		want                string
	}{
		{"int", 4, 10, 0, "int"}, {"varchar", -1, 0, 0, "varchar(max)"}, {"varchar", 20, 0, 0, "varchar(20)"},
		{"nvarchar", 100, 0, 0, "nvarchar(50)"}, {"nvarchar", -1, 0, 0, "nvarchar(max)"}, {"nchar", 20, 0, 0, "nchar(10)"},
		{"decimal", 9, 12, 3, "decimal(12,3)"}, {"datetime2", 8, 27, 7, "datetime2(7)"}, {"varbinary", 16, 0, 0, "varbinary(16)"},
		{"uniqueidentifier", 16, 0, 0, "uniqueidentifier"}, {"float", 8, 53, 0, "float"},
	} {
		if got := declaredType(c.name, c.maxLen, c.prec, c.scale); got != c.want {
			t.Errorf("declaredType(%s, %d, %d, %d) = %s, want %s", c.name, c.maxLen, c.prec, c.scale, got, c.want)
		}
	}
	if majorOf("16.0.4135.4") != 16 || majorOf("12.0.6024.0") != 12 || majorOf("") != 0 {
		t.Error("majorOf")
	}
}
