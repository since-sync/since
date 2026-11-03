package mongodb

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

type fakeSource struct {
	colls   []Collection
	indexes map[string][][]string
	topo    Topology
	privs   []Privilege
	err     error

	settings Settings
	since    SinceInfo
	// other is, by collection, the type of a document whose _id is not the
	// declared one; otherErr makes the probe fail.
	other    map[string]string
	otherErr map[string]error
	// missing is, by child collection, the missing-parent count.
	missing map[string]MissingResult
}

func (f fakeSource) Collections(context.Context) ([]Collection, error) { return f.colls, f.err }
func (f fakeSource) Indexes(_ context.Context, c string) ([][]string, error) {
	return f.indexes[c], nil
}
func (f fakeSource) Topology(context.Context) (Topology, error)      { return f.topo, nil }
func (f fakeSource) Privileges(context.Context) ([]Privilege, error) { return f.privs, nil }
func (f fakeSource) Settings(context.Context) (Settings, error)      { return f.settings, nil }
func (f fakeSource) Since(context.Context) (SinceInfo, error)        { return f.since, nil }
func (f fakeSource) OtherIDType(_ context.Context, c string, _ bsonval.IDType) (string, error) {
	return f.other[c], f.otherErr[c]
}
func (f fakeSource) MissingParents(_ context.Context, child, _, _ string, _ bsonval.IDType, _ int64) (MissingResult, error) {
	return f.missing[child], nil
}

func employeesSchema() map[string]any {
	return map[string]any{
		"bsonType": "object",
		"required": []any{"tenant_id", "site_id"},
		"properties": map[string]any{
			"tenant_id":     map[string]any{"bsonType": "int"},
			"site_id":       map[string]any{"bsonType": "int"},
			"notes":         map[string]any{"bsonType": "string"},
			"pay_rate":      map[string]any{"bsonType": "decimal"},
			"hired_on":      map[string]any{"bsonType": "date"},
			"active":        map[string]any{"bsonType": "bool"},
			"password_hash": map[string]any{"bsonType": "string"},
			"tags":          map[string]any{"bsonType": "array"},
			"nickname":      map[string]any{"bsonType": []any{"string", "null"}},
		},
	}
}

// goodSettings are the settings of a role with clusterMonitor on a default
// server.
func goodSettings() Settings {
	return Settings{Readable: true, TransactionLifetimeSeconds: 60, SnapshotWindowSeconds: 300, FCV: "7.0", OplogHours: 48, ChangesShare: -1}
}

// goodSince is since_changes and since_locks as setup leaves them.
func goodSince() SinceInfo {
	var si SinceInfo
	for _, d := range changes.MongoIndexes {
		spec := IndexSpec{Name: d.Name, Keys: d.Keys, Unique: d.Unique, Partial: d.PartialJSON}
		si.Indexes = append(si.Indexes, spec)
	}
	si.Seeds = append(si.Seeds, changes.MongoSeedDocs...)
	si.Buckets = changes.LockBuckets
	return si
}

func goodSource() fakeSource {
	return fakeSource{
		colls: []Collection{
			{Name: "employees", Schema: employeesSchema()},
			{Name: "training_records"}, // no validator
			{Name: "shift_types"},
			{Name: changes.Table, Collation: "simple"},
			{Name: changes.LocksCollection, Collation: "simple"},
		},
		indexes: map[string][][]string{
			"employees":        {{"_id"}, {"tenant_id", "site_id"}},
			"training_records": {{"_id"}},
			"shift_types":      {{"_id"}, {"tenant_id"}},
		},
		topo:     Topology{SetName: "rs0", Version: "8.0.4"},
		settings: goodSettings(),
		since:    goodSince(),
		privs: []Privilege{
			{DB: "app", Actions: []string{"find", "changeStream", "listCollections", "listIndexes", "insert", "update", "remove"}},
		},
	}
}

const cfgSrc = `{
  "mode": "pull-push",
  "auth": { "issuer": "https://auth.example.com", "jwks": "https://auth.example.com/jwks.json" },
  "defaults": { "conflictResolution": "client" },
  "tables": {
    "employees": { "scopes": { "tenant_id": true, "site_id": true }, "exclude": ["password_hash"],
                   "conflictResolution": "client" },
    "training_records": { "scopeFk": { "employee_id": "employees" },
                          "conflictResolution": "client" },
    "shift_types": { "scopes": { "tenant_id": true }, "writable": false }
  }
}`

func load(t *testing.T, src Source, cfgJSON string) (*Catalog, *config.Config) {
	t.Helper()
	cfg, err := config.Parse([]byte(cfgJSON), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	cat, err := Load(context.Background(), src, "app", "since_rw", cfg)
	if err != nil {
		t.Fatal(err)
	}
	return cat, cfg
}

func TestKindsFromValidator(t *testing.T) {
	cat, _ := load(t, goodSource(), cfgSrc)
	emp, ok := cat.Table("employees")
	if !ok || emp.ColumnsUnknown {
		t.Fatalf("employees = %+v ok=%v", emp, ok)
	}
	want := map[string]config.Kind{
		"_id": config.KindUUID, "tenant_id": config.KindNumber, "notes": config.KindString,
		"pay_rate": config.KindNumber, "hired_on": config.KindTime, "active": config.KindBool,
		"tags": config.KindJSON, "nickname": config.KindUnknown,
	}
	for col, k := range want {
		if got := emp.Columns[col].Kind; got != k {
			t.Errorf("%s kind = %q, want %q", col, got, k)
		}
	}
	if got := strings.Join(emp.PrimaryKey, ","); got != "_id" {
		t.Errorf("pk = %q", got)
	}
	tr, _ := cat.Table("training_records")
	if !tr.ColumnsUnknown {
		t.Error("training_records has no validator and should report unknown columns")
	}
}

func TestValidatesCleanWithWarnings(t *testing.T) {
	cat, cfg := load(t, goodSource(), cfgSrc)
	warnings, err := cfg.ValidateCatalog(cat, IndexStatement)
	if err != nil {
		t.Fatalf("unexpected problems: %v", err)
	}
	var texts []string
	for _, w := range warnings {
		texts = append(texts, w.String())
	}
	joined := strings.Join(texts, "\n")
	for _, want := range []string{
		"tables.shift_types: collection has no $jsonSchema validator",
		"tables.training_records: collection has no $jsonSchema validator",
		`tables.training_records: scopeFk column "employee_id" is not indexed`,
		"db.training_records.createIndex({ employee_id: 1 })",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q in:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "tables.employees") {
		t.Errorf("employees should not warn:\n%s", joined)
	}
}

func TestUnknownColumnsAreTakenOnTheFilesWord(t *testing.T) {
	// training_records has no validator: a misspelled scopeFk field cannot
	// be caught, and a rule on an unknown column is not an error.
	cat, cfg := load(t, goodSource(), strings.Replace(cfgSrc, `"employee_id": "employees"`, `"employe_id": "employees"`, 1))
	if _, err := cfg.ValidateCatalog(cat, IndexStatement); err != nil {
		t.Errorf("unknown columns must not fail validation: %v", err)
	}
}

func TestKnownColumnsAreChecked(t *testing.T) {
	src := strings.NewReplacer(
		`"exclude": ["password_hash"],
                   "conflictResolution": "client"`, `"exclude": ["pasword_hash"],
                   "conflictResolution": { "strategy": "latest", "timestamp": "nots" }`,
	).Replace(cfgSrc)
	cat, cfg := load(t, goodSource(), src)
	_, err := cfg.ValidateCatalog(cat, IndexStatement)
	if err == nil {
		t.Fatal("expected problems")
	}
	for _, want := range []string{
		`tables.employees.exclude: column "pasword_hash" does not exist`,
		`tables.employees.conflictResolution.timestamp: column "nots" does not exist`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
}

func TestMissingCollection(t *testing.T) {
	src := goodSource()
	src.colls = append(src.colls[:1:1], src.colls[3:]...)
	cat, cfg := load(t, src, cfgSrc)
	_, err := cfg.ValidateCatalog(cat, IndexStatement)
	if err == nil || !strings.Contains(err.Error(), "tables.training_records: collection does not exist") {
		t.Errorf("got %v", err)
	}
}

func TestChangeFeed(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		src := goodSource()
		src.topo = Topology{}
		cat, _ := load(t, src, cfgSrc)
		if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), "--replSet") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("no changeStream privilege", func(t *testing.T) {
		src := goodSource()
		src.privs = []Privilege{{DB: "app", Actions: []string{"find"}}}
		cat, _ := load(t, src, cfgSrc)
		if err := cat.ChangeFeed(); err == nil || !strings.Contains(err.Error(), "grantPrivilegesToRole") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("privilege scoped to another db", func(t *testing.T) {
		src := goodSource()
		src.privs = []Privilege{{DB: "other", Actions: []string{"find", "changeStream"}}}
		cat, _ := load(t, src, cfgSrc)
		if err := cat.ChangeFeed(); err == nil {
			t.Error("privileges on another database must not count")
		}
	})
}

func TestCanWrite(t *testing.T) {
	src := goodSource()
	src.privs = []Privilege{
		{DB: "app", Actions: []string{"find", "changeStream"}},
		{DB: "app", Collection: "employees", Actions: []string{"insert", "update", "remove"}},
		{DB: "app", Collection: "training_records", Actions: []string{"insert"}}, // no update
	}
	cat, cfg := load(t, src, cfgSrc)
	if !cat.CanWrite("employees") || cat.CanWrite("training_records") || cat.CanWrite("shift_types") {
		t.Errorf("CanWrite: employees=%v training=%v shift=%v", cat.CanWrite("employees"), cat.CanWrite("training_records"), cat.CanWrite("shift_types"))
	}
	_, err := cfg.ValidateCatalog(cat, IndexStatement)
	if err == nil || !strings.Contains(err.Error(), "tables.training_records: the database role cannot write") {
		t.Errorf("got %v", err)
	}
	if err != nil && strings.Contains(err.Error(), "tables.shift_types: the database role cannot write") {
		t.Error("shift_types is writable: false and must not require write privileges")
	}
}

func TestIndexStatement(t *testing.T) {
	if got := IndexStatement("employees", []string{"tenant_id", "site_id"}); got != "db.employees.createIndex({ tenant_id: 1, site_id: 1 })" {
		t.Errorf("got %q", got)
	}
	if got := IndexStatement("t", []string{"odd-name"}); got != `db.t.createIndex({ "odd-name": 1 })` {
		t.Errorf("got %q", got)
	}
}

func TestLoadErrors(t *testing.T) {
	cfg, _ := config.Parse([]byte(cfgSrc), config.Resolver{})
	_, err := Load(context.Background(), fakeSource{err: errors.New("unauthorized")}, "app", "u", cfg)
	if err == nil || !strings.Contains(err.Error(), "listing collections: unauthorized") {
		t.Errorf("got %v", err)
	}
}

func TestOpenWithoutDriver(t *testing.T) {
	if open != nil {
		t.Skip("built with the driver")
	}
	_, _, err := Open(context.Background(), &config.Database{}, &config.Config{})
	if !errors.Is(err, ErrNotBuilt) {
		t.Errorf("got %v", err)
	}
}

func TestIDMustBeMintableByClients(t *testing.T) {
	for typ, want := range map[string]config.Kind{
		"objectId": config.KindUUID, "binData": config.KindUUID,
		"string": config.KindString, "int": config.KindNumber,
	} {
		cols := columnsFromSchema(map[string]any{"properties": map[string]any{"_id": map[string]any{"bsonType": typ}}})
		if got := cols["_id"].Kind; got != want {
			t.Errorf("_id %s: kind %q, want %q", typ, got, want)
		}
	}
}
