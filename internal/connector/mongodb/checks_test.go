package mongodb

// check-config for MongoDB (docs/design/mongodb.md 10.4): one test per
// error and per warning, against the fake Source, so none needs a server.

import (
	"errors"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// check runs the whole catalog check the way check-config does and returns
// the problems (one string, "" for none) and the warnings as text.
func check(t *testing.T, src Source, cfgJSON string, params map[string]string) (problems, warnings string) {
	t.Helper()
	cfg, err := config.Parse([]byte(cfgJSON), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	cat, err := Load(t.Context(), src, "app", "since_rw", cfg)
	if err != nil {
		t.Fatal(err)
	}
	cat.SetURLParams(params)
	ws, err := cfg.ValidateCatalogScan(cat, IndexStatement)
	var texts []string
	for _, w := range ws {
		texts = append(texts, w.String())
	}
	if err != nil {
		problems = err.Error()
	}
	return problems, strings.Join(texts, "\n")
}

func wantIn(t *testing.T, what, text string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(text, w) {
			t.Errorf("%s lacks %q:\n%s", what, w, text)
		}
	}
}

func TestGoodSourceHasNoProblems(t *testing.T) {
	problems, _ := check(t, goodSource(), cfgSrc, nil)
	if problems != "" {
		t.Errorf("a set-up replica set must pass:\n%s", problems)
	}
}

func TestCheckRefusesDeployments(t *testing.T) {
	for _, c := range []struct {
		name  string
		topo  Topology
		wants []string
	}{
		{"standalone", Topology{Version: "7.0.14"}, []string{"change feed:", "replica set", "--replSet", "rs.initiate()"}},
		{"mongos", Topology{Mongos: true, Version: "7.0.14"}, []string{"change feed:", "mongos", "sharded clusters are not supported"}},
		{"version below 7.0", Topology{SetName: "rs0", Version: "6.0.14"}, []string{"change feed:", "MongoDB 6.0.14", "7.0"}},
		{"documentdb", Topology{SetName: "rs0", Version: "5.0.0", Service: "Amazon DocumentDB"}, []string{"change feed:", "Amazon DocumentDB", "not supported"}},
		{"cosmos", Topology{SetName: "rs0", Version: "7.0.0", Service: "Azure Cosmos DB for MongoDB"}, []string{"Azure Cosmos DB for MongoDB"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := goodSource()
			src.topo = c.topo
			problems, _ := check(t, src, cfgSrc, nil)
			wantIn(t, "problems", problems, c.wants...)
		})
	}
	t.Run("7.0 passes", func(t *testing.T) {
		src := goodSource()
		src.topo = Topology{SetName: "rs0", Version: "7.0.0"}
		if problems, _ := check(t, src, cfgSrc, nil); problems != "" {
			t.Errorf("7.0.0 must pass:\n%s", problems)
		}
	})
	t.Run("feature compatibility version below 7.0", func(t *testing.T) {
		src := goodSource()
		src.settings.FCV = "6.0"
		problems, _ := check(t, src, cfgSrc, nil)
		wantIn(t, "problems", problems, "featureCompatibilityVersion", "6.0", "setFeatureCompatibilityVersion")
	})
}

func TestCheckSinceChanges(t *testing.T) {
	drop := func(src fakeSource, name string) fakeSource {
		var keep []Collection
		for _, c := range src.colls {
			if c.Name != name {
				keep = append(keep, c)
			}
		}
		src.colls = keep
		return src
	}
	withIndex := func(src fakeSource, name string, edit func(*IndexSpec)) fakeSource {
		idx := append([]IndexSpec(nil), src.since.Indexes...)
		for i := range idx {
			if idx[i].Name == name {
				edit(&idx[i])
			}
		}
		src.since.Indexes = idx
		return src
	}
	for _, c := range []struct {
		name  string
		src   func() fakeSource
		wants []string
	}{
		{"since_changes missing", func() fakeSource { return drop(goodSource(), changes.Table) },
			[]string{"changes:", "since_changes does not exist", "since setup"}},
		{"since_locks missing", func() fakeSource { return drop(goodSource(), changes.LocksCollection) },
			[]string{"changes:", "since_locks does not exist", "since setup"}},
		{"index missing", func() fakeSource {
			s := goodSource()
			s.since.Indexes = s.since.Indexes[1:]
			return s
		}, []string{"changes:", "index since_changes_pk is missing", "since setup"}},
		{"index keys differ", func() fakeSource {
			return withIndex(goodSource(), changes.IndexPosition, func(i *IndexSpec) { i.Keys = []string{"position"} })
		}, []string{"index since_changes_position_idx", "keys", "position, scope, doc_id", "dropIndex", "since setup"}},
		{"index not unique", func() fakeSource {
			return withIndex(goodSource(), changes.IndexPrimaryKey, func(i *IndexSpec) { i.Unique = false })
		}, []string{"index since_changes_pk", "unique"}},
		{"index partial filter differs", func() fakeSource {
			return withIndex(goodSource(), changes.IndexLive, func(i *IndexSpec) { i.Partial = "" })
		}, []string{"index since_changes_live_idx", "partial filter"}},
		{"index partial filter missing on a full index", func() fakeSource {
			return withIndex(goodSource(), changes.IndexPosition, func(i *IndexSpec) { i.Partial = `{"deleted":false}` })
		}, []string{"index since_changes_position_idx", "partial filter"}},
		{"index collation", func() fakeSource {
			return withIndex(goodSource(), changes.IndexScopePosition, func(i *IndexSpec) { i.Collation = "en" })
		}, []string{"index since_changes_scope_position_idx", "collation"}},
		{"non-simple collation", func() fakeSource {
			s := goodSource()
			s.colls = append([]Collection(nil), s.colls...)
			for i := range s.colls {
				if s.colls[i].Name == changes.Table {
					s.colls[i].Collation = "en"
				}
			}
			return s
		}, []string{"changes:", "since_changes", `collation "en"`, "simple"}},
		{"seed document missing", func() fakeSource {
			s := goodSource()
			s.since.Seeds = []string{changes.DocLease, changes.DocPosition, changes.DocAppliedThrough, changes.DocPurgeHorizon}
			return s
		}, []string{"changes:", "identity", "since setup"}},
		{"lock buckets missing", func() fakeSource {
			s := goodSource()
			s.since.Buckets = 100
			return s
		}, []string{"changes:", "since_locks", "100 of 4096", "since setup"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			problems, _ := check(t, c.src(), cfgSrc, nil)
			wantIn(t, "problems", problems, c.wants...)
		})
	}
}

func TestCheckPrivileges(t *testing.T) {
	full := func(extra ...Privilege) []Privilege {
		return append([]Privilege{
			{DB: "app", Actions: []string{"find", "changeStream", "listCollections", "listIndexes"}},
			{DB: "app", Collection: "employees", Actions: []string{"insert", "update"}},
			{DB: "app", Collection: "training_records", Actions: []string{"insert", "update"}},
			{DB: "app", Collection: changes.Table, Actions: []string{"find", "insert", "update", "remove"}},
			{DB: "app", Collection: changes.LocksCollection, Actions: []string{"find", "insert", "update"}},
		}, extra...)
	}
	src := goodSource()
	src.privs = full()
	if problems, _ := check(t, src, cfgSrc, nil); problems != "" {
		t.Fatalf("the documented role must pass (no remove on the synced collections):\n%s", problems)
	}
	without := func(coll, action string) []Privilege {
		ps := full()
		for i := range ps {
			if ps[i].Collection == coll {
				var keep []string
				for _, a := range ps[i].Actions {
					if a != action {
						keep = append(keep, a)
					}
				}
				ps[i].Actions = keep
			}
		}
		return ps
	}
	for _, c := range []struct {
		name  string
		privs []Privilege
		wants []string
	}{
		{"database listIndexes", without("", "listIndexes"), []string{"change feed:", "listIndexes", "grantPrivilegesToRole", `collection: ""`}},
		{"database changeStream", without("", "changeStream"), []string{"change feed:", "changeStream", "grantPrivilegesToRole"}},
		{"since_changes remove", without(changes.Table, "remove"), []string{"changes:", "since_changes", "remove", "grantPrivilegesToRole"}},
		{"since_locks update", without(changes.LocksCollection, "update"), []string{"changes:", "since_locks", "update", "grantPrivilegesToRole"}},
		{"writable collection insert", without("employees", "insert"), []string{"tables.employees:", "cannot write", "insert", "grantPrivilegesToRole"}},
		{"writable collection update", without("training_records", "update"), []string{"tables.training_records:", "cannot write", "update"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := goodSource()
			src.privs = c.privs
			problems, _ := check(t, src, cfgSrc, nil)
			wantIn(t, "problems", problems, c.wants...)
		})
	}
	t.Run("a read-only collection needs no write privileges", func(t *testing.T) {
		src := goodSource()
		src.privs = full()
		problems, _ := check(t, src, cfgSrc, nil)
		if strings.Contains(problems, "shift_types") {
			t.Errorf("shift_types is read-only:\n%s", problems)
		}
	})
	t.Run("insert on since_locks is a degraded warning, not an error", func(t *testing.T) {
		src := goodSource()
		src.privs = without(changes.LocksCollection, "insert")
		problems, warnings := check(t, src, cfgSrc, nil)
		if problems != "" {
			t.Errorf("a missing insert on since_locks must not block:\n%s", problems)
		}
		wantIn(t, "warnings", warnings, "since_locks", "insert", "10 seconds", "grantPrivilegesToRole")
	})
}

func TestCheckCollections(t *testing.T) {
	set := func(name string, edit func(*Collection)) fakeSource {
		src := goodSource()
		src.colls = append([]Collection(nil), src.colls...)
		for i := range src.colls {
			if src.colls[i].Name == name {
				edit(&src.colls[i])
			}
		}
		return src
	}
	t.Run("missing", func(t *testing.T) {
		src := goodSource()
		src.colls = append(src.colls[:1:1], src.colls[3:]...)
		problems, _ := check(t, src, cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.training_records:", "collection does not exist", "database")
		if strings.Contains(problems, "configured schema") {
			t.Errorf("Postgres wording leaked:\n%s", problems)
		}
	})
	t.Run("view", func(t *testing.T) {
		problems, _ := check(t, set("shift_types", func(c *Collection) { c.Kind = "view" }), cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.shift_types:", "view", "change streams")
	})
	t.Run("time series", func(t *testing.T) {
		problems, _ := check(t, set("shift_types", func(c *Collection) { c.Kind = "timeseries" }), cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.shift_types:", "time-series")
	})
	t.Run("capped and writable", func(t *testing.T) {
		problems, _ := check(t, set("training_records", func(c *Collection) { c.Capped = true }), cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.training_records:", "capped", "no change events")
	})
	// The server trims a capped collection with no change event, so
	// devices would keep every trimmed document: read-only is refused too.
	t.Run("capped and read-only", func(t *testing.T) {
		problems, _ := check(t, set("shift_types", func(c *Collection) { c.Capped = true }), cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.shift_types:", "capped", "no change events")
	})
}

func TestCheckIDTypes(t *testing.T) {
	t.Run("declared type that is not supported", func(t *testing.T) {
		src := goodSource()
		schema := employeesSchema()
		schema["properties"].(map[string]any)["_id"] = map[string]any{"bsonType": "double"}
		src.colls[0].Schema = schema
		problems, _ := check(t, src, cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.employees:", `_id type "double"`, "objectId")
	})
	t.Run("mixed types are found by the probe", func(t *testing.T) {
		src := goodSource()
		src.other = map[string]string{"employees": "string"}
		problems, _ := check(t, src, cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.employees:", "_id of type string", "objectId", "mixed")
	})
	t.Run("a probe that cannot finish is a warning", func(t *testing.T) {
		src := goodSource()
		src.otherErr = map[string]error{"employees": errors.New("context deadline exceeded")}
		problems, warnings := check(t, src, cfgSrc, nil)
		if problems != "" {
			t.Errorf("an unfinished probe must not block:\n%s", problems)
		}
		wantIn(t, "warnings", warnings, "tables.employees:", "_id", "could not be checked")
	})
	t.Run("a string _id on a writable collection", func(t *testing.T) {
		src := goodSource()
		schema := employeesSchema()
		schema["properties"].(map[string]any)["_id"] = map[string]any{"bsonType": "string"}
		src.colls[0].Schema = schema
		problems, _ := check(t, src, cfgSrc, nil)
		wantIn(t, "problems", problems, "tables.employees:", "primary key", "_id")
	})
}

func TestCheckPathsBelowTopLevel(t *testing.T) {
	scoped := strings.Replace(cfgSrc, `"scopes": { "tenant_id": true, "site_id": true }`, `"scopes": { "tenant_id": true, "address.city": true }`, 1)
	problems, _ := check(t, goodSource(), scoped, nil)
	wantIn(t, "problems", problems, "tables.employees:", `scope "address.city"`, "top level")
	fk := strings.Replace(cfgSrc, `"employee_id": "employees"`, `"owner.id": "employees"`, 1)
	problems, _ = check(t, goodSource(), fk, nil)
	wantIn(t, "problems", problems, "tables.training_records:", `scopeFk "owner.id"`, "top level")
}

func TestCheckTransactionLimits(t *testing.T) {
	long := strings.Replace(cfgSrc, `"mode": "pull-push",`, `"mode": "pull-push", "changes": { "transactionSeconds": 60 }, "push": { "transactionSeconds": 90 },`, 1)
	problems, _ := check(t, goodSource(), long, nil)
	wantIn(t, "problems", problems, "changes.transactionSeconds", "60", "transactionLifetimeLimitSeconds", "push.transactionSeconds", "90")
	short := strings.Replace(cfgSrc, `"mode": "pull-push",`, `"mode": "pull-push", "changes": { "transactionSeconds": 59 },`, 1)
	if problems, _ := check(t, goodSource(), short, nil); problems != "" {
		t.Errorf("59 s is below the 60 s limit:\n%s", problems)
	}
	t.Run("not readable", func(t *testing.T) {
		src := goodSource()
		src.settings = Settings{}
		if problems, _ := check(t, src, long, nil); problems != "" {
			t.Errorf("without clusterMonitor the limit cannot be checked, and must not block:\n%s", problems)
		}
	})
}

func TestCheckReadPreferenceAndConcerns(t *testing.T) {
	problems, _ := check(t, goodSource(), cfgSrc, map[string]string{"readPreference": "secondaryPreferred"})
	wantIn(t, "problems", problems, "readPreference", "secondaryPreferred", "primary")
	if problems, _ := check(t, goodSource(), cfgSrc, map[string]string{"readPreference": "primary"}); problems != "" {
		t.Errorf("primary is the one allowed:\n%s", problems)
	}
	problems, warnings := check(t, goodSource(), cfgSrc, map[string]string{"readConcernLevel": "local", "w": "1"})
	if problems != "" {
		t.Errorf("readConcernLevel and w only warn:\n%s", problems)
	}
	wantIn(t, "warnings", warnings, "readConcernLevel", "w", "sets its own")
}

func TestCheckWarnings(t *testing.T) {
	t.Run("ignored keys", func(t *testing.T) {
		ignored := strings.Replace(cfgSrc, `"mode": "pull-push",`,
			`"mode": "pull-push", "schema": "public", "feed": { "slot": "mine", "publication": "mypub" }, "push": { "lockTimeoutSeconds": 3 },`, 1)
		_, warnings := check(t, goodSource(), ignored, nil)
		wantIn(t, "warnings", warnings, "feed.slot: ignored on MongoDB", "feed.publication: ignored on MongoDB",
			"schema: ignored on MongoDB", "push.lockTimeoutSeconds: ignored on MongoDB")
		_, warnings = check(t, goodSource(), cfgSrc, nil)
		if strings.Contains(warnings, "ignored on MongoDB") {
			t.Errorf("keys that are not set must not warn:\n%s", warnings)
		}
	})
	t.Run("server settings", func(t *testing.T) {
		_, warnings := check(t, goodSource(), cfgSrc, nil)
		wantIn(t, "warnings", warnings, "oplog", "48 hours", "minSnapshotHistoryWindowInSeconds", "300")
	})
	t.Run("a short oplog", func(t *testing.T) {
		src := goodSource()
		src.settings.OplogHours = 6
		_, warnings := check(t, src, cfgSrc, nil)
		wantIn(t, "warnings", warnings, "oplog", "6 hours", "oplogMinRetentionHours")
	})
	t.Run("the share of the oplog", func(t *testing.T) {
		src := goodSource()
		src.settings.ChangesShare = 0.42
		_, warnings := check(t, src, cfgSrc, nil)
		wantIn(t, "warnings", warnings, "42%", "since_changes")
	})
	t.Run("settings not readable", func(t *testing.T) {
		src := goodSource()
		src.settings = Settings{}
		_, warnings := check(t, src, cfgSrc, nil)
		wantIn(t, "warnings", warnings, "not readable with this role", "clusterMonitor")
	})
	t.Run("no takeover privilege", func(t *testing.T) {
		_, warnings := check(t, goodSource(), cfgSrc, nil)
		wantIn(t, "warnings", warnings, "killAnySession", "inprog", "transactionLifetimeLimitSeconds")
	})
	t.Run("takeover privilege held", func(t *testing.T) {
		src := goodSource()
		src.privs = append(src.privs, Privilege{Cluster: true, Actions: []string{"inprog", "killAnySession"}})
		_, warnings := check(t, src, cfgSrc, nil)
		if strings.Contains(warnings, "killAnySession") {
			t.Errorf("held, so no warning:\n%s", warnings)
		}
	})
	t.Run("missing parents", func(t *testing.T) {
		src := goodSource()
		src.missing = map[string]MissingResult{"training_records": {Checked: 340, Missing: 12}}
		_, warnings := check(t, src, cfgSrc, nil)
		wantIn(t, "warnings", warnings, "tables.training_records:", "12", "340", "employees", "no longer exist")
		src.missing = nil
		_, warnings = check(t, src, cfgSrc, nil)
		if strings.Contains(warnings, "no longer exist") {
			t.Errorf("none missing, no warning:\n%s", warnings)
		}
	})
}

// A role with insert and update on a collection can write it: push never
// deletes, so remove is not asked for (design 10.3).
func TestCanWriteNeedsNoRemove(t *testing.T) {
	src := goodSource()
	src.privs = []Privilege{
		{DB: "app", Actions: []string{"find", "changeStream"}},
		{DB: "app", Collection: "employees", Actions: []string{"insert", "update"}},
	}
	cat, _ := load(t, src, cfgSrc)
	if !cat.CanWrite("employees") {
		t.Error("insert and update are enough")
	}
}
