package config

import (
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// schemaNode walks the parsed schema.json by a path of keys. A key that is a
// number picks an element of an array.
func schemaNode(t *testing.T, root any, path ...string) any {
	t.Helper()
	cur := root
	for _, k := range path {
		switch n := cur.(type) {
		case map[string]any:
			next, ok := n[k]
			if !ok {
				t.Fatalf("schema.json has nothing at %s", strings.Join(path, "."))
			}
			cur = next
		case []any:
			i, err := strconv.Atoi(k)
			if err != nil || i < 0 || i >= len(n) {
				t.Fatalf("schema.json has no element %s at %s", k, strings.Join(path, "."))
			}
			cur = n[i]
		default:
			t.Fatalf("schema.json has nothing at %s", strings.Join(path, "."))
		}
	}
	return cur
}

func loadSchemaTree(t *testing.T) map[string]any {
	t.Helper()
	var root map[string]any
	if err := json.Unmarshal(Schema(), &root); err != nil {
		t.Fatal(err)
	}
	return root
}

func schemaKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func enumStrings(t *testing.T, node any) []string {
	t.Helper()
	m, ok := node.(map[string]any)
	if !ok {
		t.Fatalf("expected an object with an enum, got %T", node)
	}
	raw, ok := m["enum"].([]any)
	if !ok {
		t.Fatal("expected an enum")
	}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		out = append(out, v.(string))
	}
	sort.Strings(out)
	return out
}

func strategyNames() []string {
	out := make([]string, 0, len(Strategies))
	for _, s := range Strategies {
		out = append(out, string(s))
	}
	sort.Strings(out)
	return out
}

// The schema's conflict strategy list must be the list the validator
// accepts, in both the bare-name form and the object form.
func TestSchemaStrategiesMatchValidator(t *testing.T) {
	root := loadSchemaTree(t)
	want := strategyNames()
	bare := enumStrings(t, schemaNode(t, root, "$defs", "resolution", "oneOf", "0"))
	obj := enumStrings(t, schemaNode(t, root, "$defs", "resolution", "oneOf", "1", "properties", "strategy"))
	if !reflect.DeepEqual(bare, want) {
		t.Errorf("schema bare strategy enum = %v, validator accepts %v", bare, want)
	}
	if !reflect.DeepEqual(obj, want) {
		t.Errorf("schema strategy enum = %v, validator accepts %v", obj, want)
	}
	def := schemaNode(t, root, "$defs", "resolution", "oneOf", "1", "properties", "strategy", "default")
	if def != string(DefaultStrategy) {
		t.Errorf("schema strategy default = %v, config default is %q", def, DefaultStrategy)
	}

	// The validator itself: every schema value loads, the removed one does not.
	for _, s := range want {
		src := `{"auth":{"issuer":"https://a.example.com","jwks":"https://a.example.com/k"},` +
			`"tables":{"t":{"scopes":{"tenant_id":true},"conflictResolution":{"strategy":"` + s + `","timestamp":"updated_at"}}}}`
		mustParse(t, src)
	}
	src := `{"auth":{"issuer":"https://a.example.com","jwks":"https://a.example.com/k"},` +
		`"tables":{"t":{"scopes":{"tenant_id":true},"conflictResolution":"server"}}}`
	wantError(t, src, Resolver{}, "was replaced")
}

// Every object in the schema lists the same keys the loader accepts.
func TestSchemaKeysMatchLoader(t *testing.T) {
	root := loadSchemaTree(t)
	for _, tc := range []struct {
		name string
		path []string
		keys []string
	}{
		{"root", []string{"properties"}, rootKeys},
		{"auth", []string{"properties", "auth", "properties"}, authKeys},
		{"auth.scopeCipher", []string{"properties", "auth", "properties", "scopeCipher", "properties"}, cipherKeys},
		{"defaults", []string{"properties", "defaults", "properties"}, defaultsKeys},
		{"feed", []string{"properties", "feed", "properties"}, feedKeys},
		{"connections", []string{"properties", "connections", "properties"}, connKeys},
		{"push", []string{"properties", "push", "properties"}, pushKeys},
		{"pull", []string{"properties", "pull", "properties"}, pullKeys},
		{"disk", []string{"properties", "disk", "properties"}, diskKeys},
		{"log", []string{"properties", "log", "properties"}, logKeys},
		{"changes", []string{"properties", "changes", "properties"}, changesKeys},
		{"alerts", []string{"properties", "alerts", "properties"}, alertsKeys},
		{"alerts.email", []string{"properties", "alerts", "properties", "email", "properties"}, emailKeys},
		{"table", []string{"$defs", "table", "properties"}, tableKeys},
		// "columns" is still read so the loader can say it was removed.
		{"conflictResolution", []string{"$defs", "resolution", "oneOf", "1", "properties"}, withoutKey(conflictKeys, "columns")},
	} {
		got := schemaKeys(schemaNode(t, root, tc.path...).(map[string]any))
		if want := sortedCopy(tc.keys); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: schema keys %v, loader accepts %v", tc.name, got, want)
		}
	}
}

func withoutKey(in []string, drop string) []string {
	var out []string
	for _, k := range in {
		if k != drop {
			out = append(out, k)
		}
	}
	return out
}

// Enums, defaults and limits in the schema agree with config.go.
func TestSchemaEnumsDefaultsAndLimits(t *testing.T) {
	root := loadSchemaTree(t)

	if got, want := enumStrings(t, schemaNode(t, root, "properties", "mode")), sortedCopy([]string{string(ModePull), string(ModePullPush)}); !reflect.DeepEqual(got, want) {
		t.Errorf("mode enum = %v, want %v", got, want)
	}
	if got, want := enumStrings(t, schemaNode(t, root, "properties", "changes", "properties", "removedTables")), sortedCopy([]string{RemovedTablesDelete, RemovedTablesKeep}); !reflect.DeepEqual(got, want) {
		t.Errorf("removedTables enum = %v, want %v", got, want)
	}
	if got := schemaNode(t, root, "properties", "mode", "default"); got != string(DefaultMode) {
		t.Errorf("mode default = %v, want %q", got, DefaultMode)
	}
	if got := schemaNode(t, root, "properties", "changes", "properties", "removedTables", "default"); got != DefaultRemovedTables {
		t.Errorf("removedTables default = %v, want %q", got, DefaultRemovedTables)
	}
	if got := schemaNode(t, root, "properties", "auth", "properties", "scopeClaim", "default"); got != DefaultScopeClaim {
		t.Errorf("scopeClaim default = %v, want %q", got, DefaultScopeClaim)
	}

	type num struct {
		path     string
		def      int
		min, max int // 0 means the schema sets none
	}
	for _, n := range []num{
		{"feed.maxBackoffSeconds", DefaultMaxBackoffSeconds, 1, MaxMaxBackoffSeconds},
		{"feed.maxAwaitMillis", DefaultMaxAwaitMillis, MinMaxAwaitMillis, MaxMaxAwaitMillis},
		{"feed.statusSeconds", DefaultStatusSeconds, 1, MaxStatusSeconds},
		{"feed.pollSeconds", DefaultPollSeconds, 1, MaxPollSeconds},
		{"feed.pollSnapshotSeconds", DefaultPollSnapshotSeconds, 1, MaxPollSnapshotSeconds},
		{"connections.read", DefaultReadConnections, 1, 500},
		{"connections.write", DefaultWriteConnections, 1, 500},
		{"push.lockTimeoutSeconds", DefaultPushLockTimeoutSeconds, 1, MaxPushSeconds},
		{"push.transactionSeconds", DefaultPushTransactionSeconds, 1, MaxPushSeconds},
		{"push.maxConcurrent", 0, 1, MaxPushConcurrent},
		{"pull.maxRows", DefaultPullMaxRows, 1, 0},
		{"disk.lowPercent", DefaultDiskLowPercent, 1, 100},
		{"disk.lowBytes", DefaultDiskLowBytes, 1, 0},
		{"log.maxSizeMB", DefaultLogMaxSizeMB, 1, 0},
		{"log.maxFiles", DefaultLogMaxFiles, 1, 0},
		{"changes.retentionDays", DefaultRetentionDays, 1, 0},
		{"changes.batchRows", DefaultBatchRows, 1, MaxBatchRows},
		{"changes.transactionSeconds", DefaultTransactionSeconds, 1, MaxTransactionSeconds},
		{"changes.leaseSeconds", DefaultLeaseSeconds, MinLeaseSeconds, MaxLeaseSeconds},
		{"changes.leaseRenewSeconds", DefaultLeaseRenewSeconds, 1, 0},
		{"changes.retryAfterSeconds", DefaultRetryAfterSeconds, 1, MaxRetryAfterSeconds},
		{"changes.probeRows", DefaultProbeRows, 1, MaxProbeRows},
		{"changes.purgeIntervalMinutes", DefaultPurgeIntervalMins, 1, 0},
		{"changes.localPollMillis", DefaultLocalPollMillis, 1, MaxLocalPollMillis},
		{"alerts.email.digestMinutes", DefaultDigestMinutes, MinDigestMinutes, MaxDigestMinutes},
	} {
		path := []string{"properties"}
		for _, part := range strings.Split(n.path, ".") {
			path = append(path, part, "properties")
		}
		path = path[:len(path)-1]
		node := schemaNode(t, root, path...).(map[string]any)
		num := func(k string) int {
			v, ok := node[k].(float64)
			if !ok {
				return 0
			}
			return int(v)
		}
		if num("default") != n.def {
			t.Errorf("%s: schema default %d, config default %d", n.path, num("default"), n.def)
		}
		if num("minimum") != n.min {
			t.Errorf("%s: schema minimum %d, validator minimum %d", n.path, num("minimum"), n.min)
		}
		if num("maximum") != n.max {
			t.Errorf("%s: schema maximum %d, validator maximum %d", n.path, num("maximum"), n.max)
		}
	}
}
