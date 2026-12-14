package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// Resolver supplies the environment and filesystem used to resolve
// ${ENV_VAR} and file:// references. A nil field falls back to the OS.
type Resolver struct {
	LookupEnv func(key string) (string, bool)
	ReadFile  func(name string) ([]byte, error)
	// BaseDir is the directory relative file:// paths resolve against:
	// the config file's own directory under Load.
	BaseDir string
	// Lenient leaves a ${VAR} that is not set, and a file:// reference
	// that cannot be read, as the text it is. Only ParseForSetup uses it.
	Lenient bool
}

func (r Resolver) lookupEnv(key string) (string, bool) {
	if r.LookupEnv == nil {
		return os.LookupEnv(key)
	}
	return r.LookupEnv(key)
}

func (r Resolver) readFile(name string) ([]byte, error) {
	if r.ReadFile == nil {
		return os.ReadFile(name)
	}
	return r.ReadFile(name)
}

// Load reads the config file at path, resolves references against the
// process environment and filesystem, applies defaults, and validates.
func Load(path string) (*Config, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := Parse(src, Resolver{BaseDir: filepath.Dir(path)})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// LoadForSetup is Load for `since setup`, which prints SQL and connects
// to nothing: it needs the schema, the tables and the publication, never a
// secret. A ${VAR} that is not set and a file:// reference that cannot be
// read are left as they are, and the checks of the values that only
// secrets fill (auth, alerts) are skipped. A file that does not parse, or
// whose tables, feed or changes sections are wrong, still fails.
func LoadForSetup(path string) (*Config, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := ParseForSetup(src, Resolver{BaseDir: filepath.Dir(path)})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// ParseForSetup is Parse as LoadForSetup describes.
func ParseForSetup(src []byte, r Resolver) (*Config, error) {
	r.Lenient = true
	return parse(src, r)
}

// Parse is Load for an in-memory document. The pipeline is: strip //
// comments, decode, reject unknown fields, resolve ${ENV_VAR} and file://
// references in string values, apply defaults, validate.
func Parse(src []byte, r Resolver) (*Config, error) {
	r.Lenient = false
	return parse(src, r)
}

func parse(src []byte, r Resolver) (*Config, error) {
	clean := stripComments(src)

	var tree any
	dec := json.NewDecoder(bytes.NewReader(clean))
	dec.UseNumber()
	if err := dec.Decode(&tree); err != nil {
		return nil, positionError(clean, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected content after the top-level object")
	}
	root, ok := tree.(map[string]any)
	if !ok {
		return nil, errors.New("the top level must be a JSON object")
	}

	if err := checkShape(root); err != nil {
		return nil, err
	}
	if err := resolveRefs(root, "", r); err != nil {
		return nil, err
	}

	buf, err := json.Marshal(root)
	if err != nil {
		return nil, err
	}
	var cfg Config
	strict := json.NewDecoder(bytes.NewReader(buf))
	strict.DisallowUnknownFields()
	if err := strict.Decode(&cfg); err != nil {
		return nil, typeError(err)
	}

	cfg.applyDefaults()
	if err := cfg.validate(r.Lenient); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// stripComments blanks out // line comments outside of strings. Comment
// bytes become spaces so byte offsets, and therefore error positions, are
// unchanged.
func stripComments(src []byte) []byte {
	out := bytes.Clone(src)
	inString, escaped := false, false
	for i := 0; i < len(out); i++ {
		c := out[i]
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch {
		case c == '"':
			inString = true
		case c == '/' && i+1 < len(out) && out[i+1] == '/':
			for i < len(out) && out[i] != '\n' {
				out[i] = ' '
				i++
			}
		}
	}
	return out
}

func positionError(src []byte, err error) error {
	var se *json.SyntaxError
	if !errors.As(err, &se) {
		return err
	}
	off := min(se.Offset, int64(len(src)))
	line := 1 + bytes.Count(src[:off], []byte{'\n'})
	col := int(off) - bytes.LastIndexByte(src[:off], '\n')
	return fmt.Errorf("line %d, column %d: %s", line, col, se.Error())
}

// typeError rewrites encoding/json's type mismatch into the file's own terms.
func typeError(err error) error {
	var ute *json.UnmarshalTypeError
	if !errors.As(err, &ute) {
		return &ValidationError{Problems: []string{err.Error()}}
	}
	return &ValidationError{Problems: []string{
		fmt.Sprintf("%s: expected %s, got %s", ute.Field, ute.Type, ute.Value),
	}}
}

// Known field names per object. Unknown fields are reported with their path
// and a suggestion, which encoding/json alone cannot do.
var (
	rootKeys     = []string{"mode", "schema", "auth", "defaults", "tables", "feed", "alerts", "connections", "pull", "push", "changes", "disk", "log"}
	pullKeys     = []string{"maxRows"}
	pushKeys     = []string{"lockTimeoutSeconds", "transactionSeconds", "maxConcurrent"}
	diskKeys     = []string{"lowPercent", "lowBytes"}
	logKeys      = []string{"checks", "file", "stderr", "maxSizeMB", "maxFiles", "maxAgeDays", "compress"}
	changesKeys  = []string{"retentionDays", "batchRows", "transactionSeconds", "leaseSeconds", "leaseRenewSeconds", "retryAfterSeconds", "probeRows", "removedTables", "localJournal", "localPollMillis", "purgeIntervalMinutes", "purgeBatchPauseMillis"}
	connKeys     = []string{"read", "write"}
	alertsKeys   = []string{"email"}
	emailKeys    = []string{"smtp", "from", "to", "digestMinutes"}
	defaultsKeys = []string{"scopes", "exclude", "conflictResolution", "writable"}
	authKeys     = []string{"issuer", "jwks", "audience", "scopeClaim", "scopeCipher", "deviceClaim"}
	cipherKeys   = []string{"alg", "key", "previousKeys"}
	feedKeys     = []string{"publication", "slot", "maxBackoffSeconds", "maxAwaitMillis", "statusSeconds", "pollSeconds", "pollSnapshotSeconds", "killHungWriter"}
	tableKeys    = []string{"scopes", "scopeFk", "exclude", "conflictResolution", "writable"}
	conflictKeys = []string{"strategy", "timestamp", "columns"}
)

func checkShape(root map[string]any) error {
	var v ValidationError
	// The removed journal section is reported on its own, below.
	rest := make(map[string]any, len(root))
	for k, val := range root {
		if k != "journal" {
			rest[k] = val
		}
	}
	v.unknownFields("", rest, rootKeys)
	if a, ok := root["auth"].(map[string]any); ok {
		v.unknownFields("auth", a, authKeys)
		if sc, ok := a["scopeCipher"].(map[string]any); ok {
			v.unknownFields("auth.scopeCipher", sc, cipherKeys)
		}
	}
	if j, present := root["journal"]; present {
		checkRemovedJournal(&v, j)
	}
	if f, ok := root["feed"].(map[string]any); ok {
		v.unknownFields("feed", f, feedKeys)
		for _, k := range feedKeys {
			if s, present := f[k].(string); present && s == "" {
				v.addf("feed.%s: %q is not a Postgres identifier; use lowercase letters, digits and underscores", k, s)
			}
		}
		if n, ok := f["maxBackoffSeconds"].(json.Number); ok {
			if i, err := n.Int64(); err == nil && i <= 0 {
				v.addf("feed.maxBackoffSeconds: %d is not allowed; omit it for the default (%d)", i, DefaultMaxBackoffSeconds)
			}
		}
	}
	if c, ok := root["connections"].(map[string]any); ok {
		v.unknownFields("connections", c, connKeys)
	}
	if c, ok := root["pull"].(map[string]any); ok {
		v.unknownFields("pull", c, pullKeys)
	}
	if c, ok := root["push"].(map[string]any); ok {
		v.unknownFields("push", c, pushKeys)
		for _, f := range []struct{ key, def string }{
			{"lockTimeoutSeconds", fmt.Sprint(DefaultPushLockTimeoutSeconds)},
			{"transactionSeconds", fmt.Sprint(DefaultPushTransactionSeconds)},
			{"maxConcurrent", "the write connection cap minus 2, at least 1"},
		} {
			if n, ok := c[f.key].(json.Number); ok {
				if i, err := n.Int64(); err == nil && i <= 0 {
					v.addf("push.%s: %d is not allowed; omit it for the default (%s)", f.key, i, f.def)
				}
			}
		}
	}
	if c, ok := root["disk"].(map[string]any); ok {
		v.unknownFields("disk", c, diskKeys)
		for _, f := range []struct{ key, def string }{
			{"lowPercent", fmt.Sprint(DefaultDiskLowPercent)}, {"lowBytes", fmt.Sprint(DefaultDiskLowBytes)},
		} {
			if n, ok := c[f.key].(json.Number); ok {
				if i, err := n.Int64(); err == nil && i <= 0 {
					v.addf("disk.%s: %d is not allowed; omit it for the default (%s)", f.key, i, f.def)
				}
			}
		}
	}
	if c, ok := root["log"].(map[string]any); ok {
		v.unknownFields("log", c, logKeys)
		for _, f := range []struct{ key, def string }{
			{"maxSizeMB", fmt.Sprint(DefaultLogMaxSizeMB)}, {"maxFiles", fmt.Sprint(DefaultLogMaxFiles)},
		} {
			if n, ok := c[f.key].(json.Number); ok {
				if i, err := n.Int64(); err == nil && i <= 0 {
					v.addf("log.%s: %d is not allowed; omit it for the default (%s)", f.key, i, f.def)
				}
			}
		}
		if n, ok := c["maxAgeDays"].(json.Number); ok {
			if i, err := n.Int64(); err == nil && i < 0 {
				v.addf("log.maxAgeDays: %d is not allowed; use 0 (or omit it) for no age limit", i)
			}
		}
	}
	if c, ok := root["changes"].(map[string]any); ok {
		v.unknownFields("changes", c, changesKeys)
		checkChangesPresent(&v, c)
	}
	if a, ok := root["alerts"].(map[string]any); ok {
		v.unknownFields("alerts", a, alertsKeys)
		if e, ok := a["email"].(map[string]any); ok {
			v.unknownFields("alerts.email", e, emailKeys)
		}
	}
	if d, ok := root["defaults"].(map[string]any); ok {
		v.unknownFields("defaults", d, defaultsKeys)
		if cf, ok := d["conflictResolution"].(map[string]any); ok {
			v.unknownFields("defaults.conflictResolution", cf, conflictKeys)
		}
	}
	if ts, ok := root["tables"].(map[string]any); ok {
		for _, name := range sortedKeys(ts) {
			if t, ok := ts[name].(map[string]any); ok {
				v.unknownFields("tables."+name, t, tableKeys)
				if cf, ok := t["conflictResolution"].(map[string]any); ok {
					v.unknownFields("tables."+name+".conflictResolution", cf, conflictKeys)
				}
			}
		}
	}
	return v.orNil()
}

// checkRemovedJournal refuses the journal section of an older file, naming
// each key in it. The SQLite journal it configured is gone: since_changes
// holds the changes (changes.retentionDays bounds them), and the only
// journal left is the local copy, changes.localJournal.
func checkRemovedJournal(v *ValidationError, j any) {
	const why = "was removed with the old journal; remove it. since_changes holds the changes now (changes.retentionDays bounds them), and changes.localJournal places the local copy"
	m, ok := j.(map[string]any)
	if !ok || len(m) == 0 {
		v.addf("journal: %s", why)
		return
	}
	for _, k := range sortedKeys(m) {
		v.addf("%s.%s: %s", "journal", k, why)
	}
}

// checkChangesPresent rejects a changes key that is in the file with a
// value that means "none": 0 or a negative number, or an empty
// localJournal. Omitting the key is how the default is asked for; a zero
// that silently turned into the default would hide a mistake.
func checkChangesPresent(v *ValidationError, c map[string]any) {
	for _, f := range changesDefaults {
		raw, present := c[f.key]
		if !present {
			continue
		}
		if n, ok := raw.(json.Number); ok {
			if i, err := n.Int64(); err == nil && i <= 0 {
				v.addf("changes.%s: %d is not allowed; omit it for the default (%s)", f.key, i, f.def)
			}
		}
	}
	if s, ok := c["removedTables"].(string); ok && s == "" {
		v.addf("changes.removedTables: %q is not allowed; omit it for the default (%q), or use %q or %q", s, DefaultRemovedTables, RemovedTablesDelete, RemovedTablesKeep)
	}
	if s, ok := c["localJournal"].(string); ok && strings.TrimSpace(s) == "" {
		v.addf("changes.localJournal: %q is not allowed; omit it for the default (%q), or use false to turn the local journal off", s, DefaultLocalJournalPath)
	}
}

// changesDefaults names every numeric changes key with its default as the
// error messages print it.
var changesDefaults = []struct{ key, def string }{
	{"retentionDays", fmt.Sprint(DefaultRetentionDays)},
	{"batchRows", fmt.Sprint(DefaultBatchRows)},
	{"transactionSeconds", fmt.Sprint(DefaultTransactionSeconds)},
	{"leaseSeconds", fmt.Sprint(DefaultLeaseSeconds)},
	{"leaseRenewSeconds", fmt.Sprintf("half of leaseSeconds, %d with the default lease", DefaultLeaseRenewSeconds)},
	{"retryAfterSeconds", fmt.Sprint(DefaultRetryAfterSeconds)},
	{"probeRows", fmt.Sprint(DefaultProbeRows)},
	{"localPollMillis", fmt.Sprint(DefaultLocalPollMillis)},
	{"purgeIntervalMinutes", fmt.Sprint(DefaultPurgeIntervalMins)},
}

func (v *ValidationError) unknownFields(path string, obj map[string]any, known []string) {
	for _, k := range sortedKeys(obj) {
		if contains(known, k) {
			continue
		}
		msg := fmt.Sprintf("unknown field %q", k)
		if path != "" {
			msg = path + ": " + msg
		}
		if want, ok := suggest(k, known); ok {
			msg += fmt.Sprintf(" (did you mean %q?)", want)
		}
		v.add(msg)
	}
}

// suggest returns the known key closest to k when it is close enough to be
// a likely typo. Case and word separators are ignored, then one edit is
// allowed, or two for longer names.
func suggest(k string, known []string) (string, bool) {
	fk := fold(k)
	best, bestDist := "", 3
	for _, want := range known {
		fw := fold(want)
		limit := 1
		if len(fw) >= 6 {
			limit = 2
		}
		if d := editDistance(fk, fw); d <= limit && d < bestDist {
			best, bestDist = want, d
		}
	}
	return best, best != ""
}

// fold normalizes a key for typo matching: case and word separators are ignored.
func fold(s string) string {
	s = strings.ToLower(s)
	return strings.NewReplacer("_", "", "-", "").Replace(s)
}

// editDistance is the Levenshtein distance between two ASCII-ish strings.
func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// resolveRefs walks every string value in the tree, expanding ${ENV_VAR}
// and then replacing a value that starts with file:// by the trimmed
// contents of that file. Object keys are never resolved.
func resolveRefs(node any, path string, r Resolver) error {
	switch n := node.(type) {
	case map[string]any:
		for _, k := range sortedKeys(n) {
			child := n[k]
			childPath := k
			if path != "" {
				childPath = path + "." + k
			}
			if s, ok := child.(string); ok {
				resolved, err := resolveString(s, childPath, r)
				if err != nil {
					return err
				}
				n[k] = resolved
				continue
			}
			if err := resolveRefs(child, childPath, r); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range n {
			childPath := fmt.Sprintf("%s[%d]", path, i)
			if s, ok := child.(string); ok {
				resolved, err := resolveString(s, childPath, r)
				if err != nil {
					return err
				}
				n[i] = resolved
				continue
			}
			if err := resolveRefs(child, childPath, r); err != nil {
				return err
			}
		}
	}
	return nil
}

func resolveString(s, path string, r Resolver) (string, error) {
	var missing string
	s = envRef.ReplaceAllStringFunc(s, func(m string) string {
		name := m[2 : len(m)-1]
		v, ok := r.lookupEnv(name)
		if !ok {
			if missing == "" {
				missing = name
			}
			return m
		}
		return v
	})
	if missing != "" && !r.Lenient {
		return "", fmt.Errorf("%s: environment variable %s is not set", path, missing)
	}
	if missing != "" {
		return s, nil
	}
	if name, ok := strings.CutPrefix(s, "file://"); ok {
		if !filepath.IsAbs(name) && r.BaseDir != "" {
			name = filepath.Join(r.BaseDir, name)
		}
		b, err := r.readFile(name)
		if err != nil && r.Lenient {
			return s, nil
		}
		if err != nil {
			return "", fmt.Errorf("%s: %w", path, err)
		}
		return strings.TrimRight(string(b), " \t\r\n"), nil
	}
	return s, nil
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
