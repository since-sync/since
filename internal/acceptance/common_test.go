package acceptance

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

// The logical schema every kind implements in its own DDL:
//
//	sites      (id, tenant_id, name, updated_at)            scope root: tenant_id, writable
//	tasks      (id, site_id, title, done, updated_at)       scopeFk site_id -> sites, writable;
//	                                                         title is at most 100 characters
//	priorities (id, label)                                  read-only lookup, in every scope
//
// A rec is one row in the canonical text form both sides are compared in.
type rec map[string]string

const (
	tenantA = "alpha"
	tenantB = "beta"
	// maxTitle is the longest title the databases accept; a longer one
	// violates a CHECK constraint (a validator on MongoDB).
	maxTitle = 100
)

// fixture is one database of one kind, made for one scenario and dropped
// when it ends. Everything a scenario does to the database directly goes
// through it, in logical terms.
type fixture interface {
	Kind() string
	// NewID mints a key the way a device would for this kind.
	NewID() string
	// ServeEnv and SetupEnv are the environment of `since serve` and of
	// `since setup`.
	ServeEnv() []string
	SetupEnv() []string
	// Role is the database user Since connects as.
	Role() string
	// ApplySetup applies the output of `since setup`, as a database
	// administrator would.
	ApplySetup(t *testing.T, script string)
	// FeedSettings is the "feed" object of the config file.
	FeedSettings() string

	AddSite(t *testing.T, id, tenant, name string, at time.Time)
	AddTasks(t *testing.T, rows []rec)
	SetTask(t *testing.T, id, title string, done bool, at time.Time)
	DeleteTask(t *testing.T, id string)
	AddPriority(t *testing.T, id int, label string)
	// Rows is every row of a table.
	Rows(t *testing.T, table string) []rec
	// Count is the number of rows of a table.
	Count(t *testing.T, table string) int
	// AgeDeleted makes every deleted entry of since_changes days old.
	AgeDeleted(t *testing.T, days int)
}

// stamp is the canonical text of a time: UTC, milliseconds.
func stamp(t time.Time) string {
	return t.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z")
}

func parseStamp(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return t, err
	}
	return t, nil
}

// canon turns a JSON value as the server sends it into canonical text.
func canon(field string, raw json.RawMessage) string {
	var v any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return "?" + string(raw)
	}
	switch x := v.(type) {
	case nil:
		return "<null>"
	case string:
		if field == "updated_at" {
			if t, err := parseStamp(x); err == nil {
				return stamp(t)
			}
		}
		return strings.ToLower(x)
	case bool:
		return fmt.Sprint(x)
	case json.Number:
		return x.String()
	}
	return string(raw)
}

// lowerIDs lower-cases the fields that hold keys.
func fixID(f, v string) string {
	if f == "id" || f == "site_id" {
		return strings.ToLower(v)
	}
	return v
}

// fromRow converts a row a device holds into a rec. MongoDB names the key
// _id; the logical name is id.
func fromRow(row map[string]json.RawMessage) rec {
	r := rec{}
	for k, v := range row {
		name := k
		if k == "_id" {
			name = "id"
		}
		if name == "title" || name == "name" || name == "label" || name == "tenant_id" {
			var s string
			if json.Unmarshal(v, &s) == nil {
				r[name] = s
				continue
			}
		}
		r[name] = fixID(name, canon(name, v))
	}
	return r
}

func recKey(r rec) string { return r["id"] }

// diffRows says how two sets of rows differ, or "" when they are equal.
func diffRows(table string, got, want []rec) string {
	g, w := map[string]rec{}, map[string]rec{}
	for _, r := range got {
		g[recKey(r)] = r
	}
	for _, r := range want {
		w[recKey(r)] = r
	}
	var out []string
	var ids []string
	for id := range g {
		ids = append(ids, id)
	}
	for id := range w {
		if _, ok := g[id]; !ok {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		a, aok := g[id]
		b, bok := w[id]
		switch {
		case aok && !bok:
			out = append(out, fmt.Sprintf("%s %s: on the device only: %v", table, id, a))
		case !aok && bok:
			out = append(out, fmt.Sprintf("%s %s: in the database only: %v", table, id, b))
		default:
			if !sameRec(a, b) {
				out = append(out, fmt.Sprintf("%s %s: device %v, database %v", table, id, a, b))
			}
		}
		if len(out) >= 8 {
			out = append(out, "...")
			break
		}
	}
	return strings.Join(out, "\n")
}

func sameRec(a, b rec) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// newUUID is a version 4 UUID, as a device mints one.
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
