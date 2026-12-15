// Package mongodb is the MongoDB connector, built on change streams. The
// stream's resume token is the feed position.
//
// This file implements config.Catalog over a small Source interface so the
// logic is tested without a server; driver.go supplies the real Source.
package mongodb

import (
	"context"
	"fmt"
	"strings"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

// Source is what the catalog needs from a MongoDB deployment. The real
// implementation lives in driver.go; tests supply a fake.
type Source interface {
	// Collections lists the database's collections with their validator,
	// when one is set, as the $jsonSchema document.
	Collections(ctx context.Context) ([]Collection, error)
	// Indexes lists a collection's indexes as ordered key names.
	Indexes(ctx context.Context, collection string) ([][]string, error)
	// Topology describes the deployment from the hello command.
	Topology(ctx context.Context) (Topology, error)
	// Privileges lists the authenticated user's effective privileges.
	Privileges(ctx context.Context) ([]Privilege, error)
	// Settings reads the server settings and the oplog window check-config
	// reports. A role without clusterMonitor gets Readable false, not an
	// error.
	Settings(ctx context.Context) (Settings, error)
	// Since describes since_changes and since_locks as the server holds
	// them: the indexes of since_changes, the bookkeeping documents present
	// and the number of lock buckets. Called only when since_changes exists.
	Since(ctx context.Context) (SinceInfo, error)
	// OtherIDType probes a collection for a document whose _id is not of
	// the declared type and names the type of the first it finds, or
	// returns "" for none. The probe is time bounded; a timeout is an
	// error.
	OtherIDType(ctx context.Context, collection string, declared bsonval.IDType) (string, error)
	// IsEmpty reports whether the collection holds no document. The _id
	// probe finds nothing in an empty collection, so check-config says so
	// and tells the operator to declare the _id type.
	IsEmpty(ctx context.Context, collection string) (bool, error)
	// MissingParents counts, among at most limit documents of child whose
	// field is set, those whose value names no document of parent. parentID
	// is the _id type of parent.
	MissingParents(ctx context.Context, child, field, parent string, parentID bsonval.IDType, limit int64) (MissingResult, error)
}

// Settings are the server settings check-config reads with clusterMonitor.
type Settings struct {
	// Readable is false when the role may not read them; every other field
	// is then empty.
	Readable bool
	// TransactionLifetimeSeconds is transactionLifetimeLimitSeconds.
	TransactionLifetimeSeconds int
	// SnapshotWindowSeconds is minSnapshotHistoryWindowInSeconds.
	SnapshotWindowSeconds int
	// FCV is the featureCompatibilityVersion, such as "7.0".
	FCV string
	// OplogHours is the span the oplog holds, in hours; 0 when the oplog
	// could not be read.
	OplogHours float64
	// ChangesShare is the share of recent oplog entries written to
	// since_changes, from 0 to 1; negative when unknown.
	ChangesShare float64
}

// IndexSpec is one index as the server reports it.
type IndexSpec struct {
	Name string
	// Keys are the indexed fields in order: "field" for ascending, and
	// "field:-1" or "field:text" for any other kind.
	Keys   []string
	Unique bool
	// Partial is the partial filter as compact JSON, empty for none.
	Partial string
	// Collation is the index's collation locale, empty for the default.
	Collation string
}

// SinceInfo describes the collections Since owns.
type SinceInfo struct {
	Indexes []IndexSpec
	// Seeds are the doc_ids of the bookkeeping documents present.
	Seeds []string
	// Buckets is how many lock bucket documents since_locks holds.
	Buckets int64
}

// MissingResult is the outcome of a missing-parent count.
type MissingResult struct {
	Checked, Missing int64
}

// Collection is one collection and its optional $jsonSchema validator.
type Collection struct {
	Name string
	// Kind is "collection", "view" or "timeseries"; empty means collection.
	Kind string
	// Capped is true for a capped collection.
	Capped bool
	// Collation is the collection's default collation locale; empty or
	// "simple" is the binary collation.
	Collation string
	// Schema is the $jsonSchema document, or nil when the collection has no
	// validator. Only top-level "properties" and "bsonType" are read.
	Schema map[string]any
}

// Topology is the part of the hello response the feed check needs.
type Topology struct {
	// SetName is non-empty on a replica-set member.
	SetName string
	// Mongos is true when connected to a sharded cluster router.
	Mongos bool
	// Version is the server version, for messages.
	Version string
	// Service names a wire-compatible service that is not MongoDB (Amazon
	// DocumentDB, Azure Cosmos DB for MongoDB) when the server identifies
	// as one; empty for MongoDB.
	Service string
}

// Privilege is one entry of connectionStatus.authenticatedUserPrivileges.
type Privilege struct {
	DB         string
	Collection string // empty means every collection in DB
	// Cluster marks a cluster-wide privilege (inprog, killAnySession).
	Cluster bool
	Actions []string
}

// Catalog answers config.Catalog for one database.
type Catalog struct {
	db          string
	user        string
	cfg         *config.Config
	src         Source
	tables      map[string]config.TableInfo
	noValidator []string
	topology    Topology
	privileges  []Privilege
	settings    Settings

	// colls are the database's collections by name, since holds what the
	// server says of since_changes and since_locks (valid when
	// colls[changes.Table] exists).
	colls map[string]Collection
	since SinceInfo
	// otherID is, by configured collection, the type of a document found
	// whose _id is not the declared one; idProbeErr is why a probe could
	// not tell.
	otherID    map[string]string
	idProbeErr map[string]error
	// idUndeclaredEmpty are the configured collections that are empty and
	// whose validator does not declare _id: the type Since assumes
	// (ObjectId) is a guess nothing has checked.
	idUndeclaredEmpty map[string]bool
	// params are the query parameters of the connection URL.
	params map[string]string

	// conn is the open connection the driver build sets (driver.go); nil
	// for a catalog loaded from a fake Source.
	conn *catalogConn
}

// SetURLParams gives the catalog the query parameters of the connection
// URL, which check-config reads for the read preference, the read concern
// and the write concern (design 10.1).
func (c *Catalog) SetURLParams(params map[string]string) { c.params = params }

// Load introspects the configured collections through src.
func Load(ctx context.Context, src Source, dbName, user string, cfg *config.Config) (*Catalog, error) {
	c := &Catalog{db: dbName, user: user, cfg: cfg, src: src, tables: map[string]config.TableInfo{},
		colls: map[string]Collection{}, otherID: map[string]string{}, idProbeErr: map[string]error{}, idUndeclaredEmpty: map[string]bool{}}

	colls, err := src.Collections(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	for _, col := range colls {
		c.colls[col.Name] = col
	}

	for _, name := range cfg.TableNames() {
		col, ok := c.colls[name]
		if !ok {
			continue
		}
		// A document may hold fields its validator does not declare, and
		// pull sends them (design 7.2): push writes them too.
		info := config.TableInfo{PrimaryKey: []string{"_id"}, OpenColumns: true}
		if col.Schema == nil {
			info.ColumnsUnknown = true
			info.Columns = map[string]config.Column{"_id": {Kind: config.KindUUID, Type: "objectId"}}
			c.noValidator = append(c.noValidator, name)
		} else {
			info.Columns = columnsFromSchema(col.Schema)
		}
		idx, err := src.Indexes(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("listing indexes on %s: %w", name, err)
		}
		info.Indexes = idx
		c.tables[name] = info
	}

	if c.topology, err = src.Topology(ctx); err != nil {
		return nil, fmt.Errorf("hello: %w", err)
	}
	if c.privileges, err = src.Privileges(ctx); err != nil {
		return nil, fmt.Errorf("connectionStatus: %w", err)
	}
	if c.settings, err = src.Settings(ctx); err != nil {
		return nil, fmt.Errorf("server settings: %w", err)
	}
	if _, ok := c.colls[changes.Table]; ok {
		if c.since, err = src.Since(ctx); err != nil {
			return nil, fmt.Errorf("reading %s: %w", changes.Table, err)
		}
	}
	// The _id probe of design 7.1: one time bounded query per collection of
	// a usable kind with a supported declared type.
	for _, name := range cfg.TableNames() {
		col, ok := c.colls[name]
		if !ok || (col.Kind != "" && col.Kind != "collection") {
			continue
		}
		want, err := bsonval.IDTypeOf(c.tables[name].Columns["_id"].Type)
		if err != nil {
			continue
		}
		found, err := src.OtherIDType(ctx, name, want)
		if err != nil {
			c.idProbeErr[name] = err
			continue
		}
		if found != "" {
			c.otherID[name] = found
		} else if !idDeclared(col.Schema) {
			if empty, err := src.IsEmpty(ctx, name); err == nil && empty {
				c.idUndeclaredEmpty[name] = true
			}
		}
	}
	return c, nil
}

// Table implements config.Catalog.
func (c *Catalog) Table(name string) (config.TableInfo, bool) {
	t, ok := c.tables[name]
	return t, ok
}

// DeclaresForeignKeys implements config.Catalog. MongoDB has no foreign-key
// constraints; scopeFk is taken on the file's word.
func (c *Catalog) DeclaresForeignKeys() bool { return false }

// IndexStatement renders the createIndex call an operator can paste.
func IndexStatement(collection string, keys []string) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s: 1", quoteKey(k))
	}
	return fmt.Sprintf("db.%s.createIndex({ %s })", collection, strings.Join(parts, ", "))
}

func quoteKey(k string) string {
	for _, r := range k {
		if !(r == '_' || r == '$' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')) {
			return fmt.Sprintf("%q", k)
		}
	}
	return k
}

// idDeclared reports whether a validator's properties declare _id.
func idDeclared(schema map[string]any) bool {
	props, _ := schema["properties"].(map[string]any)
	_, ok := props["_id"]
	return ok
}

// property with no bsonType, or a union, is KindUnknown.
func columnsFromSchema(schema map[string]any) map[string]config.Column {
	cols := map[string]config.Column{"_id": {Kind: config.KindUUID, Type: "objectId"}}
	props, _ := schema["properties"].(map[string]any)
	for name, raw := range props {
		spec, _ := raw.(map[string]any)
		typ := bsonType(spec)
		k := kindOf(typ)
		if name == "_id" {
			// An ObjectId or a binary UUID can be minted by a client; a
			// string or a number assigned by the application cannot be
			// assumed to be.
			switch typ {
			case "objectId", "binData", "":
				k = config.KindUUID
				if typ == "" {
					typ = "objectId"
				}
			}
		}
		cols[name] = config.Column{Kind: k, Type: typ}
	}
	return cols
}

func bsonType(spec map[string]any) string {
	switch t := spec["bsonType"].(type) {
	case string:
		return t
	case []any:
		if len(t) == 1 {
			if s, ok := t[0].(string); ok {
				return s
			}
		}
		parts := make([]string, 0, len(t))
		for _, x := range t {
			if s, ok := x.(string); ok {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "|")
	}
	if t, ok := spec["type"].(string); ok { // JSON Schema spelling
		return t
	}
	return ""
}

func kindOf(bson string) config.Kind {
	switch bson {
	case "int", "long", "double", "decimal", "number":
		return config.KindNumber
	case "string":
		return config.KindString
	case "date", "timestamp":
		return config.KindTime
	case "bool":
		return config.KindBool
	case "binData":
		return config.KindBinary
	case "object", "array":
		return config.KindJSON
	}
	return config.KindUnknown
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
