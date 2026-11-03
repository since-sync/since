// Package mongodb is the MongoDB connector, built on change streams. The
// stream's resume token is the feed position.
//
// This file implements config.Catalog over a small Source interface so the
// logic is tested without a server; driver.go supplies the real Source.
package mongodb

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/since-sync/since/internal/config"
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
}

// Collection is one collection and its optional $jsonSchema validator.
type Collection struct {
	Name string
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
}

// Privilege is one entry of connectionStatus.authenticatedUserPrivileges.
type Privilege struct {
	DB         string
	Collection string // empty means every collection in DB
	Actions    []string
}

// Catalog answers config.Catalog for one database.
type Catalog struct {
	db          string
	user        string
	tables      map[string]config.TableInfo
	noValidator []string
	topology    Topology
	privileges  []Privilege

	// conn is the open connection the driver build sets (driver.go); nil
	// for a catalog loaded from a fake Source.
	conn *catalogConn
}

// Load introspects the configured collections through src.
func Load(ctx context.Context, src Source, dbName, user string, cfg *config.Config) (*Catalog, error) {
	c := &Catalog{db: dbName, user: user, tables: map[string]config.TableInfo{}}

	colls, err := src.Collections(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	byName := map[string]Collection{}
	for _, col := range colls {
		byName[col.Name] = col
	}

	for _, name := range cfg.TableNames() {
		col, ok := byName[name]
		if !ok {
			continue
		}
		info := config.TableInfo{PrimaryKey: []string{"_id"}}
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

// ChangeFeed implements config.Catalog. Change streams need a replica set
// or a mongos, and the user needs changeStream and find on the database.
func (c *Catalog) ChangeFeed() error {
	if c.topology.SetName == "" && !c.topology.Mongos {
		return fmt.Errorf("change streams need a replica set; start mongod with --replSet rs0 and run rs.initiate() (a single node is enough)")
	}
	if !c.has("changeStream") || !c.has("find") {
		return fmt.Errorf("user %q lacks changeStream or find on database %q; grant the read role: db.grantRolesToUser(%q, [{ role: \"read\", db: %q }])", c.user, c.db, c.user, c.db)
	}
	return nil
}

// CanWrite implements config.Catalog.
func (c *Catalog) CanWrite(collection string) bool {
	return c.hasOn(collection, "insert") && c.hasOn(collection, "update") && c.hasOn(collection, "remove")
}

// Warnings implements config.Warner: collections with no validator accept
// any document, so nothing checks what clients push.
func (c *Catalog) Warnings() []config.Warning {
	var ws []config.Warning
	sort.Strings(c.noValidator)
	for _, name := range c.noValidator {
		ws = append(ws, config.Warning{
			Table:   name,
			Message: "collection has no $jsonSchema validator; nothing checks the shape of documents clients push, and misspelled scope or exclude fields cannot be detected",
			Fix:     fmt.Sprintf(`db.runCommand({ collMod: %q, validator: { $jsonSchema: { bsonType: "object", required: [...], properties: {...} } } })`, name),
		})
	}
	return ws
}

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

// has reports whether the user holds the action on the whole database or
// on any of its collections (enough for changeStream/find on the stream).
func (c *Catalog) has(action string) bool {
	for _, p := range c.privileges {
		if (p.DB == c.db || p.DB == "") && contains(p.Actions, action) {
			return true
		}
	}
	return false
}

func (c *Catalog) hasOn(collection, action string) bool {
	for _, p := range c.privileges {
		if (p.DB == c.db || p.DB == "") && (p.Collection == "" || p.Collection == collection) && contains(p.Actions, action) {
			return true
		}
	}
	return false
}

// columnsFromSchema reads top-level properties and their bsonType. A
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
