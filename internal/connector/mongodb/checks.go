package mongodb

// check-config for MongoDB (docs/design/mongodb.md 10.4): the hooks the
// shared catalog check calls. Every problem names its fix.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector/mongodb/bsonval"
)

// setupFix is what to do about anything setup creates.
const setupFix = "run `since setup` and apply the script it prints with mongosh, as a database administrator"

// minMajor is the oldest MongoDB major version Since supports.
const minMajor = 7

// missingParentLimit bounds how many documents of a child collection the
// missing-parent count looks at.
const missingParentLimit = 200000

var (
	_ config.ChangeStore  = (*Catalog)(nil)
	_ config.TableChecker = (*Catalog)(nil)
	_ config.Phrases      = (*Catalog)(nil)
	_ config.Scanner      = (*Catalog)(nil)
	_ config.Warner       = (*Catalog)(nil)
)

// allows reports whether the privilege includes the action ("*" is every
// action, what a server without access control grants).
func (p Privilege) allows(action string) bool {
	for _, a := range p.Actions {
		if a == action || a == "*" {
			return true
		}
	}
	return false
}

// hasDB reports whether the user holds the action on every collection of
// the database.
func (c *Catalog) hasDB(action string) bool {
	for _, p := range c.privileges {
		if !p.Cluster && (p.DB == c.db || p.DB == "") && p.Collection == "" && p.allows(action) {
			return true
		}
	}
	return false
}

// hasOn reports whether the user holds the action on the collection, by a
// grant on it or on the whole database.
func (c *Catalog) hasOn(collection, action string) bool {
	for _, p := range c.privileges {
		if !p.Cluster && (p.DB == c.db || p.DB == "") && (p.Collection == "" || p.Collection == collection) && p.allows(action) {
			return true
		}
	}
	return false
}

// hasCluster reports whether the user holds a cluster-wide action.
func (c *Catalog) hasCluster(action string) bool {
	for _, p := range c.privileges {
		if p.Cluster && p.allows(action) {
			return true
		}
	}
	return false
}

// missingOn lists the actions the user lacks on a collection ("" for the
// whole database).
func (c *Catalog) missingOn(collection string, actions ...string) []string {
	var out []string
	for _, a := range actions {
		var ok bool
		if collection == "" {
			ok = c.hasDB(a)
		} else {
			ok = c.hasOn(collection, a)
		}
		if !ok {
			out = append(out, a)
		}
	}
	return out
}

// grant renders the call that gives the since_sync role the actions.
func (c *Catalog) grant(collection string, actions []string) string {
	quoted := make([]string, len(actions))
	for i, a := range actions {
		quoted[i] = strconv.Quote(a)
	}
	return fmt.Sprintf(`db.getSiblingDB(%q).grantPrivilegesToRole(%q, [{resource: {db: %q, collection: %q}, actions: [%s]}])`,
		c.db, changes.MongoRole, c.db, collection, strings.Join(quoted, ", "))
}

// majorMinor reads the first two numbers of a version such as "7.0.14".
func majorMinor(v string) (major, minor int, ok bool) {
	parts := strings.SplitN(v, ".", 3)
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	return major, minor, err1 == nil && err2 == nil
}

// ChangeFeed implements config.Catalog: the deployment must be a MongoDB
// replica set of 7.0 or later that the role can follow, and the settings
// Since depends on must fit the configuration.
func (c *Catalog) ChangeFeed() error {
	var probs []string
	t := c.topology
	switch {
	case t.Service != "":
		probs = append(probs, fmt.Sprintf("the server is %s, which is not supported: it differs from MongoDB in snapshot reads, transactions and change streams; use MongoDB 7.0 or later", t.Service))
	case t.Mongos:
		probs = append(probs, "this is a mongos router: sharded clusters are not supported; connect to a replica set")
	case t.SetName == "":
		probs = append(probs, "change streams need a replica set; start mongod with --replSet rs0 and run rs.initiate() (a single node is enough)")
	}
	if major, _, ok := majorMinor(t.Version); ok && major < minMajor {
		probs = append(probs, fmt.Sprintf("MongoDB %s is older than 7.0, the oldest version Since supports; upgrade to 7.0 or later", t.Version))
	}
	if major, _, ok := majorMinor(c.settings.FCV); ok && major < minMajor {
		probs = append(probs, fmt.Sprintf("featureCompatibilityVersion is %s; Since needs 7.0 or later (db.adminCommand({setFeatureCompatibilityVersion: \"7.0\", confirm: true}) once every member runs 7.0)", c.settings.FCV))
	}
	if miss := c.missingOn("", "changeStream", "find", "listCollections", "listIndexes"); len(miss) > 0 {
		probs = append(probs, fmt.Sprintf("user %q lacks %s on database %q; grant them (or the read role): %s",
			c.user, strings.Join(miss, ", "), c.db, c.grant("", miss)))
	}
	if limit := c.settings.TransactionLifetimeSeconds; c.settings.Readable && limit > 0 && c.cfg != nil {
		if n := c.cfg.Changes.TransactionSeconds; n >= limit {
			probs = append(probs, fmt.Sprintf("changes.transactionSeconds (%d) is not below the server's transactionLifetimeLimitSeconds (%d), so the server would end a feed transaction first; lower it", n, limit))
		}
		if n := c.cfg.Push.TransactionSeconds; c.cfg.PushEnabled() && n >= limit {
			probs = append(probs, fmt.Sprintf("push.transactionSeconds (%d) is not below the server's transactionLifetimeLimitSeconds (%d), so the server would end a push transaction first; lower it", n, limit))
		}
	}
	if rp := c.params["readPreference"]; rp != "" && rp != "primary" {
		probs = append(probs, fmt.Sprintf("the connection URL sets readPreference=%s; Since reads from the primary only (a secondary can be behind the change stream); remove the parameter", rp))
	}
	if len(probs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(probs, "; "))
}

// CanWrite implements config.Catalog. Push inserts and updates and never
// removes (design 10.3).
func (c *Catalog) CanWrite(collection string) bool {
	return len(c.missingOn(collection, "insert", "update")) == 0
}

// CannotWrite implements config.Phrases.
func (c *Catalog) CannotWrite(collection string) string {
	miss := c.missingOn(collection, "insert", "update")
	if len(miss) == 0 {
		return ""
	}
	return fmt.Sprintf("grant %s on collection %s (%s), or set writable: false", strings.Join(miss, " and "), collection, c.grant(collection, miss))
}

// NoTable implements config.Phrases.
func (c *Catalog) NoTable(string) string {
	return fmt.Sprintf("collection does not exist in the database %q", c.db)
}

// SinceTable implements config.ChangeStore: since_changes and since_locks
// as setup leaves them, and the role's privileges on them.
func (c *Catalog) SinceTable() error {
	var probs []string
	for _, name := range []string{changes.Table, changes.LocksCollection} {
		col, ok := c.colls[name]
		switch {
		case !ok:
			probs = append(probs, fmt.Sprintf("collection %s does not exist; %s", name, setupFix))
		case col.Kind != "" && col.Kind != "collection":
			probs = append(probs, fmt.Sprintf("%s is a %s; it must be an ordinary collection that setup creates", name, col.Kind))
		case col.Collation != "" && col.Collation != "simple":
			probs = append(probs, fmt.Sprintf("%s has the collation %q; it must have the simple (binary) collation, or keys that differ only in case would be taken for the same; drop it and %s", name, col.Collation, setupFix))
		}
	}
	if _, ok := c.colls[changes.Table]; ok {
		probs = append(probs, c.indexProblems()...)
		have := map[string]bool{}
		for _, d := range c.since.Seeds {
			have[d] = true
		}
		var gone []string
		for _, d := range changes.MongoSeedDocs {
			if !have[d] {
				gone = append(gone, d)
			}
		}
		if len(gone) > 0 {
			probs = append(probs, fmt.Sprintf("the bookkeeping document(s) %s are missing from %s; %s", strings.Join(gone, ", "), changes.Table, setupFix))
		}
	}
	if _, ok := c.colls[changes.LocksCollection]; ok && c.since.Buckets < changes.LockBuckets {
		probs = append(probs, fmt.Sprintf("%s holds %d of %d lock bucket documents; %s", changes.LocksCollection, c.since.Buckets, changes.LockBuckets, setupFix))
	}
	if miss := c.missingOn(changes.Table, "find", "insert", "update", "remove"); len(miss) > 0 {
		probs = append(probs, fmt.Sprintf("the role lacks %s on %s; %s", strings.Join(miss, ", "), changes.Table, c.grant(changes.Table, miss)))
	}
	if miss := c.missingOn(changes.LocksCollection, "find", "update"); len(miss) > 0 {
		probs = append(probs, fmt.Sprintf("the role lacks %s on %s; %s", strings.Join(miss, ", "), changes.LocksCollection, c.grant(changes.LocksCollection, miss)))
	}
	if len(probs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(probs, "; "))
}

// indexProblems compares the indexes of since_changes with the five setup
// creates: name, keys, uniqueness, partial filter and collation.
func (c *Catalog) indexProblems() []string {
	byName := map[string]IndexSpec{}
	for _, s := range c.since.Indexes {
		byName[s.Name] = s
	}
	var probs []string
	for _, d := range changes.MongoIndexes {
		s, ok := byName[d.Name]
		if !ok {
			probs = append(probs, fmt.Sprintf("index %s is missing; %s", d.Name, setupFix))
			continue
		}
		var diffs []string
		if want, got := strings.Join(d.Keys, ", "), strings.Join(s.Keys, ", "); want != got {
			diffs = append(diffs, fmt.Sprintf("it has the keys (%s) where Since needs (%s)", got, want))
		}
		if d.Unique != s.Unique {
			if d.Unique {
				diffs = append(diffs, "it is not unique")
			} else {
				diffs = append(diffs, "it is unique")
			}
		}
		if d.PartialJSON != s.Partial {
			switch {
			case d.PartialJSON == "":
				diffs = append(diffs, fmt.Sprintf("it has the partial filter %s where Since needs none", s.Partial))
			case s.Partial == "":
				diffs = append(diffs, fmt.Sprintf("it has no partial filter where Since needs %s", d.PartialJSON))
			default:
				diffs = append(diffs, fmt.Sprintf("it has the partial filter %s where Since needs %s", s.Partial, d.PartialJSON))
			}
		}
		if s.Collation != "" && s.Collation != "simple" {
			diffs = append(diffs, fmt.Sprintf("it has the collation %q where Since needs the simple collation", s.Collation))
		}
		if len(diffs) > 0 {
			probs = append(probs, fmt.Sprintf("index %s differs from what Since needs: %s; drop it with db.%s.dropIndex(%q) and %s",
				d.Name, strings.Join(diffs, ", "), changes.Table, d.Name, setupFix))
		}
	}
	return probs
}

// TableProblems implements config.TableChecker: what makes a configured
// collection unusable.
func (c *Catalog) TableProblems(table string, t config.Table, writable bool) []string {
	var probs []string
	col := c.colls[table]
	switch col.Kind {
	case "view":
		probs = append(probs, "is a view; change streams cannot follow a view. Configure the collection the view reads instead")
	case "timeseries":
		probs = append(probs, "is a time-series collection; change streams cannot follow it and it cannot take a push")
	}
	if col.Capped {
		probs = append(probs, "is a capped collection; the server trims it with no change events, so devices would keep every trimmed document, and it cannot take every write a push may make. Use an uncapped collection")
	}
	if info, ok := c.tables[table]; ok {
		declared := info.Columns["_id"].Type
		want, err := bsonval.IDTypeOf(declared)
		if err != nil {
			probs = append(probs, err.Error())
		} else if other := c.otherID[table]; other != "" {
			probs = append(probs, fmt.Sprintf("has a document with an _id of type %s, but the collection's _id type is %s; mixed _id types in one collection are not supported. Fix or remove those documents, or declare the type in the validator: %s", other, want, idValidatorFix(table, other)))
		}
	}
	for _, sc := range t.ScopeColumns() {
		if strings.Contains(sc, ".") {
			probs = append(probs, fmt.Sprintf("scope %q is below the top level; scope fields must be top-level fields of the document", sc))
		}
	}
	if fk, _, ok := t.Fk(); ok && strings.Contains(fk, ".") {
		probs = append(probs, fmt.Sprintf("scopeFk %q is below the top level; the field must be a top-level field of the document", fk))
	}
	return probs
}

// idValidatorFix is the collMod that declares the _id type of a collection
// (kind is the $type alias: string, int, long, binData). It keeps the
// collection's other validator rules: merge the _id property into the
// existing $jsonSchema, do not replace it.
func idValidatorFix(collection, kind string) string {
	return fmt.Sprintf(`db.runCommand({ collMod: %q, validator: { $jsonSchema: { bsonType: "object", properties: { _id: { bsonType: %q } } } } }) // merge this _id property into the collection's existing $jsonSchema`, collection, kind)
}

// Warnings implements config.Warner.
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
	var undeclared []string
	for name := range c.idUndeclaredEmpty {
		undeclared = append(undeclared, name)
	}
	sort.Strings(undeclared)
	for _, name := range undeclared {
		ws = append(ws, config.Warning{Table: name,
			Message: "the collection is empty and its validator does not declare _id, so Since assumes an ObjectId _id. If its documents will have another _id (a string, a number or a UUID), the server refuses to start once they exist (a document with an _id of type X, but the collection's _id type is objectId); declare the type now",
			Fix:     idValidatorFix(name, "string")})
	}
	names := make([]string, 0, len(c.idProbeErr))
	for name := range c.idProbeErr {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		ws = append(ws, config.Warning{Table: name,
			Message: fmt.Sprintf("the _id types could not be checked (%v); a document of another type is not detected here, and the feed stops with an error when it meets one", c.idProbeErr[name])})
	}

	if c.cfg != nil {
		for _, k := range []struct {
			set  bool
			name string
			why  string
		}{
			{c.cfg.Schema != "", "schema", "the database is the namespace"},
			{c.cfg.Feed.PublicationSet, "feed.publication", "the feed is a change stream, which has no publication"},
			{c.cfg.Feed.SlotSet, "feed.slot", "the feed is a change stream, which has no slot"},
			{c.cfg.Push.LockTimeoutSet, "push.lockTimeoutSeconds", "transactions do not wait for document locks, they conflict at once"},
		} {
			if k.set {
				ws = append(ws, config.Warning{Section: k.name, Message: "ignored on MongoDB: " + k.why})
			}
		}
	}
	var urlKeys []string
	for _, k := range []string{"readConcernLevel", "w"} {
		if c.params[k] != "" {
			urlKeys = append(urlKeys, k)
		}
	}
	if len(urlKeys) > 0 {
		ws = append(ws, config.Warning{Section: "connection URL",
			Message: fmt.Sprintf("%s set in the URL has no effect: Since sets its own read and write concern for each operation", strings.Join(urlKeys, " and "))})
	}

	if !c.hasOn(changes.LocksCollection, "insert") {
		ws = append(ws, config.Warning{Section: changes.LocksCollection,
			Message: "the role cannot insert into " + changes.LocksCollection + ": the feed's idle write is refused, so while the source is quiet a change can reach devices up to 10 seconds late instead of in well under a second. Pushes and the feed work",
			Fix:     c.grant(changes.LocksCollection, []string{"insert"})})
	}
	return ws
}

// reports are the findings only check-config prints, so a start of serve
// stays quiet: the server settings, the oplog window, and the optional
// privileges that shorten a takeover.
func (c *Catalog) reports() []config.Warning {
	ws := c.settingWarnings()
	if !c.hasCluster("inprog") || !c.hasCluster("killAnySession") {
		ws = append(ws, config.Warning{Section: "takeover",
			Message: "the role does not hold inprog and killAnySession (optional): if a writer dies inside a transaction, a standby waits until the server ends that transaction (transactionLifetimeLimitSeconds, 60 seconds by default) before it takes over, instead of ending its session at once"})
	}
	return ws
}

// settingWarnings reports the server settings, or that they are not
// readable.
func (c *Catalog) settingWarnings() []config.Warning {
	s := c.settings
	if !s.Readable {
		return []config.Warning{{Section: "server settings",
			Message: "not readable with this role: the oplog window, transactionLifetimeLimitSeconds, minSnapshotHistoryWindowInSeconds and featureCompatibilityVersion are not checked. Optional: grant clusterMonitor",
			Fix:     fmt.Sprintf(`db.getSiblingDB("admin").grantRolesToUser(%q, [{role: "clusterMonitor", db: "admin"}])`, c.user)}}
	}
	var ws []config.Warning
	switch {
	case s.OplogHours <= 0:
		ws = append(ws, config.Warning{Section: "oplog", Message: "the oplog window could not be read with this role"})
	case s.OplogHours < 24:
		ws = append(ws, config.Warning{Section: "oplog",
			Message: fmt.Sprintf("the oplog holds about %.0f hours of writes. Since roughly doubles the oplog volume of synced writes; an outage longer than the window costs a rebuild (never a device re-download). 24 hours or more is recommended", s.OplogHours),
			Fix:     `db.adminCommand({replSetResizeOplog: 1, minRetentionHours: 24})   // or set storage.oplogMinRetentionHours`})
	default:
		ws = append(ws, config.Warning{Section: "oplog",
			Message: fmt.Sprintf("the oplog holds about %.0f hours of writes (24 or more is recommended)", s.OplogHours)})
	}
	if s.ChangesShare >= 0 {
		ws = append(ws, config.Warning{Section: "oplog",
			Message: fmt.Sprintf("%s took about %.0f%% of the latest oplog entries", changes.Table, s.ChangesShare*100)})
	}
	if s.SnapshotWindowSeconds > 0 {
		ws = append(ws, config.Warning{Section: "server settings",
			Message: fmt.Sprintf("minSnapshotHistoryWindowInSeconds is %d: Since reads a change's documents as of its commit time; if the feed falls behind by more than that, it reads the current state instead and raises a lag alarm. Raise it for a busy feed (it costs cache)", s.SnapshotWindowSeconds)})
	}
	return ws
}

// ScanWarnings implements config.Scanner: the reports of check-config, and
// for every scopeFk the count of documents whose parent no longer exists
// (design 8.3), which reads child collections. Only check-config asks for
// them.
func (c *Catalog) ScanWarnings() []config.Warning {
	ws := c.reports()
	if c.cfg == nil || c.src == nil {
		return ws
	}
	for _, name := range c.cfg.TableNames() {
		field, parent, ok := c.cfg.Tables[name].Fk()
		if !ok || strings.Contains(field, ".") {
			continue
		}
		pinfo, ok := c.tables[parent]
		if !ok {
			continue
		}
		pid, err := bsonval.IDTypeOf(pinfo.Columns["_id"].Type)
		if err != nil {
			continue
		}
		if _, ok := c.tables[name]; !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		res, err := c.src.MissingParents(ctx, name, field, parent, pid, missingParentLimit)
		cancel()
		switch {
		case err != nil:
			ws = append(ws, config.Warning{Table: name, Message: fmt.Sprintf("the documents whose parent in %s no longer exists could not be counted: %v", parent, err)})
		case res.Missing > 0:
			ws = append(ws, config.Warning{Table: name,
				Message: fmt.Sprintf("%d of %d documents checked have a parent in %s that no longer exists (MongoDB has no foreign keys, so the application can leave such orphans); they have the scope \"\", so no device receives them", res.Missing, res.Checked, parent)})
		}
	}
	return ws
}
