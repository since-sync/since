//go:build mongo

// The real Source over the official driver. Built only with -tags mongo
// until the module is added to go.mod; see design/mongodb.md.

package mongodb

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/since-sync/since/internal/config"
)

func init() { open = openDriver }

// URI builds a connection URI from the environment connection. Multi-host
// values and mongodb+srv are passed through as given.
func URI(d *config.Database) string {
	scheme := "mongodb"
	host := d.Host
	if d.SRV {
		scheme = "mongodb+srv"
	} else if d.Port != 0 && !containsPort(host) {
		host = fmt.Sprintf("%s:%d", host, d.Port)
	}
	u := url.URL{Scheme: scheme, Host: host, Path: "/" + d.Name}
	q := url.Values{}
	if d.User != "" {
		// A server without access control takes no credentials.
		u.User = url.UserPassword(d.User, d.Password)
		q.Set("authSource", "admin")
	}
	if !d.TLS {
		q.Set("tls", "false")
	} else if !d.SRV {
		q.Set("tls", "true")
	}
	for k, v := range d.Params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func containsPort(h string) bool {
	for i := len(h) - 1; i >= 0; i-- {
		if h[i] == ':' {
			return true
		}
		if h[i] == ']' || h[i] == ',' {
			return false
		}
	}
	return false
}

type driverSource struct {
	client *mongo.Client
	db     *mongo.Database
}

func openDriver(ctx context.Context, d *config.Database, cfg *config.Config) (*Catalog, func() error, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, err := mongo.Connect(ReadClientOptions(options.Client().ApplyURI(URI(d)).SetServerSelectionTimeout(10 * time.Second)))
	if err != nil {
		return nil, nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		client.Disconnect(context.Background())
		return nil, nil, fmt.Errorf("cannot reach MongoDB at %s: %v", d.Host, err)
	}
	src := &driverSource{client: client, db: client.Database(d.Name)}
	cat, err := Load(ctx, src, d.Name, d.User, cfg)
	if err != nil {
		client.Disconnect(context.Background())
		return nil, nil, err
	}
	cat.SetURLParams(d.Params)
	cat.conn = &catalogConn{client: client, uri: URI(d), cfg: cfg, readGate: true}
	return cat, func() error {
		cat.conn.close()
		return client.Disconnect(context.Background())
	}, nil
}

func (s *driverSource) Collections(ctx context.Context) ([]Collection, error) {
	cur, err := s.db.ListCollections(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out []Collection
	for cur.Next(ctx) {
		var spec struct {
			Name    string `bson:"name"`
			Type    string `bson:"type"`
			Options struct {
				Validator bson.Raw `bson:"validator"`
				Capped    bool     `bson:"capped"`
				Collation struct {
					Locale string `bson:"locale"`
				} `bson:"collation"`
			} `bson:"options"`
		}
		if err := cur.Decode(&spec); err != nil {
			return nil, err
		}
		c := Collection{Name: spec.Name, Capped: spec.Options.Capped, Collation: spec.Options.Collation.Locale}
		if spec.Type != "collection" {
			c.Kind = spec.Type
		}
		if js, ok := schemaOf(spec.Options.Validator); ok {
			c.Schema = js
		}
		out = append(out, c)
	}
	return out, cur.Err()
}

// schemaOf reads the $jsonSchema of a validator as nested maps. The driver
// decodes an embedded document inside a map[string]any as a bson.D, which
// the catalog does not read, so the validator goes through relaxed
// Extended JSON instead.
func schemaOf(validator bson.Raw) (map[string]any, bool) {
	js, err := validator.LookupErr("$jsonSchema")
	if err != nil || js.Type != bson.TypeEmbeddedDocument {
		return nil, false
	}
	text, err := bson.MarshalExtJSON(js.Document(), false, false)
	if err != nil {
		return nil, false
	}
	var out map[string]any
	if err := json.Unmarshal(text, &out); err != nil {
		return nil, false
	}
	return out, true
}

func (s *driverSource) Indexes(ctx context.Context, collection string) ([][]string, error) {
	cur, err := s.db.Collection(collection).Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var out [][]string
	for cur.Next(ctx) {
		var spec struct {
			Key bson.D `bson:"key"`
		}
		if err := cur.Decode(&spec); err != nil {
			return nil, err
		}
		keys := make([]string, len(spec.Key))
		for i, e := range spec.Key {
			keys[i] = e.Key
		}
		out = append(out, keys)
	}
	return out, cur.Err()
}

func (s *driverSource) Topology(ctx context.Context) (Topology, error) {
	var helloRaw bson.Raw
	if err := s.db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&helloRaw); err != nil {
		return Topology{}, err
	}
	var hello struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}
	if err := bson.Unmarshal(helloRaw, &hello); err != nil {
		return Topology{}, err
	}
	var buildRaw bson.Raw
	_ = s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&buildRaw)
	var build struct {
		Version string `bson:"version"`
	}
	_ = bson.Unmarshal(buildRaw, &build)
	return Topology{SetName: hello.SetName, Mongos: hello.Msg == "isdbgrid", Version: build.Version,
		Service: serviceOf(helloRaw, buildRaw)}, nil
}

func (s *driverSource) Privileges(ctx context.Context) ([]Privilege, error) {
	var status struct {
		AuthInfo struct {
			Users      []bson.Raw `bson:"authenticatedUsers"`
			Privileges []struct {
				Resource struct {
					DB         string `bson:"db"`
					Collection string `bson:"collection"`
					AnyRes     bool   `bson:"anyResource"`
					Cluster    bool   `bson:"cluster"`
				} `bson:"resource"`
				Actions []string `bson:"actions"`
			} `bson:"authenticatedUserPrivileges"`
		} `bson:"authInfo"`
	}
	cmd := bson.D{{Key: "connectionStatus", Value: 1}, {Key: "showPrivileges", Value: true}}
	if err := s.client.Database("admin").RunCommand(ctx, cmd).Decode(&status); err != nil {
		return nil, err
	}
	if len(status.AuthInfo.Users) == 0 {
		// A server without access control lets every connection do
		// everything.
		return []Privilege{{Actions: []string{"*"}}, {Cluster: true, Actions: []string{"*"}}}, nil
	}
	var out []Privilege
	for _, p := range status.AuthInfo.Privileges {
		if p.Resource.AnyRes {
			out = append(out, Privilege{Actions: p.Actions}, Privilege{Cluster: true, Actions: p.Actions})
			continue
		}
		if p.Resource.Cluster {
			out = append(out, Privilege{Cluster: true, Actions: p.Actions})
			continue
		}
		out = append(out, Privilege{DB: p.Resource.DB, Collection: p.Resource.Collection, Actions: p.Actions})
	}
	return out, nil
}
