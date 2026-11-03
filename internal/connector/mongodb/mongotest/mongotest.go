// Package mongotest gives tests a MongoDB replica set: SINCE_TEST_MONGO
// names it (host:port). Without it the tests skip; with it pointing at a
// standalone server they fail, since every MongoDB feature Since uses
// needs a replica set (docs/design/mongodb.md 11.2).
package mongotest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Env is the variable naming the test server.
const Env = "SINCE_TEST_MONGO"

var (
	readyOnce sync.Once
	readyErr  error
)

// URI returns the connection string of the test replica set, skipping t
// when SINCE_TEST_MONGO is not set. The first call makes sure the server is
// a writable replica set member: a server started with --replSet but never
// initiated is initiated here, a standalone one fails the test.
func URI(t testing.TB) string {
	t.Helper()
	hp := os.Getenv(Env)
	if hp == "" {
		t.Skip(Env + " not set")
	}
	readyOnce.Do(func() { readyErr = ready(hp) })
	if readyErr != nil {
		t.Fatalf("%s=%s: %v", Env, hp, readyErr)
	}
	return "mongodb://" + hp + "/"
}

// ready initiates the replica set when needed and waits for a primary.
func ready(hp string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + hp + "/?directConnection=true"))
	if err != nil {
		return err
	}
	defer c.Disconnect(context.Background())
	admin := c.Database("admin")
	for {
		var hello struct {
			SetName           string `bson:"setName"`
			IsWritablePrimary bool   `bson:"isWritablePrimary"`
		}
		if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
			return err
		}
		if hello.SetName != "" && hello.IsWritablePrimary {
			return nil
		}
		if hello.SetName == "" {
			var status bson.M
			err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&status)
			var ce mongo.CommandError
			switch {
			case err == nil:
			case asCommandError(err, &ce) && ce.Name == "NotYetInitialized":
				init := bson.D{{Key: "replSetInitiate", Value: bson.D{
					{Key: "_id", Value: "rs0"},
					{Key: "members", Value: bson.A{bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: hp}}}},
				}}}
				if err := admin.RunCommand(ctx, init).Err(); err != nil {
					return fmt.Errorf("replSetInitiate: %w", err)
				}
			default:
				return fmt.Errorf("the server is not a replica set member (start mongod with --replSet): %w", err)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no writable primary: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func asCommandError(err error, ce *mongo.CommandError) bool { return errors.As(err, ce) }

// Client connects to the test replica set with the given appName and
// disconnects when t ends.
func Client(t testing.TB, appName string) *mongo.Client {
	t.Helper()
	opts := options.Client().ApplyURI(URI(t))
	if appName != "" {
		opts.SetAppName(appName)
	}
	c, err := mongo.Connect(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Disconnect(context.Background()) })
	return c
}

// Name returns a fresh database name with prefix.
func Name(prefix string) string {
	var b [6]byte
	rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

// FaultsEnv names the variable that allows the tests that disrupt the
// whole test server (a primary stepdown, an oplog rollover).
const FaultsEnv = "SINCE_TEST_MONGO_FAULTS"

// Disruptive skips t unless SINCE_TEST_MONGO_FAULTS is set: t disrupts the
// whole server, which would fail the tests of other packages that `go
// test` runs against it at the same time. Run them on their own, as the
// fault-injection job does: SINCE_TEST_MONGO_FAULTS=1 go test -tags mongo
// -p 1 ./internal/connector/mongodb/.
func Disruptive(t testing.TB) {
	t.Helper()
	URI(t)
	if os.Getenv(FaultsEnv) == "" {
		t.Skip(FaultsEnv + " not set: this test disrupts the whole server")
	}
}

// TempDB returns the name of a database of its own for t, dropped when t
// ends. Nothing is created until something is written to it.
func TempDB(t testing.TB, c *mongo.Client) string {
	t.Helper()
	name := Name("since_t_")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.Database(name).Drop(ctx); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return name
}

// Mongosh finds mongosh: SINCE_TEST_MONGOSH, then PATH, then where
// dev/mongo/local.sh installs it. A test that needs it fails without it,
// because with SINCE_TEST_MONGO set the setup script must be tested.
func Mongosh(t testing.TB) string {
	t.Helper()
	if p := os.Getenv("SINCE_TEST_MONGOSH"); p != "" {
		return p
	}
	if p, err := exec.LookPath("mongosh"); err == nil {
		return p
	}
	dir := os.Getenv("SINCE_MONGO_DIR")
	if dir == "" {
		if home, err := os.UserHomeDir(); err == nil {
			dir = filepath.Join(home, ".cache", "since-mongo")
		}
	}
	if p := filepath.Join(dir, "mongosh", "node_modules", ".bin", "mongosh"); dir != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	t.Fatal("mongosh not found: install it (npm install -g mongosh, or dev/mongo/local.sh) or set SINCE_TEST_MONGOSH")
	return ""
}

// RunScript runs a mongosh script against the test replica set, failing t
// when mongosh fails.
func RunScript(t testing.TB, script string) string {
	t.Helper()
	out, err := TryScript(t, script)
	if err != nil {
		t.Fatalf("mongosh: %v\n%s", err, out)
	}
	return out
}

// TryScript runs a mongosh script and returns its output and error.
func TryScript(t testing.TB, script string) (string, error) {
	t.Helper()
	sh := Mongosh(t)
	f := filepath.Join(t.TempDir(), "script.js")
	if err := os.WriteFile(f, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, sh, "--quiet", "--norc", URI(t), "--file", f).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// FailPoint sets the failCommand fail point (the server must run with
// enableTestCommands) and turns it off when t ends.
func FailPoint(t testing.TB, c *mongo.Client, mode any, data bson.D) {
	t.Helper()
	ctx := context.Background()
	cmd := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: mode}, {Key: "data", Value: data}}
	if err := c.Database("admin").RunCommand(ctx, cmd).Err(); err != nil {
		t.Fatalf("configureFailPoint: %v", err)
	}
	t.Cleanup(func() {
		off := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}
		c.Database("admin").RunCommand(context.Background(), off)
	})
}
