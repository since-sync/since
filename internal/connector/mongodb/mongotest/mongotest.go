// Package mongotest gives tests a MongoDB replica set: SINCE_TEST_MONGO
// names it (host:port, or the members' host:port list). Without it the
// tests skip; with it pointing at a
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
//
// SINCE_TEST_MONGO is one host:port, or a comma-separated list of the
// members of a set (dev/mongo/local.sh start3 prints one), which the
// driver connects to as a replica set. A set given as a list must be
// initiated already.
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
	if strings.Contains(hp, ",") {
		return readySet(ctx, hp)
	}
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

// readySet waits for a writable primary of the set whose members hp
// lists.
func readySet(ctx context.Context, hp string) error {
	c, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + hp + "/"))
	if err != nil {
		return err
	}
	defer c.Disconnect(context.Background())
	for {
		h, err := hello(ctx, c)
		if err == nil && h.SetName != "" && h.IsWritablePrimary {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no writable primary among the members (initiate the set first, as dev/mongo/local.sh start3 does): %v", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

type helloReply struct {
	SetName           string   `bson:"setName"`
	IsWritablePrimary bool     `bson:"isWritablePrimary"`
	Primary           string   `bson:"primary"`
	Hosts             []string `bson:"hosts"`
}

// hello asks the primary.
func hello(ctx context.Context, c *mongo.Client) (helloReply, error) {
	var h helloReply
	err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h)
	return h, err
}

func asCommandError(err error, ce *mongo.CommandError) bool { return errors.As(err, ce) }

// MembersEnv names the variable that says how many members the test set
// has. The failover tests run only with SINCE_TEST_MONGO_MEMBERS=3 (and
// SINCE_TEST_MONGO_FAULTS): a single-node set has no member to fail over
// to.
const MembersEnv = "SINCE_TEST_MONGO_MEMBERS"

// KillEnv and ReviveEnv name the commands a failover test runs with a
// member's host:port, as the set's configuration names it: the first
// kills that mongod with SIGKILL and leaves it down, the second starts it
// again. dev/mongo/local.sh start3 prints both; the CI job maps the host
// to its container.
const (
	KillEnv   = "SINCE_TEST_MONGO_KILL"
	ReviveEnv = "SINCE_TEST_MONGO_REVIVE"
)

// ThreeMembers skips t unless the test set has three members and the
// disruptive tests are allowed; with three members it fails t when the
// kill or revive command is missing.
func ThreeMembers(t testing.TB) {
	t.Helper()
	Disruptive(t)
	if os.Getenv(MembersEnv) != "3" {
		t.Skip(MembersEnv + " is not 3: this test fails a primary over to another member")
	}
	if os.Getenv(KillEnv) == "" || os.Getenv(ReviveEnv) == "" {
		t.Fatalf("%s=3 needs %s and %s (dev/mongo/local.sh start3 prints them)", MembersEnv, KillEnv, ReviveEnv)
	}
	if !strings.Contains(os.Getenv(Env), ",") {
		t.Fatalf("%s=3 needs %s to list the three members", MembersEnv, Env)
	}
}

func runHook(env, host string) error {
	f := strings.Fields(os.Getenv(env))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, f[0], append(f[1:], host)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %v\n%s", env, host, err, out)
	}
	return nil
}

// Primary returns the host:port of the current primary.
func Primary(t testing.TB, c *mongo.Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	h, err := hello(ctx, c)
	if err != nil || h.Primary == "" {
		t.Fatalf("no primary: %+v %v", h, err)
	}
	return h.Primary
}

// KillPrimary kills the current primary's mongod with SIGKILL and returns
// its host. The member is started again when t ends, and the cleanup waits
// until all three members are healthy again, so the next test starts on a
// whole set. It does not wait for the election: the caller does what it
// tests meanwhile.
func KillPrimary(t testing.TB, c *mongo.Client) string {
	t.Helper()
	host := Primary(t, c)
	t.Cleanup(func() { Revive(t, c, host) })
	if err := runHook(KillEnv, host); err != nil {
		t.Fatal(err)
	}
	return host
}

// Revive starts the member again and waits until the set has a primary
// and two secondaries.
func Revive(t testing.TB, c *mongo.Client, host string) {
	t.Helper()
	if err := runHook(ReviveEnv, host); err != nil {
		t.Error(err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for {
		var st struct {
			Members []struct {
				Name  string `bson:"name"`
				State int    `bson:"state"`
			} `bson:"members"`
		}
		err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&st)
		healthy := 0
		for _, m := range st.Members {
			if m.State == 1 || m.State == 2 {
				healthy++
			}
		}
		if err == nil && healthy == 3 {
			return
		}
		select {
		case <-ctx.Done():
			t.Errorf("the set did not recover after %s was started again: %+v %v", host, st, err)
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// WaitNewPrimary waits until a member other than old is a writable
// primary and returns it.
func WaitNewPrimary(t testing.TB, c *mongo.Client, old string) string {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		h, err := hello(ctx, c)
		cancel()
		if err == nil && h.IsWritablePrimary && h.Primary != "" && h.Primary != old {
			return h.Primary
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no new primary after %s was killed", old)
	return ""
}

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
// fault-injection job does: SINCE_TEST_MONGO_FAULTS=1 go test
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
		drop := func(d time.Duration) error {
			ctx, cancel := context.WithTimeout(context.Background(), d)
			defer cancel()
			return c.Database(name).Drop(ctx)
		}
		err := drop(30 * time.Second)
		if err == nil {
			return
		}
		// A drop waits for every transaction open on the database. A
		// process killed inside one leaves it open until the server ends
		// it, a minute later by default. Say what was open, then wait
		// that out.
		held := openTransactions(c)
		if err2 := drop(2 * time.Minute); err2 != nil {
			t.Errorf("drop %s: %v (first try: %v; transactions open then: %s)", name, err2, err, held)
			return
		}
		t.Logf("drop %s went through on the second try (first try: %v; transactions open then: %s)", name, err, held)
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

// openTransactions describes the transactions open on the server, for a
// failure message.
func openTransactions(c *mongo.Client) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cur, err := c.Database("admin").Aggregate(ctx, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleSessions", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "transaction", Value: bson.D{{Key: "$exists", Value: true}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "appName", Value: 1}, {Key: "active", Value: 1}, {Key: "ns", Value: 1}, {Key: "transaction.timeOpenMicros", Value: 1}, {Key: "waitingForLock", Value: 1}}}},
	})
	if err != nil {
		return "unknown: " + err.Error()
	}
	var ops []bson.M
	if err := cur.All(ctx, &ops); err != nil {
		return "unknown: " + err.Error()
	}
	return fmt.Sprint(len(ops), " ", ops)
}
