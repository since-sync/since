//go:build mongo

package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/connector/mongodb/mongotest"
)

// mongoApp sets up a database for Since the way an administrator does (the
// printed setup script) and returns the environment that points the binary
// at it and the configuration file.
func mongoApp(t *testing.T, section string) (env []string, cfg string) {
	t.Helper()
	admin := mongotest.Client(t, "")
	name := mongotest.TempDB(t, admin)
	// A user of its own, given the since_sync role by the setup script.
	user := mongotest.Name("since_u_")
	ctx := context.Background()
	if err := admin.Database("admin").RunCommand(ctx, bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: "pw"}, {Key: "roles", Value: bson.A{}}}).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Database("admin").RunCommand(context.Background(), bson.D{{Key: "dropUser", Value: user}})
	})
	mongotest.RunScript(t, changes.MongoSetupScript(name, user, []string{"employees"}))
	emp := admin.Database(name).Collection("employees")
	if _, err := emp.InsertOne(ctx, bson.D{{Key: "tenant_id", Value: int32(42)}, {Key: "site_id", Value: int32(7)}, {Key: "password_hash", Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	host, port, _ := strings.Cut(os.Getenv(mongotest.Env), ":")
	env = []string{"SYNC_DB_TYPE=mongodb", "SYNC_DB_HOST=" + host, "SYNC_DB_PORT=" + port, "SYNC_DB_NAME=" + name, "SYNC_DB_TLS=false",
		"SYNC_DB_USER=" + user, "SYNC_DB_PASSWORD=pw"}
	return env, writeConfig(t, fmt.Sprintf(baseConfig, section))
}

// check-config reads a MongoDB deployment: no Postgres words in the
// summary, the catalog verdict, the changes state.
func TestCheckConfigMongoDB(t *testing.T) {
	mongotest.URI(t)
	env, cfg := mongoApp(t, "")
	out, errOut, code := since(t, env, "check-config", "--config", cfg)
	if code != 0 {
		t.Fatalf("check-config exit %d\n%s\n%s", code, out, errOut)
	}
	for _, want := range []string{"catalog: ok", "feed: change stream, waits up to 500 ms for news, reports every 10 s",
		"changes: collection since_changes, retention 90d", "since_changes state: identity "} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	for _, leaked := range []string{"publication", "slot", "waits at most"} {
		if strings.Contains(out, leaked) {
			t.Errorf("Postgres wording %q in the MongoDB output:\n%s", leaked, out)
		}
	}
	// A database where setup was not applied says so and fails.
	admin := mongotest.Client(t, "")
	bare := mongotest.TempDB(t, admin)
	if _, err := admin.Database(bare).Collection("employees").InsertOne(context.Background(), bson.D{{Key: "tenant_id", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	bareEnv := append(append([]string{}, env...), "SYNC_DB_NAME="+bare)
	_, errOut, code = since(t, bareEnv, "check-config", "--config", cfg)
	if code != 1 || !strings.Contains(errOut, "since_changes does not exist") || !strings.Contains(errOut, "since setup") {
		t.Errorf("a database without setup = %d\n%s", code, errOut)
	}
}

// serve accepts a MongoDB configuration: startup validation passes, the
// feed takes the writer lease and a clean stop releases it.
func TestServeAcceptsMongoDB(t *testing.T) {
	mongotest.URI(t)
	env, cfg := mongoApp(t, `,
  "feed": { "maxAwaitMillis": 100, "statusSeconds": 2 }`)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()

	cmd := exec.Command(binary, "serve", "--config", cfg, "--listen", addr)
	cmd.Env = append(os.Environ(), env...)
	var logs bytes.Buffer
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })

	waitHTTP(t, "http://"+addr+"/healthz", 204)
	deadline := time.Now().Add(20 * time.Second)
	for {
		body := get(t, "http://"+addr+"/metrics")
		if strings.Contains(body, "since_feed_up 1") && strings.Contains(body, "since_changes_lease_held 1") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the feed never came up:\n%s\nlogs:\n%s", body, logs.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Contains(logs.String(), "supports postgres") || strings.Contains(logs.String(), `"slot"`) {
		t.Errorf("Postgres wording in the MongoDB logs:\n%s", logs.String())
	}
	cmd.Process.Signal(syscall.SIGTERM)
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("serve exited with %v\n%s", err, logs.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("serve did not stop on SIGTERM\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "writer lease released") {
		t.Errorf("the lease release was not logged:\n%s", logs.String())
	}
}

// serve stops at startup on a MongoDB that fails the catalog check, with
// the reason in the exiting line.
func TestServeRefusesUnpreparedMongoDB(t *testing.T) {
	mongotest.URI(t)
	env, cfg := mongoApp(t, "")
	admin := mongotest.Client(t, "")
	bare := mongotest.TempDB(t, admin)
	if _, err := admin.Database(bare).Collection("employees").InsertOne(context.Background(), bson.D{{Key: "tenant_id", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	_, errOut, code := since(t, append(append([]string{}, env...), "SYNC_DB_NAME="+bare), "serve", "--config", cfg, "--listen", "127.0.0.1:0")
	if code != 1 || !strings.Contains(errOut, "since_changes does not exist") {
		t.Errorf("serve = %d\n%s", code, errOut)
	}
}
