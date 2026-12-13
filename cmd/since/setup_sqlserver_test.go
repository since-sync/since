package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/since-sync/since/internal/config"
)

// lookupOf is an environment made of the given variables.
func lookupOf(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := env[k]; return v, ok }
}

// since setup prints the T-SQL script for a SQL Server environment, named by
// the type variable or by the URL scheme, with the role and the schema it
// finds, and never connects.
func TestSetupSQLServer(t *testing.T) {
	push := strings.Replace(strings.Replace(baseConfig, `"mode": "pull"`, `"mode": "pull-push"`, 1),
		`"exclude": ["password_hash"]`, `"exclude": ["password_hash"], "conflictResolution": "client"`, 1)
	for name, env := range map[string]map[string]string{
		"type variable": {"SYNC_DB_TYPE": "sqlserver", "SYNC_DB_USER": "since_app"},
		"url scheme":    {"DATABASE_URL": "sqlserver://since_app:pw@db.example.com:1433?database=app"},
		"mssql scheme":  {"DATABASE_URL": "mssql://since_app:pw@db.example.com/app"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := writeConfig(t, fmt.Sprintf(push, ""))
			var out, errOut bytes.Buffer
			if code := runSetup([]string{"-config", cfg}, &out, &errOut, lookupOf(env)); code != 0 {
				t.Fatalf("exit %d: %s", code, errOut.String())
			}
			s := out.String()
			for _, want := range []string{
				"ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON",
				"ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON",
				"ALTER TABLE [dbo].[employees] ENABLE CHANGE_TRACKING",
				"CREATE TABLE [since].[since_changes]",
				"ALTER ROLE [since_sync] ADD MEMBER [since_app]",
				"GRANT INSERT, UPDATE ON OBJECT::[dbo].[employees] TO [since_sync]",
			} {
				if !strings.Contains(s, want) {
					t.Errorf("script lacks %q", want)
				}
			}
			if strings.Contains(s, "CREATE PUBLICATION") {
				t.Error("a Postgres script was printed")
			}
		})
	}
}

// The schema comes from the configuration, and a read-only configuration
// grants no write.
func TestSetupSQLServerSchemaAndReadOnly(t *testing.T) {
	cfg := writeConfig(t, strings.Replace(fmt.Sprintf(baseConfig, ""), `"mode": "pull",`, `"mode": "pull", "schema": "hr",`, 1))
	var out, errOut bytes.Buffer
	env := map[string]string{"SYNC_DB_TYPE": "sqlserver"}
	if code := runSetup([]string{"-config", cfg, "-role", "app"}, &out, &errOut, lookupOf(env)); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	s := out.String()
	if !strings.Contains(s, "[hr].[employees]") || strings.Contains(s, "GRANT INSERT") {
		t.Errorf("schema or grants wrong:\n%s", s)
	}
	// No role at all: the script still prints, without a role.
	out.Reset()
	if code := runSetup([]string{"-config", cfg}, &out, &errOut, lookupOf(env)); code != 0 || strings.Contains(out.String(), "CREATE ROLE") {
		t.Errorf("without a role: exit %d, %s", code, out.String())
	}
}

func TestDescribeFeedSQLServer(t *testing.T) {
	cfg, err := config.Parse([]byte(fmt.Sprintf(baseConfig, "")), config.Resolver{})
	if err != nil {
		t.Fatal(err)
	}
	if got := describeFeed(cfg.Feed, config.SQLServer); !strings.Contains(got, "Change Tracking, polled every 1 s") {
		t.Errorf("describeFeed = %q", got)
	}
}
