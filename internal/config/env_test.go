package config

import (
	"strings"
	"testing"
)

func envOf(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestDatabaseDiscrete(t *testing.T) {
	db, err := DatabaseFromEnv(envOf(map[string]string{
		"SYNC_DB_TYPE": "Postgres", "SYNC_DB_HOST": "db.internal", "SYNC_DB_NAME": "app",
		"SYNC_DB_USER": "since", "SYNC_DB_PASSWORD": "s3cret",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if db.Type != Postgres || db.Port != 5432 || db.Schema != "public" || !db.TLS {
		t.Errorf("db = %+v", db)
	}
	if s := db.String(); strings.Contains(s, "s3cret") || !strings.Contains(s, "host=db.internal") {
		t.Errorf("String() = %q", s)
	}
}

func TestDatabaseDefaultsPerType(t *testing.T) {
	cases := map[DBType]struct {
		port   int
		schema string
	}{
		Postgres: {5432, "public"}, MongoDB: {27017, ""}, MySQL: {3306, ""}, SQLServer: {1433, "dbo"},
	}
	for typ, want := range cases {
		db, err := DatabaseFromEnv(envOf(map[string]string{
			"SYNC_DB_TYPE": string(typ), "SYNC_DB_HOST": "h", "SYNC_DB_NAME": "n",
			"SYNC_DB_USER": "u", "SYNC_DB_PASSWORD": "p", "SYNC_DB_SCHEMA": "custom",
		}))
		if err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		wantSchema := want.schema
		if wantSchema != "" {
			wantSchema = "custom"
		}
		if db.Port != want.port || db.Schema != wantSchema {
			t.Errorf("%s: port=%d schema=%q, want %d %q", typ, db.Port, db.Schema, want.port, wantSchema)
		}
	}
}

func TestDatabaseURL(t *testing.T) {
	db, err := DatabaseFromEnv(envOf(map[string]string{
		"DATABASE_URL": "postgresql://since:s3cret@db.internal:6432/app?sslmode=disable&application_name=since",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if db.Type != Postgres || db.Host != "db.internal" || db.Port != 6432 || db.Name != "app" ||
		db.User != "since" || db.Password != "s3cret" || db.TLS || db.Params["application_name"] != "since" {
		t.Errorf("db = %+v", db)
	}
	if _, ok := db.Params["sslmode"]; ok {
		t.Error("sslmode should have been consumed")
	}

	// Discrete variables override fields parsed from the URL.
	db, err = DatabaseFromEnv(envOf(map[string]string{
		"DATABASE_URL":     "postgres://since:old@db.internal/app",
		"SYNC_DB_PASSWORD": "new",
		"SYNC_DB_TLS":      "false",
		"SYNC_DB_PORT":     "7000",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if db.Password != "new" || db.TLS || db.Port != 7000 {
		t.Errorf("db = %+v", db)
	}

	// SQL Server style: database in the query.
	db, err = DatabaseFromEnv(envOf(map[string]string{
		"DATABASE_URL": "sqlserver://sa:pw@sql.internal?database=app&encrypt=disable",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if db.Type != SQLServer || db.Name != "app" || db.Port != 1433 || db.Schema != "dbo" || db.TLS {
		t.Errorf("db = %+v", db)
	}

	// MongoDB host lists stay intact.
	db, err = DatabaseFromEnv(envOf(map[string]string{
		"DATABASE_URL": "mongodb://u:p@a:27017,b:27018/app?replicaSet=rs0",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if db.Type != MongoDB || db.Host != "a:27017,b:27018" || db.Params["replicaSet"] != "rs0" {
		t.Errorf("db = %+v", db)
	}
}

func TestDatabaseErrors(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"nothing set", map[string]string{}, "database connection is not configured"},
		{"missing fields", map[string]string{"SYNC_DB_TYPE": "postgres", "SYNC_DB_HOST": "h"},
			"missing SYNC_DB_NAME, SYNC_DB_USER, SYNC_DB_PASSWORD"},
		{"no type", map[string]string{"SYNC_DB_HOST": "h"}, "SYNC_DB_TYPE is required"},
		{"bad type", map[string]string{"SYNC_DB_TYPE": "oracle", "SYNC_DB_HOST": "h", "SYNC_DB_NAME": "n", "SYNC_DB_USER": "u", "SYNC_DB_PASSWORD": "p"},
			`"oracle" is not supported`},
		{"bad port", map[string]string{"SYNC_DB_TYPE": "postgres", "SYNC_DB_PORT": "abc"}, `"abc" is not a valid port`},
		{"bad tls", map[string]string{"SYNC_DB_TYPE": "postgres", "SYNC_DB_TLS": "yes"}, "SYNC_DB_TLS"},
		{"bad scheme", map[string]string{"DATABASE_URL": "oracle://u:p@h/db"}, `unsupported scheme "oracle"`},
		{"unparseable url", map[string]string{"DATABASE_URL": "postgres://u:p@h:bad port/db"}, "not a valid URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DatabaseFromEnv(envOf(tc.env))
			if err == nil {
				t.Fatalf("expected error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not contain %q", err, tc.want)
			}
			if strings.Contains(err.Error(), ":p@") {
				t.Errorf("error leaks the URL: %q", err)
			}
		})
	}
}

func TestDatabaseSRV(t *testing.T) {
	env := map[string]string{EnvDBURL: "mongodb+srv://u:p@cluster0.example.net/app?retryWrites=true"}
	db, err := DatabaseFromEnv(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	if !db.SRV || db.Port != 0 || db.Host != "cluster0.example.net" || db.Type != MongoDB {
		t.Errorf("srv db = %+v", db)
	}
	if db.Params["retryWrites"] != "true" {
		t.Errorf("params = %v", db.Params)
	}
	if !strings.Contains(db.String(), "srv=true") {
		t.Errorf("String() = %q", db.String())
	}
}
