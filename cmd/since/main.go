// Command since runs the Since synchronization server.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"

	"github.com/since-sync/since/internal/config"
)

// Set at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "serve":
		serve(os.Args[2:])
	case "check-config":
		checkConfig(os.Args[2:])
	case "schema":
		os.Stdout.Write(config.Schema())
	case "version":
		fmt.Printf("since %s %s/%s\n", version, runtime.GOOS, runtime.GOARCH)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "since: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Usage: since <command> [flags]

Commands:
  serve          Start the sync server
  check-config   Validate configuration and database setup, then exit
  schema         Print the JSON Schema for the config file
  version        Print version

Database connection is read from the environment:
  SYNC_DB_TYPE SYNC_DB_HOST SYNC_DB_NAME SYNC_DB_USER SYNC_DB_PASSWORD
  SYNC_DB_PORT SYNC_DB_SCHEMA SYNC_DB_TLS   (optional)
  DATABASE_URL                              (alternative to the above)
`)
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	listen := fs.String("listen", ":8080", "address to listen on")
	_ = fs.Parse(args)

	cfg, db, ok := load(*configPath)
	if !ok {
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "since: serve is not implemented yet (mode=%s tables=%d db=%s listen=%s)\n",
		cfg.Mode, len(cfg.Tables), db.Type, *listen)
	os.Exit(1)
}

func checkConfig(args []string) {
	fs := flag.NewFlagSet("check-config", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	_ = fs.Parse(args)

	cfg, db, ok := load(*configPath)
	if !ok {
		os.Exit(1)
	}

	fmt.Printf("config %s: ok\n", *configPath)
	fmt.Printf("  mode: %s\n", cfg.Mode)
	fmt.Printf("  auth: issuer %s, scope claim %q\n", cfg.Auth.Issuer, cfg.Auth.ScopeClaim)
	fmt.Printf("  journal: retention %dh\n", cfg.Journal.RetentionHours)
	fmt.Printf("  tables (%d):\n", len(cfg.Tables))
	for _, name := range cfg.TableNames() {
		t := cfg.Tables[name]
		var scope string
		if col, target, ok := t.Fk(); ok {
			scope = fmt.Sprintf("scope via %s -> %s", col, target)
		} else {
			scope = "scopes " + strings.Join(t.ScopeColumns(), ", ")
		}
		var notes []string
		if len(t.Exclude) > 0 {
			notes = append(notes, fmt.Sprintf("excludes %s", strings.Join(t.Exclude, ", ")))
		}
		if cfg.PushEnabled() {
			if t.IsWritable() {
				notes = append(notes, describeConflict(t.Conflict))
			} else {
				notes = append(notes, "read-only")
			}
		}
		line := "    " + name + ": " + scope
		if len(notes) > 0 {
			line += " (" + strings.Join(notes, "; ") + ")"
		}
		fmt.Println(line)
	}
	fmt.Printf("database: %s\n", db)
	fmt.Println("catalog checks (tables, keys, foreign keys, indexes, change feed) run once the first connector lands")
}

// describeConflict renders a policy on one line for check-config output.
func describeConflict(c config.Conflict) string {
	s := "conflict " + string(c.Default)
	if len(c.Fields) > 0 {
		cols := make([]string, 0, len(c.Fields))
		for col := range c.Fields {
			cols = append(cols, col)
		}
		sort.Strings(cols)
		parts := make([]string, len(cols))
		for i, col := range cols {
			parts[i] = col + "=" + string(c.Fields[col].Rule)
		}
		s += " [" + strings.Join(parts, " ") + "]"
	}
	if c.OnDelete != config.DefaultDeleteRule {
		s += " " + string(c.OnDelete)
	}
	return s
}

// load reads the config file and the database environment, reporting every
// problem it finds before returning ok=false.
func load(configPath string) (*config.Config, *config.Database, bool) {
	ok := true
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		ok = false
	}
	db, err := config.DatabaseFromEnv(nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		ok = false
	}
	return cfg, db, ok
}
