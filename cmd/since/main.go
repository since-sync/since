// Command since runs the Since synchronization server.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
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

	fmt.Fprintf(os.Stderr, "since: serve is not implemented yet (config=%s listen=%s)\n", *configPath, *listen)
	os.Exit(1)
}

func checkConfig(args []string) {
	fs := flag.NewFlagSet("check-config", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	_ = fs.Parse(args)

	fmt.Fprintf(os.Stderr, "since: check-config is not implemented yet (config=%s)\n", *configPath)
	os.Exit(1)
}
