// Command since runs the Since synchronization server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/since-sync/since/internal/api"
	"github.com/since-sync/since/internal/auth"
	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
	// Connectors register themselves for their database type.
	_ "github.com/since-sync/since/internal/connector/mongodb"
	_ "github.com/since-sync/since/internal/connector/postgres"
	"github.com/since-sync/since/internal/engine"
	"github.com/since-sync/since/internal/journal"
	"github.com/since-sync/since/internal/observe"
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
	case "setup":
		setup(os.Args[2:])
	case "rebuild":
		rebuildCmd(os.Args[2:])
	case "purge":
		purgeCmd(os.Args[2:])
	case "schema":
		os.Stdout.Write(config.Schema())
	case "alert-test":
		alertTest(os.Args[2:])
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
  setup          Print the SQL that prepares the database (never connects)
  rebuild        Make since_changes equal to the synced tables now
  purge          Purge old deleted entries from since_changes now
  schema         Print the JSON Schema for the config file
  alert-test     Send one test email through alerts.email
  version        Print version

Database connection is read from the environment:
  SYNC_DB_TYPE SYNC_DB_HOST SYNC_DB_NAME SYNC_DB_USER SYNC_DB_PASSWORD
  SYNC_DB_PORT SYNC_DB_SCHEMA SYNC_DB_TLS   (optional)
  DATABASE_URL                              (alternative to the above)
`)
}

// serve logs its pid when it starts and, whichever way it stops, one
// "since exiting" line with the reason and the exit status, so a process
// that disappears can be told from one that was stopped. Only SIGKILL
// (and a SIGPIPE on a closed stderr, which leaves nowhere to write) end it
// without that line.
func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	listen := fs.String("listen", ":8080", "address to listen on")
	_ = fs.Parse(args)

	log := newLogger()
	log.Info("since starting", "pid", os.Getpid(), "version", version)
	why := &exitReason{}
	defer func() {
		if p := recover(); p != nil {
			exiting(log, "panic: "+fmt.Sprint(p), 2)
			panic(p)
		}
	}()

	cfg, db, ok := load(*configPath)
	if !ok {
		exit(log, "the configuration is not valid", 1)
	}
	warnings, ok := validateCatalog(cfg, db, true)
	if !ok {
		exit(log, "the database catalog check failed", 1)
	}
	warnUnscoped(os.Stderr, cfg)
	if err := run(log, why, cfg, db, *listen, warnings); err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		why.set(err.Error())
		exit(log, why.get(), 1)
	}
	exit(log, why.get(), 0)
}

// exitReason is why serve stops: the first reason recorded wins (a signal,
// then the shutdown it causes, say the signal).
type exitReason struct {
	mu  sync.Mutex
	why string
}

func (e *exitReason) set(why string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.why == "" {
		e.why = why
	}
}

func (e *exitReason) get() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.why == "" {
		return "context cancelled"
	}
	return e.why
}

// exiting logs the line every stop of serve ends with.
func exiting(log *slog.Logger, reason string, status int) {
	level := slog.LevelInfo
	if status != 0 {
		level = slog.LevelError
	}
	log.Log(context.Background(), level, "since exiting", "pid", os.Getpid(), "reason", reason, "status", status)
}

// exit logs the exiting line and ends the process with status.
func exit(log *slog.Logger, reason string, status int) {
	exiting(log, reason, status)
	os.Exit(status)
}

// signalName is a signal as an operator writes it (SIGTERM), not as Go
// prints it (terminated).
func signalName(s os.Signal) string {
	switch s {
	case os.Interrupt:
		return "SIGINT"
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGHUP:
		return "SIGHUP"
	}
	return s.String()
}

// recovered is deferred at the top of every goroutine serve starts: a
// panic there would end the process with a stack trace and nothing else,
// so it logs the exiting line first and then panics on.
func recovered(log *slog.Logger, where string) {
	if p := recover(); p != nil {
		exiting(log, "panic in "+where+": "+fmt.Sprint(p), 2)
		panic(p)
	}
}

// run serves check, pull and push while the feed fills the journal. A feed
// error that cannot be retried stops the server. why records what stopped
// it.
func run(log *slog.Logger, why *exitReason, cfg *config.Config, db *config.Database, listen string, warnings []config.Warning) error {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	// The first SIGINT, SIGTERM or SIGHUP shuts down cleanly, and names
	// itself in the exiting line; notifications stop then, so a second
	// one ends the process at once.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigs)
	go func() {
		defer recovered(log, "the signal handler")
		select {
		case s := <-sigs:
			signal.Stop(sigs)
			why.set("signal " + signalName(s))
			log.Info("since stopping", "signal", signalName(s))
			stop()
		case <-ctx.Done():
		}
	}()

	// One observer feeds logs, /metrics and email from the same events.
	obs := observe.New(log, newMailer(cfg, db))
	defer func() {
		done, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		obs.Close(done)
	}()
	for _, w := range warnings {
		obs.Warning(w.String())
	}

	// The journal is guarded before anything connects: a server waiting
	// for another to release it (a rolling update) holds no database
	// connections and serves nothing, so it is not ready until it owns
	// the journal.
	guard, err := journal.Prepare(ctx, cfg.Journal.Path, journal.GuardOptions{Log: log,
		OnDamaged: func(movedTo, detail string) {
			obs.Critical(observe.JournalDamaged, "the journal failed its integrity check and was replaced", "moved to", movedTo, "detail", detail)
		}})
	if err != nil {
		return fmt.Errorf("journal: %w", err)
	}
	defer guard.Release()

	// The database settings' type picks the connector; everything below
	// calls only the connector API.
	conn, err := connector.Open(ctx, db, cfg)
	if err != nil {
		return err
	}
	defer conn.Close()

	store, err := journal.OpenSQLite(cfg.Journal.Path)
	if err != nil {
		return fmt.Errorf("journal: %w", err)
	}
	defer store.Close()

	// Stats for /metrics and every email. Sequences are contiguous between
	// the oldest and newest entry, so the count needs no table scan.
	obs.TrackStats(cfg.Journal.Path, func(ctx context.Context) (int64, error) {
		head, err := store.Head(ctx)
		if err != nil || head == 0 {
			return 0, err
		}
		oldest, err := store.Oldest(ctx)
		if err != nil || oldest == 0 {
			return 0, err
		}
		return int64(head - oldest + 1), nil
	})
	// The local journal's directory is watched too, with the thresholds
	// the disk section sets.
	var diskDirs []string
	if cfg.Changes.LocalJournal.Enabled() {
		diskDirs = append(diskDirs, filepath.Dir(cfg.Changes.LocalJournal.Path))
	}
	obs.TrackDisks(cfg.Disk.LowThreshold, diskDirs...)
	obs.Start(ctx)

	keys, err := auth.KeysFromConfig(cfg.Auth.JWKS)
	if err != nil {
		return err
	}
	if remote, ok := keys.(*auth.Remote); ok {
		if err := remote.Prime(ctx); err != nil {
			return err
		}
	}
	var cipherKey []byte
	if cfg.Auth.ScopeCipher != nil {
		if cipherKey, err = cfg.Auth.ScopeCipher.KeyBytes(); err != nil {
			return err
		}
	}
	verifier, err := auth.New(cfg.Auth.Issuer, cfg.Auth.ScopeClaim, keys, cipherKey)
	if err != nil {
		return err
	}
	verifier.DeviceClaim = cfg.Auth.DeviceClaim
	verifier.Audience = cfg.Auth.Audience

	feed, err := conn.Feed(store, obs, log)
	if err != nil {
		return fmt.Errorf("the %s connector cannot follow changes: %w", db.Type, err)
	}
	// The feed also writes since_changes, as the instance named owner. The
	// journal feed above keeps running until pull reads since_changes.
	owner, changeStore := wireChanges(conn, feed, cfg.Changes.Lease(), obs, log)
	if changeStore != nil {
		log.Info("the feed writes since_changes", "owner", owner, "lease seconds", cfg.Changes.LeaseSeconds)
		go trackAppliedThrough(ctx, changeStore, obs, 10*time.Second)
	}
	if changeStore == nil {
		return fmt.Errorf("the %s connector keeps no since_changes, which pull and check read", db.Type)
	}
	// Pull and check select pages from the local copy of since_changes
	// when there is one. Without it the engine reads since_changes in each
	// pull's own snapshot (a nil page source), which is the database
	// source wirePageSource would return.
	pages, localJournal := wirePageSource(ctx, changeStore, cfg.Changes, cfg.Journal.Path, log)
	if localJournal == nil {
		pages = nil
	} else {
		obs.TrackLocalJournal(localJournal)
	}
	log.Debug("page source chosen", "local journal", localJournal != nil)
	puller := engine.NewPuller(cfg, conn.Tables(), conn, changeStore, pages)
	var pusher *engine.Pusher
	if cfg.PushEnabled() {
		pusher = engine.NewPusher(cfg, conn.Tables(), conn, conn)
	}
	apiServer := api.New(cfg, verifier, puller, pusher, log)
	apiServer.Version = version
	apiServer.Observe = obs
	srv := &http.Server{
		Addr:              listen,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Retention.
	go func() {
		defer recovered(log, "journal retention")
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if n, err := store.Prune(ctx, time.Now().Add(-cfg.Journal.Retention())); err != nil {
					log.Warn("prune failed", "err", err)
				} else if n > 0 {
					log.Info("pruned journal", "entries", n)
				}
				if n, err := store.PruneDeletedKeys(ctx, time.Now().Add(-cfg.Journal.DeletedKeyRetention())); err != nil {
					log.Warn("prune of deleted keys failed", "err", err)
				} else if n > 0 {
					log.Info("pruned deleted keys", "keys", n)
				}
			}
		}
	}()

	feedErr := make(chan error, 1)
	feedDone := make(chan struct{})
	go func() {
		defer recovered(log, "the feed")
		defer close(feedDone)
		feedErr <- feed.Run(ctx)
	}()
	// However run ends, the feed gets to finish before the connections
	// close: it gives the writer lease up on its way out, and a process
	// that exited first would leave it to expire, so the next start would
	// wait a full lease for it.
	defer func() {
		stop()
		select {
		case <-feedDone:
		case <-time.After(feedStopWait):
			log.Warn("the feed did not stop in time; the writer lease is left to expire", "waited seconds", feedStopWait.Seconds())
		}
	}()

	// feedFatal records a non-nil feed error so run can return it after
	// ListenAndServe returns. feedErr itself cannot be read twice: the
	// watcher below always drains it first to decide whether to shut the
	// server down, which would otherwise leave nothing for the final
	// check and let a fatal feed error exit 0.
	var feedMu sync.Mutex
	var feedFatal error
	go func() {
		defer recovered(log, "the shutdown watcher")
		select {
		case <-ctx.Done():
		case err := <-feedErr:
			if err != nil {
				feedMu.Lock()
				feedFatal = err
				feedMu.Unlock()
				why.set("the feed stopped: " + err.Error())
				obs.Critical(observe.FeedStopped, "the change feed stopped with an error it cannot retry; the server is exiting", "err", err.Error())
			} else {
				why.set("the feed stopped")
			}
			stop()
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	for _, name := range unscopedTables(cfg) {
		log.Warn("table has scopes: false; every token receives all of its rows", "table", name)
	}
	if cfg.Auth.Audience == "" {
		log.Warn("auth.audience is not set: tokens this issuer mints for other applications are accepted; set it if the issuer serves more than this app")
	}
	// Bind first, so a busy port is the error and "listening" is true.
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	log.Info("since listening", "addr", ln.Addr().String(), "mode", cfg.Mode, "tables", len(cfg.Tables), "journal", cfg.Journal.Path, "db", describeDB(cfg, db),
		"slot", cfg.Feed.Slot, "publication", cfg.Feed.Publication)
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		why.set("http server: " + err.Error())
		return err
	}
	feedMu.Lock()
	defer feedMu.Unlock()
	return feedFatal
}

// feedStopWait is how long run waits for the feed to stop, and give up the
// writer lease, once the server has shut down.
const feedStopWait = 10 * time.Second

// newLogger writes JSON when stderr is not a terminal, which is what log
// collectors parse, and readable text when a person is watching.
func newLogger() *slog.Logger {
	if fi, err := os.Stderr.Stat(); err == nil && fi.Mode()&os.ModeCharDevice != 0 {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, nil))
}

// newMailer builds the email alerter, or nil when alerts.email is not set.
func newMailer(cfg *config.Config, db *config.Database) *observe.Mailer {
	e := cfg.Alerts.Email
	if e == nil {
		return nil
	}
	return observe.NewMailer(observe.MailConfig{SMTP: e.SMTP, From: e.From, To: e.To,
		Digest: time.Duration(e.DigestMinutes) * time.Minute, Server: db.Host + "/" + db.Name})
}

func alertTest(args []string) {
	fs := flag.NewFlagSet("alert-test", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	_ = fs.Parse(args)
	cfg, db, ok := load(*configPath)
	if !ok {
		os.Exit(1)
	}
	m := newMailer(cfg, db)
	if m == nil {
		fmt.Fprintln(os.Stderr, "since: alerts.email is not configured")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := m.SendTest(ctx, cfg.Journal.Path); err != nil {
		fmt.Fprintf(os.Stderr, "since: test email not sent: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("test email sent to %s\n", strings.Join(cfg.Alerts.Email.To, ", "))
}

func checkConfig(args []string) {
	fs := flag.NewFlagSet("check-config", flag.ExitOnError)
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	offline := fs.Bool("offline", false, "check the file against itself only; do not connect to the database")
	_ = fs.Parse(args)

	var (
		cfg *config.Config
		db  *config.Database
		ok  bool
	)
	if *offline && !databaseEnvSet() {
		// CI checking the file alone has no database to describe.
		cfg, ok = loadFile(*configPath)
	} else {
		cfg, db, ok = load(*configPath)
	}
	if !ok {
		os.Exit(1)
	}
	if err := journalDriverCheck(); err != nil {
		fmt.Fprintf(os.Stderr, "journal: %v\n", err)
		os.Exit(1)
	}

	// The catalog check runs before the summary is printed: it drops the
	// inherited defaults a table has no column for, so the summary shows
	// only what applies to each table.
	var (
		warnings []config.Warning
		catErr   error
		tables   map[string]config.TableInfo
	)
	if !*offline {
		warnings, tables, catErr = catalogCheckTables(cfg, db, true)
	}
	parents := cfg.Parents(tables)

	fmt.Printf("config %s: ok\n", *configPath)
	fmt.Printf("  mode: %s\n", cfg.Mode)
	fmt.Printf("  auth: issuer %s, scope claim %q, %s\n", cfg.Auth.Issuer, cfg.Auth.ScopeClaim, describeAudience(cfg.Auth.Audience))
	fmt.Printf("  journal: retention %dh, deleted keys %dd\n", cfg.Journal.RetentionHours, cfg.Journal.DeletedKeyDays)
	fmt.Printf("  feed: publication %s, slot %s\n", cfg.Feed.Publication, cfg.Feed.Slot)
	fmt.Printf("  changes: %s\n", describeChanges(cfg.Changes))
	if cfg.PushEnabled() {
		fmt.Printf("  push: %s\n", describePush(cfg.Push))
	}
	if e := cfg.Alerts.Email; e != nil {
		fmt.Printf("  alerts: email to %s, digest every %d minutes (send a test with since alert-test)\n", strings.Join(e.To, ", "), e.DigestMinutes)
	}
	fmt.Printf("  tables (%d):\n", len(cfg.Tables))
	for _, name := range cfg.TableNames() {
		t := cfg.Tables[name]
		var scope string
		if col, target, ok := t.Fk(); ok {
			scope = fmt.Sprintf("scope via %s -> %s", col, target)
		} else if t.Unscoped {
			scope = red(os.Stdout, "scopes false: every token receives every row")
		} else {
			scope = "scopes " + strings.Join(t.ScopeColumns(), ", ")
		}
		var notes []string
		if len(t.Exclude) > 0 {
			notes = append(notes, fmt.Sprintf("excludes %s", strings.Join(t.Exclude, ", ")))
		}
		if cfg.PushEnabled() {
			if t.IsWritable() {
				notes = append(notes, describeResolution(t.Resolution))
			} else {
				notes = append(notes, "read-only")
			}
		}
		if ps := parents[name]; len(ps) > 0 {
			// The order every page applies in, from the schema: this
			// table's rows come after these tables' rows.
			notes = append(notes, "after "+strings.Join(ps, ", "))
		}
		line := "    " + name + ": " + scope
		if len(notes) > 0 {
			line += " (" + strings.Join(notes, "; ") + ")"
		}
		fmt.Println(line)
	}
	warnUnscoped(os.Stdout, cfg)
	if db != nil {
		fmt.Printf("database: %s\n", describeDB(cfg, db))
	}
	if *offline {
		fmt.Println("catalog checks skipped (--offline)")
		return
	}
	if catErr != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", catErr)
		os.Exit(1)
	}
	if len(warnings) == 0 {
		fmt.Println("catalog: ok")
	} else {
		fmt.Printf("catalog: ok, %d warning(s)\n", len(warnings))
		for _, w := range warnings {
			fmt.Println("  " + w.String())
		}
	}
	printChangesState(cfg, db)
	printConfigChanges(cfg, db)
}

// stateDescriber is a connector that can describe the state of
// since_changes in one line. The Postgres connector is the only one today.
type stateDescriber interface {
	ChangesState(ctx context.Context) (string, error)
}

// printChangesState prints the identity of the database cluster, the
// number of generations recorded and the purge horizon. It prints nothing
// when since_changes is not set up, and never fails check-config.
func printChangesState(cfg *config.Config, db *config.Database) {
	if db == nil || !slices.Contains(connector.Types(), string(db.Type)) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := connector.Open(ctx, db, cfg)
	if err != nil {
		return
	}
	defer conn.Close()
	sd, ok := conn.(stateDescriber)
	if !ok {
		return
	}
	line, err := sd.ChangesState(ctx)
	if err != nil {
		fmt.Printf("since_changes: could not read its state: %v\n", err)
		return
	}
	if line != "" {
		fmt.Println("since_changes state: " + line)
	}
}

// configChanger is a connector that can say what the next start of serve
// rebuilds because the configuration changed. The Postgres connector is
// the only one today.
type configChanger interface {
	ConfigChanges(ctx context.Context) ([]string, error)
}

// printConfigChanges tells what the next start of serve will do to
// since_changes because of the configuration: tables added or changed
// are rebuilt, and tables no longer configured are marked deleted or
// kept. It prints nothing when there is nothing to say, and never fails
// check-config: a database where since_changes is not set up yet is
// reported elsewhere.
func printConfigChanges(cfg *config.Config, db *config.Database) {
	if db == nil || !slices.Contains(connector.Types(), string(db.Type)) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := connector.Open(ctx, db, cfg)
	if err != nil {
		return
	}
	defer conn.Close()
	cc, ok := conn.(configChanger)
	if !ok {
		return
	}
	lines, err := cc.ConfigChanges(ctx)
	if err != nil {
		fmt.Printf("since_changes: could not tell what the next start rebuilds: %v\n", err)
		return
	}
	if len(lines) == 0 {
		return
	}
	fmt.Println("since_changes, at the next start of serve:")
	for _, l := range lines {
		fmt.Println("  " + l)
	}
}

// validateCatalog runs layer 2 against the live database. It prints every
// problem and returns ok=false on any; warnings are returned for the
// caller to print (check-config) or log (serve).
func validateCatalog(cfg *config.Config, db *config.Database, logWarnings bool) ([]config.Warning, bool) {
	// Serve never runs the checks that read whole tables.
	warnings, err := catalogCheck(cfg, db, false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		return warnings, false
	}
	if logWarnings {
		for _, w := range warnings {
			fmt.Fprintf(os.Stderr, "since: warning: %s\n", w)
		}
	}
	return warnings, true
}

// catalogCheck runs layer 2 against the live database and returns its
// warnings, or every problem as one error.
func catalogCheck(cfg *config.Config, db *config.Database, scan bool) ([]config.Warning, error) {
	w, _, err := catalogCheckTables(cfg, db, scan)
	return w, err
}

// catalogCheckTables runs the catalog check and also returns what the
// catalog says about each configured table, for the summary. scan adds the
// findings that read whole tables (the cross-scope counts): check-config
// asks for them, serve does not.
func catalogCheckTables(cfg *config.Config, db *config.Database, scan bool) ([]config.Warning, map[string]config.TableInfo, error) {
	if !slices.Contains(connector.Types(), string(db.Type)) {
		fmt.Fprintf(os.Stderr, "since: catalog checks for %s are not implemented yet; the file passed its own checks\n", db.Type)
		return nil, nil, nil
	}
	conn, err := connector.Open(context.Background(), db, cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("database: %w", err)
	}
	defer conn.Close()
	validate := cfg.ValidateCatalog
	if scan {
		validate = cfg.ValidateCatalogScan
	}
	w, err := validate(conn, conn.IndexStatement)
	return w, conn.Tables(), err
}

// describeChanges renders the changes section on one line for check-config
// output: where the table is and the values that tune it.
func describeChanges(c config.Changes) string {
	journal := "local journal off"
	if c.LocalJournal.Enabled() {
		journal = "local journal " + c.LocalJournal.Path
	}
	return fmt.Sprintf("table %s.%s, retention %dd, batches of %d rows, lease %ds renewed every %ds, %s",
		changes.Schema, changes.Table, c.RetentionDays, c.BatchRows, c.LeaseSeconds, c.LeaseRenewSeconds, journal)
}

// describePush renders the push limits on one line for check-config output.
func describePush(p config.Push) string {
	return fmt.Sprintf("waits at most %ds for a locked row, %ds per transaction, %d in flight at most (more are answered 503 busy)",
		p.LockTimeoutSeconds, p.TransactionSeconds, p.MaxConcurrent)
}

// describeResolution renders a strategy on one line for check-config
// output.
func describeResolution(c config.Resolution) string {
	switch c.Strategy {
	case config.StrategyLatest:
		return "latest by " + c.Timestamp
	case config.StrategyClient:
		return "client wins"
	case config.StrategyCreateOnly:
		return "create-only"
	}
	return "no strategy"
}

// load reads the config file and the database environment, reporting every
// problem it finds before returning ok=false.
// databaseEnvSet reports whether any database connection variable is set.
func databaseEnvSet() bool {
	for _, k := range []string{"DATABASE_URL", "SYNC_DB_TYPE", "SYNC_DB_HOST", "SYNC_DB_NAME", "SYNC_DB_USER", "SYNC_DB_PASSWORD", "SYNC_DB_PORT", "SYNC_DB_SCHEMA", "SYNC_DB_TLS"} {
		if os.Getenv(k) != "" {
			return true
		}
	}
	return false
}

// loadFile loads and validates the config file alone.
func loadFile(configPath string) (*config.Config, bool) {
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		return nil, false
	}
	return cfg, true
}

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

// describeAudience says whether tokens are checked for their audience. An
// unset audience is legitimate (an issuer that serves only this app) but
// should be a visible choice.
func describeAudience(aud string) string {
	if aud == "" {
		return "any audience (set auth.audience if this issuer serves other applications)"
	}
	return fmt.Sprintf("audience %q", aud)
}

// journalDriverCheck opens a journal in memory, so a binary that cannot
// open one (built without cgo, which the SQLite driver needs) is caught by
// check-config instead of at the first serve.
func journalDriverCheck() error {
	s, err := journal.OpenSQLite(":memory:")
	if err != nil {
		if strings.Contains(err.Error(), "CGO_ENABLED=0") {
			return errors.New("this binary was built without cgo, which the SQLite journal needs; rebuild with CGO_ENABLED=1 (make build does)")
		}
		return err
	}
	return s.Close()
}

// describeDB is the connection as the server uses it: the schema the
// config names wins over the environment's.
func describeDB(cfg *config.Config, db *config.Database) string {
	shown := *db
	shown.Schema = cfg.SchemaOr(db.Schema)
	return shown.String()
}

// unscopedTables lists the tables declared with "scopes": false.
func unscopedTables(cfg *config.Config) []string {
	var out []string
	for _, name := range cfg.TableNames() {
		if cfg.Tables[name].Unscoped {
			out = append(out, name)
		}
	}
	return out
}

// warnUnscoped prints a banner naming every table declared with
// "scopes": false. That is the developer's decision and Since does not
// judge what the table holds; the banner only makes sure nobody starts
// the server without seeing which tables every token receives in full.
func warnUnscoped(w *os.File, cfg *config.Config) {
	names := unscopedTables(cfg)
	if len(names) == 0 {
		return
	}
	bar := strings.TrimSpace(strings.Repeat("\u26a0 ", 30))
	lines := []string{
		bar,
		"\u26a0  SCOPE DISABLED: every token receives every row of these tables",
	}
	for _, n := range names {
		lines = append(lines, "\u26a0    "+n+`  ("scopes": false)`)
	}
	lines = append(lines, bar)
	for _, l := range lines {
		fmt.Fprintln(w, red(w, l))
	}
}

// red wraps s in bold red when w is a terminal and NO_COLOR is unset.
func red(w *os.File, s string) string {
	if os.Getenv("NO_COLOR") != "" {
		return s
	}
	if fi, err := w.Stat(); err != nil || fi.Mode()&os.ModeCharDevice == 0 {
		return s
	}
	return "\x1b[1;31m" + s + "\x1b[0m"
}
