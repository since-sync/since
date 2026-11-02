package main

// `since purge`: run one housekeeping pass now, instead of waiting for the
// next interval of the instance that holds the writer lease. It takes the
// lease (waiting while a running serve holds it), purges deleted entries
// older than changes.retentionDays and the generation rows below the
// purge horizon, and releases the lease.

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
)

// changePurger is a connector that can purge since_changes. The Postgres
// connector is the only one today.
type changePurger interface {
	PurgeChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (changes.PurgeResult, error)
}

// purgeCmd runs `since purge`. Like rebuild, it logs its pid when it
// starts and one "since exiting" line, with the reason and the exit
// status, whichever way it stops. A pass that does not finish exits 1;
// what it purged stands, and running it again continues.
func purgeCmd(args []string) {
	fs := flag.NewFlagSet("purge", flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, `Usage: since purge [-config FILE]

Runs one housekeeping pass now: deleted entries older than
changes.retentionDays are removed from since_changes in short batches, the
purge horizon moves with them, and generation rows wholly below the
horizon are removed. serve does the same by itself every
changes.purgeIntervalMinutes, so this is for an operator who wants space
back at a chosen time, or who has lowered the retention.

It takes the writer lease: while a serve holds it, this waits until that
serve stops (the serve purges on its own schedule).

`)
		fs.PrintDefaults()
	}
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	_ = fs.Parse(args)

	log := newLogger()
	log.Info("since purge starting", "pid", os.Getpid(), "version", version)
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
	if _, ok := validateCatalog(cfg, db, true); !ok {
		exit(log, "the database catalog check failed", 1)
	}
	why := &exitReason{}
	if err := runPurge(log, why, cfg, db); err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		why.set(err.Error())
		exit(log, why.get(), 1)
	}
	exit(log, "the purge finished", 0)
}

// runPurge connects, purges and disconnects. A signal stops the pass
// between batches; why records it.
func runPurge(log *slog.Logger, why *exitReason, cfg *config.Config, db *config.Database) error {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigs)
	go func() {
		defer recovered(log, "the signal handler")
		select {
		case s := <-sigs:
			signal.Stop(sigs)
			why.set("signal " + signalName(s))
			log.Info("since purge stopping; what it purged stands", "signal", signalName(s))
			stop()
		case <-ctx.Done():
		}
	}()

	conn, err := connector.Open(ctx, db, cfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	pg, ok := conn.(changePurger)
	if !ok {
		return fmt.Errorf("the %s connector does not keep since_changes", db.Type)
	}
	cs, ok := conn.(changeStorer)
	if !ok {
		return fmt.Errorf("the %s connector does not keep since_changes", db.Type)
	}
	owner := instanceID()
	log.Info("taking the writer lease; while a running serve holds it, the purge waits for that serve to stop", "owner", owner)
	res, err := pg.PurgeChanges(ctx, cs.ChangeStore(cfg.Changes.Lease()), owner, log)
	if err != nil {
		if ctx.Err() != nil {
			return errors.New("the purge was interrupted; what it purged stands")
		}
		return err
	}
	fmt.Printf("since_changes purged: %d deleted entries in %d batches, %d generation rows, purge horizon %d, in %s\n",
		res.Rows, res.Batches, res.Generations, res.Horizon, res.Took.Round(time.Millisecond))
	return nil
}
