package main

// `since rebuild`: make since_changes equal to the source tables now,
// instead of waiting for the next start of serve to do it. It takes the
// writer lease (waiting while a running serve holds it), runs the same
// rebuild serve runs, and releases the lease.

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
	"github.com/since-sync/since/internal/changes/rebuild"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/connector"
)

// changeRebuilder is a connector that can rebuild since_changes. The
// Postgres connector is the only one today.
type changeRebuilder interface {
	RebuildChanges(ctx context.Context, store changes.Store, owner string, log *slog.Logger) (rebuild.Result, error)
}

// rebuildCmd runs `since rebuild`. Like serve, it logs its pid when it
// starts and one "since exiting" line, with the reason and the exit
// status, whichever way it stops. A rebuild that does not finish exits 1;
// what it did stands, and running it again (or starting serve) resumes.
func rebuildCmd(args []string) {
	fs := flag.NewFlagSet("rebuild", flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, `Usage: since rebuild [-config FILE]

Makes since_changes equal to the synced tables now, writing only the rows
that differ; devices keep their cursors and receive only what changed.
serve does the same by itself at start whenever it is needed (first setup,
a lost replication slot, a changed configuration), so this is for an
operator who suspects drift: a bulk load before the tables were in the
publication, or a restore.

It takes the writer lease: while a serve holds it, this waits until that
serve stops. An interrupted rebuild resumes where it stopped, here or at
the next start of serve.

`)
		fs.PrintDefaults()
	}
	configPath := fs.String("config", "since.json", "path to the JSON config file")
	_ = fs.Parse(args)

	log := newLogger()
	log.Info("since rebuild starting", "pid", os.Getpid(), "version", version)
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
	if err := runRebuild(log, why, cfg, db); err != nil {
		fmt.Fprintf(os.Stderr, "since: %v\n", err)
		why.set(err.Error())
		exit(log, why.get(), 1)
	}
	exit(log, "the rebuild finished", 0)
}

// runRebuild connects, rebuilds and disconnects. A signal stops the
// rebuild where it is; why records it.
func runRebuild(log *slog.Logger, why *exitReason, cfg *config.Config, db *config.Database) error {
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
			log.Info("since rebuild stopping; the next rebuild resumes from its recorded progress", "signal", signalName(s))
			stop()
		case <-ctx.Done():
		}
	}()

	conn, err := connector.Open(ctx, db, cfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	rb, ok := conn.(changeRebuilder)
	if !ok {
		return fmt.Errorf("the %s connector does not keep since_changes", db.Type)
	}
	cs, ok := conn.(changeStorer)
	if !ok {
		return fmt.Errorf("the %s connector does not keep since_changes", db.Type)
	}
	owner := instanceID()
	log.Info("taking the writer lease; while a running serve holds it, the rebuild waits for that serve to stop", "owner", owner)
	res, err := rb.RebuildChanges(ctx, cs.ChangeStore(cfg.Changes.Lease()), owner, log)
	if err != nil {
		if errors.Is(err, rebuild.ErrInterruptedWaitingForLease) {
			log.Info(err.Error())
			return err
		}
		if ctx.Err() != nil {
			return errors.New("the rebuild was interrupted; what it wrote stands, and the next rebuild resumes")
		}
		return err
	}
	fmt.Printf("since_changes rebuilt (%s): %d rows compared, %d entries written, %d marked deleted, in %s\n",
		res.Reason, res.Scanned, res.Written, res.Deleted, res.Took.Round(time.Millisecond))
	return nil
}
