package feedcore

import (
	"context"
	"errors"
	"fmt"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
)

// ConfigChanges says, in plain lines, what the next start of serve will
// rebuild in since_changes because of the configuration: tables added to
// it or changed in it (their rows are written at new positions, so every
// device receives them on its next pull), and tables no longer configured
// that still have entries (marked deleted when changes.removedTables is
// delete, left alone when it is keep). hashes are the configuration's
// per-table hashes (config.Hash). It reads since_changes and changes
// nothing; a database where since_changes is not set up yet has nothing to
// say.
func ConfigChanges(ctx context.Context, store changes.Store, cfg *config.Config, hashes map[string]string) ([]string, error) {
	rtx, err := store.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	var stored map[string]string
	haveStored := false
	if data, ok, err := rtx.Get(ctx, changes.DocConfigHash); errors.Is(err, changes.ErrNotSetUp) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if ok {
		if stored, err = changes.DecodeConfigHash(data); err != nil {
			return nil, err
		}
		haveStored = true
	}
	live, err := rtx.LiveTables(ctx, cfg.TableNames())
	if err != nil {
		return nil, err
	}
	var lines []string
	if haveStored {
		changed, _ := config.ChangedTables(stored, hashes)
		for _, t := range changed {
			if _, had := stored[t]; !had && stored != nil {
				lines = append(lines, fmt.Sprintf("table %s is new in the configuration: the next start of serve rebuilds it, writing its rows to since_changes at new positions, so every device receives them on its next pull", t))
			} else if stored != nil {
				lines = append(lines, fmt.Sprintf("table %s has a different synced-column or scope configuration than since_changes was written under: the next start of serve rebuilds it, and devices receive what differs", t))
			}
		}
		if stored == nil {
			lines = append(lines, "since_changes was written before configuration hashes were kept: the next start of serve rebuilds every table, and devices receive only what differs")
		}
	}
	for _, t := range live {
		if t.Live == 0 {
			continue
		}
		if cfg.Changes.RemovedTables == config.RemovedTablesDelete {
			lines = append(lines, fmt.Sprintf("table %s is no longer configured and has %d live entries: changes.removedTables is %q, so the next start of serve marks them deleted and every device drops its rows of it", t.Table, t.Live, config.RemovedTablesDelete))
		} else {
			lines = append(lines, fmt.Sprintf("table %s is no longer configured and has %d live entries: changes.removedTables is %q, so they stay in since_changes and are not sent (set it to %q to have devices drop the rows)", t.Table, t.Live, config.RemovedTablesKeep, config.RemovedTablesDelete))
		}
	}
	return lines, nil
}
