package feedcore

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/since-sync/since/internal/changes"
	"github.com/since-sync/since/internal/config"
	"github.com/since-sync/since/internal/observe"
)

// Mark is the data of changes.DocRebuild.
type Mark struct {
	Reason string `json:"reason"`
	From   string `json:"from"`
	// Tables are the tables to rebuild; empty means all.
	Tables []string `json:"tables,omitempty"`
}

// RebuildReason is the rebuild a session must run before it streams: the
// mark's reason, empty when none is marked. A configuration change has
// marked its own rebuild by the time this is asked (Starter.Start).
func RebuildReason(mark *Mark) string {
	if mark != nil {
		return mark.Reason
	}
	return ""
}

// StreamStart is the connector's part of a session start. Given the feed
// position since_changes recorded (found is false when there is none), it
// returns the position the stream can start from now, and lost: whether
// changes between the recorded position and pos may be missing from
// since_changes (on Postgres, the slot is ahead of the recorded position).
type StreamStart func(ctx context.Context, recorded string, found bool) (pos string, lost bool, err error)

// RebuildNeededMessage is what the rebuild-needed event says: what will
// happen and what the operator does about it.
const RebuildNeededMessage = "since_changes needs a rebuild: it is rebuilt now, before the feed resumes, and devices keep their cursors. " +
	"Nothing needs doing; if it is interrupted, the next start (or `since rebuild`) finishes it"

// Starter makes a feed's start-of-session decisions. A feed keeps one for
// its process, so the rebuild-needed event is reported once per start.
type Starter struct {
	Side   *Side
	Config *config.Config
	Log    *slog.Logger
	// Position reads the recorded feed position from the data of
	// DocFeedPosition (what the store wrote for WriteTx.SetFeedPosition).
	Position func(data json.RawMessage) (string, error)
	// LostReason is the rebuild mark's reason when the stream's position
	// was lost; every such reason starts with LostPrefix.
	LostReason func(pos, recorded string) string
	LostPrefix string
	// Cause names the cause (one of the Cause constants) of the rebuild
	// reason why, "" for none; it is logged with the rebuild-needed event.
	Cause func(why string) string
	// EventAttrs are added to the rebuild-needed event after its why and
	// from (Postgres names the slot).
	EventAttrs []any

	// logged keeps the rebuild-needed event to one per start.
	logged bool
}

// feedPosition reads DocFeedPosition and any rebuild mark. ok is false
// when the feed has never written since_changes.
func (s *Starter) feedPosition(ctx context.Context) (pos string, ok bool, mark *Mark, err error) {
	tx, err := s.Side.Begin(ctx)
	if err != nil {
		return "", false, nil, err
	}
	defer tx.Rollback(ctx)
	if data, found, err := tx.Get(ctx, changes.DocRebuild); err != nil {
		return "", false, nil, err
	} else if found {
		mark = &Mark{}
		if err := json.Unmarshal(data, mark); err != nil {
			return "", false, nil, fmt.Errorf("since_changes rebuild mark %s: %w", data, err)
		}
	}
	data, found, err := tx.Get(ctx, changes.DocFeedPosition)
	if err != nil || !found {
		return "", false, mark, err
	}
	pos, err = s.Position(data)
	if err != nil {
		return "", false, nil, err
	}
	return pos, true, mark, nil
}

// Start decides where since_changes resumes, and whether it must be
// rebuilt before streaming. hashes are the configuration's per-table
// hashes (config.Hash). It resumes at its own recorded feed position,
// unless the stream says that position is lost (the stream is past it) or
// there is none (the feed never wrote since_changes). Then changes are
// missing from it: it resumes where the stream can start, marked as
// needing a rebuild. Cursors stay valid, and the rebuild writes only what
// differs.
//
// A configuration hash that differs from the stored one marks a rebuild
// too (config-changed), unless one is marked already: that rebuild
// compares every row under the new configuration anyway, and progress it
// made under the old one does not count. reason is the rebuild to run,
// "" for none. o receives the rebuild-needed event; it may be nil.
func (s *Starter) Start(ctx context.Context, o *observe.Observer, hashes map[string]string, stream StreamStart) (start, reason string, err error) {
	stored, haveStored, err := s.Side.configHash(ctx)
	if err != nil {
		return "", "", err
	}
	recorded, ok, mark, err := s.feedPosition(ctx)
	if err != nil {
		return "", "", err
	}
	pos, lost, err := stream(ctx, recorded, ok)
	if err != nil {
		return "", "", err
	}
	start = recorded
	var why string
	switch {
	case ok && !lost:
		if mark != nil {
			s.RebuildNeeded(o, mark.Reason, mark.From, mark.Reason != changes.RebuildNeverFed && !strings.HasPrefix(mark.Reason, s.LostPrefix))
		}
	case !ok:
		why = changes.RebuildNeverFed
	default:
		why = s.LostReason(pos, recorded)
	}
	if why != "" {
		if err := s.Side.SetFeedPosition(ctx, pos, why); err != nil {
			return "", "", err
		}
		s.RebuildNeeded(o, why, pos, ok && !strings.HasPrefix(why, s.LostPrefix))
		mark, start = &Mark{Reason: why, From: pos}, pos
	}
	// With changes.removedTables set to delete, live entries of a table
	// that is no longer configured are marked deleted by a rebuild, however
	// the table came to be unconfigured: the hashes only know of tables
	// removed since they were stored (a table removed while the setting was
	// keep has none), so the entries themselves are asked.
	gone, err := s.liveUnconfigured(ctx)
	if err != nil {
		return "", "", err
	}
	var changed, removed []string
	if !haveStored {
		// Nothing stored yet: the first start, or entries written before
		// the hashes were kept. Nothing to compare with.
		if err := s.Side.storeConfigHash(ctx, hashes); err != nil {
			return "", "", err
		}
		if len(gone) == 0 {
			return start, RebuildReason(mark), nil
		}
	} else {
		// A stored old-form hash has no table hashes: every table changed.
		changed, removed = config.ChangedTables(stored, hashes)
	}
	// The hashes of removed tables are forgotten now, before the rebuild
	// that removes them runs: one that never finishes (a process killed,
	// or a start that never got that far) must not leave a hash that
	// matches when the table is configured again, or its kept entries
	// stay at positions a device installed in between has passed. A
	// table without a hash reads as new, and its rebuild rewrites it.
	if forget := hashesWithout(stored, removed); forget != nil {
		if err := s.Side.storeConfigHash(ctx, forget); err != nil {
			return "", "", err
		}
	}
	removed = mergeTables(removed, gone, false)
	if len(changed) == 0 && len(removed) == 0 {
		return start, RebuildReason(mark), nil
	}
	allTables := haveStored && stored == nil
	var tables []string
	if !allTables {
		tables = append(slices.Clone(changed), removed...)
	}
	switch {
	case mark == nil:
		s.Log.Warn("the synced-column or scope configuration changed since since_changes was last written; rebuilding the tables it touched before the feed resumes",
			"tables", tablesText(tables), "added or changed tables", changed, "removed tables", removed, "removed tables with live entries", gone)
		if err := s.Side.markRebuild(ctx, changes.RebuildConfigChanged, start, tables); err != nil {
			return "", "", err
		}
		mark = &Mark{Reason: changes.RebuildConfigChanged, From: start, Tables: tables}
	case len(mark.Tables) == 0:
		s.Log.Info("the synced-column or scope configuration changed too; the pending rebuild covers it", "tables", tablesText(tables))
	default:
		// The pending rebuild is partial: it grows to cover these tables
		// too, and progress made before does not count.
		union := mergeTables(mark.Tables, tables, allTables)
		if !slices.Equal(union, mark.Tables) {
			s.Log.Info("the configuration changed again; the pending rebuild now covers more tables", "tables", tablesText(union))
			if err := s.Side.markRebuild(ctx, mark.Reason, mark.From, union); err != nil {
				return "", "", err
			}
			mark = &Mark{Reason: mark.Reason, From: mark.From, Tables: union}
		}
	}
	return start, RebuildReason(mark), nil
}

// hashesWithout is stored without the tables of removed, or nil when it
// has none of them.
func hashesWithout(stored map[string]string, removed []string) map[string]string {
	var out map[string]string
	for _, t := range removed {
		if _, ok := stored[t]; !ok {
			continue
		}
		if out == nil {
			out = maps.Clone(stored)
		}
		delete(out, t)
	}
	return out
}

// liveUnconfigured lists, sorted, the tables that are not configured and
// still have live entries, when changes.removedTables is delete (a rebuild
// is the only thing that marks them deleted). With keep it is empty.
func (s *Starter) liveUnconfigured(ctx context.Context) ([]string, error) {
	if s.Config.Changes.RemovedTables != config.RemovedTablesDelete {
		return nil, nil
	}
	rtx, err := s.Side.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer rtx.Rollback(context.WithoutCancel(ctx))
	live, err := rtx.LiveTables(ctx, s.Config.TableNames())
	if err != nil {
		return nil, err
	}
	var out []string
	for _, t := range live {
		if t.Live > 0 {
			out = append(out, t.Table)
		}
	}
	slices.Sort(out)
	return out, nil
}

// tablesText names tables for a log line; no tables means all of them.
func tablesText(tables []string) any {
	if len(tables) == 0 {
		return "all"
	}
	return tables
}

// mergeTables is the sorted union of two table lists; all (or an empty
// add that means all) gives nil, which stands for every table.
func mergeTables(have, add []string, all bool) []string {
	if all {
		return nil
	}
	out := slices.Clone(have)
	for _, t := range add {
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	slices.Sort(out)
	return out
}

// RebuildNeeded reports, once per start, that the rebuild mark is set.
// Sessions (reconnects) find the same mark and say nothing more. A lost
// position is critical (devices are missing changes until the rebuild);
// a first-ever start is expected and only logged.
func (s *Starter) RebuildNeeded(o *observe.Observer, why, from string, lost bool) {
	if s.logged {
		return
	}
	s.logged = true
	attrs := []any{"event", string(observe.RebuildNeeded), "why", why, "from", from}
	if s.Cause != nil {
		if cause := s.Cause(why); cause != "" {
			attrs = append(attrs, "cause", cause)
		}
	}
	attrs = append(attrs, s.EventAttrs...)
	if !lost {
		s.Log.Warn(RebuildNeededMessage, attrs...)
		return
	}
	Critical(o, s.Log, observe.RebuildNeeded, RebuildNeededMessage, attrs[2:]...)
}

// Critical reports an event that affects every device through the
// observer when there is one, and to the log otherwise.
func Critical(o *observe.Observer, log *slog.Logger, kind observe.Kind, msg string, attrs ...any) {
	if o != nil {
		o.Critical(kind, msg, attrs...)
		return
	}
	log.Error(msg, attrs...)
}
