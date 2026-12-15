package changes

// VouchFacts is what a store reads, in one snapshot, to vouch for a
// cursor. Every store reads the same facts its own way and asks Reason, so
// the rule is written once.
type VouchFacts struct {
	// Identity is this database's identity (Store.Identity).
	Identity string
	// Horizon is the purge horizon, Counter the position counter.
	Horizon, Counter int64
	// Known says a generation row has the cursor's generation id. Later
	// is the lowest start of every generation recorded after that one;
	// HasLater is false when it is the newest.
	Known    bool
	Later    int64
	HasLater bool
	// Oldest is the lowest start of every recorded generation; HasOldest
	// is false when none is recorded.
	Oldest    int64
	HasOldest bool
}

// Reason is the answer of Store.Vouch for a cursor of identity at pos,
// given the facts read for its generation id.
//
// Restored is decided first: against another history the horizon says
// nothing about the cursor's position.
//
//   - Another identity: restored.
//   - A known generation: its range ends before the lowest start of every
//     later generation, or at the live counter for the newest; a position
//     beyond it is restored (the counter went back). Otherwise a position
//     below the horizon is purged, and the rest is vouched for ("").
//   - An unknown generation: purged when the purge explains it, restored
//     otherwise. Purge removes generation rows only as a prefix and only
//     when the whole range is below the horizon, so a cursor of a purged
//     generation lies below the oldest generation still recorded and
//     below the horizon. A cursor of a generation the database never had
//     (restored to a point before the generation existed) lies past the
//     counter the database was restored to, which is at or past the start
//     of the newest generation it kept, so it fails the first test.
//     Unknown and not explained by the purge is restored.
func (f VouchFacts) Reason(identity string, pos int64) string {
	if identity != f.Identity {
		return ReasonRestored
	}
	if !f.Known {
		if f.HasOldest && pos < f.Oldest && pos < f.Horizon {
			return ReasonPurged
		}
		return ReasonRestored
	}
	end := f.Counter
	if f.HasLater {
		end = min(end, f.Later-1)
	}
	if pos > end {
		return ReasonRestored
	}
	if pos < f.Horizon {
		return ReasonPurged
	}
	return ""
}
