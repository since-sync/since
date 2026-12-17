# Client core: design

Status: design approved 2026-11-23 for the core and the mobile ports; replication (section 3) is on record and deferred; nothing here is built yet.

The decision taken in November 2026 ([roadmap](../../design/roadmap.md), "Next: the client side") is the starting point and is not reopened here: one client core, written in Go inside the Since binary, because milestone 6 (database-to-database replication) needs it there; mobile SDKs that are ports of that core (Kotlin Multiplatform for Android and iOS, TypeScript for React Native); hooks only, so the app owns its database and the SDK owns the network; no change-log adapter in the first SDK release. Milestone 3's row in the roadmap is read in that light.

This document says what the core does, the exact hooks a host implements, how the binary hosts the core itself in replication mode, how the ports stay one behaviour, and the work to build it. It changes nothing in the [wire protocol](../reference/api/pull.md) or the [version encoding](spec-version.md) beyond one new `403` detail for replication (section 3.9). It adds one rule to the [device contract](spec-device.md): a pending child whose parent a pull deletes (section 2.2, rule 1).

## 0. Summary

| Topic | Choice |
| --- | --- |
| Where the core lives | Go package `internal/client`, inside the binary; no storage of its own |
| How a host talks to it | Six hooks: `Token`, `Load`, `Apply`, `Pending`, `Settle`, `Event` |
| Local changes | Asked for by the core (`Pending`), never pushed into it |
| Staging | In the host's storage, through `Apply` (kinds `discard`, `stage`, `commit`) |
| Resync on 409 | One `resync-required` event with the reason; marking and sweeping are host work inside `Apply` |
| Retries | Same request again; `Retry-After` is a floor; exponential backoff with jitter, capped |
| Replication mode | `since replicate`: the binary hosts its own core against a child Postgres, hub and spoke |
| Echo rule (replication) | A child row whose live hash, read under lock, equals the parent version recorded for it is not a local change |
| Mobile | Kotlin Multiplatform and TypeScript ports, hooks only, one conformance suite from recorded exchanges |
| Config | A `replicate` section (parent URL, token file, tables); nothing new for mobile |

## 1. What it is

One client core implementing the [device contract](spec-device.md) in full. It knows the wire protocol and the order of operations; it knows nothing about how rows are stored. Everything it needs from storage it gets through the hooks of section 2.

### 1.1 The cycle

One call to `Sync` runs one cycle:

1. **Load.** Read the stored state (`Load`): the cursor and whether a resync is under way.
2. **Push.** Ask the host for pending rows (`Pending`), in pages of at most 500, and send each page as one push request. Record each response (`Settle`) before asking for the next page. Always before pulling: a pull never overwrites a row with an unsent edit.
3. **Check.** If the cursor is not empty, `GET /sync/check`. Nothing waiting: the cycle ends, `synced` is true.
4. **Pull** until a page arrives with `more: false` and `openGroup: false`, staging and applying as in 1.2.

A cycle that pushed anything always pulls afterwards, even if check would say nothing is waiting, so the device sees what its push produced (the echo).

### 1.2 Cursor, staging and groups

The core follows the client loop of [pull](../reference/api/pull.md#client-loop) exactly:

- At the start of every pull pass, when `Load` reports no staged cursor, the core tells the host to empty staging (`Apply` kind `discard`) and pulls from the stored cursor. When `Load` reports one (`State.Staged`), the core keeps staging and continues from it, counting `State.StagedCount` entries toward `stagingLimit`. The next pull of a pass uses the previous page's cursor (the staged cursor).
- A page that is not caught up (`more: true`, or `openGroup: true`) goes to staging (`Apply` kind `stage`). The host stores the page's cursor with it as the staged cursor (`State.Staged`); the stored cursor itself does not move.
- A page with `openGroup: false` and `more: false` is caught up. The host applies staging, then the page, empties staging and stores the page's cursor, all in one local transaction (`Apply` kind `commit`). `synced` becomes true.
- **Fallback at the staging limit.** The core counts staged entries. When a page would take staging past `stagingLimit` (default 5,000,000, part of the contract), the pass falls back: from then on staging is committed each time a page closes its group (`openGroup: false`), and a group larger than the limit page by page, each with its cursor. `synced` stays false until the pass catches up; `stagingOverflows` is incremented once per pass that falls back.
- A **waiting page** (`changes: []`, `more: true`, `Retry-After` header) stages nothing: the core waits the given seconds and pulls again with the same cursor. An empty `more: true` page with no `Retry-After` is not a wait: the core moves to its cursor and pulls again at once.
- The core never builds, parses or compares a cursor.

### 1.3 Interruption and resume

A failed request inside a pass is retried as in 1.4, with the same URL and the same staged cursor, and staging is kept: the loop was not interrupted, only one request was. A pass that ends any other way (cancellation, a hook error, the retry budget of 1.4 spent, the process ending) is interrupted: the next pass continues from the staged cursor when `Load` reports one, and otherwise discards staging and resumes from the stored cursor. Because the stored cursor only moves with a committed page, a killed process never holds a cursor ahead of its rows.

Note on long first syncs: a first sync stores no cursor until it catches up (or falls back), but the staged cursor is stored with the staging, so an app killed halfway through a large first sync continues from it (section 10, item 6). A host that does not keep the staged cursor starts again from the stored cursor.

### 1.4 Retries and backoff

| Answer | Core does |
| --- | --- |
| `503` on push (`busy`, `locked`, `contended`, source unavailable) | Send the identical request body again after the wait below. Nothing is settled. |
| `503` on check or pull | Same request again after the wait. |
| Other `5xx`, a timeout, a dropped connection, no response | Same request again after the wait. A push whose response was lost is resent byte for byte. |
| `401` | Ask for a fresh token (`Token` with `refresh: true`) and retry once. A second `401` ends the cycle with an `auth-failed` event carrying `detail`. |
| `409` on check or pull | Section 1.5. |
| `413 too-large` on push | Split the page in two and send each half; a single row over the limit is reported with a `push-too-large` event and skipped for this cycle. `413 too-many` cannot happen (the core never sends more than 500). |
| `403` on any request with `detail` `replication-tier` | A replicating child talking to a parent that itself replicates (section 3.7). A `tier-refused` event; the cycle ends and is not retried until the process restarts. |
| `403` on push with any other `detail` (server in pull mode) | A `push-refused` event; the cycle goes on to pull. Pushing resumes on the next cycle. |
| `403` on check or pull with any other `detail` | An `error` event with `detail`; the cycle ends. |
| `400`, `415` | A bug in the core or the host's values: an `error` event with `detail`; the cycle ends. |

The wait: the first retry waits `Retry-After` if given, else 1 second. Each further retry of the same request doubles the previous wait, with full jitter (a random wait between half and all of it), never below `Retry-After`, capped at 5 minutes. A cycle gives up after 10 minutes without one successful request (the retry budget), ending with an `offline` event.

The backoff outlives the cycle. The core keeps a "not before" time and the current wait: a cycle that starts before the "not before" time first waits until then (cancellable), and the next failure doubles from the wait reached, not from 1 second. Both reset only on a successful request. So after a server outage a fleet of devices or children does not retry together each time the app calls `Sync`; jitter spreads them out. The state is in memory; a process that starts waits a random 0 to 2 seconds before its first request for the same reason. Request timeouts: 30 seconds to connect and for check, 120 seconds for pull and push (a large page, a slow link).

A resent push is safe because push is idempotent by content: a row the database already holds comes back `applied` with nothing written. The core keeps the in-flight body in memory and resends that, not a new `Pending` page, so edits made meanwhile wait for the next request. If the process dies with a push in flight, the body is lost; on restart the rows are still pending in the host and go out again, possibly edited, which is equally safe.

### 1.5 409: resync required

Any `409 cursor-too-old`, whatever its `reason` (`purged`, `restored`, `scope`, `malformed`):

1. The core emits one `resync-required` event with the reason (the only place the reason is reported; it is for logs and support).
2. It pushes everything pending first, as the client guide's procedure says (the push before the 409 may not have covered edits made since).
3. It calls `Apply` kind `begin-resync`: the host, in one transaction, marks every synced row, sets the stored cursor to empty, sets the resync flag and empties staging. Edits made after this point stay pending and are never swept.
4. It pulls from the empty cursor as an ordinary pass. Every row the host stores from a pull is unmarked.
5. On the caught-up commit of that pass, the batch carries `sweep: true`: in the same transaction, the host deletes every row still marked that is not pending, and clears the resync flag.

The resync flag is stored by the host (section 2.2) so an interrupted resync resumes after a restart: `Load` reports it, the pass resumes from the stored cursor, and the sweep happens once, when the download completes. The app's data stays readable throughout. Only one resync runs at a time; a second 409 during a resync restarts it (marks again, which is harmless).

A first sync sends no deletes for rows deleted before it began (a pull from position 0 skips deleted entries), which is why the sweep is needed and why only a completed download may sweep.

### 1.6 First-sync progress

On a pass from the empty cursor, the first page may carry `totalPages` (and `totalPagesCapped`). The core counts pages itself and emits `progress` events (`pagesDone`, `pagesTotal`, `capped`), with `pagesTotal` never below `pagesDone`. The total is taken only from the first page of a pass from the empty cursor, never carried across passes or past a 409, and never used to decide completion: only a caught-up page ends a pass. A pass from a stored cursor reports `pagesTotal` unknown.

### 1.7 Transport details

- **Headers on every request:** `Authorization: Bearer <Token()>`, `Since-Protocol: 3`, `Since-Device` (an id the host gives once at construction; omitted when the host says the token carries the device claim), `Accept-Encoding: zstd, gzip` (check is never compressed by the server; asking is harmless).
- **Compression of pushes:** a body over 4 KB is sent with `Content-Encoding: zstd` in Go; a port uses zstd where its platform decodes and encodes it and gzip otherwise. The 4 MB limit is checked by the core against the uncompressed body before sending, splitting as in 1.4.
- **Exact values:** rows travel as raw JSON per column and are never decoded into floating point by the core. In Go each column value is a `json.RawMessage`; each port uses its platform's exact form (section 4.3). The core never touches a value, so a row pulled and pushed back unchanged writes nothing.
- **`limit`:** 500 by default, settable by the host.

### 1.8 One sync at a time, cancellation

- At most one cycle runs per core. A `Sync` call while one runs joins it, and if the running cycle has already passed its push step, one more cycle is queued to run after it (a second call joins that queued cycle). So an edit followed by `Sync` is always pushed, and a burst of calls makes at most two cycles.
- `Sync` takes a context (a cancellation token in the ports). Cancelling stops the cycle at the next request or between hooks; an in-flight HTTP request is aborted. The core never abandons a hook call: it waits for `Apply` or `Settle` to return, so a host transaction is never half done on the core's side. A cancelled pass is interrupted in the sense of 1.3.
- Hooks are never called concurrently with each other.

## 2. The hooks

This section is enough to write a host. Signatures are in Go; the ports mirror them (section 4.1).

```go
type Host interface {
    Token(ctx context.Context, refresh bool) (string, error)
    Load(ctx context.Context) (State, error)
    Apply(ctx context.Context, b Batch) (dropped []Local, err error)
    Pending(ctx context.Context, after string, max int) (PendingPage, error)
    Settle(ctx context.Context, outcomes []Outcome, next string) error
    Event(e Event)
}
```

### 2.1 Types

```go
type State struct {
    Cursor    string // as stored by the last commit; "" for none
    Resyncing bool   // set by begin-resync, cleared by the sweep
    Staged    string // cursor stored with staging by the last stage batch; "" for none
    StagedCount int  // entries held in staging; read only when Staged is set
}

type Change struct { // a pulled change, as the server sent it
    Table   string
    Key     map[string]string          // primary key column to its canonical value
    Op      string                     // "upsert" or "delete"
    Version string                     // upserts only; opaque
    Row     map[string]json.RawMessage // upserts only; every synced column
}

type Batch struct {
    Kind    string   // "discard", "stage", "commit", "begin-resync"
    Changes []Change // stage and commit; in server order
    Cursor  string   // commit: the cursor to store
    Staged  bool     // commit: apply staged entries first
    Sweep   bool     // commit: the resync download is complete
}

type Local struct { // one pending row
    Table   string
    Key     map[string]string
    Values  map[string]json.RawMessage // the row whole, as stored
    Version string                     // last received; "" for a row never acknowledged
    Rev     string                     // host's edit marker for this row (see 2.4)
}

type PendingPage struct {
    Rows   []Local
    Next   string   // the host's resume point after the last row; "" when Rows is empty
    Tables []string // the table dependency order, parents first; the core sorts Rows by it before sending
}

type Outcome struct {
    Sent    Local
    Status  string                     // "applied", "conflict", "rejected", "gone"
    Version string                     // applied, conflict
    Row     map[string]json.RawMessage // applied: the row as stored; conflict: current
    Reason  string                     // rejected
    Detail  string                     // rejected
}
```

Two fields serve staging that resumes across restarts (section 10, item 6): on kind `stage`, `Batch.Cursor` is the page's cursor, which the host stores with the staged entries in the same transaction, and `Load` reports it back as `State.Staged` (with `State.StagedCount`, the number of staged entries) so the next pass continues from it instead of discarding staging. A host that does not keep the staged cursor leaves `State.Staged` empty; the core then discards staging and resumes from `State.Cursor`, which stays correct.

### 2.2 The four storage rules, as the host's obligations

**Rule 1: apply a page and store the cursor in one transaction.** On `Apply` kind `commit`, in one local transaction, with foreign key checks deferred to its commit (SQLite: `PRAGMA defer_foreign_keys = ON`; Room: `deferred = true` on each `@ForeignKey`):

1. If `Staged`, take the staged entries in the order they were staged, then `Changes`; otherwise `Changes` alone.
2. For each, in order:
   - `upsert`: if the row is pending, skip it. Otherwise store `Row` and `Version`. If `Resyncing`, unmark it.
   - `delete`: if the row is pending, skip it. Otherwise delete it, and delete the local rows that reference it unless they are pending. A delete of a row the host does not have, or of a table it does not have, is not an error.
   - **A pending child of a deleted parent.** A pending row that still references a row this batch deletes cannot stay: the deferred foreign key would fail the commit at every retry, and no push of it could ever succeed (its parent is gone on the server). The host moves its values to the rejected list, as for a `rejected` push result with reason `parent-deleted`, and deletes it with the parent, in the same transaction. `Apply` returns such rows as `dropped` (empty for every other kind and for most commits), and the core emits a `rejected` event for each after the commit. This is a new rule of the device contract: [spec-device](spec-device.md) gains it under "Applying a page". A local foreign key with `ON DELETE SET NULL` or `CASCADE` resolves itself and needs no rule.
3. Empty staging (if `Staged`).
4. Store `Cursor`.
5. If `Sweep`: delete every row still marked that is not pending (with the same child rules as a delete, including the pending-child rule), clear the marks and set `Resyncing` false.
6. Commit. Return an error if anything failed; the transaction must then have rolled back.

**Unique values within a page.** A local unique constraint is checked row by row in SQLite (it cannot be deferred). A page applies in position order, and within one source transaction the server orders deletes before upserts, so a value moved from a deleted row to a new one applies. A swap of unique values between two live rows in one source transaction does not: the first upsert collides with the second row's old value. The host may avoid it by not declaring local unique constraints on synced columns whose values move between rows (the server's database enforces them already); otherwise the commit fails and section 10, item 4 applies.

On kind `stage`: append `Changes` to staging, in order, all or nothing, and store `Cursor` as `Staged` and the new total as `StagedCount`, in the same transaction. Staging must not be visible to the app.

On kind `discard`: empty staging and clear `Staged` and `StagedCount`.

On kind `begin-resync`: in one transaction, mark every synced row (a column or a side table), set the stored cursor to empty, set `Resyncing` true, empty staging and clear `Staged` and `StagedCount`.

**Rule 2: report local changes for push.** `Pending` returns rows changed locally since the last confirmed push: every row created or edited and not yet decided by a push result (section 2.4). Each row whole, as stored, with the version last received.

**Rule 3: suppress echoes.** Rows written by `Apply` (a pull) or by `Settle` (a push result) are not local changes: they must not become pending. A host that marks pending rows in its own edit helper meets this for free; a host that captures changes with triggers must switch capture off, or tag the writes, inside those two hooks.

**Rule 4: on resync required, mark everything, pull from scratch, delete what was not touched, keep pending local edits.** The core drives the order (section 1.5); the host does the marking (`begin-resync`), the unmarking (every upsert stored while `Resyncing`) and the sweep (`Sweep`), never deleting a pending row. Rows stored from push results while `Resyncing` (applied, conflict, and a rejected row's restore) are unmarked in the `Settle` transaction too, so a sweep never deletes a row the server just confirmed.

### 2.3 Local changes: the core asks, the host answers

The core asks for local changes (`Pending`); the host never pushes them in. Why:

- The host's database is the only outbox. The core has no storage, so anything handed to it would be lost when the process ends; asking at push time reads the durable pending state each cycle.
- The core decides when to push (single flight, push before pull, after a 409, after backoff). A host that pushed changes in would need a second queue and its own ordering.
- A whole row read at push time is the latest edit; there is nothing to coalesce.

The host still tells the core that something changed, by calling `Sync` (debounced by the app), which is a hint, not a hand-over.

`Pending(ctx, after, max)`:

- Returns at most `max` (500) pending rows following the resume point `after` (`""` for the start), in the host's own fixed order, and `Next`, the resume point after the last row returned (or after the last row examined, when the host skipped rows that turned out not to be pending). A page with no rows ends the push step; if its `Next` is not empty, the core still calls `Settle` with no outcomes and that `Next`, so a host that keeps a resume point can store it.
- The core calls it at most once per cycle from `""`, and then with each `Next`, only after the previous page is settled. A row edited during the cycle may come back later in the same cycle or wait for the next one; both are correct.
- Order: the host reports the table dependency order in `Tables`, parents first, and the core sorts each page by it before sending, so a page split into halves never sends a child before its parent. Within one table the page's own order is kept; a table that points at itself must be returned parent first by the host. A new parent and its new children belong in the same page when the host can manage it.
- `Values` must hold every value the row has, each exactly as it arrived from the server unless the user edited it (the rule of the [client guide](../client-guide.md#values-and-wire-forms)), and the timestamp column of a `latest` table, set by the app's single write helper.

### 2.4 Settle

`Settle(ctx, outcomes, next)` records one push response, in the order the rows were sent, in one local transaction. `next` is the `Next` of the `Pending` page those rows came from; a device host may ignore it (replication stores it, 3.4). `Rev` decides whether the row was edited again while the push was in flight: the host compares the `Rev` it handed out with the row's current one (an edit counter or the last edit time are both fine; the core only carries it back).

| Status | Rev unchanged | Rev changed (edited in flight) |
| --- | --- | --- |
| `applied` | Store `Row` and `Version`; clear pending | Store `Version` only; the row stays pending |
| `conflict` | Store `Row` (the database's `current`) and `Version`; clear pending | Store `Version` only; stays pending |
| `gone` | Delete the row (and its non-pending children); clear pending | Same: the row no longer exists on the server |
| `rejected` | Keep the sent values in a rejected list the app can show; restore the last received row (delete it if there is none); clear pending | Keep the sent values in the rejected list; the newer edit stays pending |

The core also emits a `conflict`, `rejected` or `gone` event for each such outcome, after `Settle` returns.

**Rejected list entries are keyed by (table, key, `Rev`).** A second delivery of the same outcome (2.6) replaces the entry instead of adding one, and restoring the last received row again changes nothing, so a rejected row appears once however often its result is settled. A later edit of the same row has another `Rev` and, if refused too, its own entry.

### 2.5 Token, Load and Event

- `Token(ctx, refresh)`: a bearer token. With `refresh` false, a cached token is fine until it nears expiry; with `refresh` true (after a `401`), a new one. The core never stores tokens. **When the user switches scope** (team, site), the app runs `Sync` with the old token first, so pending rows of the old scope are pushed under the scope that can accept them; the first pull with the new token then answers 409 `scope` and the resync sweeps the old scope's rows.
- `Load(ctx)`: the state as stored, read at the start of every cycle.
- `Event(e)`: called synchronously on the sync path, so it must return quickly and must not call `Sync` (a call would join the running cycle). Kinds: `sync-state` (`synced` changed), `progress`, `resync-required` (reason), `staging-overflow` (with the running `stagingOverflows` count), `conflict`, `rejected`, `gone`, `auth-failed`, `push-refused`, `push-too-large`, `apply-failed`, `tier-refused`, `offline`, `error`. The core also exposes `Synced()`, `StagingOverflows()` and `Progress()` to read at any time.

### 2.6 What the core guarantees

- Hooks are never called concurrently; within a cycle the order is `Load`, then `Pending`/`Settle` pairs, then `Apply` calls, with `Event` interleaved. After a 409 the core runs `Pending`/`Settle` pairs again, then `Apply` kind `begin-resync`, then the pull pass; on a restarted resync `Settle` therefore runs with `Resyncing` set.
- A `commit` is called only for a caught-up page, or in fallback for a page that closes its group (or a page of a group past the limit); `Cursor` is always that page's cursor.
- After `Apply` returns an error, the core never moves on: it retries the same batch, up to `maxApplyRetries` times in the cycle, then ends the cycle with `apply-failed` and leaves the cursor and staging where they are (section 10, item 4); the next `Sync` call tries the same batch again. A `commit` may therefore be delivered twice with the same contents, also after an ambiguous failure in which the host committed but reported an error; applying it twice must be harmless (upsert of an identical row, delete of a missing row).
- A `stage` that fails interrupts the pass: the next pass continues from `State.Staged` when the host reports one, and otherwise starts with `discard`. The core never retries a `stage`, so a host need not make `stage` idempotent, only atomic.
- `Settle` may be delivered twice for the same response after an ambiguous failure; the table of 2.4, with rejected entries keyed as stated there, is idempotent if the host follows it. The core emits each outcome's event once, after the first `Settle` that returns without error.
- The core never calls `Pending` while a push is unsettled, and never calls `Apply` while a push is in flight.

## 3. Replication mode (`since replicate`)

The Since binary as a host of its own core: a child Since, serving its own devices from its own Postgres database, replicates its scopes with a parent Since over HTTP. The parent sees the child as one more client with one token; nothing on the parent changes except the replication claim and its `403` (3.7, 3.9).

### 3.1 Running it

`since replicate` runs the core in a loop against the configured parent: a cycle, then a check every 5 seconds while caught up, and at once after any cycle that pushed or pulled. It runs alongside `serve` (same process when both are configured, or its own process); only the instance holding the writer lease replicates, so a multi-node child never runs two cycles at once. Holding the lease when a cycle starts is not enough: every `Apply` and `Settle` transaction begins with the same fenced update of the lease row that every feed write makes (`UPDATE ... WHERE owner = me`), so a replicator that lost the lease while a cycle ran cannot commit, and its cycle ends with an error.

### 3.2 Pending, decided from the live row

The feed records a write in `since_changes` only after the write commits, and only when the feed has reached it. So `since_changes` can never say whether a row is pending *now*: a child device's push or a back-office write the feed has not caught yet is invisible there, and an apply that trusted it would overwrite that write with the parent's row (and the write's later entry would then match the parent's version and pass for an echo). Pending is therefore decided from the live row, inside the transaction that acts on it.

**The rule.** For a row r, inside the `Apply` or `Settle` transaction: read the live child row with `SELECT ... FOR UPDATE`, hash its synced columns with the canonical encoder, and compare with `parent_version(r)` from `since.replicate_rows`.

| Live row | `replicate_rows` | r is |
| --- | --- | --- |
| missing | any | not pending (nothing to protect) |
| present | no row | pending: created at the child, never acknowledged by the parent |
| present, hash equals `parent_version` | present | not pending: an echo, or untouched since the parent sent it |
| present, hash differs | present | pending: changed at the child since the parent's version |

One consequence: on a child's first sync, rows the child database already held (loaded before replication began) have no `replicate_rows` row, so they count as pending, are skipped by the apply and pushed, and each is decided by the parent's strategy; identical rows come back `applied` with nothing written and are recorded. The lock keeps a concurrent device push or back-office write out until the transaction commits; such a write then lands after the apply, and is a local change by the rule above.

### 3.3 Apply: the child connector's push write path

`Apply` kind `commit` writes rows through the child connector's push write path (the code that writes pushed rows today: conversion from wire form, only differing columns written, parents before children, one transaction) with two differences: no strategy (the parent's row is the truth for a row that is not pending) and no token scope check (the parent already scoped it). Rule 1 of 2.2 holds, with "pending" decided by 3.2 for each row the batch touches (the locks are taken in key order per table, as push takes them, so concurrent pushes cannot deadlock with it). In the same transaction:

- the fenced lease update of 3.1, first;
- the cursor is stored in the child's `~since` bookkeeping, as a `since_changes` row with `source_table = '~since'`, `doc_id = 'replicate'`, and `data` holding `{"cursor": ..., "resyncing": bool, "parent": <parent URL>, "pendingFrom": <position>, "generation": <child generation>}`;
- the parent version of each upserted row is recorded in a new bookkeeping table, `since.replicate_rows (source_table, doc_id, parent_version, marked)`, and removed for each delete;
- staging is a table `since.replicate_staging (seq, change jsonb)` in the child's `since` schema, emptied at each commit;
- pending children of deleted parents go to `since.replicate_rejected` with reason `parent-deleted` and are deleted (2.2, rule 1).

`SET CONSTRAINTS ALL DEFERRED` runs first. Postgres only defers foreign keys declared `DEFERRABLE`; a page may delete a lookup row before the rows that stopped referring to it, so `check-config` in replicate mode refuses a replicated table with a foreign key that is not `DEFERRABLE` and prints the `ALTER TABLE ... ALTER CONSTRAINT ... DEFERRABLE INITIALLY IMMEDIATE` statement, which changes nothing for the application's own transactions.

**Unique values: a known stop.** Rows apply in position order, and within one source transaction the server puts deletes before upserts, so a unique value moved from a deleted row to a new one applies. A swap of unique values between two live rows in one source transaction (A takes B's code and B takes A's) cannot be applied row by row while the unique constraint is checked at each statement, and no order fixes it. This release does not try: the commit fails with SQLSTATE 23505, the cycle stops with `replicate-apply-failed` naming the constraint and the two keys, and it retries as section 10, item 4 decides. The manual fix is to make that constraint `DEFERRABLE INITIALLY IMMEDIATE` (the apply's `SET CONSTRAINTS ALL DEFERRED` then covers it), after checking the application does not use it as an `ON CONFLICT` arbiter, which a deferrable constraint cannot be; or, where that is not possible, to apply the swap at the child by hand in one transaction, after which the page writes nothing for those rows and goes through. `check-config` lists the immediate unique constraints of replicated tables as a warning, with this paragraph's advice.

The application's triggers on the child fire for replicated writes, as they do for pushes.

### 3.4 Local changes and the echo rule

The child's feed captures every write to its tables, whoever made it: its own devices' pushes, its back-office writes, and replicated writes. `Pending` uses the child's live `since_changes` entries for the replicated tables, in position order from `after`, only as candidates. For each candidate it reads the live row and applies the rule of 3.2 (here without a lock: `Settle` checks again under one); it returns the pending ones whole, with `parent_version` as `Version` (none for a row the parent has never sent). A write the feed has not captured yet is not a candidate yet; it is pushed on a later cycle, never lost, because apply never overwrites it (3.2).

**Echo suppression, stated exactly:** a row whose live hash equals the parent version recorded for it is not a local change, whatever its `since_changes` entry says. A row applied from the parent is written with the parent's values, so its hash equals the parent's version and its re-captured entry is never pushed.

Why suppression and not only a no-op push: for a `latest` or `create-only` table, an echo pushed back would be harmless (nothing written, or `conflict`). For a `client` table it is not: an echo of an older parent row, pushed after the parent changed again, would overwrite the newer row. So echoes must never be sent.

**What it needs from the hash:** the version must be computed from the canonical form of each value defined by the [version encoding](spec-version.md) (the value as the wire carries it), never from the stored form (bytes on disk, a collation-dependent text form, a type's output under local settings). Then two databases holding the same values give the same version. It also needs the same synced columns on both sides with the same types (a `numeric(10,2)` against a `numeric` gives different values for the same input): "same schema" is a requirement of this release, not something the hash can bridge. The child checks it on every apply: a row whose live hash right after the write differs from the parent's version increments `since_replicate_version_mismatch_total` and logs once per table (section 6); such a row would otherwise look pending forever and be pushed every cycle (a no-op at the parent, so it converges, but at a cost).

**Known limit (A, B, A).** The rule compares values, not history. A child user who edits a row and then reverts it to exactly the parent's last values before it is pushed has made no local change as far as replication can tell; that is harmless. The gap: if the parent has meanwhile moved the row on, the child receives the parent's newer row and applies it, because the reverted row is not pending; the child user's revert is not sent and does not get the strategy's decision. The same holds when a child write sets a row to the parent's last values for any other reason. It is documented, not fixed in this release.

**The low-water position.** `pendingFrom`, in the `replicate` bookkeeping row, is the position below which no candidate can be pending, so `Pending` does not rescan the whole table each cycle. Replication's `Pending` returns as `Next` the position of the last candidate it examined, pending or not. `pendingFrom` advances only in the `Settle` transaction, to that `next`, once every row of the page is decided; the empty last page of a push step is settled too (2.3), which moves it past candidates that were all echoes. A row edited again in flight gets a new entry above it once the feed captures the edit, so nothing below is lost. Across a resync from the parent it is kept: it counts the child's own positions, which a parent 409 does not touch. It goes back to 0 when the child's own `since_changes` starts a new generation (a restore or a rebuild of the child, detected by comparing the stored `generation`), which costs one full scan of candidates, each filtered by the live-row check.

### 3.5 Settle in the child

`Settle` runs in one transaction that starts with the fenced lease update. In replication `Rev` is not a position: it is the hash of the values sent. For each outcome the live row is read `FOR UPDATE` and hashed; equal to `Rev` means "not edited in flight", different means "edited in flight", and the table of 2.4 applies:

- `applied` and `conflict`: `Version` is recorded as the row's parent version; the returned row (`row` or `current`) is written through the apply path when not edited in flight, which also takes in a value the parent's database filled in or rounded, so the next live hash matches.
- `gone`: the child row is deleted (a hard delete in the child, which its own devices then receive as a delete), and its `replicate_rows` row removed.
- `rejected`: the sent values go to `since.replicate_rejected (source_table, doc_id, rev, values, reason, detail, at)`, unique on `(source_table, doc_id, rev)`, written with `ON CONFLICT DO NOTHING`, so a second delivery of the same result adds nothing; they are logged and reported by email like a push problem. The child's row is restored to the parent's values (section 10, item 5).

### 3.6 Scopes

The child replicates exactly what the replicating token's scope claims cover, with the parent's matching rule (AND across dimensions, one value per dimension): a site child holds a token with `"scope": ["tenant:42", "site:7"]` and receives that site's rows, the tenant's rows and the unscoped tables. Its pushes are checked against the same token. Rows the child holds outside that scope come back `rejected` with reason `scope`.

**Open:** a full copy (a disaster-recovery child, or a regional hub holding every site) would need a token that matches every value of a dimension, a wildcard claim such as `site:*`. The requirements forbid more than one value per dimension and do not mention a wildcard. Section 10, item 1: not in this release.

### 3.7 Topology

- Hub and spoke only. A child pulls from and pushes to one parent. Child to child goes through the parent.
- A child serves its own devices from its own database while it replicates; its devices see the child's rows, which include the parent's rows in the child's scope.
- No tiers, enforced by the token, not by anything the child says about itself. The parent's configuration names a replication claim (`auth.replicaClaim`, for example `"since_replica": true`), and the issuer puts it only in tokens minted for child databases. A parent that itself has a `replicate` section refuses every request whose token carries the claim with `403`, `detail` `replication-tier`, on check, pull and push alike. The core tells it from the pull-mode `403` on push by that `detail` (1.4).
- A child also sends `Since-Replica: <child identity>` on every request. It is a label only, self-declared and never trusted: it names the child in the parent's logs, operator reports and metrics (a `replica` label next to the device id).
- Same schema, Postgres to Postgres, over HTTP, in this release. Cross-database replication (Postgres to MongoDB and back, with a table-to-collection mapping and a canonical JSON form for type conversion) and a direct store-to-store transport for two databases on one network are later work and out of this design.

### 3.8 Keys and retention

- **Keys** of every replicated table must be strings or UUIDs on both sides. `check-config` in replicate mode refuses any other key type, and refuses a table listed in `replicate.tables` that the child's configuration does not sync.
- **Retention at a parent with child databases.** A child offline longer than the parent's retention answers 409 `purged` and resyncs its whole scope: a full download of everything a site holds, over the WAN that was just down. Sizing rule: the parent's `retention` must be at least the longest outage a child is expected to survive without a full resync, plus the time to notice and fix it. For a site that can be cut off for a month, that is 90 days at the least, the default. The cost is the parent's deleted entries kept that long (delete rate times retention, a few hundred bytes each). Retention at the child is set independently, for the child's own devices.
- **What a child resync costs its devices:** nothing for unchanged rows. The resync pulls every row again, but the apply path writes only differing columns, so unchanged rows make no child feed entry and the child's devices see only the rows that really changed or were swept (as deletes).

### 3.9 Wire changes

One: the `403` with `detail` `replication-tier` of 3.7, answered only to tokens with the configured replication claim. No new response headers; the child computes its lag itself (section 6) and never parses a cursor.

## 4. The mobile SDKs as ports

### 4.1 Shape

- **Kotlin Multiplatform** (`sdk/kotlin`): one `commonMain` core for Android and iOS, Ktor client for HTTP, coroutines for cancellation; the `Host` is a Kotlin interface with `suspend` functions, consumed from Swift through the generated framework.
- **TypeScript** (`sdk/typescript`, for React Native and the web): the former example client (`examples/client/since-client.ts`, now removed) became this package. Its `Hooks`, staging logic, fallback and progress already match the core; it changes to keep rows in the host instead of in memory, and it is corrected where it differs from the contract today: its `sync` pulls before pushing (the contract is push then pull), its 409 handler deletes every non-pending row at once instead of push, mark, pull, sweep, and it has no retry or backoff.

Both are hooks only, with the six hooks of section 2 under each platform's names and types, and the same event kinds. The SDK owns the network and nothing else: no database, no adapter, no schema.

### 4.2 The SQLite host, the default

Owner decision 2026-11-27: the SDK ships a SQLite host and it is the default. With it on, the developer opens the database file, constructs the client with the server URL and a token function, and reads and writes their tables with plain SQL. Everything else is the SDK's: saving pulled rows, capturing local writes, pushing, conflicts, resync, retries and scheduling. The hooks of section 2 remain as the escape hatch for apps that store elsewhere.

What the host does, and does not do:
- One table per synced source table, in the app's own SQLite file, named as on the server, the row key as primary key, one column per key in the rows received (SQLite is loosely typed; nested values are stored as JSON text). The host creates the tables, adds a column when a new key appears, and never drops or renames anything. App-only columns live in the app's own tables, joined by key.
- Triggers on those tables write into `since_changes_local` (table, key, kind, rev), which answers `Pending`; rows applied from a pull are written with the triggers suppressed, so an echo never becomes a push. `Settle` clears the entries it confirms and records conflicts and rejections in `since_rejected`.
- Cursor, staging, the resync flag and the change log sit in `since_` prefixed tables in the same file, so one file holds everything and a backup is consistent. Apply writes a page and the cursor in one transaction, as the device contract requires.
- No classes, no object mapping, no query API: the SDK mirrors the shape it receives and interprets nothing. Compile-time typing of row shapes (a generic on the client) is offered for TypeScript and Kotlin with no runtime behaviour.
- One shared connection. The app may pass its own open SQLite handle (the one its ORM or query builder uses) and the SDK creates its tables and triggers on it; or the SDK opens the file through the platform driver and exposes the raw handle as `db` for the app's own tools. The triggers capture every write whichever tool made it. The app's migrations must not change the SDK-owned tables' columns; adding indexes on them is fine.
- One small driver interface per platform: expo-sqlite and op-sqlite on React Native, better-sqlite3 on Node, the platform SQLite on Android and iOS.

Limits stated up front: the app must not alter the SDK-owned tables' schema; an adopted table's app-only columns are never pushed (only the columns the server knows travel); keys are stored as canonical text, so the app's SQL matches on text; large first syncs write through the same apply transaction as the hooks path and share its staging limit.

Implementation rules from the review of this section: synced columns carry no type affinity and `since_columns` keeps each column's wire type so values round-trip exactly; the trigger-suppression flag is a row in `since_state` set inside the apply and settle transactions; resync marks live in `since_marks`; relations and table order come from `PRAGMA foreign_key_list`; adopt mode refuses case-insensitive collations on keys, STRICT tables, NOT NULL or CHECK on columns the server may omit, AUTOINCREMENT or app-assigned integer keys, app triggers on the same rows, and views; triggers are checked and recreated at start and each cycle because copy-and-rename migrations drop them; upserts use ON CONFLICT DO UPDATE; a column added after a row was stored is tracked in `since_missing` so a push never sends NULL for it; a `tables-changed` event names the tables a pull wrote.

### 4.3 Exact values in the ports

Kotlin keeps each value as a `JsonElement` and reads numbers through `JsonPrimitive.content`; TypeScript keeps the example's `parseExact` (number source text when a double would round). The host receives values in that form and must store unedited values as they arrived.

### 4.4 Network policy

Corrected 2026-11-26 by the maintainer: the SDK owns the network, and the developer's job is to answer "here is data to save" and "here is data to send". The first draft of this section left "when to sync" to the app; that contradicted the brief and is withdrawn.

Each SDK has two layers. The core is the port of the Go client core: timer-free and network-blind, driven by `sync()`, so the conformance fixtures replay it exactly. The scheduler wraps it and is on by default.

| The scheduler does, by default | The app may change |
| --- | --- |
| Syncs on construction, on connectivity regained, on return to foreground, after local edits (debounced 2 s), and every `intervalSeconds` (default 10) while online and in the foreground; each interval tick is a `check` request first and a `pull` only when the check reports changes, so the poll costs one tiny request | `intervalSeconds`; `autoSync: false` to drive `sync()` by hand |
| Watches connectivity through one small interface with a platform implementation: NetInfo on React Native, the `online` event in browsers, ConnectivityManager on Android, NWPathMonitor on iOS | Supply its own watcher |
| Does not sync on a metered network unless `syncOnMetered: true`; does not start a cycle below the platform's low-battery threshold unless `syncOnLowBattery: true` | Both options |
| Runs one cycle at a time; a trigger during a cycle queues one more (1.8); backoff from the core is respected, so a reconnect does not bypass a `Retry-After` | Nothing |
| Background: registers nothing itself; exposes `syncOnce()` for the app's WorkManager or BGTaskScheduler task, with the task's deadline as the cancellation | Whether to schedule background work at all |

Owner decision 2026-11-26: polling, not a server hint channel. The push side is immediate (debounced); the pull side polls with `check`. A server-sent hint stays a later roadmap item and would only shorten the interval, not replace the poll.

The core still decides push before pull, resume, staging and fallback, retries, compression, headers and token refresh (sections 1 and 2); the app still supplies the token, the hooks and the event listener (2.6). Service discovery (finding a server on the local network) is out: the server URL is given at construction.

### 4.5 Conformance suite

Three implementations stay one behaviour only if they are tested against the same script. The Go core's tests record every exchange with the fake server (section 7) as fixtures under `testdata/conformance/`, one JSON file per case:

- the host's starting state (stored cursor, resync flag, pending rows);
- each HTTP request the core made (method, path, query, the headers that matter, body) and the response the fake server gave (status, headers, body), in order, including delays asked for by `Retry-After` (the runner uses a fake clock);
- the expected trace of hook calls with their arguments, and the events, in order.

Each port has a small runner that serves the recorded responses, fails on any request that differs from the recording, and compares its hook trace with the expected one. Matching rules, the same in every runner:

- **Bodies are compared decompressed.** A port may compress with gzip where Go used zstd; the runner decodes by `Content-Encoding` before comparing, and checks only that a body over the threshold was compressed with an allowed coding.
- **JSON is compared by structure,** not by bytes: object key order and whitespace are ignored, arrays keep their order, and numbers are compared by their literal text, so `1.50` never matches `1.5` and a large integer must come back digit for digit.
- **Headers:** only `Authorization`, `Since-Protocol`, `Since-Device`, `Since-Replica`, `Accept-Encoding` (as a set of codings) and `Content-Encoding` are compared.
- **Time and chance are injected.** Every port's core takes a clock and a random source as constructor arguments (defaulting to the platform's); the fixture records the random values the Go core drew for jitter and the start-up delay, and the runner feeds the same values, so waits match exactly on the fake clock.

 Cases cover at least: first sync with `totalPages`; incremental pull; groups spanning pages; `openGroup: true` with `more: false`; waiting pages with and without `Retry-After`; fallback at a small `stagingLimit`; each push status, with and without an edit in flight; `503` for each `detail`; a dropped connection on push and on pull; `401` then refresh; each 409 reason; an interrupted resync resumed; a pulled parent delete with a pending child (`dropped`); a rejected result settled twice; backoff carried across cycles; `403 replication-tier` and the pull-mode `403`; a `413 too-large` split; cancellation mid-pass; large numbers and every wire type of the client guide's table passing through untouched.

The fixtures are generated, never written by hand, and regenerated only from the Go core; a port changes only to pass them.

## 5. Config

A `replicate` section for the binary, and nothing else in this release:

```json
"replicate": {
  "parent": "https://sync.example.com",
  "tokenFile": "/run/secrets/since-parent-token",
  "tables": ["work_orders", "work_order_lines", "employees"]
}
```

| Key | Meaning |
| --- | --- |
| `parent` | The parent Since's base URL; `https` required unless the host is a loopback address |
| `tokenFile` | A file holding the bearer token, re-read when it changes and after a `401`. Whatever renews the customer's tokens writes it. Since never issues tokens |
| `tables` | The tables to replicate; each must be synced by this child's own configuration, with a string or UUID key, and its foreign keys among replicated tables `DEFERRABLE` (3.3, 3.8) |

Everything else is fixed in this release: the 5 second check interval, `limit` 500, `stagingLimit` 5,000,000, the backoff of 1.4. `check-config` validates the section and the child's catalog; it cannot see the parent's catalog, so schema equality is caught at run time by the mismatch counter (3.4).

Nothing new for mobile: the SDKs take their settings (`baseUrl`, device id, `stagingLimit`, `limit`) as constructor arguments.

## 6. Observability for replication mode

Log lines, structured as the rest of Since, one per event, never with row data:

| `event` | Level | When |
| --- | --- | --- |
| `replicate-cycle` | DEBUG | Each cycle: pushed, applied, pages, duration |
| `replicate-caught-up` | INFO | First caught-up commit after starting or after falling behind |
| `replicate-resync` | WARN | A 409, with its reason; again when the sweep completes, with the rows swept |
| `replicate-rejected` | WARN | A rejected row: table, key, reason (the values go to `since.replicate_rejected`, not the log) |
| `replicate-offline` | WARN | The retry budget spent; once per episode |
| `replicate-auth` | ERROR | `401` after a refresh |
| `replicate-version-mismatch` | ERROR | Once per table: an applied row's live hash differs from the parent's version (schemas differ) |
| `replicate-apply-failed` | ERROR | `Apply` returned an error, with the database's message (for a unique collision, the constraint and both keys, 3.3) |
| `replicate-tier-refused` | ERROR | The parent answered `403 replication-tier` (3.7) |
| `replicate-lease-lost` | WARN | A fenced `Apply` or `Settle` found the lease taken (3.1) |
| `replicate-staging-overflow` | WARN | A pass outgrew `stagingLimit` |

Prometheus metrics on `/metrics`. Lag in parent positions is not reported: only the parent knows its head, and a header for it would ignore scope (it counts other sites' changes too) and add a wire change. Lag in seconds and the entries of the pass under way need nothing from the parent.

| Metric | Type | Meaning |
| --- | --- | --- |
| `since_replicate_lag_seconds` | gauge | 0 when the last check said nothing is waiting or the last commit was caught up; otherwise now minus the time of the last caught-up commit. Computed by the child alone |
| `since_replicate_pass_entries` | gauge | Changes received in the pass under way and not yet committed (staged): the lag in entries as far as the child can see it, 0 when caught up |
| `since_replicate_last_success_timestamp_seconds` | gauge | End of the last cycle that completed |
| `since_replicate_resyncs_total{reason}` | counter | 409s by reason |
| `since_replicate_push_results_total{status}` | counter | Push outcomes |
| `since_replicate_pages_total` | counter | Pages pulled |
| `since_replicate_staging_overflows_total` | counter | Passes that fell back |
| `since_replicate_version_mismatch_total{table}` | counter | Section 3.4 |
| `since_replicate_retries_total{cause}` | counter | `busy`, `locked`, `contended`, `unavailable`, `5xx`, `timeout`, `network` |

The existing SMTP notices gain immediate mails for a resync, a version mismatch, an apply failure, a tier refusal, and no completed cycle for 15 minutes; the periodic report gains the lag and the counters above.

## 7. Tests

**Unit tests of the core against a fake server** (`internal/client`, no database): an in-process HTTP server scripted per test, a recording in-memory host that checks the four rules (a commit's cursor stored with its rows, no pending row overwritten, no echo marked pending, sweep never deleting a pending row) and the pending-child rule, a fake clock and a seeded random source. Every case of the conformance list (4.5) is one of these tests, and recording them is what produces the fixtures. Plus property tests: random page sequences with random `openGroup`, `more` and waiting pages, killed at random points, never leave the host with a stored cursor ahead of its rows, and always end with the same rows as an uninterrupted run.

**Conformance suite:** each port runs every fixture in its own CI job; the Go core runs them too, as a check that the recordings still match the core.

**Replication end to end** (Postgres in CI, as the existing end-to-end tests):

1. A parent Since on Postgres A, a child Since on Postgres B with a `replicate` section, devices (the Go core with an in-memory host) on both.
2. A device at the centre and a device at the child edit different rows and the same row; both converge to the parent's decisions, and each device sees the rows it would see at the centre.
3. The WAN is dropped (a proxy between child and parent stops forwarding, then resets connections) while both sides keep taking writes; restored, the child catches up with no manual step, and no echo is ever pushed (asserted on the parent's push log: no push of a row the parent sent).
4. A `client` strategy table: the parent changes a row twice while the child is cut off after applying the first change; the second change is not overwritten by an echo.
5. The parent's database is restored to an earlier point: the child gets 409 `restored`, resyncs, and its devices see only the rows that differ.
6. The child stays offline past a short parent retention: it gets 409 `purged`, resyncs, and pending child edits survive and reach the parent.
7. A child killed in the middle of a commit, a stage and a settle resumes correctly.
8. Feed lag: with the child's feed paused, a child device pushes an edit and a back-office write changes another row; the parent then changes both rows. Apply skips both (live-row check), the feed resumes, both reach the parent and are decided by the strategy; neither is overwritten nor taken for an echo.
9. A parent deletes a row whose child row has a pending child-side child: the pending child lands in `since.replicate_rejected` with `parent-deleted` and the page commits.
10. A unique-value swap in one parent transaction stops the apply with `replicate-apply-failed` naming the constraint; after the constraint is made `DEFERRABLE` the next cycle applies it.
11. Two child instances: the lease moves during a cycle and the old holder's `Apply` and `Settle` fail on the fence; nothing is written twice.
12. A child talking to a parent that replicates gets `403 replication-tier` and stops; a token without the replication claim is not refused.
13. `check-config` refuses a non-`DEFERRABLE` foreign key, a non-string key, and a table not synced by the child, and warns about immediate unique constraints.

## 8. Work packages

| # | Package | Files | Needs | Correctness-sensitive |
| --- | --- | --- | --- | --- |
| 1 | Core types and hooks, HTTP transport (headers, compression, exact values, timeouts) | `internal/client/host.go`, `transport.go` | none | no |
| 2 | Cycle: push then pull, cursor handling, staging, groups, fallback, waiting pages, progress, single flight, cancellation, `dropped` rows | `internal/client/cycle.go`, `pull.go`, `push.go` | 1 | **yes**: cursor and groups |
| 3 | Retries, backoff carried across cycles, injected clock and random source, token refresh, 403 handling, 409 resync flow | `internal/client/retry.go`, `resync.go` | 2 | **yes**: resync order and sweep |
| 4 | Fake server, recording host, unit and property tests, fixture recorder | `internal/client/clienttest/`, `testdata/conformance/` | 2, 3 | yes (it is the oracle) |
| 5 | Replicate apply path and bookkeeping: fenced lease update, live-row pending check under `FOR UPDATE`, `~since` replicate row, `replicate_rows`, `replicate_staging`, `replicate_rejected`, pending-child rule, setup SQL | `internal/replicate/apply.go`, `internal/postgres` write path, `since setup` output | 1 | **yes**: replicate apply transaction |
| 6 | Replicate `Pending` and `Settle`: candidate reader, echo rule, hash `Rev`, `pendingFrom` and its reset on a new child generation, version mismatch counter | `internal/replicate/pending.go`, `settle.go` | 5 | **yes**: echo rule, `pendingFrom` |
| 7 | `since replicate` command, lease, config section, check-config rules, `Since-Replica` label, `auth.replicaClaim` and the `403 replication-tier` at the parent | `cmd/since/replicate.go`, `internal/config`, `internal/checkconfig`, `internal/server` | 3, 6 | no |
| 8 | Replication observability and mails | `internal/replicate/metrics.go`, `internal/notify` | 7 | no |
| 9 | Replication end-to-end tests | `e2e/replicate_test.go` | 7 | no |
| 10 | TypeScript port from the example client, its conformance runner, docs | `sdk/typescript/`, `examples/client/` | 4 | no (the fixtures carry it) |
| 11 | Kotlin Multiplatform port, its conformance runner, Swift sample | `sdk/kotlin/` | 4 | no (the fixtures carry it) |
| 12 | Docs: client guide rewritten around the SDKs, the pending-child rule added to spec-device and the client guide, replication operator page, retention sizing, the unique-swap fix | `docs/` | 7, 10 | no |

## 9. Decisions taken in this document

1. Local changes are asked for by the core (`Pending`), because the host's database is the only durable outbox and the core decides when to push.
2. Staging lives in the host's storage, through `Apply`, because a five-million-entry pass cannot live in a phone's memory and the core has no storage.
3. Marking, unmarking and the sweep are host work inside `Apply`, driven by the core, with the resync flag stored by the host, so an interrupted resync resumes after a restart.
4. A retry inside a pass keeps staging; only an interrupted pass discards it, because one failed request is not an interrupted loop and discarding on every blip would make long passes on poor links restart forever.
5. A lost push is resent byte for byte from memory, because the contract's "a retry is the same request" is the simplest thing to test across three ports.
6. Backoff: `Retry-After` as a floor, doubling with full jitter, capped at 5 minutes, a 10 minute budget per cycle, because those keep a fleet from retrying in step after an outage.
7. `Rev` carried through `Pending` and back in `Settle` decides "edited in flight", because only the host knows its own edit history.
8. A `413 too-large` is split, not failed, because the core cannot know row sizes before sending.
9. Echoes in replication are suppressed by comparing hashes, not sent as no-ops, because a no-op echo is not a no-op for a `client` table.
10. Pending in replication is decided from the live row, locked and hashed inside the `Apply` or `Settle` transaction, never from `since_changes`, because the feed records a write only after it commits and an apply trusting it would overwrite writes the feed has not caught.
11. In replication `Rev` is the hash of the values sent, checked against the live row, for the same reason.
12. Parent versions are kept in `since.replicate_rows`, because the child's `since_changes` is written only by its feed and cannot carry them.
13. A pending child of a parent a pull deletes is moved to the rejected list and deleted, because no push of it can succeed and it would fail the page's foreign key at every retry.
14. Replicated foreign keys must be `DEFERRABLE`, because Postgres defers nothing else and a page is only consistent as a whole.
15. A unique-value swap within one source transaction is a documented stop with a manual fix, not handled, because no row order applies it under immediate unique checks and making constraints deferrable is the customer's call.
16. No tiers, enforced by a replication claim in the token and a `403 replication-tier`; `Since-Replica` is only a label, because a header the child sets about itself proves nothing.
17. No lag headers; lag is measured in seconds and in pass entries at the child, because a parent position count ignores scope and would be a wire change for a number that misleads.
18. Backoff state outlives the cycle, because otherwise every app `Sync` after an outage restarts the retry clock and the fleet retries together.
19. The replicator fences every `Apply` and `Settle` with the lease, like every other write, because a lease checked only at cycle start can be lost mid-cycle.
20. The SDK core has no timer or connectivity listener, so fixtures replay exactly; the scheduler layer around it owns when to sync (4.4, corrected 2026-11-26).
21. Conformance fixtures are recorded from the Go core and never hand-written, and compared by structure with exact number text, because one source of truth is the point of the ports.

## 10. Decisions taken by the maintainer

Decided on 2026-11-23. The options considered are kept so the reasoning stays visible.

1. **Wildcard scope claim for a full copy: none in this release.** A child replicates the scopes its token names. The requirements reject broad tokens on purpose; a disaster-recovery child is revisited when it is a real request, as a `dimension:*` value accepted only from tokens with a replication claim.
2. **Replication mode is deferred.** Section 3 stays as a design on record, not a commitment: when replication is picked up, the maintainer expects it to authenticate with database credentials rather than tokens, which points at the direct store-to-store transport (the child reads the parent's change table itself) rather than the HTTP path section 3 describes; the choice between the two is open until then. Order of the work now: packages 1 to 4, then the TypeScript port, then Kotlin Multiplatform. Packages 5 to 9 are not scheduled.
3. **Kotlin Multiplatform for Android and iOS**, as the roadmap chose. The conformance suite makes a separate Swift port possible later if an iOS customer refuses the framework.
4. **When the host's apply hook fails.** Two kinds of trouble are told apart. A transport problem (timeout, 503, a dropped connection) is the core's to retry, with backoff, until it clears. An error returned by the host's apply hook is retried up to `maxApplyRetries`, a number the host sets at construction (default 3); the core then ends the cycle, keeps the cursor and staging where they are, and raises `apply-failed` with the page, the batch and the host's error. The host decides what follows (fix and sync again, or resync). No row is ever skipped. Replication mode logs the same event and counts it; `check-config` names the deterministic causes it can detect (a missing column, a unique-value swap).
5. **Rejected rows in replication mode: as the device contract**, and surfaced as events. The parent's row is restored on the child (a new row the parent refused is deleted), the refused values are kept in `since.replicate_rejected` with the reason and the parent's current values, and a `rejected` event is raised with the same. In the SDKs the host receives the same through `Settle` and the `Event` hook, which is a listener the app registers at construction; nothing is dropped and nothing is decided for the app. Webhooks (an HTTP call from the server) stay a later roadmap item and are a delivery channel for these same events, not a different mechanism.
6. **Staging resumes across restarts.** The staged cursor is stored with the staging in the same transaction and a restart continues from it. This is a device-contract change: the device spec and the pull reference are updated in package 1 before any port is written. A device that still discards staging remains correct.
7. **Token source.** In the SDKs the token hook is a constructor parameter. For replication, if it is built on the HTTP path, a file named in the config (`replicate.tokenFile`); if on the direct transport, database credentials as the connector already takes them. Decided with replication.
