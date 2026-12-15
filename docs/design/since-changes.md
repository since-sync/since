# since_changes: change tracking redesign

Status: approved design. Built in the steps of [the plan](since-changes-plan.md); the specs it depends on are [version encoding](spec-version.md), [wire protocol](spec-wire.md) and [device contract](spec-device.md).

## 1. Why

Beta testing showed that a device can be forced to download its whole scope again for reasons that have nothing to do with the device: the replication slot was invalidated (a long app transaction pinned WAL), the slot was recreated, the journal file was lost or restored, the device was offline longer than journal retention, or a first sync could not catch up under heavy writes. Every fix for these, and for the ordering bugs around them, was a patch on a patch.

The root cause: the cursor points into a journal Since keeps outside the database, built from a stream that can break; scope is worked out when a change is decoded, by looking up parents in the live database; and rows are read live at a different moment than the journal records. Any break in the stream means Since cannot prove what a device missed, so the only safe answer is a full download.

## 2. Goals

- A device downloads its scope again only on a fresh install or when Since cannot vouch for its cursor (section 7).
- Nothing on the application's write path: no triggers, no extra work inside the app's transactions.
- Nothing added to the customer's tables or documents. Since gets one table, `since_changes`, in a `since` schema, and owns everything in it.
- One design for Postgres, MongoDB and SQL Server, in that order.
- Since stays a transport: no data validation, no business rules.
- One generic core. Every tunable value is configuration with a default; there are no hard limits on offline time, transaction size, fan-out or page count. Large work is processed in batches.

How long a device stays offline is the application's business. Since guarantees that whenever a device comes back, each of its changes is decided by the table's strategy against the database as it is then, and nothing is lost or resurrected silently.

## 3. Decisions taken

| Decision | Choice |
| --- | --- |
| Where change state lives | One table, `since_changes` (a collection on MongoDB), in a `since` schema owned by Since |
| Granularity | One live row per document, updated in place |
| Who writes it | Since, from the database's change feed. No triggers |
| `version` | Hash of the document's synced columns, in today's `h:<32 hex>` form, defined by a frozen, versioned encoding spec |
| Timestamp | Its own column, the source transaction's commit time |
| Cursor | Since's position, assigned in commit order, plus the generation and scope fingerprint |
| Deleted rows | Housekeeping: kept for a configured period (default 90 days), purged in batches |
| Conflicts | Decided by the table's strategy against the live row; offline duration does not matter |
| Reconnect | Push pending changes first, then pull. A pull never overwrites a row with an unsent edit |
| `version` on push | Proof the row existed; never compared |
| Unvouched cursors | 409 with a reason; the device pushes, re-downloads, then sweeps rows it did not receive |
| `scopeFk` | One hop, as today |
| Pulls | Served from the primary |
| Local journal | Each Since instance keeps a local copy of `since_changes`, for checks and page selection. Derived only; never a source of truth |

## 4. Shape

Postgres:

```sql
CREATE SCHEMA since;

CREATE TABLE since.since_changes (
  source_table text      NOT NULL,   -- '~since' for Since's own bookkeeping rows
  doc_id     text        NOT NULL,   -- canonical key text; its sort order is never relied on
  scope      text        NOT NULL,   -- canonical scope key; '*' for scopes:false tables; '' when in no scope
  version    text,                   -- h:<32 hex>; NULL when unknown (see 5)
  edits      integer,                -- how many times it changed; server-internal
  position   bigint,                 -- the cursor
  txn        bigint,                 -- position of the first change of the same source transaction
  changed_at timestamptz,            -- source commit time
  parent     text,                   -- scopeFk parent key, for children
  deleted    boolean     NOT NULL DEFAULT false,
  data       jsonb,                  -- bookkeeping values on '~since' rows
  PRIMARY KEY (source_table, doc_id, scope)
);
CREATE UNIQUE INDEX ON since.since_changes (source_table, doc_id) WHERE NOT deleted;
CREATE INDEX ON since.since_changes (scope, position);
CREATE INDEX ON since.since_changes (position);   -- tailing by the local journals
CREATE INDEX ON since.since_changes (source_table, parent) WHERE parent IS NOT NULL;
```

**One live row per document**, enforced by the partial unique index. When a document leaves a scope, its row for the old scope stays as `deleted` with a new `position`, and a live row is written under the new scope. That deleted row tells the old scope's devices to drop it; it is purged after the retention period like any deleted row.

**Bookkeeping rows** (`source_table = '~since'`): feed position, position counter, `applied_through`, purge horizon, generation ranges, writer lease, configuration hash, and the end position of the first setup scan. They share the table so each feed write updates changes and feed position in one transaction.

**Scope keys.** One canonical key per scope: the scope columns a table declares, sorted, with their values (`site_id:7,tenant_id:42`). A device reads every key its token can satisfy: a `tenant:42, site:7` token reads `site_id:7,tenant_id:42`, `tenant_id:42` and `*`.

MongoDB uses one `since_changes` collection with the same fields and indexes. SQL Server uses the same table.

**Write cost, stated plainly.** Every synced app write becomes a second write on `since_changes`, made later by Since, outside the app's transaction. `position` is indexed, so these updates are never HOT: expect a heap write plus index writes per change. The real WAL cost per write is measured and published. Autovacuum is set per table by the setup Since prints.

## 5. Feeding it

Since reads the change feed and applies each source transaction in commit order.

**One writer.** One instance feeds, holding the lease row: `UPDATE ... WHERE owner = me` inside every feed write transaction, so a stale writer is fenced. Every instance serves pulls and pushes. Taking the lease starts a new generation (section 7).

**Batches, visible at the end.** A source transaction is applied in batches of a configured size (default 5,000 rows, each batch a short transaction). `applied_through` moves only after its last batch, so pulls never see part of a transaction. The feed position is confirmed to Postgres only after that commit.

**Commit visibility.** Logical decoding can deliver a commit before other sessions can see it (synchronous replication). Before moving `applied_through`, Since waits until the source transaction is visible: `pg_visible_in_snapshot(xid, pg_current_snapshot())`. On MongoDB, pulls read at or after the cluster time of the `since_changes` write.

**Order inside a source transaction.** Since assigns positions in an order that keeps any prefix applicable under foreign keys:
1. Deletes and rows leaving a scope, children before parents.
2. Upserts, parents before children; within a self-referencing table, by depth in the hierarchy.

**For each changed row:**
- `version` from the synced columns, with the one canonical encoder shared by feed, pull, push and rebuild. If the feed omits an unchanged large value (Postgres TOAST), `version` is stored as NULL (unknown); pull always sends the live version, so this only costs a possible no-op entry.
- Scope from the row's own columns, or for a `scopeFk` child, from its parent's live row in `since_changes` after this transaction's parents are applied. A child whose parent is missing or deleted gets scope `''`.
- Nothing changed (version, scope, parent): no write.
- Scope changed: the old-scope row becomes `deleted` at the new position; the live row is written under the new scope (replacing a deleted row there if the document came back).
- A parent inserted, undeleted, deleted or moved: its children in `since_changes` are rescoped in the same pass (new scope, or `''` for a deleted parent).
- A primary-key change: delete of the old key plus insert of the new one.
- A delete: the live row becomes `deleted`, keeping its scope. Only the key is needed, so `REPLICA IDENTITY FULL` is no longer required.

**Other events.** TRUNCATE marks every row of that table deleted, in batches. A MongoDB drop, rename or invalidate triggers a rebuild of that collection. Since's own table is never in the feed: the publication lists synced tables explicitly.

**Config changes.** A bookkeeping row stores a hash of the synced-column and scope configuration. A change triggers a rebuild at startup; check-config first reports how many rows it will re-send.

## 6. Rebuild: first setup, feed lost, config changed

1. Create the new feed position first (the slot, without an exported snapshot; on MongoDB, record the cluster time T0).
2. Scan each synced table in short READ COMMITTED batches by key. Compare each row with its `since_changes` entry by key lookup (never by merge order) and write only differences, with new positions.
3. Finally, mark rows missing from the source as deleted, children before parents.
4. Resume the feed from step 1's position; the overlap is harmless because unchanged rows write nothing.

No Since transaction stays open longer than a configured limit (default 30 seconds). Devices keep their cursors and see only rows that changed.

## 7. Cursors Since cannot vouch for

The cursor carries the generation, the position and the scope fingerprint. Every lease acquisition starts a new generation and records the position it starts at; bookkeeping keeps each generation's range. A cursor is valid only when its generation is known and its position lies inside that generation's recorded range or later ones.

A cursor Since cannot vouch for answers 409 with a reason in `detail`:

| Reason | When |
| --- | --- |
| `purged` | Its position is below the purge horizon, or its generation row was purged: the generation is unknown, but the position lies below the purge horizon and below the start of the oldest generation still recorded |
| `restored` | Its position lies beyond its generation's recorded range, or its generation is unknown and the purge does not explain it (the database was restored to an earlier point, including from a disk snapshot) |
| `scope` | The token's scope changed |
| `malformed` | The cursor cannot be read |

A failover that loses nothing keeps the generations and answers no 409.

## 8. Pull

The cursor is (generation, position, scope fingerprint), with a tiebreak on (scope, doc_id) so rows sharing a position are never split across pages.

1. In one REPEATABLE READ read on the primary: for each scope key the device holds, select rows with position after the cursor and up to `applied_through`, in position order, limited; merge them by position.
2. A pull from position 0 skips deleted rows. `bootstrap: true` is reported until the cursor passes the first setup scan's end.
3. Fetch the live rows by key in the same read. Send each as it stands, with its live `version` and its live scope worked out from the live parent. Skip a row only when it is gone or its live scope no longer matches the entry (the change is on its way).
4. Closure: include any row the page's rows reference (through `scopeFk` or declared foreign keys) whose entry lies beyond the page and is in the device's scope. If a referenced row is in flight (its entry and live row disagree, or it has no entry yet), end the page before the dependent row. A reference to a row permanently outside the device's scope does not stop the page; check-config reports such references.
5. Rows go out in position order. One operation per document per page; a deleted row for one scope is dropped when the device still holds the document live under another of its keys.
6. A page that must wait returns no rows, the same cursor, `more: true` and `Retry-After`.

## 8a. Local journal

Each Since instance keeps a local journal (SQLite, path configurable, on by default): a copy of `since_changes` rows up to `applied_through`, in position order.

- **Database first, always.** The feed writes `since_changes`; the local journal only ever copies committed rows. The feeder never consults its local journal while applying a transaction: scope, parents and deleted entries come from `since_changes`. A cursor never points at a position that is not durable in `since_changes`.
- **Filled only by reading `since_changes`.** After each `applied_through` move, the instance copies the new positions. It never takes writes from anywhere else, so it cannot diverge.
- **Serves** `check` (is anything new for this scope?) and step 1 of pull (which documents, in which order). Live rows are still read from the database.
- **Never the authority.** A cursor ahead of the local copy is served from `since_changes` directly, or waits; the local journal never causes a 409. A gap, a corrupt file or a lost file means it is rebuilt from `since_changes` by position while pulls read `since_changes` directly.
- **Generations and purges** are copied with it, so its answers match `since_changes` exactly.
- Turning it off only costs speed.
- Later refinement: the feeding instance may copy each committed batch into its own journal straight from memory, after the commit, saving one read. Same rows, same order.

## 9. Device contract

- Store `version` per row; send it with every pushed row that has one.
- Push pending changes, then pull. A pulled upsert or delete never replaces a row with a pending edit; the next push decides it.
- Apply each page in one transaction with foreign keys deferred. Applying a delete also removes that row's local dependents.
- Honour `Retry-After` on an empty page.
- On 409: push pending changes, mark every synced row, download from 0, unmark each row received, and delete what is still marked once the download completes. Local data stays usable throughout.

## 10. Push

Whole rows, strategies `latest`, `client`, `create-only`, results with the stored row, as today, plus `version`:

| Row in the database | Deleted entry in `since_changes` | Pushed `version` | Result |
| --- | --- | --- | --- |
| exists | any | any | the table's strategy decides, against the live row, inside the push transaction |
| missing | yes | any | `gone` |
| missing | no (purged or never) | present | `gone`: it existed |
| missing | no | absent | inserted |

- The scope check reads the parent's live row with `FOR SHARE` inside the push transaction.
- `version` is proof of existence only; it is never compared.
- The result carries the stored row's `version`.

## 11. Housekeeping

Purge deleted rows older than retention in batches by position, each batch a short transaction, recording the horizon. The local journals apply the same purge when they copy the new horizon.

## 12. What goes away

The SQLite journal and its epochs and deleted-key memory; decode-time scope stamping, live parent lookups, the feed's scope cache, orphan tracking and live child revocation; the bootstrap snapshot, catch-up and feed wait; the newest-entry hold-back; epoch rotation on slot loss; `REPLICA IDENTITY FULL`.

## 13. What stays

The push contract and strategies, scope configuration, check-config (extended), the HTTP API shape, compression and auth.

## 14. Open

1. Minimum Postgres version: 14; 17 recommended (its failover slots spare a rebuild after a failover).
2. SQL Server, when we get there: CDC rather than Change Tracking, which writes inside the app's transaction.
