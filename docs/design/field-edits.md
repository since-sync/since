# Field-level edits: design and decision

Status: decided in the review on 2026-12-15. Nothing is built. Recommended for after the beta, opt-in per table; the maintainer decides whether to build it at all (see "For the maintainer").

## In short

**The problem.** A device pushes each row whole. On a `latest` table the later timestamp wins the whole row. So when two people edit different fields of the same row offline, the one whose edit is older loses everything they changed, even fields nobody else touched. The device is told (`conflict`, with the database's row), but the edit is not written.

**Is a fix cheap?** No. The server half is small: the server already compares values exactly (that is how a retried push writes nothing) and already writes only the columns that differ. About two weeks. The expensive half is everywhere else: the device must remember what it last received from the server, work out what the user changed, and put the row right when the user edits it again while a push is in flight; and on three databases we must prove that "this field still holds what the device saw" is an exact test. In all, about **10 engineer-weeks**, most of it on the device and in tests.

**What we recommend.** Design A2 below, called "field edits": the device sends the row as today plus, for each field the user changed, the value it had before the edit. A change whose fields nobody else touched is written, field by field, whatever its timestamp. A change that meets another edit on the same field is decided whole by the table's rule, as today. One user's edit is never split. It is a per-table setting, `conflictResolution.edits`, `"rows"` (today, the default) or `"fields"`, and a table left on `"rows"` behaves byte for byte as today.

**When.** Not in the beta. Right after it, as protocol 4. During the beta, the pattern in design C (fields that people edit independently live in rows of their own) is the documented answer, as it is today.

**A piece of history.** Since had column merging (`base` and `prev`) until 2026-10-16 and removed it so that a device would keep nothing but its rows. Two things have changed since: the client core now exists, so the bookkeeping is written once and replayed by every port from the same fixtures; and the SQLite host already keeps the row as it was before its first edit (to undo a refused edit). The device side is no longer starting from nothing. It is still most of the work.

## 1. The problem in one example

The example from the [push reference](../reference/api/push.md#strategies), `work_orders` on `latest`:

| When | Office (back office) | Technician (offline since Monday) | Row in the database |
| --- | --- | --- | --- |
| Tue 10:00 | | sets `status` done, writes `notes`, `updated_at` Tue 10:00 (on the tablet only) | crew A, open, no notes, Mon |
| Wed 09:00 | sets `crew` to B, `updated_at` Wed 09:00 | | crew B, open, no notes, Wed 09:00 |
| Wed 12:00 | | syncs | today: `conflict`; the database keeps crew B, open, no notes |

Nobody else touched `status` or `notes`, yet the technician's work is not written, because his row is older as a whole.

## 2. The designs considered

Words used below. For one pushed change, a field is **mine** if the device changed it. A field of mine is:

- **done** when the database already holds the device's new value (a retry of a push that landed);
- **free** when the database still holds the value the device had before the edit: nobody else changed it;
- **contested** when the database holds something else: someone else changed it too.

### A. Per-field fallback (the brief's option a)

The device sends the fields it changed and each one's value before the edit. Free fields are written. Each contested field alone goes to the table's rule.

Correct for single fields, wrong for edits that belong together. It splits one user's edit:

| Step | Device A | Device B (offline) | Database |
| --- | --- | --- | --- |
| 1 | | changes `price` 100 to 92 and `currency` USD to EUR at 10:00 | 100 USD |
| 2 | changes `price` 100 to 90 at 11:00, pushes | | 90 USD, 11:00 |
| 3 | | pushes | design A: `price` contested, A's is later, A keeps it; `currency` free, written: **90 EUR**, a price nobody entered |

It also needs a new result (`partial`, with a list of fields won and lost) that every app must handle. Rejected for this reason.

### A2. Edit sets, recommended

Same input as A. The difference is the unit of decision:

- No field of mine is contested: every free field is written, whatever the timestamps say.
- Any field of mine is contested: the whole change (all of mine, free and contested) is decided by the table's rule against the row, exactly as today.

In the example above, B's change is contested on `price`, so it is decided whole: A's row is later, B gets `conflict`, the row stays 90 USD. One user's edit lands whole or not at all, and the results stay the four we have.

### B. Changed fields only, no before values (the brief's option b)

The device sends only the fields it changed. The server lets the rule decide, as today; when the device wins, only those fields are written, so it no longer overwrites other people's fields with stale copies.

It fixes half the problem: a newer edit no longer erases an older edit's other fields. It does not fix the example of section 1: the technician's edit is older, so it still loses whole. On a `client` table it cannot tell a same-field clash from no clash, so it cannot report one. Cost is about 3 weeks (the server already accepts a partial `values` object today and writes only the columns sent, see section 9), but it does not fix what the evaluation reported.

### C. Leave the protocol alone; document the pattern

Fields that different people edit independently go into rows of their own: notes, time entries, parts used and photos as child rows; or a narrow table per field group (`work_order_dispatch` for crew and schedule, `work_order_closeout` for status and notes), one row each, keyed by the work order. Rows on different tables never conflict. No cost in Since. It needs a schema change in the customer's database, which a brownfield team often cannot make, and it does not help a wide legacy table that the app edits as one form.

### Side by side

| | A | A2 | B | C |
| --- | --- | --- | --- | --- |
| Section 1 example fixed | yes | yes | no | yes, after a schema change |
| Can split one user's edit | yes | no | no | no |
| New result kind | yes (`partial`) | no | no | no |
| Device keeps | value before edit | value before edit | nothing new | nothing new |
| Same-field clash detected | yes | yes | no | not applicable |
| Size | about 11 weeks | about 10 weeks | about 3 weeks | docs only |

## 3. Design A2 in detail

### 3.1 What the device sends

```json
{ "table": "work_orders", "key": { "id": "9f2c…" },
  "values": { "id": "9f2c…", "crew": "A", "status": "done", "notes": "replaced belt",
              "updated_at": "2026-12-15T10:00:00.000Z" },
  "before": { "status": "open", "notes": "", "updated_at": "2026-12-14T08:00:00Z" },
  "version": "h:5e22…" }
```

- `values` is the whole row as today. Unchanged fields hold what the device last received, so the server knows the device's starting row for every field: `before[f]` where present, else `values[f]`.
- `before` holds, for each field the user changed, the value the device last received from the server (a pull or a push result), in wire form, exactly as it arrived. It is computed by the client core from the host's stored copy (section 5), never written by the app.
- `before` is sent only with `version`. A row created on the device and not yet acknowledged has no `before`.

### 3.2 How the server decides

For a change with `before` on a table with `edits: "fields"`, after the shape checks of today (`before` must name columns that are in `values`, are not the key, and are not excluded; otherwise `rejected`, `malformed`):

1. Row missing: as today (`gone`, because `version` is present).
2. Row outside the token's scope: as today (`rejected`, `scope`).
3. Mine = the columns in `before`, minus the timestamp column. If a column of a declared field group (3.6) is in mine, every column of that group is too.
4. Each field of mine is done, free or contested, by comparing the live row with the device's new value, then with its before value, using the same exact comparison as today's "already holds every value" check (section 4).
5. Nothing free and nothing contested: `applied`, nothing written. This keeps retries harmless.
6. Nothing contested: write the free fields. `applied`.
7. Something contested: the table's rule decides the whole change against the row, as today. Device wins: write every free and contested field; `applied`. Database wins: nothing written; `conflict`.
8. The existing checks then run on the fields to be written: a scope column or the `scopeFk` column changed gives `rejected`, `scope`; a column the role may not update gives `rejected`, `read-only`.
9. Fields that are not mine are never written, even where the device's copy differs from the database.

A change without `before` on a `fields` table (an older client, or a row the host has no copy for) is decided as today. A change with `before` on a `rows` table ignores `before` entirely: the result is the one the same change without `before` gets today.

### 3.3 Under each rule

| Rule | Free fields | Contested fields | Timestamp column |
| --- | --- | --- | --- |
| `latest` | written, whatever the timestamps | the whole change goes by the row's timestamp, as today | written only when the device's is later than or equal to the row's: the row's timestamp never goes back |
| `client` | written | written (device wins); the result lists them in `contested` | an ordinary field |
| `create-only` | not allowed: `check-config` refuses `edits: "fields"` on it, because existing rows are never changed | | |

So on a `fields` table, `latest` only decides where two edits meet. That is a real change in meaning and the docs must say it plainly.

`check-config` also refuses `edits: "fields"` when the timestamp is a key inside a json column (`column.key`): that json column changes with every edit, so every concurrent edit would be contested and the setting would do nothing.

### 3.4 What the version and the timestamp mean afterwards

- **`version`** stays the hash of the row as it now stands. After a field merge that row may be one no single device ever held; that is fine, because `version` is never compared, only stored and sent back as proof the row existed.
- **The timestamp column** (on `latest`) holds the latest timestamp of any edit that was written to the row. It never moves back. A field may hold a value from an older edit than the timestamp suggests (a free field written after a newer edit to another field). Apps that show "last changed" from this column show the last change to the row, not to each field.
- The server still keeps no history: the before values travel from the device.

### 3.5 Deletes, rows created offline, retries

- **Hard delete on the server:** `gone`, as today.
- **Soft delete** (`deleted_at`) is an ordinary field. A device that did not touch it never writes it, so a later edit no longer brings a soft-deleted row back (today, a later whole row with `deleted_at` empty does, unless the column is read-only to Since). The edit lands on the deleted row; apps hide deleted rows anyway. If an edit to a deleted row must fail, keep the soft-delete column read-only to Since and let a back-office job handle it, as today.
- **Rows created offline** have no `version` and no `before`: inserted whole, as today. A derived key (a v5 UUID) created on two devices: the second create has no `before`, so it is decided whole by the rule, as today.
- **Retries:** a change that landed finds every field done; `applied`, nothing written.

### 3.6 Field groups

Fields that only make sense together (a start and an end date, a price and its currency, a quantity and its unit) can be declared:

```json
"work_orders": { "conflictResolution": { "strategy": "latest", "timestamp": "updated_at",
                 "edits": "fields", "fieldGroups": [["starts_at", "ends_at"], ["price", "currency"]] } }
```

A change to any field of a group counts as a change to the whole group: if someone else changed any field of it, the change is contested and decided whole. The device needs to know nothing about groups; the server uses `values` as the starting value of the group's unchanged fields. `check-config` refuses a group naming an unknown, excluded, key or scope column, or a column in two groups.

### 3.7 Examples

Each starts from the row as all devices last received it. Times are each edit's timestamp. Table `latest` unless said.

**Fixed: the example of section 1.**

| Office | Technician (offline) | Result |
| --- | --- | --- |
| `crew` A to B, Wed 09:00, pushed | `status` open to done and `notes`, Tue 10:00, pushed Wed 12:00 | `applied`: crew B, done, notes written; `updated_at` stays Wed 09:00 |

**Fixed: three people, three different fields.**

| A | B | C | Result |
| --- | --- | --- | --- |
| `crew`, 10:00, pushed first | `notes`, 09:00, pushed second | `priority`, 08:00, pushed last | all three land; `updated_at` 10:00 |

**Same field, decided by the rule, as today.**

| A | B | Result |
| --- | --- | --- |
| `status` open to blocked, 11:00, pushed | `status` open to done and `notes`, 10:00, pushed after | B contested on `status`; A's row is later: B gets `conflict`, `contested: ["status"]`, and B's `notes` are not written either (B's edit is one unit) |

**Surprise 1: an older edit lands over a newer revert.** This is the interleaving that still surprises users.

| A | C | B (offline since 08:00, saw `open`) | Result |
| --- | --- | --- | --- |
| `status` open to blocked, 09:00, pushed | `status` blocked back to open, 10:00, pushed | `status` open to done, 09:30, pushed 11:00 | the database holds `open` again, which is B's before value, so B's field is free: **done is written**, although C's decision was later. Today B would get `conflict`. |

The server compares values, not history, so it cannot tell "nobody touched it" from "changed and changed back". The same holds in replication mode ([client core](client-core.md), 3.4, "Known limit (A, B, A)").

**Surprise 2: the rule compares row times, not field times.**

| A | C | B (offline, saw `open`) | Result |
| --- | --- | --- | --- |
| `status` to blocked, 10:00, pushed | `notes`, 11:00, pushed | `status` to done, 10:30, pushed 12:00 | `status` contested; B's 10:30 is compared with the row's 11:00 (C's notes): B gets `conflict`, although B's status edit is later than A's. Today B loses too; users who hear "field-level" expect otherwise. |

Per-field times would need either a timestamp per field in the customer's table or history on the server. Neither is acceptable.

**Surprise 3: fields that belong together but are not declared.**

| A | B | Result |
| --- | --- | --- |
| `starts_at` 1st to 10th, pushed | `ends_at` 15th to 5th, pushed | both free: the row ends before it starts. Declare `["starts_at", "ends_at"]` as a group (3.6), or a database CHECK constraint (then B gets `rejected`, `constraint`). |

**Soft delete.**

| A | B (offline) | Today | With field edits |
| --- | --- | --- | --- |
| sets `deleted_at`, 10:00 | edits `notes`, 11:00 | B's later row clears `deleted_at`: the row comes back | `notes` written, the row stays deleted |

## 4. "Still equals", per database

The free test is "the live value equals the device's before value". A false "not equal" only makes a field contested, which falls back to today's whole-row rule: safe. A false "equal" would write over someone else's change: that is the direction to prove impossible.

The test is the one Since already uses to decide that a retried push writes nothing: the pushed value is decoded with the column's own type (`FromWire`, or `FromWireAs` with the stored row on MongoDB) and compared with the live value through the canonical encoding of the [version spec](spec-version.md). That property is already tested on all three databases ("pulled and pushed back unchanged writes nothing"); the before test reuses the same function on a different input. What is new is proving it for every type when the live value has been changed by someone else.

**Across all three**

| Kind | Rule | Consequence |
| --- | --- | --- |
| Text | compared as UTF-8 bytes, never by collation | a case-only change by someone else (`Smith` to `smith`) counts as a change: contested, safe |
| Decimals | exact digits, scale ignored (`10.00` equals `10`) | a change of scale alone is not a change; harmless |
| Floats | shortest round-trip form of the float64 | two values that are the same double are equal; the device must keep the number's text as received (the TypeScript SDK's exact parsing already does) |
| Timestamps | as instants in UTC, at the precision stored | a device that re-formats a timestamp it received (a JavaScript `Date` round trip loses microseconds) sends a before value that no longer matches: contested, safe |
| JSON values and arrays | one field each, compared whole (object key order ignored) | two people editing different keys inside one json column are contested; nested merging is out of scope |
| JSON `null` against SQL NULL | equal (version spec v1 exception) | a change between the two is not seen; harmless in practice |

**PostgreSQL.** Every synced column is a field. Generated columns are not synced, so they are never fields. Arrays, `jsonb`, `hstore`, ranges and composites are one field each, compared by the output text or canonical JSON the version spec defines. A trigger in the customer's database that sets `updated_at = now()` on every update overrides the "never goes back" rule for the timestamp; that is the customer's choice, as today. No change to the write path: it already writes only the columns it is given.

**MongoDB.** A field is a top-level field. Nested documents and arrays are one field each: two people adding to the same array, or editing different keys of one embedded document, are contested. Dotted paths are not supported and `check-config` has nothing to check for them. Missing and null are the same value (as they already hash the same), so a before value of null matches a missing field. Undeclared fields work as today. The write path already uses `$set` on the given fields; nothing new is written with `$unset`.

**SQL Server.** Change Tracking is not involved: the before values come from the device, and the feed keeps column tracking off. Column tracking would not help, since the device holds a hash, not a Change Tracking version, and Change Tracking keeps only days of history. `rowversion` and computed columns are read, never written, so never fields. `char(n)` keeps its padding on the wire and in the comparison. `datetime` rounds to 1/300 second; a before value received by pull is the stored value, so it compares equal. `money` has one exact form. Text sent to a column with a code page is converted in the column's collation, and a value it cannot hold is refused; this is the path where a data defect was fixed this week, so its tests come first.

## 5. The device

### 5.1 What it keeps

For each pending row, the row as last received from the server: its **base**. Only for pending rows, so the storage cost is the outbox, not the tables.

- **SQLite host** (`since-js`, `src/sqlite/host.ts`): the update trigger already writes the row as it was before its first edit into `since_changes_local.base`, as SQL literals made by `quote()`, and later edits keep it (`ON CONFLICT ... SET rev` only). That is the base: a pending row is never overwritten by a pull, so the row before its first edit is the row last received. What changes: `Pending` turns `base` into wire form with the same per-column wire types (`since_columns`) it uses for the row itself, so `1.50` stays `1.50`; a row whose entry has no base (a local insert, or an app `INSERT OR REPLACE`) is sent without one. Columns listed in `since_missing` are left out of both.
- **Hooks contract** (other hosts): `Local` gains `Base map[string]json.RawMessage`, the row as last received, whole, each value exactly as it arrived; empty when the host has none. The core computes `before` itself: every column of `Values` whose value differs from `Base` (compared by structure, numbers by their text, as the conformance runners compare), with `Base`'s value. A host that leaves `Base` empty gets today's behaviour.

### 5.2 Settling an edit made while the push was in flight

Today, when the row was edited again during the push (`Rev` changed), the host stores only the new `version` and the row stays pending with its local values. With field edits that is wrong: the returned row may hold other people's fields that the local copy lacks, and the next push would send the stale local copies of those fields as the user's own changes.

New rule, for results marked `"edits": "fields"` (section 6) with `Rev` changed, on `applied` and `conflict`:

1. The base becomes the returned row (`row`, or `current`).
2. For each column whose local value still equals the value that was sent, the local value becomes the returned one. Columns the user edited in flight keep the user's value.
3. The row stays pending.

With `Rev` unchanged, nothing changes from today: store the returned row, clear pending. A `rejected` result restores the base, as today.

### 5.3 Old servers

A server on protocol 3 refuses an unknown field with `400`. The core reads `Since-Protocol` from every response; when a push answers `400` from a server below 4, it resends the same page without `before`, sends no `before` again for the life of the process, and raises one `fields-unsupported` event. Behaviour is then exactly today's.

## 6. Wire protocol and compatibility

Protocol 4. Additive:

- Push request: `before` per change (3.1).
- Push result: `"edits": "fields"` on every result decided field by field; `contested` (column names) on a `conflict` from a contested change, and on an `applied` result of a `client` table where the device overwrote someone else's change. `applied` (the columns written) exists today.

| Client | Server | Behaviour |
| --- | --- | --- |
| 3 (no `before`) | 3 | today |
| 3 | 4 | today, on every table, including `fields` tables (a change without `before` is decided whole) |
| 4 | 3 | first push answers `400`; the core resends without `before` and stays on whole rows (5.3) |
| 4 | 4 | field edits on `fields` tables; `before` ignored on `rows` tables |

A `rows` table answers protocol 4 clients with exactly the bytes it answers today. No cursor change, no pull change, no change to `since_changes`, no rebuild when the setting changes.

## 7. What the app sees

- `applied`: the edit landed. `row` is the row as it now stands, which may include other people's changes to other fields; the device stores it. `applied` lists what was written.
- `conflict`: the edit did not land, as a whole. `current` is the database's row; `contested` names the fields where it met someone else's edit, so the app can say "Status was changed by Ana at 11:00; your status and notes were not saved", and offer to apply the user's values again on top. The `conflict` event carries the same.
- No partial result exists: one user's edit is never split.
- `rejected` and `gone`: unchanged.

## 8. Interactions

- **Scopes:** unchanged. A device may not change scope columns or the `scopeFk` column (`rejected`, `scope`). Stale copies of them are never written, since they are not mine.
- **Read-only columns:** a change that edits one is `rejected`, `read-only`, as today. New and better: a stale copy of a read-only column the office changed (`approved_by`) no longer gets an innocent edit refused; today, a whole row carrying the old value is refused with `read-only` when the device wins.
- **Excluded columns:** never sent, never fields.
- **Parents and children:** ordering and the scope check of new children are unchanged.
- **Replication mode** ([client core](client-core.md), section 3): stays whole rows. A child keeps the parent's version, not its values, so it has no base to send.
- **Peer carrying** (`docs/design/carrier.md`): an edit sealed for carrying would hold `before` beside the row, and the signature would cover it; the server decides it through the push path, so receipts need nothing new. The provisional display of `merge` tables is where it bites: today a device shows a peer's edit if its whole row beats the confirmed one by timestamp. On a `fields` table the device would have to predict the server's field decision: show a peer's edit when its before values still equal the confirmed row's (free), and fall back to the timestamp rule when not, with several peers' free edits composed on one row in a fixed order. That prediction is deterministic from what the device holds, but it is wrong more often, because the server may hold changes no device has seen, so `reversed` events would be more frequent and could undo one peer's fields while another's stay. Our position: the first carrier version carries `before` and lets the server decide, and shows peer edits provisionally on `fields` tables only when they are free against the confirmed row; anything contested waits for its receipt.

## 9. A finding on today's server

The server does not require a whole row today: `values` must only be non-empty. A client that sends a partial `values` for an existing row gets design B: only the sent columns are compared and written, and under `latest` the timestamp it sends decides. The reference says "the whole row", so no SDK does this. Decision: no change in the beta; the reference keeps saying "the whole row". If field edits are built, a partial `values` on a `fields` table is refused (`malformed`), so A2 and B cannot mix on one table.

## 10. Tests and fixtures

- **Engine unit tests:** every combination of done, free and contested fields, with and without groups, under `latest` (device earlier, equal, later) and `client`; the timestamp rule; `before` on a `rows` table gives the same result bytes as without it; malformed `before`.
- **Connector tests, per database:** for every wire type of the client guide's table, a row pulled, then changed by SQL (or a driver write) in another field and in the same field, then pushed with `before`: free and contested as expected, never a false "equal". These extend the existing unchanged-push vectors.
- **Acceptance matrix:** the examples of 3.7 as scenarios with three devices on Postgres, MongoDB and SQL Server.
- **Soak:** a field-edit mix in the soak writers, with an end check that no field holds a value nobody wrote last under the rules.
- **Go conformance fixtures** (recorded from the Go core under `internal/client/testdata/conformance`, never hand-written): a field edit applied with other fields merged; a contested `conflict`; an edit in flight rebased (5.2); a `400` from a protocol 3 server and the resend; a pending row with no base sent whole; exact numbers and timestamps in `before`.
- **TypeScript:** the same fixtures through the runner; SQLite host tests for the base kept across several edits, the base in exact wire form, the rebase in `Settle`, and `since_missing` columns left out.

## 11. Size and timing

| Part | Engineer-weeks |
| --- | --- |
| Server engine: the decision path, groups, timestamp rule, protocol 4, result fields, config and `check-config` | 1.5 |
| PostgreSQL connector: no write change; equality tests per type | 0.5 |
| MongoDB connector: top-level fields, null and missing, undeclared fields, before values decoded with the stored type | 1 |
| SQL Server connector: collations and code pages, `char(n)`, `datetime`, `money`; the text path fixed this week first | 1 |
| Go client core and fixtures: `Base`, `before`, the rebase rule, the `400` fallback, events | 1.5 |
| TypeScript SDK and SQLite host: base in wire form, rebase in `Settle`, runner | 2 |
| Docs: push reference, concepts, client guide, wire and device specs, configuration, troubleshooting | 1 |
| Tests: acceptance scenarios on three databases, interleavings, soak mix | 1.5 |
| **Total** | **10** |

The Kotlin port, when it is built, adds about one week; the fixtures carry most of it.

**When:** after the beta, as protocol 4, behind `conflictResolution.edits` per table, default `"rows"`. Not in the beta, because it changes the push contract and the device's stored state while MongoDB and SQL Server are still being proven, and mixing the two would make any beta defect harder to place.

## Decided in the review (2026-12-15)

1. "Cheap" is not true. The server half is about 2 weeks; the whole is about 10 engineer-weeks.
2. If built, design A2: before values from the device, free fields written regardless of timestamps, any contested field sends the whole change to the table's rule. Design A is rejected because it splits one user's edit; design B because it does not fix the reported case.
3. Opt-in per table: `conflictResolution.edits`, `"rows"` (default) or `"fields"`; optional `conflictResolution.fieldGroups`. Refused on `create-only` tables and with a json-path timestamp. Tables on `"rows"` behave byte for byte as today.
4. Protocol 4, additive: `before` in, `edits` and `contested` out. Old clients see no change; new clients fall back on old servers.
5. The timestamp column never moves back; `version` keeps its meaning.
6. No new result kind; one user's edit lands whole or not at all.
7. The device keeps the base only for pending rows; the core computes `before`; edits made in flight are rebased on settle.
8. Replication mode stays whole rows. The first carrier version lets the server decide and shows only free peer edits provisionally.
9. A partial `values` object stays accepted on `rows` tables and undocumented; it is refused on `fields` tables.
10. During the beta, design C is the documented answer.

## Open decisions for the maintainer

1. **Reversing a founding rule.** The push reference says the server never merges columns from two versions of a row. A2 does exactly that, on opted-in tables. It does not alter values or keep history, but it is a change to what Since promises, so it is yours to approve or refuse.
2. **Is there real demand?** The roadmap says per-column edits are "driven by users who need concurrent column edits that child rows cannot model". Only you know whether any of the three adopting apps has such a table (a wide form that several roles edit offline, which the team cannot split). If none does, do not build it; keep design C and revisit when one appears.
