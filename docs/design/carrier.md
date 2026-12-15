# Carriers: moving and merging sync through dead zones

Status: design, decided in three sittings of the review on 2026-12-15. Peer carrying is a general capability of Since, for any app in any industry. Nothing is built. The first version is to be tried on real devices and improved from field use; defaults marked "tune later" are expected to change.

## In short

Some devices have no route to the server for an hour, a day or weeks. Other devices pass by them: some were online a while ago and hold newer server data, some will be online soon. Carrying uses both, in two directions of equal standing:

| | Edits going up | Server data going across and down |
| --- | --- | --- |
| What travels | A device's own changes, each signed by that device | Rows as the server last stated them, each signed by the server |
| Example | A digger's shift counts reach the office on a haul truck that passes it | A supervisor syncs at the office, walks to a digger that has been offline for an hour, and the digger gets the latest dispatch from the supervisor's phone at once |
| What the receiver shows | Nothing new, or the edit marked **provisional** where the server's rules allow (`merge` tables) | The server's row, at once, as **confirmed** server data, marked "via peer" |
| Prior arrangement | None | None |
| Who it reaches | The server, through any number of devices | Any device allowed to see the row, through any number of devices |
| Why it is safe | The server decides every edit as a push by its origin and answers with a signed receipt (section 2) | The receiver checks the server's signature, its own scope, and the row's position in the server's change order itself; it trusts nothing the peer says (section 3) |

The server still decides. A peer can only pass on what the server signed or what a device signed; it cannot invent, change or roll back either.

Carrying is logic and state, so the **core SDK** owns all of it: tokens, device keys, rules, checks, receipts, the store and the scheduler. It is a server feature switched on by config (`carry.enabled`, off by default), and the core uses it only when the server says so and a link is registered. With carrying off the core behaves exactly as today. In the SQLite host the carry store is a set of extra tables beside the ones the core already keeps; with hooks-only hosts, carrying is not available in the first version.

**The core SDK starts every sync.** Its scheduler decides when to sync and by which route, and it is the transport initiator. The **carrier package** is only a helper for the native local link: it finds nearby devices, opens a connection over Wi-Fi or Bluetooth, and moves the bytes the core gives it. It holds no tokens, keys, rules or data, makes no decisions and never talks to the server. It registers itself with the core as a link, and the core calls it when a peer is near, to hand over and take in what each side lacks, in both directions. App code never calls the carrier package directly; `syncOnce()`, `notifyChanged()` and the event helper work the same with or without it.

The carrier package is a separate package only because native Bluetooth and Wi-Fi code, and the permissions for them, must be in the app at build time and should not be forced on apps that do not carry. The developer installs it when building. After that nothing else is needed: the core reads `carry.enabled` from the server's ordinary answers and turns carrying on or off by itself. If the server has carrying on and no link is registered, the core raises one `carry-unavailable` event naming the package. Where a link needs no helper (for example two devices on the same Wi-Fi network through an ordinary local connection, if the platform allows it without native code), the core can carry over it directly; this is a possibility to confirm in step 1, not a promise.

## 1. Words used here

- **Anchor:** a device that stays where it has no route to the server (a stationary device).
- **Carrier:** a device that moves and reaches other devices (a passing device). Any device can be both, and every device both takes and gives in a visit.
- **Edit:** one change a device made to one row, signed by that device. **Origin:** the device that made it.
- **Receipt:** the server's signed answer for one edit.
- **Server record:** one row, or the fact that it was deleted or moved, as the server stated it at one position, signed by the server (section 3).
- **Position:** where a row's latest change sits in the server's change order (`since_changes`). A higher position is a later state of that row.
- **Through point:** the position up to which a device holds everything in its scope, set at its last caught-up commit.
- **Confirmed:** a row as the server last stated it, whichever way the statement arrived. **Provisional:** a peer's edit shown before the server has decided it.

## 2. Edits going up, receipts coming back

### 2.1 The edit

Before handing on a local change, the core seals it into an edit: origin device id, a sequence number per origin (never reused), table and key, the whole row (the same body a push sends today), the base version the origin last received, the time it was made, the rule set version in force (section 4), and the origin's signature over all of it. The edit id is (origin, sequence number).

The origin keeps every edit it made until it holds the receipt. That is the guarantee that nothing is lost; every other copy only makes delivery faster.

### 2.2 The receipt

When an edit reaches the server, by any device and any number of hops, the server decides it through the ordinary push path as a push by the origin: the origin's claims, the table's strategy against the live row, the base version as `version`. A copy of an edit already decided gets the stored outcome and writes nothing. An older edit of a row arriving after a newer one from the same origin is answered `superseded`.

The receipt holds the edit id, the outcome (`applied`, `conflict`, `rejected`, `gone`, `superseded`, `refused`), the server's signature, and the row's current **server record** (section 3.1), so a receipt's row is ordered like every other server row. The server answers a receipt once its feed has recorded the write, normally within a second; a receipt not ready yet is answered on the carrier's next relay call. Receipts travel back by hop.

Every outcome is final. An edit is never sent again after its receipt, whatever the outcome.

### 2.3 What a device does with a receipt

In one local transaction: take the receipt's server record as in section 3 (it replaces the confirmed row only if its position is higher than the one held), drop the edit, and work out the shown row again (2.5). If the row had shown the edit as provisional and the server did not apply it, the row goes back to the server's row and the core raises a `reversed` event, so the app can say "the change from Device 14 was not accepted; the row is back to the office's version".

On the origin, the receipt settles the edit as a push result does today, including the rejected list: the operator's values are kept for the app to show, not wiped.

### 2.4 Showing a peer's edit

A device shows a peer's edit as provisional when all of these hold:

1. The signature and the origin's certificate are good, and the device has not received a revocation notice for the origin.
2. The row is inside both devices' scopes (section 6).
3. The table's mode is `merge` in the newest rule set the device holds.
4. The device has no receipt for it.
5. The edit beats what is shown now (2.5).

It never replaces the operator's own unsent change; the peer edit waits in the store until that change is sealed. A peer edit shown here is not this device's change and is never pushed as its own.

### 2.5 Which row is shown

Devices that hold the same edits and the same server records must show the same row, whatever order they came in. The confirmed row is the held server record with the highest position.

- `latest` tables: among undecided edits whose timestamp column is later than or equal to the confirmed row's, the one with the latest timestamp wins; on a tie, the larger origin id, then the larger sequence number. If none beats the confirmed row, the confirmed row is shown.
- `create-only` tables: only when no confirmed row exists; the earliest timestamp wins, same tie breaks.
- `client` tables: never merged. The server writes whatever arrives last, and no device can know that order across hops. `check-config` refuses `merge` on them.

When a newer confirmed row arrives (from a pull, a receipt or a peer) and a provisional edit no longer beats it, the edit stops showing and the core raises `reversed` with reason `server-newer`; the edit is still carried until its receipt. When the server decides differently (a back-office write no device saw, an exact timestamp tie, a rejection), the server wins and the receipt puts every device right.

## 3. Server data going across and down

A device that holds newer server data gives it to any device it meets that is allowed to see it, and that device shows it at once as confirmed. It passes on from there, device to device to device, with no prior arrangement. The receiver verifies everything itself.

### 3.1 The server record

On every pull by a device with carrying on (request header `Since-Carry: 1`), each change carries its **position**. A change also carries a **signature** when the row changed within `itemDays` and its change is recorded in `since_changes` exactly as it stands (the live entry's version equals the row's). Such a change is a server record:

```json
{ "table": "dispatch", "key": { "id": "…" }, "op": "upsert", "version": "h:…", "row": { … },
  "pos": 81234, "carry": { "kind": "row", "scope": "site:12", "at": 1765800000, "sig": "…" } }
```

The signature covers: a fixed label, the signing key id, the rule set's data tag (a hash of the scope rules and synced columns), the generation the position belongs to, table, key, position, kind (`row`, `deleted`, or `moved` for a row that left the puller's scope), scope key (the row's; for `moved`, the one it moved to; for `deleted`, the one it had), the time of the change, and for `row` the version and a SHA-256 hash of the row's bytes exactly as sent. The key id goes once per page (`carryKey`). The generation and data tag are not sent: the receiver works them out from its rule set (section 4), so a record from a database timeline that was later lost to a restore, or made under old scope rules, fails the check.

Decisions, and the failure each prevents:

- **One signature per row, not per page.** A peer holds and hands on single rows: B gets only the rows inside its own scope and only those newer than what it has. A page signature would force A to pass on whole pages, including rows B must not see, or to keep a proof path per row (about 300 bytes each). A row record is the same for every device that pulls that row state, so the server signs it once and keeps the signature in an in-memory cache keyed by table, key and position (tune later), whatever number of devices pull it.
- **Position, not version or time, orders rows.** Versions are hashes and carry no order; device and server clocks are not trusted for this. Within one database timeline a higher position is always a later state of the row, so "never replace a newer row with an older one" is one comparison.
- **Signed only when the recorded change matches the row.** Then table, key and position name exactly one row state. A row whose newest change is still in flight to `since_changes` goes unsigned (it still has a position for the puller's own ordering) and is shared after a later pull.
- **Signed only for rows changed within `itemDays`.** No device keeps older records to share (3.2), so a first sync of old data pays only for positions.
- **The row hash is over the bytes as sent.** The version is computed from the database's own types and cannot be recomputed from the wire form, so the record covers both the version (the device stores it for its next push) and the exact row bytes.

Cost with carrying on: about 50,000 signatures a second per server core, spent once per row change. On the wire, about 100 bytes per signed row after compression (a signature does not compress) and a few bytes of position per other row, only for devices with carrying on. Devices with carrying off, and servers with `carry.enabled` off, see no change.

A caught-up page (`more: false`, `openGroup: false`) also carries `through`: the position up to which the page's snapshot held every change. The device stores it as its through point in the same transaction that commits the page.

### 3.2 What a device keeps to serve others

The app's tables hold current rows, but not signatures or the exact bytes, and a host need not keep bytes exactly. So the core keeps its own **server copy**, in its carry tables,: the newest record per row, from its own pulls, from receipts and from peers, with the scope the row was held under before (so a row that left a scope can be reported, 3.4).

It keeps a record while any of these holds: the change is within `itemDays` (30) of now; its position is above the device's through point (needed for ordering); or the row has undecided edits (needed for 2.5). That is the rows of shared tables changed in the last month, not the whole data set. Under the storage cap (section 7) records are freed oldest change first, before other devices' edits; revocations, rule sets and the device's own edits are never freed.

A per-table setting, `share` (default on), lets an operator keep a large table out of peer exchange; its rows then reach devices only by their own sync or sealed pages.

### 3.3 What the receiver checks

B takes a record only if all of these hold. Anything else is dropped and counted, never shown:

1. The signature is good under a key listed in B's newest rule set, with the generation that rule set gives for the position and the rule set's data tag.
2. The record's scope key is one of B's scope keys, which B's certificate lists (the server's own pull test, so a peer cannot widen it). A header with a scope outside B's is used only to remove a row (3.4).
3. Its position is above B's through point and above the position B holds for that row. Equal is a duplicate.
4. The table is `share` and B syncs it.

At the start of the exchange B tells A its through point; A sends only records above it, so a short Bluetooth pass carries only what B can use.

### 3.4 What a peer sends, and how B applies it

For each record above B's through point, A sends the whole record if its scope key is one of B's. If not, but A held the row before under a scope of B's, A sends the header only (the record without the row body; the signature still checks against the body hash), so B can remove a row that left its scope. A sends the records of referenced rows it holds before the rows that refer to them.

B applies a batch in the core as a new `Apply` kind, `peer`: the rules of a pull commit for each change (a pending row is skipped; a delete removes non-pending children; a pending child of a deleted parent goes to the rejected list with `parent-deleted`), and the versions are stored, but the cursor and staging are not touched. In addition:

- **Deleted rows travel as deletions.** B deletes its row and keeps the position, so an older upsert of that key is refused (rule 3). Only a server record with a higher position, a real re-creation on the server, can bring the key back.
- **Rows that left B's scope** (a `moved` header, or a header whose scope is not B's) are deleted as a pull deletes a row that left the scope, when their position is higher than the one B holds.
- **No child without its parent.** A change whose referenced rows B does not hold after the batch is held back, not written, and returned by the host as `held`. The references come from the rule set (copied from the server's foreign keys among synced tables). The core offers held changes again after every later batch or commit.
- **After every commit of B's own pull**, the core puts back, at once, any record it holds that is newer than what the commit wrote for that row. A caught-up commit is complete up to its through point, so this matters only when a visit happened while a pull pass was half done, or in fallback past the staging limit; it keeps "never newer replaced by older" true there too.
- **A row B settled from its own direct push** has no position until a pull gives it one (normally the pull in the same cycle). Peer records for that row wait until then.

### 3.5 B's cursor

**B's cursor never moves on peer data.** The cursor is the server's promise "everything in your scope up to here", made for B's scope and opaque to B. A holds only part of what B lacks, in A's scope, and may have dropped records; moving the cursor on A's word would skip rows forever.

At B's next real sync it pulls from its old cursor as before. Rows it already had from peers come again, identical or newer: storing an identical row again is harmless, and a pull never brings an older state (it reads live rows, and a caught-up commit is complete). Everything peers did not bring arrives then: rows A did not hold, held-back children, tables not shared, rows that changed in flight. Nothing is lost. A 409 resync works as today: rows from peers are marked like any other and only the completed download unmarks them.

In between, every row B shows is a true server state, the newest B knows, but a table can mix rows of different ages when A held only part of what B is missing. The app is told (3.7).

### 3.6 Rows that belong together

Since applies groups at caught-up points and sends parents before children. From a peer, B cannot know the whole of a group in its own scope: A's scope differs, A may hold only some of its rows, and compaction can split groups. So:

- **A child is never shown without its parent:** held back (3.4).
- **Half a group may be shown,** row by row, each row a true server state. Holding a group back until it is whole could wait for ever, because B cannot know when it is whole. Instead every table that took a peer row is marked **partial** until B's next caught-up commit, and the app can choose to warn or wait on screens where half a group would mislead.

### 3.7 B's own edits, and peers' provisional edits

- **B's own unsent change** stays shown and pending, as with a pull. The server record becomes the confirmed row in the server copy; B's push is decided by the server later as usual.
- **A peer's provisional edit** of the same row is judged again against the new confirmed row (2.5). If it no longer beats it, it stops showing with a `reversed` event, reason `server-newer`, and is still carried until its receipt.

### 3.8 What the app sees

- **Per row:** a source of `server` (own sync), `server-via-peer` (with the peer's device id, the time of the change on the server, and when it arrived), `provisional` (with the origin) or `local` (pending). So an app can show "dispatch from the office via Supervisor 2, as of 10:42". The SQLite host keeps this in `since_row_source` and answers `rowSource(table, key)`; hooks-only hosts do not carry in the first version. A caught-up commit clears it.
- **Per table:** `partial` (true from the first peer row until the next caught-up commit), `held` (children waiting for a parent), and the time of the last caught-up commit.
- **Events:** `peer-data` (from which device, which tables, how many rows, newest change time), `table-state` when `partial` or `held` changes, and the existing `tables-changed`.

### 3.9 Tests that prove it

A seeded simulator with the real server engine and several devices with different scopes (one site, two sites, the whole tenant) and different lag. The server takes random writes: inserts, updates, deletes, rows moved between sites, parents with children, groups. Devices sync directly at random times and meet in random orders, including chains of three or more and visits cut at random points. After every step:

1. Every row a device shows from a peer equals exactly the server's row at that record's position.
2. For every row, the position a device holds never goes down.
3. No device ever holds a row whose scope at its position is outside the device's scopes.
4. A row a device deleted never comes back at a lower position.
5. No child is shown without its parent.
6. A device's cursor never changes from a visit; after its next real sync, its tables equal those of a twin device that only ever synced directly, row for row.
7. Tampered or replayed records are refused: a flipped byte, another key or position, a lost timeline after a simulated restore, another data tag, a scope relabelled.

## 4. Rules from the server

How devices merge and share is set by the server as a signed **rule set** and applied by the core. Settings only: no conditions, no expressions, no code.

### 4.1 What a rule set holds

| Setting | Where it comes from | Values | Default |
| --- | --- | --- | --- |
| `version` | The time the server issued it, in milliseconds | whole number | |
| `itemDays` | Config `carry.itemDays` | days a carried copy or server record lives | 30 |
| Signing keys | Config | key id and public key of each key in use | |
| Lineage | The server's change store | the generations of the current database timeline that a cursor may still come from (id and first position) | |
| Data tag | The configuration | a hash of the scope rules and synced columns | |
| Per table: `mode` | Config, per table `carry.mode` | `carry` (carried, never shown provisionally) or `merge` (carried and shown provisionally) | `carry` |
| Per table: `share` | Config, per table `carry.share` | whether its server records pass between devices | on |
| Per table: strategy, timestamp column, scope columns, references | Copied from the table's existing sync config and foreign keys | | |

Merging is opt-in per table, and which tables merge is each app's choice. The developer docs advise leaving tables on `carry` where acting on a change the server may later reverse could cause harm. Sharing server records is on by default, because they are the server's own data checked by the receiver. The rest is copied from existing config, not set twice.

### 4.2 Signing and delivery

- The server builds the rule set at start, on config reload and when its lineage changes, signs it, and stores each version in `since.carry_rules`. The version is the issue time, not a counter in the database, so a database restored to an earlier point cannot hand out an old number again. A new signing key is announced in a set signed by a key devices already hold.
- Devices get it at registration, in every signed server answer that finds the device on a different version, and by hop.
- A device keeps only the newest version it holds, and never accepts an older one.

### 4.3 When versions differ or rules change

- Two devices that meet with different versions: the newer set crosses first, then everything else. Each device always merges and checks records under the newest set it holds.
- A rule change reaches a device in a dead zone as fast as visitors reach it, like any other item. Until then the device uses its old set; records signed under a newer key or generation fail its check and wait.
- When a device adopts a new set, it works out the shown rows again. A table turned from `merge` to `carry` loses its provisional rows (they go back to confirmed, with a `reversed` event); a table turned to `merge` starts showing peer edits it already holds.
- After a database restore the lost generations leave the lineage. A device that adopts such a set drops the server records it holds from them and stops sharing them; its own next real sync answers 409 `restored` as today.
- Edits made under old rules are not changed or re-signed. They are carried as usual and the server decides them under the rules it holds when they arrive. The rule version in the edit is for the logs only.
- In carry mode the app stamps the timestamp column of every table with the core's `now()` (section 5), so edits made before a table was turned to `merge` are safe to show.

## 5. Clocks

`latest` compares a timestamp the device writes, and a device that has not seen the server for weeks drifts. (Server records are ordered by position, never by clock.)

- Each device keeps an offset from server time. It takes it from every server answer, and at each visit from the peer that heard from the server more recently.
- The core's `now()` returns corrected time and never runs backwards. Its write helper never stamps an edit earlier than the row it was made from, so a change made after seeing a peer's edit beats it everywhere.
- An edit stamped more than 10 minutes ahead of the receiver's time is carried but not shown, and the server refuses it (`refused`, reason `clock`). One device set to next year cannot win every row on site.

Drift rates and uncertainty tracking are left out of the first version (tune later, from field logs).

## 6. Trust

- The core makes each device's key pair in hardware (Android Keystore, iOS Secure Enclave) and registers the public key with `POST /sync/device`, using its normal token handling and server calls; the carrier package never sees a key. The server answers with a signed certificate (device id, scope claims, the scope keys those claims match, expiry 7 days), the rule set and server time. Renewal is made by the core, as a small item carried up and back like an edit; an anchor visited by any carrier that reached the server within the week never lapses. A lapsed device keeps working and its edits are still carried, but peers do not show them. When a device's token scope changes (a 409 `scope`), it registers again and takes no server records until the new certificate arrives.
- **The app and database match is a filter, not security.** An identifier or name can be claimed by anyone. After connecting, the core still checks the peer's certificate from the same server before exchanging anything, as set out above.
- A device hands a peer an edit, receipt or server record in readable form only if the row is inside the peer's scope. Otherwise edits and receipts are locked to the server's public key and carried blind, and server records are not handed over (except a header for a row that left the peer's scope, 3.4). A device outside site 12 can carry site 12's edits without reading them.
- Server records need no trust in the peer: the server signed them, and the receiver checks the scope and position itself. A peer can withhold records, never forge, widen or roll back.
- Server pages for an anchor are fetched by a carrier while online, encrypted to that anchor, and carried; only the anchor can read them. Unlike server records, they are complete for the anchor's scope and move its cursor, but need a carrier that relayed for it.

### 6.1 Cutting off a device, and what everyone sees

`since device revoke <id>` issues a signed revocation notice. Notices go first in every visit, to every device, and are never dropped.

| Where | What happens |
| --- | --- |
| Server | Refuses every edit of that device not yet decided (`refused`, reason `revoked`). Edits it already applied stay; `since device revoke` lists them for the admin to check, and any correction is made in the back office and flows out as a normal change. |
| A device that receives the notice | Stops talking to the device, drops its undecided edits, puts back any row that showed them, and raises `reversed` with reason `revoked`, so the app can say "changes from Device 14 were withdrawn". Server records it got through that device stay: the server signed them. |
| A device that has not yet received it | Keeps showing those edits as provisional until the notice arrives or the certificate lapses (at most 7 days). |
| The revoked device, if it receives its own notice | Deletes its key, empties its carry store and stops carrying. The app's own tables are left to the app. |

A server rejection works the same way, one edit at a time: the receipt arrives, the row is put back, the app is told (2.3).

## 7. Moving hop to hop

- **Same app only:** two devices connect only when they run the same app. The core gives the link helper a short hash of the app id, the server id and the local database name the core was opened with to advertise (the name the app passes to the core, or the core's default when the core creates the database; the file path is never used, only the name); the helper ignores any advert whose hash differs and never opens a connection to it, so different apps that both use Since do not find each other or waste battery on each other. The app id defaults to the platform's own identifier (Android package name, iOS bundle id). The same app often has different identifiers on Android and iOS, so the developer can set one `appId` in the SDK options so both builds match, for example `appId: "com.example.fleet"` on both. Caution: an app that names its database per user (for example `fleet-ana.db`) would make no two devices match, so such an app sets one shared `carry.database` name in the SDK options, the same way `appId` can be set. After connecting and checking certificates, the two cores compare the table names each syncs and exchange data only for tables both have under the same name; a table only one side has is skipped silently, so two versions of the same app (one with a newly added table) still carry everything they share.
- **A visit:** the link finds nearby devices over Bluetooth Low Energy and opens a connection over the best local link; the core secures it with TLS over the bytes the link moves, exchanges time, then say what they hold (rule set version, through point, item ids), then send what the other lacks in this order: revocation notices; rule set; receipts and certificates; server records; the peer's sealed server pages; own edits; other devices' edits. Notices first, so a cut-off device is dropped before anything else. The rule set before records, so keys, lineage, data tag and references are current. Server data before edits, so a device judges peers' provisional edits against the newest confirmed rows and never shows one for a moment that a newer server row already beats. Each item is acknowledged on its own, so a visit cut short keeps what went across.
- **Both directions in every visit.** Each side gives and takes; a device does not need to have reached the server, or to have relayed for the other, to give it server data.
- **Duplicates and loops:** every item has an id (an edit its origin and sequence number; a server record its table, key and position), and a device never takes an item it holds or has held, or a server record not newer than the one it holds. An item going round a loop stops at the first device that already has it. No hop counts or routing.
- **How long a copy lives:** an edit until its receipt, until a newer edit of the same row from the same origin arrives, or for `itemDays` (30); a server record as in 3.2. `check-config` refuses an `itemDays` that is not below `changes.retentionDays` (90), so the server still remembers every edit a late copy could repeat.
- **Storage:** each device has a cap for what it keeps for others (default 256 MB on larger devices, 64 MB on phones, tune later). When full it frees receipted items, sealed pages and the oldest server records; if still full it takes no more of other devices' edits until space frees, rather than dropping copies it holds.

## 8. Devices and links

The links below are the carrier package's job; everything said to cross them is decided and checked by the core.

| Device | Role | Links | Background |
| --- | --- | --- | --- |
| Android phone or tablet | Anchor or carrier | Wi-Fi (a hotspot or Wi-Fi Direct); Bluetooth for small items | Foreground service while set to carry; a device on constant power can run it always |
| iPhone or iPad | Carrier | Joins a peer's Wi-Fi with the app open; Bluetooth | A locked iPhone in a pocket is not a visit |

Estimates, to be measured in step 1: a pass over Wi-Fi moves hundreds of MB; a brief pass over Bluetooth about 200 KB, a shift of edits or an hour of dispatch changes. No dependence on Google Play services or on any vendor mesh library. Windows tablets are not supported for visits.

## 9. What the server adds

All behind `carry.enabled` (off by default):

- `POST /sync/device` (register a key; answers certificate with scope keys, rule set, server time) and `POST /sync/relay` (a list of edits and renewals in; receipts with current server records, certificates, revocations, the rule set and sealed pages for anchors out). A receipt whose write the feed has not recorded yet is answered on the next call.
- On pulls with `Since-Carry: 1`: a position on every change, a server record signature on rows changed within `itemDays` whose change is recorded as they stand, `carryKey` per page, `through` on caught-up pages. Signatures are cached in memory by table, key and position.
- Signed pages, records and receipts; a signing key and a sealing key in config, rotated by key id. The rule set's lineage taken from the change store's generations.
- Tables `since.devices` (key, claims, status, last seen, last cursor), `since.edits` (edit id, outcome, carrier, age; kept for `changes.retentionDays`) and `since.carry_rules`.
- Config: `carry.enabled`, `carry.itemDays`, `carry.certDays`, per table `carry.mode` and `carry.share`. Admin: `since device list`, `since device revoke`.
- A log line and metrics per relayed edit; counters of records signed and served from cache.

Protocol 3 devices and devices with carrying off are answered exactly as today. On the device side the core gains the `peer` kind of `Apply` (with `held` rows back), a position on each pulled change, and the through point stored with the cursor; the device contract and client-core docs need this apply step and the carry tables added before any port, and before step 1 is built.

## 10. Phasing

Built on the client core and the Android port, which come first. Sizes are for one engineer who knows the code, including tests.

| Step | What ships | How it is proved | Size |
| --- | --- | --- | --- |
| 1. Both directions, carry only, Android | `carry.enabled`, device registration, signed pages, receipts and server records, `POST /sync/relay`, the core's carry tables and server copy, the carrier package as the Wi-Fi and Bluetooth link for visits (and, to confirm, plain same-network links without it). An anchor's edits leave the dead zone on a carrier and its receipts and pages come back; any device gives server data to any device it meets, and that passes on device to device. No merging. | Each edit delivered several times by different carriers is decided once; a tampered edit or record is refused; a visit cut at any point loses nothing; the simulator of 3.9. **Then a trial on two or three real devices of the kinds the SDK supports**, measuring real visit lengths and transfer sizes, with the supervisor and digger case among the scenarios. | 9 weeks |
| 2. Many hops for edits, revocation, rules | Edits passed on through any number of devices, expiry and storage cap, revocation notices, certificate renewal by hop, rule sets by hop, clock correction from peers | A simulated ring and mesh deliver each edit once; a revoked device's edits are refused and dropped on every device the notice reaches | 4 weeks |
| 3. Merging | Provisional rows for `merge` tables, the shown-row rule, put-back on receipts, notices and newer server rows, the future-clock guard | A seeded simulator with random visits: devices holding the same items show the same row, and after the server has seen everything every device shows the server's row | 4 weeks |
| 4. iPhone carrier | Foreground visits over Wi-Fi | The tests of steps 1 to 3 against the iOS port | 3 weeks |

About 20 weeks in all. Server data across is in step 1 because it is half of what carrying is for and needs nothing from the later steps: records are signed by the server, so they need no revocation, no merge rules and no hop machinery (a record passed on is checked the same as one received first hand). In step 1 devices get the rule set from the server only; a peer with a newer set simply has some records refused until step 2 carries sets by hop. Merging comes after revocation, because merging is what gives a stolen device something to gain. Site boxes acting as carriers or deciding servers come later, with milestone 6.

## 11. What the outside research changed

The research (`carrier-research.md`) found that a mesh sync product, an embedded document database multipeer and another product all merge on devices, none lets a server take a merge back, and none carries data blind with receipts. In an embedded document database any trusted peer can pass any document to any other; server access rules do not apply between peers. The closest examples are the delay-tolerant networking standard (RFC 9171) and an expired a third party mining patent. So Since builds its own small layer and borrows ideas, not libraries. Its four proposals:

| Proposal | Decision |
| --- | --- |
| A rejected receipt settles an edit everywhere it travelled; never retry | Accepted (2.2, 2.3). This is the gap the research found in a document store. |
| Carriers keep an edit until receipt or expiry | Accepted, with storage full meaning "take no more" rather than "drop" (section 7). |
| Edit expiry below `retentionDays`, enforced by `check-config` | Accepted, for a different reason: deleted rows cannot come back, because Since already answers `gone` to an edit whose base version proves the row existed. The check keeps late copies inside the server's memory of decided edits. |
| Build carry and receipts before merging | Accepted (step 1), with a trial added to step 1, as the research also advised. |

## Known limits

Accepted for the first version, to be revisited from field use:

- Server data from a peer is partial: a table can mix rows of different ages until the device's next real sync. It is marked `partial`, and every row in it is a true server state.
- Only rows changed within `itemDays` pass between devices; a device further behind gets the rest at its next real sync or from sealed pages.
- A peer can withhold server records. It cannot forge them, widen the receiver's scope or roll a row back.
- A header for a row that left the receiver's scope tells the receiver the scope the row moved to, not its contents.
- Devices with carrying on keep a second copy of recently changed rows of shared tables, and their pulls are about 100 bytes larger per recently changed row.
- A row a device just pushed directly takes no peer data until a pull gives its position.
- A stolen device can have its edits shown on peers that have not yet heard of the revocation, for at most 7 days.
- If an operator edits a row while it shows a peer's provisional edit, their edit carries the peer's values too, and stands even if the peer's edit is later refused.
- Edits a revoked device made before it was revoked and that were already applied stay applied until an admin corrects them.
- A provisional row can stay unconfirmed for days if no carrier reaches the server; the app shows how old it is.
- An anchor with no visitor for a month may be minutes off.
- A lost phone exposes its own scope's rows, as today, plus the ids of locked items it carries.
- iPhones carry only with the app open.
- Real link speeds on the supported devices are unknown until step 1's trial.

## Decided in the review

### First sitting, 2026-12-15

1. Peers show each other's edits as provisional; the server's decision is final and comes back by hop. Devices never become a database of record and never merge field values.
2. Every edit is signed by its origin and decided as a push by the origin, whoever delivers it. The origin keeps it until its receipt.
3. A fixed shown-row rule over the server's own strategies; `client` tables are carried but never merged.
4. Scope checks for anything readable; everything else locked to the server.
5. Device keys in hardware; server-signed certificates renewed by hop; revocation notices go first in every visit.
6. Android devices as anchors or carriers; iPhones as carriers with the app open; no vendor mesh library.
7. Merging ships only after revocation by hop.

### Second sitting, 2026-12-15

Where it differs from the first sitting, the second sitting wins.

1. Carriers were first decided as an optional add-on with its own storage; the owner replaced this (see "Decided by the owner"). Carrying is a server feature off by default.
2. Merge behaviour comes from a server-signed, versioned rule set: per table `mode` (`carry` or `merge`, default `carry`) plus the strategy, timestamp and scope the server already has. Delivered at registration, with server answers and by hop. The newest version a device holds always applies; old edits are decided under the server's current rules.
3. Rejection and revocation both work the plain way: a receipt or notice arrives, the row is put back, the app is told. Applied edits are never undone by sync.
4. One cut-off command, `revoke`; the separate `retire` is dropped.
5. Certificates last 7 days instead of 21, which bounds the stolen-device window.
6. The research's four proposals are accepted as in section 11.
7. Cut for simplicity: hop limits, clock drift tracking, shared pages, site-box roles, "decided through" lists. Worries go under "Known limits". (Shared pages reversed at the third sitting.)
8. The first sitting's three unsafe findings: `client` tables stay never-merged (unchanged; the order of arrival over hops is unknowable); safety tables are handled by merging being opt-in per table, with no extra mechanism; the stolen-device window is shortened to 7 days and listed as a known limit.
9. Phasing is four steps, and step 1 (one hop, carry only, Android) ends in a trial.

### Third sitting, 2026-12-15

Where it differs from the earlier sittings, the third sitting wins.

1. **Cutting shared pages was wrong.** It left server data reaching an offline device only through pages sealed for that one device, which needs a carrier that already relayed for it. The plainest field case was missing: a device that synced a while ago holds newer server data and meets one that is behind, as when a supervisor walks from the office to a digger that has been offline for an hour. Carrying was designed as "device to server"; it is equally "server data across and down". Server data across is now a first-class part of carrying (section 3), side by side with edits going up.
2. The server signs each row state once, per row, not per page: table, key, position, kind, scope key, change time, version and a hash of the row bytes, under a key id, the generation and the data tag. A per-row record lets a peer hand over exactly the rows the receiver may see; per-page signing would leak rows or need proof paths.
3. Rows are ordered by position in the server's change order, one comparison everywhere: pulls, receipts and peers. Deletes travel as signed deletions and keep their position, so a row cannot come back from an older copy. Rows that left the receiver's scope are removed by a signed header.
4. The receiver checks signature, scope (from its own certificate) and position itself, and trusts nothing the peer says.
5. The receiver's cursor never moves on peer data; its next real sync downloads from the old cursor, which is harmless for rows it already has and brings everything else. Nothing is lost.
6. No child is shown without its parent (held back); half a group may be shown, with the table marked `partial` until the next caught-up commit, because a peer cannot know when a group is whole.
7. Receipts carry the row's current server record, answered once the feed has recorded the write, so they follow the same order rule. The rule set's version is its issue time and it carries the lineage, so a database restore cannot confuse the order.
8. Each device keeps a server copy of rows changed within `itemDays`; tables can be kept out with `share`.
9. Server data across ships in step 1, which grows from 6 to 9 weeks.

### Decided by the owner (2026-12-15)

Where it differs from the sittings above, this wins.

1. Peer carrying is general, not mining only; the main SDK starts every sync; server data travels peer to peer as well as edits going up; the core owns tokens and all carrying logic, and the carrier package is a link helper only (find devices, open a connection, move bytes).
2. The carrier only connects if both package names match, plus the local database name the core mentions: devices connect only when they run the same app and database name (section 7), with one `appId` option for apps whose Android and iOS identifiers differ and one `carry.database` option for apps that name the database per user. Only tables both sides have under the same name are exchanged.

## For the owner

1. **A patent check.** The a third party mining relay patent ((number removed)) has expired, but a patent attorney should confirm no family member is still in force before carriers are described as a product feature.
