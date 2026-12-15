# Carriers: moving and merging sync through dead zones

Status: design, decided in the review of 2026-12-15, with the items under "For the owner" still open. Nothing here is built. It replaces the proposal of the same name, whose rule "carriers only move sealed envelopes, nothing applies locally" the owner rejected as too narrow.

## In short

On a mine some machines sit for weeks where there is no network: a digger at a face, a jumbo in a heading. Trucks, loaders, the shift supervisor and fitters pass them all the time, and those devices do reach the network later, at the portal, the workshop or the crib room.

With this design:

- Devices that meet hand each other their edits and the server's data over a short-range link (Wi-Fi or Bluetooth). Data can pass through several devices before it reaches the server, and the server's answers come back the same way.
- A device shows a peer's edit straight away, marked **provisional**, so the digger operator and the supervisor see the same thing without waiting for the server.
- The server still decides. Every edit reaches the server signed by the device that made it, and the server applies its usual rules as if that device had pushed it. When the server decides differently from what the devices showed, the decision travels back the same way and every device puts the row right.
- Devices that meet pick the same winner for a row without asking the server, using a fixed rule. They also keep each other's clocks honest, because the conflict rule depends on time.
- A device only ever receives data its own access allows. Everything else it carries is locked so only the server can read it. A lost or stolen device can be cut off, and the cut-off notice itself travels device to device.

What it is not: the devices never become the database of record, never merge two edits into one row, and never run business rules.

## 1. Words used here

- **Anchor:** a device that stays in a dead zone for a long time (the digger's or jumbo's tablet).
- **Carrier:** a device that moves (a truck's tablet, the supervisor's phone). Any device can be both: an anchor carries for its visitors too.
- **Visit:** the time two devices can talk over a local link. A truck under a loader: two to four minutes. A light vehicle driving past: ten to thirty seconds. A supervisor on foot: as long as they stand there with the app open.
- **Hop:** one handover from one device to another, or to the server.
- **Edit:** one change a device made to one row, sealed and signed by that device (3.1).
- **Origin:** the device that made an edit.
- **Server:** the Since a device syncs with: the central one, or a site box running as a replication child (section 9).
- **Confirmed:** what the server has said about a row. **Provisional:** a peer's edit a device shows before the server has decided it.

## 2. What stays the same, what changes

Stays the same:

- The server's database is the database of record. Only the server decides whether an edit is written.
- The conflict rules stay `latest`, `client`, `create-only`, decided by the server against the live row, with the row's own timestamp column, exactly as for a push.
- Versions are hashes of the row. Scopes come from the origin device's claims. Since merges no field values and runs no business logic.
- A device with a network keeps syncing as it does today. Devices on protocol 3 are untouched.
- Devices never delete through sync. Deletes only come down from the server.

Changes:

- Devices hold signed edits of other devices and show some of them (section 3).
- Devices run a copy of the conflict rule locally to choose what to show (3.4). This is a prediction of the server's decision, never a decision.
- The server signs what it sends, issues device certificates, keeps a log of decided edits, and accepts edits handed in by a device other than the origin (section 7).

## 3. Edits, copies and decisions

### 3.1 The edit

When a device in carry mode has a row with a local change and is about to hand it on (at the start of a visit, or before a push), the SDK seals it into an **edit**:

| Field | What it is |
| --- | --- |
| Origin | The device id of the device that made the change |
| Seq | A counter per origin, one up for each edit, never reused |
| Table, key | Which row |
| Values | The whole row, as the device holds it (the same body a push sends today) |
| Base version | The last version the origin received from the server for that row; none for a row it created |
| Scope tag | The row's scope values, worked out from the row as the server would (6.2) |
| Made at | The origin's corrected time when it sealed the edit (section 4) |
| Clock quality | The origin's clock uncertainty at that moment (section 4) |
| Hops | Starts at 0; each device that forwards it adds 1 |
| Signature | The origin's device key over everything above except Hops |

Several local changes to one row before sealing become one edit with the latest values, as today's push sends only the row as it stands. A change after sealing is a new edit with a new seq. The edit id is (origin, seq). The origin keeps every edit it made until it holds the server's receipt for it (3.5). Every other copy anywhere is spare.

### 3.2 Three layers on every device

For each row a device in carry mode keeps:

1. **Confirmed:** the row as the server last stated it, with its version and its server position (7.2). This is today's synced row.
2. **Peer edits:** edits from other devices for this row that the server has not yet decided, as far as this device knows.
3. **Own edits:** this device's sealed edits not yet decided, and its unsealed local change, if any (today's pending row).

The app's table holds one row: the **shown row**, chosen from these layers by the device rule (3.4). The layers live in a small store the SDK keeps in the app's SQLite (`since_carry_*` tables), next to the app's tables. The app does not read or write them.

The shown row is marked with its state, which the SDK exposes per row:

| State | Meaning | Shown to the operator as |
| --- | --- | --- |
| Confirmed | The shown row is the server's | Nothing special |
| Mine, waiting | This device's own edit, not yet decided | "Waiting to send" (as today) |
| Provisional | A peer's edit, not yet decided | "From Truck 14, not yet confirmed" |

### 3.3 What a device applies from a peer, and when

A device applies a peer edit to its shown row, at the end of the visit that brought it, in one local transaction with every other item of that visit, when all of these hold:

1. The signature is good, and the origin's certificate is valid, not expired, and not revoked as far as this device knows (section 6).
2. The row's scope tag is inside both the origin's certificate scope and this device's own scope (6.2). An edit outside this device's scope is never readable here; it is carried locked (6.2).
3. The table is marked for merging in the configuration (`carry.merge: true`, sent in the scope map of 6.1), and its strategy is `latest` or `create-only`. Tables with strategy `client` are carried but never merged (3.4).
4. The edit is not already decided as far as this device knows (it holds no receipt for it, and its seq is above the origin's "decided through" mark, 3.5).
5. Its Made at is not more than `carry.maxFutureSkew` (default 10 minutes) plus both clocks' uncertainty ahead of this device's corrected time. An edit from the future is carried but not merged, and counted, so one device with a clock set to next year cannot win every row on site.
6. The device rule picks it over what is shown now.

A device never applies a peer edit over its own unsent local change: the app's pending row stays exactly as today's device contract says. The peer edit is kept in the store and shown once the local change is sealed and the rule is run again, which happens at the end of the same visit. So an operator in the middle of typing never has the row change under them.

A peer edit applied here does not make the row pending on this device. It is not this device's change, and it is never pushed by this device as its own. It goes up as the origin's signed edit, through whichever device reaches the server first.

If the operator on this device edits a provisional row, that is an ordinary local change. The app's write helper stamps it later than the row it was made from (4.3), so it wins over the peer edit everywhere, at the server too under `latest`.

### 3.4 The device rule: picking the same row without the server

All devices that hold the same confirmed row and the same set of undecided edits must show the same row, whatever order the edits arrived in. The rule is a fixed order over edits, and the shown row is the highest one that beats the confirmed row.

For a `latest` table:

1. An undecided edit beats the confirmed row when its timestamp column (the column the server compares, as the origin wrote it) is later than or equal to the confirmed row's. This is the server's own rule.
2. Among edits that beat the confirmed row, the winner is the one with the latest timestamp column; on a tie, the larger Made at; on a tie, the larger origin device id (compared as bytes); on a tie, the larger seq. Two edits never tie on all four.
3. If no edit beats the confirmed row, the confirmed row is shown.

For a `create-only` table: an edit only counts when the device holds no confirmed row for that key. Among such edits, the winner is the one with the earliest timestamp column, then the earliest Made at, then the smaller origin id, then the smaller seq: the first creation is kept, as the server keeps the first one that arrives. Once a confirmed row exists, peer edits of it are not shown (the server will answer them `conflict`).

For a `client` table: no merging. The server writes whatever arrives last, and the order in which hop-carried edits arrive at the server cannot be known by any device. Merging would show a row that the server then overwrites with an older one. Edits of `client` tables are carried up (and the origin shows its own), and the server's result comes down as usual.

Because the rule is a fixed order and each device only adds edits and server statements, devices converge: two devices that have seen the same edits and the same server statements show the same row. They differ only while one has seen something the other has not.

Where the device rule and the server can disagree, and what happens: the server compares against its live row, which may hold a back-office write no device has seen; two edits with exactly equal timestamps are decided by arrival at the server, not by the tiebreak; and a row can be rejected (scope, read-only column, a constraint). In each case the server's decision wins and comes back as in 3.5. The review accepts this: the device rule is the best prediction, the server's word is final.

### 3.5 The server's decision coming back

When an edit reaches the server (by any device, any number of hops), the server decides it as a push by the origin (7.1) and writes a **receipt**, signed by the server:

| Field | What it is |
| --- | --- |
| Edit id | (origin, seq) |
| Outcome | `applied`, `conflict`, `rejected` (with reason), `gone`, `superseded` (the origin's later edit of the same row was decided first), `refused` (revoked device, clock, see 6.4) |
| Row | For `applied` and `conflict`: the row as the server now holds it, with version and server position. For the others: the server's current row, if any, with its version and position |
| Scope tag | The row's scope, so it is only handed to devices that may read it |
| Decided at | Server time (also a time sample for section 4) |

Receipts travel down by hop like everything else, with the highest priority after revocations (5.1). Every device holding a receipt does, in one local transaction:

1. Store the receipt's row as the confirmed row if its server position is later than the one the device holds (never older over newer: a receipt can be days old when it arrives).
2. Mark the edit decided and drop it from the peer edits or own edits layer.
3. Run the device rule again. If the edit had been shown as provisional and lost at the server, the row now shows the server's row (or another undecided edit that still beats it), and the SDK raises a `reversed` event naming the row, the edit, its origin and the server's outcome, so the app can tell the operator "the change from Truck 14 was not accepted; the row is back to the office's version".
4. Stop forwarding the edit's copies and free their storage (5.4).

On the origin, a receipt settles its own edit exactly as a push result does today (the table of client core 2.4), including the rejected list.

The server also puts into every signed answer a short **decided-through** list: for each origin the device certificate allows the receiver to see, the highest seq below which every edit is decided. A device drops any edit at or below that mark, even without its receipt, and treats any copy that arrives later as already decided. This keeps reversals moving even when a particular receipt has not reached a device, because the server pages (5.5) also bring the row itself.

A device in a dead zone gets the reversal through whichever carrier brings it the receipt, the signed page, or both. Until then it keeps showing the provisional row, marked as such. A provisional row older than `carry.provisionalDays` (default 7) without a decision stays shown but is flagged "unconfirmed for 7 days", so the operator knows to check.

### 3.6 What the operators see

The operators do not see layers or receipts. They see, on the equipment tablet:

- A row marker: confirmed, waiting to send, or provisional (from which device).
- A status line: "Last news from the server: 2 h ago via Truck 14. 3 of your changes waiting, 41 confirmed today."
- A notice when one of their changes was not accepted, or a provisional row was put back, with the server's row.

The shift supervisor's phone shows the same, plus which machines it is carrying for and how old their oldest waiting change is. Shift handover uses this: the outgoing supervisor's phone hands the incoming one everything it carries at the crib room, as any visit does.

## 4. Clocks

`latest` compares the row's timestamp column, which the device writes. A tablet that has not seen server time for weeks drifts, and its edits win or lose wrongly. The devices must keep each other's clocks right without the server.

### 4.1 What every device keeps

- **Offset:** how far its own clock is from server time.
- **Uncertainty:** how wrong that offset may be, in milliseconds.
- **Rate:** how fast its own clock drifts, measured between two server time samples at least a day apart. Until measured, the SDK assumes 100 parts per million (about 9 seconds a day); after, the measured rate with 10 parts per million left over.

Corrected time is the device clock plus the offset. It never runs backwards: a correction is spread over the next minutes rather than applied as a jump, as network time does.

### 4.2 How drift is measured and corrected

- **From the server:** every signed answer carries server time. The device takes the offset from it with the request's round trip as uncertainty (half the round trip). This is the best source.
- **From a peer:** at the start of every visit the two devices exchange four timestamps over the link (sent, received, answered, received back) and get each other's offset to within half the link's round trip (a few milliseconds on Wi-Fi, tens on Bluetooth). Each also states its own uncertainty, grown since its last source at its drift rate. A device adopts the peer's time when the peer's uncertainty plus the link error is smaller than its own. Server time therefore spreads hop by hop, getting a little less exact at each hop and with age.
- **From a trusted source on the device:** a host may hand the SDK a time it trusts (GPS on a surface machine) with its uncertainty, and it is used the same way.

On a working site an anchor is visited many times a shift by carriers that were at the portal within the hour, so its uncertainty stays within a second or two. The worst case the review sized: an anchor with no visitor for 30 days at the unmeasured rate is about 4 minutes off, and it knows it is (its uncertainty says so).

### 4.3 How time is written

- The app sets a `latest` table's timestamp column through the SDK's `now()`, which returns corrected time. This is required for tables marked `carry.merge`.
- The SDK's write helper never stamps an edit earlier than one millisecond after the timestamp of the row it was made from. So an edit made after seeing a peer's edit always beats it, at every device and at the server, however wrong the clocks are.
- Every edit carries Made at and its clock uncertainty, so the server and the logs can see edits made on a poor clock. The server keeps its rule (it trusts the timestamp as sent); it refuses only relayed edits stamped more than `relay.maxFutureSkew` (default 10 minutes) ahead of the server's own time at arrival, as `refused` with reason `clock`. A device clock far in the future would otherwise win every row until someone noticed.

## 5. Moving hop to hop

### 5.1 A visit

1. **Find.** Devices announce themselves over Bluetooth Low Energy with a short rotating id. The equipment tablet also announces on any local Wi-Fi it is on (the machine's own access point, a hotspot, Wi-Fi Direct).
2. **Connect** over the best local IP link available (section 8) with TLS 1.3, both sides showing their device certificates (6.1). Bluetooth alone is used only when there is no IP link, and then only for the small items of step 5.
3. **Time and trust:** the clock exchange of 4.2, the revocation list's latest number from each side, and each side's certificate.
4. **Summaries:** each side says what it holds: per origin, the ranges of seq it holds and the decided-through marks; for pages, the anchors and cursors. Nothing is sent twice.
5. **Items, in this order,** each acknowledged on its own, so a visit cut short keeps whatever went across:
   1. Revocation notices (6.4).
   2. Receipts and decided-through marks; new certificates and scope maps for the peer (6.1).
   3. The peer's server pages, if this device holds any for it (5.5).
   4. Edits this device originated (its own outbox).
   5. Other devices' edits, oldest first.
6. **Apply:** each side, in one local transaction, stores what it received and runs the device rule for every row touched.

### 5.2 Duplicates and loops

Every item has an id: (origin, seq) for an edit, the edit id for a receipt, (anchor, start cursor) and its content hash for a page, a serial for a revocation. A device keeps the ids it has held, compactly (per origin, ranges of seq), until the item's expiry. It never takes an item it holds or has held, and the summaries of 5.1 step 4 mean it is not even offered. So an edit going round a loop of trucks stops at the first device that already has it.

At the server the same: the server keeps a log of decided edits (7.1). A copy of an edit that is already decided is answered with the stored receipt and writes nothing. An edit with a seq lower than one already decided for the same row from the same origin is `superseded`, so an old copy arriving late never overwrites the origin's newer edit.

### 5.3 How far an edit travels

An edit is forwarded until one of these:

- The device holds its receipt or a decided-through mark that covers it.
- It has made `carry.maxHops` hops (default 6). Past that it is kept, but only handed to the server or to a device that is online.
- It is older than `carry.itemDays` (default 30 days, by Made at). Then it is dropped by every device except its origin.

An origin never drops its own undecided edit. That is the guarantee that nothing is lost: copies make it faster, the origin makes it certain.

### 5.4 Storage on each device

Each device has a cap for everything it carries for others, `carry.poolMB` (default 256 MB on equipment tablets, 64 MB on phones). When full it frees space in this order:

1. Items it holds a receipt for.
2. Server pages for other devices (the server can make them again).
3. Other devices' edits, oldest first, starting with those it has already handed on most often.

Never freed: its own undecided edits, revocation notices, and the receipts for edits it still shows as provisional.

Server pages for one anchor are capped at `relay.maxSealedMB` (default 8 MB) per carrier, so a truck visiting twenty machines does not fill up on one machine that is far behind; the rest waits for the next visit.

### 5.5 The server's data going down by hop

A device's server data is its own cursor's pages. They come by hop two ways:

- **Sealed for one device:** when a carrier is online it asks the server for the pages of the anchors it expects to visit (from its own visit history, or set by the site), starting at each anchor's last known cursor (the server keeps the last one each anchor reported). The pages are signed by the server and encrypted to that anchor's device key. Any device can carry them; only the anchor can read them.
- **Shared between devices with the same scope:** a signed page names the scope fingerprint and the positions it covers. A device can hand such a page in plain to a peer whose certificate has the same scope fingerprint, and the peer applies it if it starts at the peer's cursor.

The anchor checks the signature, checks the page starts at its cursor, and applies it under the client core's ordinary rules (staging, groups, caught-up points). Pages that start elsewhere are dropped; a newer set came another way. A page row changes the confirmed layer only; the device rule then picks the shown row, so an undecided peer edit that still beats the new confirmed row stays shown.

## 6. Trust

### 6.1 Device keys and certificates

- Each device makes a key pair once, in hardware where the device has it: Android Keystore (StrongBox where present), iOS Secure Enclave. The key is P-256, because that is what both of those hold in hardware. The private key never leaves the device.
- While online, the device registers the public key (`POST /sync/device`) with its ordinary token. The server answers with a **device certificate** signed by the server: device id, public key, the token's `sub`, its scope claims, the scope fingerprint, issued, expires (`carry.certDays`, default 21 days), and a **scope map**: for each synced table, its scope columns or `scopeFk` edge, its strategy, its timestamp column and whether it is marked `carry.merge`. The device needs the map to work out scope tags and to run the device rule; it is the server's configuration, not business rules.
- A device renews its certificate by hop: a renewal request is an item like an edit, carried up; the new certificate comes back down like a receipt. An anchor visited at least once in 21 days by a carrier that reached the server in that time never lapses.
- A device whose certificate has lapsed keeps working for its operator and keeps its own edits; peers still carry its edits (locked to the server) but do not merge them, and the server decides them under the claims it registered. It is back to normal at the next renewal.
- The server's own keys: a signing key (Ed25519) and a sealing key (X25519), both in config with rotation by key id, as `auth.scopeCipher` keys are.

### 6.2 Who receives what

The rule is scope intersection: a device may read an item only if the item's scope tag is inside its own certificate's scope. The sender checks the receiver's certificate before sending anything readable.

- An edit is readable by a peer only if its row's scope tag is inside the peer's scope. Otherwise the holder locks it to the server (HPKE, RFC 9180, with the server's sealing key) before handing it over, and the peer carries it blind. Anyone holding a readable edit can lock it; this needs nothing from the origin. The edit id stays visible on the outside, for deduplication.
- An edit is merged only if its scope tag is also inside the origin's certificate scope. A device cannot author an edit outside its own scope and have peers show it; the server checks the same again.
- Receipts and their rows follow the same rule by their scope tag.
- Pages are sealed to one device or shared only with an identical scope fingerprint (5.5).
- The scope tag is worked out by the origin from the scope map: the row's own scope columns, or for a `scopeFk` table, the parent's tag, which the origin holds because it holds the parent. Pages carry each row's scope tag from protocol 4 on, so every device has its parents' tags.

So on site 12, the supervisor (site 12) and the digger (site 12, crew B) see each other's site 12 rows; a contractor's truck with only its own company's scope carries their edits locked and reads none of them.

### 6.3 Signing

- Every edit is signed by its origin's device key. Devices check it before merging; the server checks it before deciding.
- Every page, receipt, certificate, decided-through list and revocation notice is signed by the server (or by a site box under a key the central server certified for that site, section 9).
- The device that hands an edit to the server is not trusted for anything. It authenticates with its own token so the server knows who posted, and is logged as the carrier. The edit is decided under the origin's registered certificate, never the carrier's claims.
- Each device adds its id to an edit's hop list when forwarding. The list is not signed and is used only in logs and metrics.

### 6.4 Cutting off a lost or stolen device

An admin has two commands, because the two cases need opposite handling of edits still in flight:

| Command | Use it when | Its undecided edits |
| --- | --- | --- |
| `since device retire <id>` | The device is lost or broken, nobody bad has it | Still decided normally when they arrive |
| `since device revoke <id>` | It may be in the wrong hands | Refused (`refused`, reason `revoked`) when they arrive, whatever they say |

Either produces a signed **revocation notice** (serial, device id, kind, time). Notices:

- go first in every visit, to every device, whatever its scope (they hold no data);
- have no hop limit and no expiry before the revoked certificate's own expiry;
- are never evicted.

On receiving a `revoke` notice, a device stops talking to that device, drops its undecided edits, and runs the device rule again for the rows they touched (so the stolen device's provisional edits disappear on site as the notice spreads). On `retire`, it stops talking to it but keeps carrying its edits.

The window: a stolen device keeps working against peers that have not yet received the notice, at most until its certificate expires (21 days). Inside that window it can read what in-scope peers hand it and get its edits shown provisionally on those peers. The server refuses all of them once the notice is issued. Shorter `carry.certDays` shortens the window and asks for more frequent renewal by hop; that is the owner's trade (For the owner, item 3).

### 6.5 What a lost phone exposes

- The rows of its own scope, as today.
- Other devices' edits inside its own scope, which its user could see anyway once synced.
- Locked items it cannot read, and the edit ids and hop lists on their outside (which devices made changes, roughly when). That is metadata about movement on site; the review accepts it.
- Not its private key, which stays in hardware and cannot be copied off.

Nothing outside its scope is ever readable on it. The carry store sits in the app's database and is covered by the app's own storage encryption, as the app's tables are.

## 7. What the server changes

### 7.1 New and changed

| Change | What it is |
| --- | --- |
| Protocol 4 | Carry mode needs it. Protocol 3 devices keep working unchanged, and the server answers them as today. |
| `POST /sync/device` | Register a device key; answers the device certificate, the scope map and server time. |
| `POST /sync/relay` | A list of items: edits (readable or locked), renewal requests, and the anchors the carrier will visit with their cursors. Answers: a receipt per edit, renewed certificates, decided-through lists for the carrier's scope, revocation notices newer than the carrier's, and sealed pages per anchor (capped). Authenticated with the carrier's token; the carrier needs no rights over the data. A device in carry mode also pushes its own edits through it, so its direct push and a peer's copy are deduplicated in one place. |
| Edit decision | Each edit is decided by the existing push path, as a push by the origin: origin's registered claims for the scope check, the table's strategy against the live row, the base version as `version`. Plus: deduplication by edit id, `superseded` for an older seq of the same row from the same origin, `refused` for a revoked origin or a clock more than `relay.maxFutureSkew` ahead. |
| Signed pages | Pull pages, receipts and certificates carry a server signature over the scope fingerprint, the start and end positions and a content hash. Each change in a page carries its server position (comparable within one generation) and its scope tag. |
| `GET /sync/revocations` | The signed revocation notices since a given serial. Also included in every relay answer. |
| Bookkeeping tables | `since.devices` (id, sub, public key, claims and fingerprint at registration, certificate serial and expiry, status active, retired or revoked, last seen, last reported cursor); `since.edits` (origin, seq, table, document id, outcome, version, position, decided at, carrier, hop count, edit age), kept for `changes.retentionDays`. |
| Config | `relay.enabled`, `relay.maxFutureSkew`, `relay.maxSealedMB`, `carry.certDays`, per table `carry.merge` (refused by `check-config` on a `client` table), server signing and sealing keys with rotation. |
| Admin | `since device list`, `since device retire`, `since device revoke`. |
| Logs | One `relay` line per edit: origin, carrier (who posted), hop count and hop list, edit age, clock uncertainty, outcome. The push log line for a relayed edit gains `origin` and `carried_by`. |
| Metrics | Edits received, duplicates, superseded, refused by reason, edit age, hop count, receipts issued, sealed page bytes, devices per status, certificates expiring within 3 days. |
| Email report | Devices whose oldest undecided edit is older than a set age, devices not heard from in N days, revocations issued. |

### 7.2 What stays SDK-only

Everything about the visit: discovery, links, TLS between devices, summaries and the item order; the carry store and its caps and expiry; the device rule and the shown-row states; clock correction; certificate checks on peers, scope intersection and locking for the server; key creation in hardware; events (`provisional`, `reversed`, `visit`, `clock-uncertain`, `certificate-expiring`). The Go client core gains these as a package beside the sync cycle, so the logic is written once and ported like the rest of the core, and is testable in Go with simulated devices (section 10).

The hooks change: in carry mode the core needs storage of its own (the carry store), which the November decision left out ("no storage of its own"). The SDK provides it inside the app's SQLite; the app keeps owning its tables and the shown row is written to them through `Apply`, with two new kinds: `show` (write the shown row of a set of rows, not making them pending) and `unshow` (put the row back to confirmed or to the next winner after a reversal or a revocation). This is a breaking change to the hooks design and needs the owner (For the owner, item 1).

## 8. Mobile reality

### 8.1 Links

| Device | Link for bulk data | Link for small items | Background |
| --- | --- | --- | --- |
| Rugged Android equipment tablet | Wi-Fi: the machine's own access point if it has one, else the tablet's hotspot or Wi-Fi Direct, Wi-Fi Aware where the hardware has it | Bluetooth Low Energy | Always on, as an Android foreground service (type `connectedDevice`), on machine power |
| Android phone or truck tablet (carrier) | Joins the anchor's Wi-Fi or a Wi-Fi Direct group; Wi-Fi Aware where present | Bluetooth Low Energy | Foreground service while the carrier app is set to carry |
| iPhone (supervisor, carrier only) | Joins the anchor's Wi-Fi (the user approves the network once) or Multipeer Connectivity between Apple devices | Bluetooth Low Energy | Visits happen with the app open. In the background only Bluetooth works, slowly and briefly, enough for revocations, receipts and time |

The design does not depend on Google Play services (Nearby Connections) because some rugged fleets do not ship them; where they are present, the SDK may use them as one more link.

### 8.2 What a visit can move

Sized on the slower end of each link, and leaving half the time for finding and connecting:

| Visit | Usable time | Wi-Fi (about 2 MB/s) | Bluetooth only (about 20 KB/s) |
| --- | --- | --- | --- |
| Light vehicle passing | 10 s | 20 MB | 200 KB |
| Truck under a loader | 2 min | 240 MB | 2.4 MB |
| Supervisor stops, app open | 1 min | 120 MB | 1.2 MB |

An edit is typically 1 to 5 KB, a receipt under 1 KB, a revocation under 200 bytes. A shift's edits from one machine fit in a Bluetooth-only visit; a far-behind anchor's server pages need Wi-Fi.

### 8.3 What the design assumes about the equipment tablets

- Rugged Android, version 10 or later, with a hardware key store, Wi-Fi and Bluetooth Low Energy.
- Powered by the machine, so the foreground service can run all shift.
- Registered online at least once before going into the dead zone (key and first certificate).
- iOS devices are carriers, not anchors: iOS cannot keep a listening link open in the background.
- Windows tablets are not supported for visits in this design.

## 9. The site box and replication

- **A site box in disconnected serving mode** (no database of its own, serving from a copy while the central database is unreachable) cannot decide edits. In carry mode it acts as a carrier that never moves and has plenty of storage: it holds edits, receipts, revocations and sealed pages, and hands edits to the central server when its link returns. Devices that can reach it hand over and collect at it as at any visit. Pages it serves from its copy are already signed by the central server, so they need no trust in the box.
- **A site box running as a replication child (milestone 6)** is the server for its own devices: its database is their database of record, and the central server never sees those devices. It accepts `POST /sync/relay` and decides edits against its own database, signs receipts with a site key the central server certified for that site's scope, and issues certificates for its devices under the same central authority. The central server's decisions reach those devices as ordinary rows through replication and then pages, so a reversal at the centre is an ordinary server change at the site. Revocations issued centrally replicate to the site box and spread from there.
- **A site box may revoke** for its own site's devices when the central server is unreachable, under its certified site key; its notices carry the site scope and are honoured only for devices of that site.
- This is not "peer-to-peer replication without a parent", which the roadmap rules out: there is always one server that decides, and the devices only predict it.

## 10. Phasing

Carrying is built on the client core and the Android port, which are not yet built (client core packages 1 to 4 and the Kotlin Multiplatform port). The sizes below are for one engineer who knows the code, after those exist, and include tests and docs.

| Step | What ships | Tests that prove it | Size |
| --- | --- | --- | --- |
| 1. Keys and signed server data | Protocol 4; `POST /sync/device`; certificates and scope maps; signed pages with positions and scope tags; server time in answers; `since.devices`; key rotation | Signature test vectors shared with the ports; protocol 3 devices unchanged (the existing conformance suite passes as is); positions strictly rise within a generation; rotation keeps old signatures checkable | 3 weeks |
| 2. One-hop carrying, no merging | Edits, `POST /sync/relay`, `since.edits`, receipts, `superseded`, sealed pages for anchors, the carry store, visits on Android (Wi-Fi and Bluetooth), logs and metrics | Replay: every edit delivered 1 to 5 times by different carriers in random order is decided once; an old copy after a newer edit is `superseded`; a tampered edit or page is refused; a visit cut at every item boundary loses nothing; anchor round trip in two visits, one with prefetch | 7 weeks (server 2, core and simulator 2, Android links 3) |
| 3. Multi-hop, revocation and renewal by hop | Summaries, hop limits, expiry, caps and eviction, revocation notices and the two admin commands, certificate renewal by hop, clock exchange between peers | Loops: a ring and a mesh of simulated devices deliver each edit once with no item sent twice; caps hold under a flood; revocation by hop: a revoked device's edits are refused at the server and dropped on every device the notice reaches, and the notice reaches every connected device within the number of visits the simulator predicts; clock: server time spread over 5 hops stays within the stated uncertainty | 5 weeks |
| 4. Local merging | The device rule, the shown row states, `show` and `unshow`, reversal from receipts and pages, the future-skew guard, `carry.merge` in config and `check-config`, the operator events | Convergence under random visit orders: a seeded simulator with 2 to 30 devices, random edits, random clock drift and random visits; after every visit, any two devices that hold the same items show the same row; after the server has seen everything, every device shows the server's row. Reversal propagation: a back-office write, a scope rejection and a timestamp tie each reverse a provisional row on every device that showed it, including devices reached only by hop. Thousands of seeds in CI, every failing seed kept as a regression test | 6 weeks |
| 5. iOS carrier | Foreground visits over Wi-Fi and Multipeer Connectivity, Bluetooth for small items in the background, Secure Enclave keys | The conformance suite plus the visit tests of steps 2 to 4 run against the iOS port; a field test with an iPhone and two Android tablets | 3 weeks |
| 6. Site box | Disconnected serving box as a fixed carrier; replication child as a deciding server with a certified site key and site revocation | Edits handed to a box during a WAN outage land centrally after it; a reversal at the centre reaches a dead-zone device through child, box and carrier; a site revocation is refused outside its site | 4 weeks, after milestone 6 |

Total for steps 1 to 5: about 24 weeks for one engineer. Step 6 depends on milestone 6, which is deferred.

Steps 1 to 3 are useful on their own (edits leave dead zones safely through any number of hops); step 4 adds what the owner asked for; merging is not shipped before revocation by hop exists, because merging is what gives a stolen device something to gain.

## Decided in the review

Dated 2026-12-15.

1. Peers merge each other's edits locally as provisional rows; the server's decision is final and comes back by hop as signed receipts and pages. Devices never become a database of record and never merge field values.
2. Every edit is signed by its origin and decided at the server as a push by the origin, whoever delivers it. The origin keeps each edit until its receipt.
3. The device rule is a fixed order (timestamp column, then Made at, then origin id, then seq) applied over the server's own `latest` rule, and the first creation for `create-only`. Devices that hold the same items show the same row.
4. `client` tables are carried but never merged. `check-config` refuses `carry.merge` on them.
5. Clocks: each device keeps an offset, an uncertainty and a rate, corrects from the server, from peers at each visit, or from a trusted local source, and never runs backwards; the write helper always stamps an edit later than the row it was made from. Edits stamped more than 10 minutes ahead are not merged on devices and refused by the server.
6. Multi-hop by summaries and ids; 6 hops, 30 days, 256 MB on tablets and 64 MB on phones, by default; nothing a device originated is ever evicted.
7. Scope intersection for anything readable; locked to the server for everything else; pages sealed to one device or shared only between identical scopes.
8. Device keys in hardware (P-256); server signs with Ed25519 and seals with X25519; certificates last 21 days and renew by hop.
9. Two cut-off commands, `retire` and `revoke`; revocation notices go first in every visit, to every device, with no hop limit.
10. Protocol 4 for carry mode; protocol 3 devices are untouched.
11. Android equipment tablets as anchors with an always-on foreground service; iPhones as carriers with the app open; no dependence on Google Play services; Windows not supported for visits.
12. A disconnected site box is a fixed carrier; a replication child site box is the deciding server for its devices, with a certified site key that may also revoke for its site.
13. Merging ships only after revocation by hop (step 4 after step 3).

## For the owner

1. **Breaking: the client core gets storage of its own in carry mode.** The November decision was hooks only with no storage in the core. Carrying needs a store for signed edits, receipts, keys and the pool, kept by the SDK in the app's SQLite, and two new `Apply` kinds. The review sees no way to carry safely with that left to each app. Do you accept this change for carry mode (devices not in carry mode keep hooks only)?
2. **Fact: which tables carry and which merge, and their strategies.** Particularly: any table on strategy `client` (carried but never merged), and any safety table (isolations, permits, defect clearance, pre-start sign-off) where an operator acting on a provisional row that is later reversed could get hurt. The review's position is that such tables should carry but not merge; you know which tables those are.
3. **Fact: staleness limits.** How old may an anchor's data be before someone must act (a shift, a day, a week)? This sets the provisional flag age (default 7 days), the certificate lifetime (default 21 days, which is also the longest a stolen device can fool peers that have not heard of the revocation), and the email alert age.
4. **Fact: the equipment.** What the equipment tablets run (Android version, maker, whether Google Play services are present, Wi-Fi Aware support), whether the machines have their own Wi-Fi access point or mesh radio, and whether any anchor is an iPad or a Windows tablet. The link choices of section 8 rest on this.
5. **Fact: who may revoke on site.** Whether a site box may revoke its own site's devices when the central server is unreachable (decided yes above), and who at the site is allowed to run the command.
