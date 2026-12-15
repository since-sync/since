# Carriers: moving and merging sync through dead zones

Status: design, decided in two sittings of the review on 2026-12-15. Peer carrying is a general capability of Since, for any app in any industry. Nothing is built. The first version is to be tried on real devices and improved from field use; defaults marked "tune later" are expected to change.

## In short

Some devices have no route to the server for days or weeks. Devices that pass by do reach it later, so the stuck device can sync through them. Examples:

- Field service: a phone in a basement or a rural area, visited by a technician who is back online later.
- Ships and remote sites: a device on a vessel or a remote site, passed by crew or a supply run.
- Clinics and disaster response: a device in a remote clinic or a disaster area, passed by staff or relief workers.
- Underground mining: a machine at a face for weeks, passed by vehicles and crews.

With carriers:

- Devices that meet hand each other edits and server data over Wi-Fi or Bluetooth. Data can pass through several devices on its way to the server, and the server's answers come back the same way.
- A device can show a peer's edit straight away, marked **provisional**. Which tables do this is set by the server, not by app code.
- The server still decides. Every edit reaches it signed by the device that made it, and is decided as if that device had pushed it. If the server decides differently, the answer travels back and every device puts the row right and tells the app.

Carriers are an **optional add-on**: a separate SDK package with its own storage, and a server feature switched on by config (`carry.enabled`, off by default). Apps that do not install the package, and servers that do not switch it on, are unchanged. The core client keeps its "hooks only, no storage" design.

**The main SDK starts every sync.** The scheduler in the main SDK decides when to sync and by which route. The add-on does not run on its own: it registers a peer route with the main SDK, and the SDK uses it when the server cannot be reached, or to hand on what it holds when a peer is near. App code never calls the add-on directly; `syncOnce()`, `notifyChanged()` and the event helper work the same with or without it.

The add-on is installed by the developer at build time (it carries native Bluetooth and Wi-Fi code and the permissions for them, which an app cannot add after it is built). After that nothing else is needed: the main SDK reads `carry.enabled` from the server's ordinary answers and turns the peer route on or off by itself. If the server has carrying on and the app lacks the add-on, the SDK raises one `carry-unavailable` event naming the package.

## 1. Words used here

- **Anchor:** a device that stays where it has no route to the server (a stationary device).
- **Carrier:** a device that moves and reaches other devices (a passing device). Any device can be both.
- **Edit:** one change a device made to one row, signed by that device.
- **Origin:** the device that made an edit.
- **Receipt:** the server's signed answer for one edit.
- **Confirmed:** a row as the server last stated it. **Provisional:** a peer's edit shown before the server has decided it.

## 2. Edits and receipts

### 2.1 The edit

Before handing on a local change, the add-on seals it into an edit: origin device id, a sequence number per origin (never reused), table and key, the whole row (the same body a push sends today), the base version the origin last received, the time it was made, the rule set version in force (section 3), and the origin's signature over all of it. The edit id is (origin, sequence number).

The origin keeps every edit it made until it holds the receipt. That is the guarantee that nothing is lost; every other copy only makes delivery faster.

### 2.2 The receipt

When an edit reaches the server, by any device and any number of hops, the server decides it through the ordinary push path as a push by the origin: the origin's claims, the table's strategy against the live row, the base version as `version`. A copy of an edit already decided gets the stored receipt and writes nothing. An older edit of a row arriving after a newer one from the same origin is answered `superseded`.

The receipt holds the edit id, the outcome (`applied`, `conflict`, `rejected`, `gone`, `superseded`, `refused`), the row as the server now holds it, and the server's signature. Receipts travel back down by hop.

Every outcome is final. An edit is never sent again after its receipt, whatever the outcome.

### 2.3 What a device does with a receipt

In one local transaction: store the server's row as the confirmed row (unless it already holds a newer one), drop the edit, and work out the shown row again (2.5). If the row had shown the edit as provisional and the server did not apply it, the row goes back to the server's row and the add-on raises a `reversed` event, so the app can say "the change from Device 14 was not accepted; the row is back to the office's version".

On the origin, the receipt settles the edit as a push result does today, including the rejected list: the operator's values are kept for the app to show, not wiped.

### 2.4 Showing a peer's edit

A device shows a peer's edit as provisional when all of these hold:

1. The signature and the origin's certificate are good, and the device has not received a revocation notice for the origin.
2. The row is inside both devices' scopes (section 5).
3. The table's mode is `merge` in the newest rule set the device holds.
4. The device has no receipt for it.
5. The edit beats what is shown now (2.5).

It never replaces the operator's own unsent change; the peer edit waits in the store until that change is sealed. A peer edit shown here is not this device's change and is never pushed as its own.

### 2.5 Which row is shown

Devices that hold the same edits must show the same row, whatever order the edits came in.

- `latest` tables: among undecided edits whose timestamp column is later than or equal to the confirmed row's, the one with the latest timestamp wins; on a tie, the larger origin id, then the larger sequence number. If none beats the confirmed row, the confirmed row is shown.
- `create-only` tables: only when no confirmed row exists; the earliest timestamp wins, same tie breaks.
- `client` tables: never merged. The server writes whatever arrives last, and no device can know that order across hops. `check-config` refuses `merge` on them.

When the server decides differently (a back-office write no device saw, an exact timestamp tie, a rejection), the server wins and the receipt puts every device right.

## 3. Rules from the server

How devices merge is set by the server as a signed **rule set** and applied by the add-on. Settings only: no conditions, no expressions, no code.

### 3.1 What a rule set holds

| Setting | Where it comes from | Values | Default |
| --- | --- | --- | --- |
| `version` | Counted by the server, one up each time the content changes | whole number | |
| `itemDays` | Config `carry.itemDays` | days a carried copy lives | 30 |
| Per table: `mode` | Config, per table `carry.mode` | `carry` (carried, never shown provisionally) or `merge` (carried and shown provisionally) | `carry` |
| Per table: strategy, timestamp column, scope columns | Copied from the table's existing sync config | | |

Merging is opt-in per table, and which tables merge is each app's choice. The developer docs advise leaving tables on `carry` where acting on a change the server may later reverse could cause harm. The rest is copied from existing config, not set twice.

### 3.2 Signing and delivery

- The server builds the rule set from config at start and on reload, signs it with its signing key, and stores each version in `since.carry_rules`.
- Devices get it at registration, in every signed server answer that finds the device on an older version, and by hop: it goes right after revocation notices in every visit.
- A device keeps only the newest version it holds, and never accepts an older one.

### 3.3 When versions differ or rules change

- Two devices that meet with different versions: the newer set crosses first, then edits. Each device always merges under the newest set it holds.
- A rule change reaches a device in a dead zone as fast as carriers visit it, like any other item. Until then the device uses its old set.
- When a device adopts a new set, it works out the shown rows again. A table turned from `merge` to `carry` loses its provisional rows (they go back to confirmed, with a `reversed` event); a table turned to `merge` starts showing peer edits it already holds.
- Edits made under old rules are not changed or re-signed. They are carried as usual and the server decides them under the rules it holds when they arrive. The rule version in the edit is for the logs only.
- In carry mode the app stamps the timestamp column of every table with the add-on's `now()` (section 4), so edits made before a table was turned to `merge` are safe to show.

## 4. Clocks

`latest` compares a timestamp the device writes, and a device that has not seen the server for weeks drifts.

- Each device keeps an offset from server time. It takes it from every server answer, and at each visit from the peer that heard from the server more recently.
- The add-on's `now()` returns corrected time and never runs backwards. Its write helper never stamps an edit earlier than the row it was made from, so a change made after seeing a peer's edit beats it everywhere.
- An edit stamped more than 10 minutes ahead of the receiver's time is carried but not shown, and the server refuses it (`refused`, reason `clock`). One device set to next year cannot win every row on site.

Drift rates and uncertainty tracking are left out of the first version (tune later, from field logs).

## 5. Trust

- Each device makes a key pair in hardware (Android Keystore, iOS Secure Enclave) and registers the public key with `POST /sync/device`. The server answers with a signed certificate (device id, scope claims, expiry 7 days), the rule set and server time. Renewal is a small item carried up and back like an edit; an anchor visited by any carrier that reached the server within the week never lapses. A lapsed device keeps working and its edits are still carried, but peers do not show them.
- A device hands a peer an edit or receipt in readable form only if the row is inside the peer's scope. Otherwise it locks it to the server's public key and the peer carries it blind. A device outside site 12 can carry its edits without reading them.
- Server pages for an anchor are fetched by a carrier while online, encrypted to that anchor, and carried; only the anchor can read them.

### 5.1 Cutting off a device, and what everyone sees

`since device revoke <id>` issues a signed revocation notice. Notices go first in every visit, to every device, and are never dropped.

| Where | What happens |
| --- | --- |
| Server | Refuses every edit of that device not yet decided (`refused`, reason `revoked`). Edits it already applied stay; `since device revoke` lists them for the admin to check, and any correction is made in the back office and flows out as a normal change. |
| A device that receives the notice | Stops talking to the device, drops its undecided edits, puts back any row that showed them, and raises `reversed` with reason `revoked`, so the app can say "changes from Device 14 were withdrawn". |
| A device that has not yet received it | Keeps showing those edits as provisional until the notice arrives or the certificate lapses (at most 7 days). |
| The revoked device, if it receives its own notice | Deletes its key, empties its carry store and stops carrying. The app's own tables are left to the app. |

A server rejection works the same way, one edit at a time: the receipt arrives, the row is put back, the app is told (2.3).

## 6. Moving hop to hop

- **A visit:** devices find each other over Bluetooth Low Energy, connect over the best local link with TLS, exchange time, then say what they hold, then send what the other lacks in this order: revocation notices, rule set, receipts and certificates, the peer's server pages, own edits, other devices' edits. Each item is acknowledged on its own, so a visit cut short keeps what went across.
- **Duplicates and loops:** every item has an id, and a device never takes an item it holds or has held. An edit going round a loop of devices stops at the first device that already has it. No hop counts or routing.
- **How long a copy lives:** until its receipt, until a newer edit of the same row from the same origin arrives, or for `itemDays` (30). `check-config` refuses an `itemDays` that is not below `changes.retentionDays` (90), so the server still remembers every edit a late copy could repeat.
- **Storage:** each device has a cap for what it carries for others (default 256 MB on larger devices, 64 MB on phones, tune later). When full it frees receipted items and server pages; if still full it takes no more of other devices' edits until space frees, rather than dropping copies it holds.

## 7. Devices and links

| Device | Role | Links | Background |
| --- | --- | --- | --- |
| Android phone or tablet | Anchor or carrier | Wi-Fi (a hotspot or Wi-Fi Direct); Bluetooth for small items | Foreground service while set to carry; a device on constant power can run it always |
| iPhone or iPad | Carrier | Joins a peer's Wi-Fi with the app open; Bluetooth | A locked iPhone in a pocket is not a visit |

Estimates, to be measured in step 1: a pass over Wi-Fi moves hundreds of MB; a brief pass over Bluetooth about 200 KB, a shift of edits. No dependence on Google Play services or on any vendor mesh library. Windows tablets are not supported for visits.

## 8. What the server adds

All behind `carry.enabled` (off by default):

- `POST /sync/device` (register a key; answers certificate, rule set, server time) and `POST /sync/relay` (a list of edits and renewals in; receipts, certificates, revocations, the rule set and sealed pages for anchors out).
- Signed pages and receipts; a signing key and a sealing key in config, rotated by key id.
- Tables `since.devices` (key, claims, status, last seen, last cursor), `since.edits` (edit id, outcome, carrier, age; kept for `changes.retentionDays`) and `since.carry_rules`.
- Config: `carry.enabled`, `carry.itemDays`, `carry.certDays`, per table `carry.mode`. Admin: `since device list`, `since device revoke`.
- A log line and metrics per relayed edit.

Protocol 3 devices and devices without the add-on are answered exactly as today.

## 9. Phasing

Built on the client core and the Android port, which come first. Sizes are for one engineer who knows the code, including tests.

| Step | What ships | How it is proved | Size |
| --- | --- | --- | --- |
| 1. One hop, carry only, Android | `carry.enabled`, device registration, signed pages and receipts, `POST /sync/relay`, the add-on's store, visits over Wi-Fi and Bluetooth. An anchor's edits leave the dead zone on a carrier and its receipts and pages come back. No merging. | Each edit delivered several times by different carriers is decided once; a tampered edit is refused; a visit cut at any point loses nothing. **Then a trial on two or three real devices of the kinds the SDK supports**, measuring real visit lengths and transfer sizes. | 6 weeks |
| 2. Many hops, revocation, rules | Copies passed on through any number of devices, expiry and storage cap, revocation notices, certificate renewal by hop, rule sets by hop, clock correction from peers | A simulated ring and mesh deliver each edit once; a revoked device's edits are refused and dropped on every device the notice reaches | 4 weeks |
| 3. Merging | Provisional rows for `merge` tables, the shown-row rule, put-back on receipts and notices, the future-clock guard | A seeded simulator with random visits: devices holding the same items show the same row, and after the server has seen everything every device shows the server's row | 4 weeks |
| 4. iPhone carrier | Foreground visits over Wi-Fi | The tests of steps 1 to 3 against the iOS port | 3 weeks |

About 17 weeks in all. Step 1 is useful alone and is the one to try on real devices. Merging comes after revocation, because merging is what gives a stolen device something to gain. Site boxes acting as carriers or deciding servers come later, with milestone 6.

## 10. What the outside research changed

The research (`carrier-research.md`) found that a mesh sync product, an embedded document database multipeer and another product all merge on devices, none lets a server take a merge back, and none carries data blind with receipts. The closest examples are the delay-tolerant networking standard (RFC 9171) and an expired a third party mining patent. So Since builds its own small layer and borrows ideas, not libraries. Its four proposals:

| Proposal | Decision |
| --- | --- |
| A rejected receipt settles an edit everywhere it travelled; never retry | Accepted (2.2, 2.3). This is the gap the research found in a document store. |
| Carriers keep an edit until receipt or expiry | Accepted, with storage full meaning "take no more" rather than "drop" (section 6). |
| Edit expiry below `retentionDays`, enforced by `check-config` | Accepted, for a different reason: deleted rows cannot come back, because Since already answers `gone` to an edit whose base version proves the row existed. The check keeps late copies inside the server's memory of decided edits. |
| Build carry and receipts before merging | Accepted (step 1), with a trial added to step 1, as the research also advised. |

## Known limits

Accepted for the first version, to be revisited from field use:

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

1. Carriers are an optional SDK add-on with its own storage, and a server feature off by default. The core client's "hooks only" design is unchanged.
2. Merge behaviour comes from a server-signed, versioned rule set: per table `mode` (`carry` or `merge`, default `carry`) plus the strategy, timestamp and scope the server already has. Delivered at registration, with server answers and by hop. The newest version a device holds always applies; old edits are decided under the server's current rules.
3. Rejection and revocation both work the plain way: a receipt or notice arrives, the row is put back, the app is told. Applied edits are never undone by sync.
4. One cut-off command, `revoke`; the separate `retire` is dropped.
5. Certificates last 7 days instead of 21, which bounds the stolen-device window.
6. The research's four proposals are accepted as in section 10.
7. Cut for simplicity: hop limits, clock drift tracking, shared pages, site-box roles, "decided through" lists. Worries go under "Known limits".
8. The first sitting's three unsafe findings: `client` tables stay never-merged (unchanged; the order of arrival over hops is unknowable); safety tables are handled by merging being opt-in per table, with no extra mechanism; the stolen-device window is shortened to 7 days and listed as a known limit.
9. Phasing is four steps, and step 1 (one hop, carry only, Android) ends in a trial.

## For the owner

1. **A patent check.** The a third party mining relay patent ((number removed)) has expired, but a patent attorney should confirm no family member is still in force before carriers are described as a product feature.
