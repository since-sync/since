---
title: Taking over peer carrying
parent: Peer carrying
nav_order: 5
---

# Taking over peer carrying

<span class="label label-blue">Planned</span> For the developers who will build it. This page lists facts from the files. It gives no plan of its own.

## Where the design lives

- Branch `design/carrier` of the `since` repository.
- `docs/design/carrier.md`: the design, 367 lines.
- `docs/design/carrier-research.md`: the research the design is based on.

To read them without a checkout:

```sh
git show design/carrier:docs/design/carrier.md
git show design/carrier:docs/design/carrier-research.md
```

## What exists

**The carrier SDK repository** (`carrier-sdk`, branch `main`). It is `@since-sync/carrier-sdk`, version `0.1.0-dev.0`, marked private. Its folders are `src/wire`, `src/manager`, `src/stream`, `src/ble`, `src/testing`, plus `src/clock.ts`, `src/contract.ts`, `src/index.ts` and `src/node.ts`. The README and `docs/design.md` describe it. Its tests run with:

```sh
git clone https://github.com/since-sync/carrier-sdk
cd carrier-sdk
npm ci
npm run check
npm test
```

You should see `npm run check` end with no error, and `npm test` print `# pass 153` and `# fail 0` (the count grows as tests are added). It needs Node 22 or later, as the repository's CI does. The package does not need the client repository to build or test.

**The link contract** is in the client repository, `since-js`, branch `feature/carrier-link`, file `src/link.ts`. It defines the `Advert`, `PeerSighting`, `Channel`, `LinkEvents`, `Link`, `LinkSet` and `LinkSetEvents` types. The carrier SDK keeps a copy in `src/contract.ts`.

## What does not exist

- **The server side.** The design's section 9 lists it: `carry.enabled`, `POST /sync/device`, `POST /sync/relay`, signed pages and records, tables `since.devices`, `since.edits` and `since.carry_rules`. None of it is in the code.
- **The client core's carrying logic.** The design asks for a `peer` kind of `Apply`, a position on each pulled change, and carry tables. The client repository's `main` branch has none of this.
- **The native radio adapters** for iOS and Android. The carrier README says they are not written, so the BLE and Wi-Fi links run only in tests and on one computer.
- **`client.useLinks(carrierLinks())`.** The carrier README says it is not available.
- **Testing on a real phone.** Nothing has run on a real phone.

## The owner's decisions

From the design, section "Decided by the owner (2026-12-15)". The design says these win over earlier sittings:

1. Peer carrying is general, not mining only. The main SDK starts every sync. Server data travels peer to peer as well as edits going up. The core owns tokens and all carrying logic. The carrier package is a link helper only: it finds devices, opens a connection, and moves bytes.
2. Devices connect only if they run the same app and database name. The design adds one `appId` option for apps whose Android and iOS identifiers differ, and one `carry.database` option for apps that name the database per user. Only tables both sides have under the same name are exchanged.

## The phasing, from the design

| Step | What ships | How it is proved | Size |
| --- | --- | --- | --- |
| 1. Both directions, carry only, Android | `carry.enabled`, device registration, signed pages, receipts and server records, `POST /sync/relay`, the core's carry tables and server copy, the carrier package as the Wi-Fi and Bluetooth link. No merging. | Each edit delivered by different carriers is decided once. A tampered edit or record is refused. A cut visit loses nothing. A seeded simulator. Then a trial on two or three real devices. | 9 weeks |
| 2. Many hops for edits, revocation, rules | Edits passed on through any number of devices, expiry and storage cap, revocation notices, certificate renewal by hop, rule sets by hop, clock correction | A simulated ring and mesh deliver each edit once. A revoked device's edits are refused on every device the notice reaches. | 4 weeks |
| 3. Merging | Provisional rows for `merge` tables, the shown-row rule, put-back on receipts, notices and newer server rows, the future-clock guard | A seeded simulator with random visits. | 4 weeks |
| 4. iPhone carrier | Foreground visits over Wi-Fi | The tests of steps 1 to 3 against the iOS port | 3 weeks |

The design says about 20 weeks in all, for one engineer who knows the code, including tests.

## The open item

The design's "For the owner" section, item 1: a patent check. The a third party mining relay patent ((number removed)) has expired. The design says a patent attorney should confirm that no family member is still in force before carriers are described as a product feature.

## Where to start

1. Read `docs/design/carrier.md` from the top, then the owner's decisions.
2. Run the carrier SDK's tests.
3. Read `src/link.ts` on `feature/carrier-link`.
4. Step 1 of the phasing is the first build target. The design says it is built on the client core and the Android port, which come first.
