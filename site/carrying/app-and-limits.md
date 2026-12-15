---
title: What the app shows, and limits
parent: Peer carrying
nav_order: 4
---

# What the app shows, and limits

<span class="label label-blue">Planned</span>

## Where a row came from

Each row has a source, designed as:

| Source | Meaning |
| --- | --- |
| `server` | Your own sync brought it. |
| `server-via-peer` | Server data from another device, with that device's id, the server's time of the change, and when it arrived. |
| `provisional` | A peer's edit, shown before the server decided it. Only on `merge` tables. |
| `local` | Your own edit, not yet sent. |

An app can show "dispatch from the office via Supervisor phone, as of 10:42".

## Tables and events

The design adds these:

- Per table: `partial` (true after a peer row until the next caught-up pull), and `held` (children waiting for a parent).
- Events: `peer-data`, `table-state`, `reversed` (with a reason such as `server-newer` or `revoked`), and the existing `tables-changed`.

None of these exist in the client yet.

## Known limits, from the design

The design lists these as accepted for the first version:

- Server data from a peer can be partial. A table can mix rows of different ages until the device's next real sync.
- Only rows changed within `itemDays` pass between devices.
- A peer can withhold server records, but cannot forge them, widen scope or roll a row back.
- A stolen device's edits can show on peers that have not heard of the revocation, for at most 7 days.
- A provisional row can stay unconfirmed for days if no carrier reaches the server.
- An anchor with no visitor for a month may be minutes off on its clock.
- iPhones carry only with the app open.
- Real link speeds are unknown until the first trial.

## Words

- **Anchor**: a device that stays where it has no route to the server.
- **Carrier**: a device that moves and reaches other devices.
