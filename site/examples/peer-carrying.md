---
title: Peer carrying, what it will look like
parent: Examples
nav_order: 10
---

# Peer carrying: what it will look like

<span class="label label-blue">Planned</span>

{: .warning }
Nothing on this page works today. It shows the design's shape. The server side and the client core's carrying logic are not built. The radio adapters for iOS and Android are not written. Read [Peer carrying]({% link carrying/index.md %}) first.

## The server settings (design)

The design turns carrying on in the server config. The switch is `carry.enabled`, off by default. Each table chooses a mode. The design says the setting is per table under `carry`:

```json
{
  "carry": { "enabled": true, "itemDays": 30 },
  "tables": {
    "tasks": { "carry": { "mode": "carry" } },
    "shift_counts": { "carry": { "mode": "merge" } }
  }
}
```

- `carry`: the table's rows can be carried, and their edits are never shown before the server decides them. This is the default.
- `merge`: the table's edits are carried and shown as provisional before the server decides them. The design says leave tables on `carry` when a change the server may later reverse could cause harm.
- Never merge a table whose rule is `client`. `check-config` refuses it, per the design.

{: .note }
The spelling follows the design file: `carry.enabled` and `carry.itemDays` at the top, and `carry.mode` and `carry.share` inside each table. The design file is `docs/design/carrier.md` on the `design/carrier` branch. When the feature exists, check that file again.

## The app side (design)

The design has the core start every sync, and the carrier package only supplies links. The app would register links once:

```ts
// Coming with the core's carrying support. Not available yet.
client.useLinks(carrierLinks());
```

The carrier SDK's README says this call does not exist yet. The app would still add the permissions itself.

## What exists today: the link pieces

The carrier SDK has the link machinery. You can build a `LinkManager` from links today. Its constructor takes a list of links and options:

```ts
import { LinkManager } from "@since-sync/carrier-sdk";

const manager = new LinkManager([myLink], { maxConnections: 3 });
```

`start` takes an advert and the two callbacks, `connected` and `unavailable`. The core does not call it yet. A custom link is a class with the methods from the carrier SDK README:

The `Link` types come from the client's `src/link.ts`. That file is on the `feature/carrier-link` branch of since-js, not on `main`.

```ts
import type { Advert, Channel, Link, LinkEvents, PeerSighting } from "@since-sync/client";

class MyLink implements Link {
  readonly name = "my-radio";  // short and stable
  readonly priority = 15;      // higher wins when a peer is reachable on several links
  readonly maxMessage = 64 * 1024;

  async start(advert: Advert, events: LinkEvents): Promise<void> {
    // Start announcing `advert` and listening.
    // For each nearby device with a matching tag, call events.found(...).
    // When someone connects to you, call events.incoming(channel).
    // If the radio is off or refused, call events.unavailable("Why, in plain words").
  }

  async stop(): Promise<void> {
    // Stop announcing and listening, close every channel, clear every timer.
  }

  async connect(sighting: PeerSighting): Promise<Channel> {
    throw new Error("not written yet");
  }
}
```

The carrier SDK's README says that its tests use the in-memory link, not real hardware.

## Test it today

The carrier SDK's own tests run on fakes and on one computer. They are not part of the sync test, and they do not show peer carrying between devices.
