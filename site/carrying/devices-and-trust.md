---
title: Devices and trust
parent: Peer carrying
nav_order: 3
---

# Devices and trust

<span class="label label-blue">Planned</span> The matching and the link pieces exist in the carrier SDK. The certificate checks and the server side are not built.

## Only devices of one app connect

Two devices connect only when they were set up with the same:

- `appId`: a name for your app, for example `com.acme.mines`. Use the same string on Android and iOS.
- server: the same server.
- database name: the same local database name.

The package turns these into an 8-byte tag. A device that announces a different tag is ignored on every link. The tag is only a filter. The real check is the certificate check after connecting.

{: .warning }
If Android and iOS builds use different `appId` strings, the devices will not see each other, and nothing tells you why. Set one string and use it in both builds. The same goes for the database name.

The design gives a `carry.database` option for apps that name their database per user, so that devices still match. The design says that option is set in the SDK options. It is not built.

## How devices find each other

The design and the carrier SDK both use these pieces:

- An advert: 25 bytes, a version, the 8-byte tag and 16 random bytes. The random bytes are new each time a link starts. They are never a device id.
- A Bonjour service name, `_since-carry._tcp`, which iOS needs listed in `NSBonjourServices`.
- Bluetooth LE for the link that always works, and slower.

## Is the other device real?

The design's trust steps:

1. Each device makes its key pair in hardware. The core does this, not the carrier package.
2. The device registers its public key with the server. The server answers with a signed certificate. It names the device and its scope, and it expires after 7 days in the design.
3. Two devices exchange certificates after they connect. Each checks the other's certificate against the server's public key.
4. Server data is signed by the server, and a receiver checks the signature, the scope and the position itself. A peer can withhold records. It cannot forge them, widen a scope or roll a row back.
5. Edits are signed by the device that made them.

## A stolen device

A stolen device's certificate lasts up to 7 days. The design gives a revocation command, `since device revoke <id>`. A revocation notice goes first in every visit. Devices that receive it drop the device's undecided edits. Applied edits stay applied until an administrator corrects them.

{: .note }
These commands are designed, not built.
