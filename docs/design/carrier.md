# Carriers: moving sync through dead zones

Status: proposal, for discussion. Nothing here is built.

## 1. The problem

On a mine, some machines sit for days or weeks where there is no network: a digger at a face, a jumbo in a heading. People and vehicles pass them all the time: haul trucks, a shift supervisor on rounds, a fitter. Those devices do reach the network, at the portal, the workshop, or the crib room.

So the data can get out, just not directly. A device that passes the machine can carry its edits to the server, and carry the server's changes back to the machine on the next visit. This is often called store and forward.

Words used here:

- **Anchor:** a device that stays in a dead zone for a long time (the digger's tablet).
- **Carrier:** a device that visits an anchor and later reaches the server (the truck's tablet, the supervisor's phone).
- **Visit:** the minutes a carrier and an anchor can talk to each other over a local link (Wi-Fi Direct, a hotspot, Bluetooth).

Two things must work:

1. **Up:** the anchor's edits reach the server, are checked against the anchor's own rights, and the anchor learns they landed.
2. **Down:** the server's changes for the anchor's scopes reach the anchor, and the anchor can check they really came from the server.

A third thing comes almost free once those exist: two devices with the same scopes (the supervisor and the digger, both on site 12) can give each other server pages directly.

## 2. What stays the same

- The server is still the only place that decides. A carrier never resolves conflicts, never applies another device's edits to the database, and never decides what an anchor may see.
- Conflict rules stay as they are (latest, client, create-only), applied by the server when the carried edits arrive.
- Scopes still come from the anchor's own claims, not the carrier's.
- A device that has a network keeps syncing exactly as today. Carrying is a fallback, not a second sync path that competes with the first.

## 3. How it works

### 3.1 Up: the anchor's edits

1. While online at any point, each device registers a device key with the server: a key pair made on the device, the public half stored by the server next to the device id, the token's `sub` and the scope claims at that moment.
2. In the dead zone, the anchor packs its pending rows into an **envelope**: the rows, an envelope id, the anchor's device id, its current cursor, and the time. It signs the envelope with its device key and encrypts it to the server's public key, so a carrier can store it but not read or change it.
3. At each visit the anchor hands its latest envelope to the carrier. A newer envelope replaces an older one on the same carrier. Several carriers may hold copies of the same envelope; that is intended, the first to arrive wins.
4. When the carrier is online it sends the envelopes it holds to a new endpoint, `POST /sync/relay`, using its own token.
5. The server decrypts, checks the anchor's signature, checks the anchor's key is still registered and not revoked, and applies the rows as a push **by the anchor**, under the anchor's registered scopes. Rows already applied from an earlier copy of the envelope are harmless repeats, as retried pushes are today.
6. The server returns a **receipt**, signed by the server: envelope id, the per-row results (applied, rejected, conflict), and the server time. The carrier holds it and gives it to the anchor at the next visit (or any carrier does: receipts go into the same pool as pages, 3.2).
7. The anchor settles its pending rows from the receipt exactly as it does from a push response today.

### 3.2 Down: the server's changes

1. When the carrier sends an anchor's envelope, the envelope carries the anchor's cursor. The server answers with **sealed pages** for the anchor: the next pages from that cursor for the anchor's scopes, signed by the server, encrypted to the anchor's device key.
2. The carrier holds them and gives them to the anchor at the next visit.
3. The anchor checks the signature, checks the pages start at its current cursor, applies them, and moves its cursor. Pages that start somewhere else are dropped (a newer set already arrived through another carrier).
4. Carriers can also prefetch: a carrier that is online and knows which anchors it usually visits (from its own visit history) asks for their pages before it leaves the network. This halves the round trip for the common case of a truck doing a regular cycle.

A full round trip (anchor edit, server decision, anchor sees the result) takes two visits without prefetch and one with it.

### 3.3 Sharing between devices with the same scopes

A server page signed with the scopes and position it covers can be given by any device that holds it to any device whose scopes are the same, without encryption to one device. The receiver checks the signature and that the page starts at its cursor. This needs no new endpoint, only signed pages (3.2) in the ordinary pull response.

## 4. Server changes

| Change | What it is |
| --- | --- |
| Device keys | `POST /sync/device` to register a public key; stored in a new bookkeeping table with device id, `sub`, scope claims, registered time, revoked flag. Revocation by an admin command. |
| Relay endpoint | `POST /sync/relay`: a list of envelopes; per envelope a receipt and sealed pages. Authenticated with the carrier's token; the carrier needs no rights over the anchor's data. |
| Signed pages | Pull pages and receipts carry a server signature over (scopes fingerprint, start position, end position, content hash). A server signing key in config, with rotation like `scopeCipher` keys. |
| Claim age | A relayed envelope is accepted only if the anchor's registered claims are younger than `relay.maxClaimAgeDays` (default 14). Older means the anchor must come online once. |
| Logs | The push log line gains `carried_by` (the carrier's device) and `envelope_age_s`. A new `relay` line per envelope. Metrics for envelopes received, duplicates, and envelope age. |
| Protocol | Version 4. Devices on version 3 keep working unchanged. |

## 5. SDK changes

Local link discovery and transfer, the envelope and receipt pool on carriers (bounded in size, oldest dropped, each item with an expiry), key registration, signature checks, sealed page apply, and a setting for whether a device may act as a carrier at all.

## 6. The hard parts

- **Clocks.** "Latest wins" uses the row's own timestamp. A tablet that has been offline for weeks has a drifting clock, and its edits will win or lose wrongly. Receipts carry server time, so the anchor can learn its offset at every visit, but the SDK must correct the timestamps it writes, and an anchor that has never been online has no offset at all. Tables using "latest" on anchor devices need this solved first.
- **Long conflicts.** Edits that wait days to arrive collide more often. The rules still decide, but the people on site will see more rejected rows. That is a product question, not a protocol one.
- **Mobile operating systems.** iOS stops background Bluetooth and Wi-Fi transfers quickly; a visit has to happen with the app in the foreground or within a short background window. Rugged Android tablets are much easier. What the equipment actually runs decides how reliable visits are.
- **Trust moved to devices.** Phones now hold other devices' data, encrypted. A lost carrier exposes nothing readable, but a security review will still ask, and the answer has to be this document.
- **Carrier storage.** A truck visiting twenty machines carries twenty envelopes and twenty sets of pages. Pages for an anchor that is far behind could be large; the server must cap sealed pages per envelope and let the rest wait for the next visit.

## 7. What it does not cover

- Multi-hop (carrier to carrier to server). One hop only in the first version.
- Anchors applying each other's edits locally before the server decides.
- Devices that have never been online. Each device registers its key once, online.

## 8. Relation to the site server

A Since server on a site box (a router or gateway with the local copy, see "Disconnected serving" in the roadmap) solves a different case: a whole site cut off from the database, with devices that can reach the box. Carriers solve machines that cannot reach anything. A mine likely needs both, and carriers can deliver to a site box exactly as to the central server, since the relay endpoint is part of Since.

## 9. Open questions for the owner

1. Which devices are anchors on the target sites, and what do they run (iOS, Android, Windows tablets)?
2. Which tables do anchors write to, and what conflict rule do those tables use?
3. How stale may an anchor's data be before someone must act (hours, a shift, days)?
4. Is this needed for the December beta, or after it?
