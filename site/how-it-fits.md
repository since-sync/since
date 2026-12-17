---
title: How it fits together
nav_order: 2
description: "How the Since server, the client SDK and your database fit together, in one picture and five short steps."
---

# How it fits together

<span class="label label-green">Available</span> for online sync. <span class="label label-blue">Planned</span> for devices meeting without a network.

## The three parts

- **The server** reads your database's change feed and writes each change into one table, `since.since_changes`. Devices talk only to the server, over three calls: check, pull and push.
- **The client SDK** runs inside your app. It owns the network, the tokens, the storage in your SQLite file, and every sync. Your app reads and writes its own tables with plain SQL.
- **The carrier SDK** is only the radio link. It finds nearby devices and moves bytes. It holds no tokens and makes no decisions. It is Planned for use with the client SDK and is In development.

## Online sync

```mermaid
flowchart LR
  DB[(Your database)] -->|change feed| S[Since server]
  S -->|check, pull, push| SDK[Client SDK]
  APP[Your app] -->|plain SQL| SQL[(App's SQLite file)]
  SDK -->|saves pulled rows| SQL
  SQL -->|edits| SDK
```

1. Your app writes to its SQLite file with SQL.
2. The client SDK sends the changed rows to the server (push).
3. The server writes them to your database, or keeps the database's row when the rule says so.
4. The client SDK asks the server whether anything is new (check), then fetches it (pull), and saves it to the SQLite file.

## Devices meeting without a network (Planned)

{: .status }
This is the design. None of it is built yet. See [Peer carrying]({% link carrying/index.md %}).

```mermaid
flowchart LR
  subgraph DevA[Device A]
    A1[Client SDK] --- A2[Carrier SDK]
  end
  subgraph DevB[Device B]
    B1[Client SDK] --- B2[Carrier SDK]
  end
  A2 <-->|radio link, bytes only| B2
  B1 -->|when it reaches the server| S[Server]
```

The planned steps when two devices meet, from the design:

1. **Announce.** Each device sends a short advert with a tag that matches only its own app and database.
2. **Find.** The devices see each other over the link.
3. **Connect.** The client SDK opens an encrypted session over the link. The link carries only ciphertext.
4. **Check certificates.** Each side checks the other's certificate from the same server.
5. **Exchange.** Revocation notices come first, then the rule set, then server data, then edits and receipts.
6. **Apply.** Each side saves what it received, after its own checks.
7. **Close.** The link is closed when the exchange ends.
8. **Deliver later.** Edits that the server has not yet answered travel on, until a receipt comes back.
