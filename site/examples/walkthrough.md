---
title: A supervisor's day, with a walk-through
parent: Examples
nav_order: 11
---

# A supervisor's day, with a walk-through

<span class="label label-blue">Planned</span>

{: .warning }
This is the story the design uses to explain peer carrying. Nothing in it works today. It shows what the design intends.

## The setup

- A supervisor has a phone that syncs with the office server.
- A digger has a tablet. It has had no network for an hour.
- The digger's tablet holds shift counts that it recorded. The office has a new dispatch for the digger.
- The two devices run the same app, with the same app id and database name.

## The diagram

```mermaid
flowchart LR
  SRV[Office server] <-->|sync| SUP[Supervisor phone]
  SUP <-->|radio link, when they meet| DIG[Digger tablet]
  DIG -->|edits wait until a carrier reaches the server| SRV
```

## The walk-through

1. **At the office.** The supervisor's phone syncs. It gets the latest dispatch, and it holds the server's rows as confirmed.
2. **Walking to the machine.** The phone is out of reach of the server.
3. **They meet.** The phone and the tablet connect over the link. Each side checks the other's certificate from the same server.
4. **Server data goes down.** The tablet receives the dispatch. It shows the row at once, as server data, marked "via peer", with the time it was made on the server.
5. **Edits go up.** The tablet's shift counts travel on the phone. Each edit is signed by the tablet.
6. **The supervisor returns.** The phone reaches the server. The server decides each edit as a normal push.
7. **Receipts come back.** The receipt for each edit travels back to the tablet by the same route. The tablet marks each edit as settled.

## What the screens show

- The dispatch on the tablet: "dispatch from the office via Supervisor phone, as of 10:42".
- The shift counts on the tablet stay pending until the receipt arrives.

{: .note }
The design says the receiver shows the server's row at once as confirmed server data, marked "via peer".

## What is not designed yet

The design has known limits. Real link speeds are unknown until a field trial. iPhones carry only while the app is open. Pocketed phones and background limits are not solved. The design lists these under "Known limits".
