---
title: Peer carrying
nav_order: 7
has_children: true
---

# Peer carrying

<span class="label label-blue">Planned</span> This section is design documentation. The server side and the client core's carrying logic are not built. The carrier SDK is In development, and it has never run on a real phone.

## What it is for

Some devices have no route to the server for an hour, a day or weeks. Other devices pass by them. Carrying lets a device pass data along when it meets another device, with no prior arrangement.

The design gives two directions of equal standing:

| | Edits going up | Server data going across and down |
| --- | --- | --- |
| What travels | A device's own changes, each signed by that device | Rows as the server last stated them, each signed by the server |
| Example in the design | A digger's shift counts reach the office on a haul truck that passes it | A supervisor syncs at the office, walks to a digger that has been offline for an hour, and the digger gets the latest dispatch at once |
| What the receiver shows | Nothing new, or the edit marked provisional where the rules allow it | The server's row, at once, as confirmed server data, marked "via peer" |

The server still decides every edit. A peer can pass on what the server or a device signed. It cannot invent, change or roll back either.

{: .note }
The design says peer carrying is for any app in any industry. The sources give the supervisor and digger case and the haul truck case as examples. They do not give a list of industries.

## Read in order

1. [Turning it on]({% link carrying/turning-on.md %}): the server settings, as designed.
2. [The carrier SDK]({% link carrying/carrier-sdk.md %}): the part that exists today.
3. [Devices and trust]({% link carrying/devices-and-trust.md %}): how devices find each other and check each other.
4. [What the app shows, and limits]({% link carrying/app-and-limits.md %}).
5. [Taking over peer carrying]({% link carrying/taking-over.md %}): for the developers who will build it.

Example: [Peer carrying, what it will look like]({% link examples/peer-carrying.md %}) and [a supervisor's day]({% link examples/walkthrough.md %}).
