---
title: Turning it on
parent: Peer carrying
nav_order: 1
---

# Turning it on

<span class="label label-blue">Planned</span>

These are the settings the design gives. They do not exist in the server yet.

## Server

- `carry.enabled`: turns carrying on. Off by default.
- `carry.itemDays`: how many days a carried copy or server record lives. The design says 30. It must be below `changes.retentionDays`, which is 90 by default. `check-config` refuses a value that is not below it.
- `carry.certDays`: named in the design's list of settings. The design gives no value for it.
- Per table, `carry.mode`: `carry` (the default) or `merge`.
- Per table, `carry.share`: whether the table's server records pass between devices. On by default.

## One rule per table

- `carry`: the table's edits are carried, and never shown before the server decides them.
- `merge`: the table's edits are carried and shown as provisional before the server decides them.
- A table on `client` conflict rules cannot merge. `check-config` refuses it.

The design advises leaving a table on `carry` where a change the server may later reverse could cause harm.

## Devices

The core on each device uses carrying only when the server says it is on. The carrier package is installed when the app is built. Nothing else is needed at run time. If the server has carrying on and no link is registered, the core raises one `carry-unavailable` event that names the package. The design says this event is raised. It does not exist in the code yet.

## Same app, same database

Two devices connect only when they run the same app against the same server and the same local database name. Read [Devices and trust]({% link carrying/devices-and-trust.md %}).
