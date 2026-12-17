---
title: Small boxes and routers
parent: Server
nav_order: 7
description: "Running Since on a small box such as an industrial router or a single-board computer."
---

# Small boxes and routers

<span class="label label-green">Available</span> for a server on a small Linux box that keeps its own log. <span class="label label-blue">Planned</span> for the client on a box and for a site server that keeps serving when its database is unreachable.

## A server on a small Linux box

The server runs on a small Linux machine, such as a router or industrial gateway. Its stderr often goes nowhere that lasts, so give it a log file:

```json
{
  "log": {
    "file": "/var/lib/since/log/since.log",
    "maxSizeMB": 5,
    "maxFiles": 4
  }
}
```

The server still needs a reachable database. See the [Log to a file example]({% link examples/log-to-file.md %}).

## Planned: disconnected serving

<span class="label label-blue">Planned</span>. Not built yet. The design is that a Since on a small box answers pulls from its local copy, marked stale, while its database is unreachable. Pushes would be answered `503` with detail `disconnected` and `Retry-After`, so the client keeps them pending. None of this exists yet.

## Shared Wi-Fi, no software on the router

A router that only provides a Wi-Fi network needs no Since software. Peer carrying over that network is Planned, see [Peer carrying]({% link carrying/index.md %}).
