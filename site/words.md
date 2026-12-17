---
title: Words
nav_order: 3
description: "Plain definitions of the words the Since guide uses: scope, cursor, version, conflict rule, resync and more."
---

# Words

<span class="label label-green">Available</span> for most words. Words marked Planned belong to peer carrying.

Each word appears once here. Other pages link back to this list.

| Word | Meaning |
| --- | --- |
| **Scope** | The rule that decides which rows a device gets. It is a column, such as `team_id`. The token says which values the device holds. |
| **Token** | The signed text your auth provider issues. Since reads its claims, such as the scope, and checks its signature. Since never issues tokens. |
| **Cursor** | A string the server gives a device after each pull. The device sends it back on the next pull, so the server knows where the device stopped. Never build or read one yourself. |
| **Pull** | A device asks for the rows it does not have yet (`GET /sync/pull`). |
| **Push** | A device sends the rows it created or changed (`POST /sync/push`). |
| **Check** | A cheap question, "is anything waiting for me?" (`GET /sync/check`). |
| **Version** | A hash the server gives each row state. The device keeps it and sends it back with its next push. |
| **Client** | The device side of Since, the client SDK in your app. |
| **Conflict rule** | What the server does when a pushed row already exists in the database. There are three: `latest`, `client` and `create-only`. |
| **latest** | The row with the later timestamp wins. Your app sets the timestamp column on every write. |
| **client** | The pushed row is always written. No timestamp is compared. |
| **create-only** | A row that exists is never changed by a device. Use it for readings, inspections and signatures. |
| **Edit** | One change a device made to one row, waiting to be sent. (Planned for peer carrying: a signed change that travels with its origin.) |
| **Receipt** | The server's signed answer to one edit. (Planned.) |
| **Provisional** | A peer's edit shown before the server has decided it. (Planned.) |
| **Carrier** | A device that moves and passes data to other devices. (Planned.) |
| **Link** | A way two devices reach each other, such as Bluetooth or Wi-Fi. The carrier SDK provides links. (In development.) |
| **Match tag** | A short hash of the app id, server id and database name. Devices with a different tag never connect. (In development.) |
| **Rule set** | Settings the server signs and sends to devices for peer carrying, such as which tables merge. (Planned.) |
| **Certificate** | A signed statement from the server that a device key belongs to a device with a given scope. It lasts 7 days in the design. (Planned.) |
| **Revocation** | A signed notice that cuts off a device. (Planned.) |
