---
title: Conflicts
parent: Server
nav_order: 4
description: "What happens when two devices change the same row offline: the three conflict rules and how to choose one per table."
---

# Conflicts

<span class="label label-green">Available</span>

A device pushes each row whole. When that row already exists and differs, the table's rule decides whether the pushed row is written. A new row is always inserted.

| Rule | A pushed row for an existing key | Use it for |
| --- | --- | --- |
| `latest` | Written if its timestamp is later than or equal to the database row's. Otherwise the database row is kept and the device gets `conflict`. | Rows that people edit, such as tasks and work orders. |
| `client` | Always written. No timestamp is compared. | Rows where the last write should always win and no timestamp exists. |
| `create-only` | Never written. The device gets `conflict`. | Readings, inspections and signatures that devices create but never change. |

The default is `latest`, with the timestamp column named in the config:

```json
"conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
```

`"conflictResolution": "client"` and `"conflictResolution": "create-only"` are shorthand for the rule with nothing else.

## Choosing

1. Can two people edit the same row on different devices? If yes, use `latest` and set the timestamp on every local write.
2. Does a row only ever get created? Use `create-only`.
3. Is there no timestamp, and is the last write the right one? Use `client`.

## What the rules do not do

- `latest` decides whole rows. If two people edit different columns of one row, the later timestamp wins the whole row, and the other edit is lost. Store data that must survive alongside other edits as rows of its own.
- Since never alters data. Keeping the higher of two meter readings is your application's job.
- A device whose clock runs ahead wins until its clock is right.

The results side by side are on the [Conflict rules example]({% link examples/conflict-rules.md %}) page.
