---
title: Who sees what
parent: Server
nav_order: 3
description: "How Since decides which rows a device may read and write, from the claims in the token your app already issues."
---

# Who sees what

<span class="label label-green">Available</span>

Scopes decide which rows a device gets. A scope is a column, and the token says which values the device holds.

## Scopes from the config

```json
"defaults": { "scopes": { "tenant_id": true, "site_id": true } }
```

With that config, a device gets a row only when every scope column of its table matches the token:

```json
{ "sub": "user-17", "scope": ["tenant_id:42", "site_id:7"] }
```

- A token carries one value per dimension. A user at two sites needs two tokens, or the app picks one site at a time.
- A row whose scope column is NULL goes to nobody.
- A child table with no scope columns of its own can reach scope through a parent: `"scopeFk": { "employee_id": "employees" }`.
- Devices cannot change scope columns. Moving a row between scopes is a server-side update.

The claim name is set by `auth.scopeClaim` (default `scope`). A worked example is on the [Scopes example]({% link examples/scopes.md %}) page.

## What Since does not do

- **Per-user write rules.** Since enforces scope and nothing else. Who may edit which row, beyond scope, is your application's job.
- **Column rules.** Since never merges columns and never checks values. The old per-column conflict rules were removed from the config. To stop devices editing a column, use column grants in your database. The repository's `docs/concepts.md` shows the `REVOKE` and `GRANT` statements.
- **Judging data.** A foreign key that is not `scopeFk` is data. Since sends it as it is.

## Database row-level security

If your database uses row-level security, Since's role is subject to its policies. A policy that hides rows from Since's role hides them from every device. A policy that refuses a written row returns to the device as `rejected`, with reason `scope`.

Give Since's role the policies its devices should see through, or `BYPASSRLS` if scope columns are the only access rule. `check-config` refuses a table with row-level security on and no policy that lets Since's role read it.

## Revoking access

When a row moves to another scope, or is deleted, devices that lost access receive a delete for it, and the rows beneath it. Devices that gain access receive the row.
