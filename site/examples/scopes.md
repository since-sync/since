---
title: Scopes with two tokens
parent: Examples
nav_order: 5
---

# Scopes with two tokens

<span class="label label-green">Available</span>

One server config, two tokens with different scope claims. Each device gets only the rows its token allows.

## The config

The to-do config from [To-do app]({% link examples/todo-app.md %}) already scopes by `team_id`:

```json
"defaults": {
  "scopes": { "team_id": true }
}
```

The example table holds three rows: two with `team_id` `red`, one with `blue`. The setup script adds them.

## Step 1: Make two tokens

With the same secret in the terminal:

```sh
export RED=$(python3 examples/todo/token.py red)
export BLUE=$(python3 examples/todo/token.py blue)
```

The token claim is `"scope": ["team_id:red"]` for the first, and `["team_id:blue"]` for the second.

## Step 2: Pull with each token

```sh
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $RED"
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $BLUE"
```

To print only the titles, pipe each answer through this (it also works on the quick start's `$TOKEN`):

```sh
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $RED" | python3 -c "import json,sys; print([c['row']['title'] for c in json.load(sys.stdin)['changes']])"
```

## What each device gets

| Token | Rows received |
| --- | --- |
| `red` | `Buy milk`, `Fix the gate` |
| `blue` | `Not yours` |

On a fresh example database you should see exactly those titles in the `changes` lists. If you ran other examples first, the `red` list has their rows as well. The `red` device never sees the blue row, and the blue device never sees the red rows.

## A token with two dimensions

When a table needs two scope columns, every one must match. The concepts page gives this config:

```json
"defaults": { "scopes": { "tenant_id": true, "site_id": true } }
```

With this token, a device gets only rows where both values match:

```json
{ "sub": "user-17", "scope": ["tenant_id:42", "site_id:7"] }
```

A row for tenant 42 at site 8 is not sent to this token.

## Words

**Claim**: a value inside a token. Since reads the claim named by `auth.scopeClaim`, and checks the token's signature first.
