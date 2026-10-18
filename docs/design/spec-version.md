# Spec: version encoding (v1)

Status: for approval. Once approved it is frozen: any change to the canonical bytes is a new spec version, and every row's version changes with it.

A row's `version` is a hash of its synced columns in a canonical form. The feed, pull, push and rebuild all compute it with one encoder, so the same row gives the same version whichever path read it. A device stores it and sends it back on push, where it only proves the row existed; it is never compared to decide a conflict.

v1 keeps the layout in use today ([reference](../reference/api/version.md)), so versions devices already hold stay valid. This spec adds the per-type rules for Postgres, the session settings, and the test vectors.

## Version string

`h:` followed by the first 16 bytes of SHA-256 over the canonical bytes, in lowercase hex: `h:<32 hex>`.

## Columns

Every column of the table except those listed in `exclude`, primary key included, by the database's own column name.

## Canonical bytes

For each column in byte-wise ascending name order:

```
u32 len(name) | name | u8 tag | u32 len(value) | value
```

Integers big-endian.

| Tag | Kind | Value bytes |
| --- | --- | --- |
| 0 | NULL | empty |
| 1 | boolean | `0` or `1` |
| 2 | integer | decimal digits, `-` if negative, no leading zeros, no `+`; `-0` is `0` |
| 3 | decimal | exact decimal text, leading and trailing zeros stripped; for floats, the shortest round-trip form |
| 4 | string | UTF-8 bytes, no normalization |
| 5 | bytes | the bytes |
| 6 | timestamp | RFC 3339 in UTC, fraction with trailing zeros removed, `Z` suffix |
| 7 | json | compact JSON, object keys sorted byte-wise, numbers as tags 2 and 3 write them |

An empty string is tag 4 with no bytes, never NULL.

## Postgres types

| Postgres type | Tag | Value |
| --- | --- | --- |
| `smallint`, `integer`, `bigint` | 2 | decimal |
| `numeric` | 2 if integral at any size, else 3 | exact digits; `10.00` is the integer `10`, `0.50` is `0.5` |
| `numeric` `NaN`, `Infinity`, `-Infinity` | 4 | that spelling |
| `real`, `double precision` | 2 if integral and below 10^15, else 3 | shortest round-trip decimal of the float64; `-0` is `0`; `NaN`, `Infinity`, `-Infinity` spelled so, tag 3 |
| `money` | 4 | output text with `lc_monetary = C` |
| `boolean` | 1 | |
| `text`, `varchar`, `char(n)` | 4 | as stored; `char(n)` keeps its padding |
| `uuid` | 4 | lowercase, hyphenated |
| `bytea` | 5 | raw bytes |
| `date` | 6 | that day at midnight UTC |
| `timestamp` | 6 | read as UTC |
| `timestamptz` | 6 | converted to UTC |
| `time`, `timetz` | 4 | output text (`HH:MM:SS[.fraction]`, with offset for `timetz`) |
| `interval` | 4 | output text with `IntervalStyle = postgres` |
| `json`, `jsonb` | 7 | parsed and re-serialized canonically, so key order and whitespace never matter |
| arrays of any type | 4 | the array literal as Postgres prints it (`{a,"b c"}`) |
| enums | 4 | the label |
| `inet`, `cidr`, `macaddr`, bit strings, ranges, geometric, `xml`, `tsvector`, `hstore`, composites, any other type | 4 | output text |
| domains | the base type's rule | |

## Session settings

Every connection Since opens, the replication connection included, sets:

```
DateStyle = ISO, TimeZone = UTC, IntervalStyle = postgres,
extra_float_digits = 3, lc_monetary = C, bytea_output = hex,
client_encoding = UTF8
```

so the text Postgres sends cannot vary with the server's or role's defaults.

## One input form

Both paths canonicalize from Postgres's text output: the feed receives text from `pgoutput`, and pull, push and rebuild read rows in text format. The encoder never sees driver-specific Go types, so there is one conversion per type, not two that must agree.

A value the feed reports as an unchanged TOAST value cannot be hashed from the feed alone. The entry's version is then stored as unknown; pull always sends the live version, so devices are unaffected.

## Test vectors

The v1 vector from the reference stays the contract for the layout:

Row `{ "id": 7, "name": "Ana", "ok": true, "none": null }` gives

```
00000002 6964 02 00000001 37
00000004 6e616d65 04 00000003 416e61
00000004 6e6f6e65 00 00000000
00000002 6f6b 01 00000001 31
```

Step 2 of the plan adds one vector per row of the type table, each with: the column type, the Postgres text value, the canonical tag and bytes, and the version of a one-column row. Each vector is checked against both paths (feed text and pull text) and under non-default server settings (`DateStyle = SQL, DMY`, `TimeZone = Asia/Kolkata`, `extra_float_digits = 0`), so the session settings above are proven to make them irrelevant. Cases that must be covered: `numeric` scale (`1`, `1.0`, `1.50`, a 40-digit value), `numeric` `NaN`, float `-0`, `0.1`, `1e15`, `NaN`, `Infinity`; timestamps with and without zone, before 1970 and with microseconds; `jsonb` with reordered keys and nested numbers; an empty string versus NULL; an array of text with quotes; `char(3)` padding; a 1 MB `text` value.

## Changing it

A change to the canonical bytes or to a type's rule is spec v2. On upgrade, every row's version changes: Since rebuilds `since_changes` and devices receive every row once. That makes v1 worth getting right now.
