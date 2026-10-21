# Row version

A row's version is a hash of its synced columns in a canonical form. The server computes it whenever it reads a row; pull delivers it, and push results carry it. Push never takes it from a device. It is never stored for unchanged rows.

The canonical form exists so that the same data produces the same version regardless of which database it came from, which driver read it, which column order came back, or which process computed it. A client that computes versions locally must reproduce it exactly; the test vector at the end is the contract.

## Version string

```
h:<32 lowercase hex digits>
```

`h:` followed by the first 16 bytes of SHA-256 over the canonical bytes. Two rows with identical content have identical versions by design; that is what lets a retried insert be recognized.

## Which columns

Every column of the table except those listed in `exclude`. The primary key is included. Column names are the database's own, byte-wise.

## Canonical bytes

For each column in byte-wise ascending name order:

```
u32 len(name) | name | u8 tag | u32 len(value) | value
```

All integers big-endian. The value encoding depends on the column's value, not its declared type:

| Tag | Kind | Value bytes |
| --- | --- | --- |
| 0 | NULL | empty |
| 1 | boolean | `0` or `1` |
| 2 | integer | decimal digits, `-` prefix if negative, no leading zeros, no `+`, `-0` is `0` |
| 3 | decimal | shortest round-trip decimal, see Numbers |
| 4 | string | UTF-8 bytes, no normalization |
| 5 | bytes | the bytes |
| 6 | timestamp | RFC 3339 in UTC, fractional seconds with trailing zeros removed, `Z` suffix |
| 7 | json | compact JSON, object keys sorted byte-wise, numbers per Numbers, no whitespace |

## Numbers

Integer and decimal columns (`integer`, `bigint`, `numeric`) and numbers inside `json` columns are read as exact decimal text. An integral value is tag 2 (integer) at any size: `10`, `10.0`, `10.00` and a `NUMERIC` `10.000` all hash as the integer `10`, and `9007199254740993` keeps every digit. Any other value is tag 3 with its exact digits, leading and trailing zeros stripped (`0.50` → `0.5`), so an exact decimal never passes through binary floating point.

Floating-point columns (`real`, `double precision`) are read as IEEE doubles. An integral one below 10^15 is tag 2; any other is tag 3, the shortest decimal string that round-trips to the same `float64` (Go's `strconv.FormatFloat(f, 'g', -1, 64)`; JavaScript's `Number.prototype.toString` agrees for finite values), with `NaN`, `Infinity` and `-Infinity` spelled as such. In a pull or push response such a value travels as that string, since JSON has no such numbers; its version is unchanged.

A `numeric` holding `NaN` or an infinity, and a `money` value, are not JSON numbers: they travel and hash as strings (tag 4).

A string that looks like a number is still a string (tag 4). `"10"` and `10` are different values.

## Timestamps

Converted to UTC before formatting, so the same instant hashes the same whatever zone the driver attached. Date-only columns hash as timestamps at midnight UTC; on the wire they are plain dates (`"2026-10-20"`), which hash the same. Time-only columns (`time` and `timetz`) are strings, tag 4, exactly as Postgres prints them (`10:30:00.5`, `10:30:00+05:30`); they are not timestamps.

## Per-database notes

- **PostgreSQL**: see [Postgres session settings](#postgres-session-settings) and [Postgres types](#postgres-types) below. In short, `numeric` takes the exact-decimal path, `uuid` is a lowercase hyphenated string, `bytea` is bytes, and `json`/`jsonb` objects and arrays are tag 7, so `jsonb`'s own key reordering does not matter.
- **MongoDB**: `ObjectId` is a string of 24 lowercase hex digits. `Decimal128` is exact decimal text. `Date` is a timestamp. `Binary` is bytes. Embedded documents and arrays are tag 7. `_id` is included like any other field.
- **MySQL**: `DECIMAL` is exact decimal text; `TINYINT(1)` is an integer, not a boolean, unless the driver reports it as boolean; `JSON` is tag 7.
- **SQL Server**: `uniqueidentifier` is a lowercase string; `datetimeoffset` is converted to UTC; `bit` is boolean.

## Postgres session settings

The server reads every Postgres value as Postgres's own text output, under settings it pins on every connection it opens (the replication connection included), so the text cannot vary with the server's or role's defaults:

```
DateStyle = ISO, TimeZone = UTC, IntervalStyle = postgres,
extra_float_digits = 3, lc_monetary = C, bytea_output = hex,
client_encoding = UTF8
```

A client that computes versions from Postgres text must use the same settings. The driver `lib/pq` forces `DateStyle` to `ISO, MDY`; that is accepted, since ISO output is unaffected by the `MDY` field.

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
| `time`, `timetz` | 4 | output text (`HH:MM:SS[.fraction]`, with offset for `timetz`); strings, not timestamps |
| `interval` | 4 | output text with `IntervalStyle = postgres` |
| `json`, `jsonb` | 7 | parsed and re-serialized canonically; key order and whitespace never matter |
| arrays of any type | 4 | the array literal as Postgres prints it (`{a,"b c"}`) |
| enums | 4 | the label |
| `inet`, `cidr`, `macaddr`, bit strings, ranges, geometric, `xml`, `tsvector`, `hstore`, composites, any other type | 4 | output text |
| domains | the base type's rule | |

A `json` or `jsonb` value that is a bare scalar (a string, number, boolean or `null`) is the one exception to the `json` row: it hashes under that scalar's own tag (4, 2 or 3, 1, 0), not tag 7, so a JSON `null` hashes like SQL `NULL`. Only objects and arrays are tag 7. Arrays of any type are not JSON: they are the Postgres array literal, tag 4.

The full set of test vectors, one per row above, is in [the version spec](../../design/spec-version.md#type-vectors) and in `internal/version/testdata/vectors.json`.

## Test vector

Row `{ "id": 7, "name": "Ana", "ok": true, "none": null }` canonicalizes to these bytes (hex):

```
00000002 6964 02 00000001 37
00000004 6e616d65 04 00000003 416e61
00000004 6e6f6e65 00 00000000
00000002 6f6b 01 00000001 31
```

An implementation that produces these bytes and hashes them with SHA-256, keeping the first 16 bytes, is conformant. Changing this layout is a protocol version change.

## Diff

Two rows' differing columns are those whose canonical tag or bytes differ, plus columns present in only one row. This is the comparison push uses to find which columns of a pushed row differ from the database's row: only those are written, and a row with none is `applied` with nothing written.
