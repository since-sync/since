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
| `time`, `timetz` | 4 | output text (`HH:MM:SS[.fraction]`, with offset for `timetz`); strings, not timestamps |
| `interval` | 4 | output text with `IntervalStyle = postgres` |
| `json`, `jsonb` | 7 | parsed and re-serialized canonically, so key order and whitespace never matter; a bare scalar is the exception below |
| arrays of any type | 4 | the array literal as Postgres prints it (`{a,"b c"}`) |
| enums | 4 | the label |
| `inet`, `cidr`, `macaddr`, bit strings, ranges, geometric, `xml`, `tsvector`, `hstore`, composites, any other type | 4 | output text |
| domains | the base type's rule | |

### v1 exception: JSON scalars

A `json` or `jsonb` value that is a bare scalar (a string, number, boolean or `null`) hashes under that scalar's own tag, as the same value in a column of the matching kind would, not under tag 7. A string is tag 4, an integral number tag 2, another number tag 3, a boolean tag 1, and a JSON `null` is tag 0, so it hashes like SQL `NULL`. Only objects and arrays are tag 7. This is how the encoder has always reduced a decoded JSON value, and v1 keeps it so versions devices already hold stay valid; it is a stated exception, not an oversight. A change would be spec v2.

## Session settings

Every connection Since opens, the replication connection included, sets:

```
DateStyle = ISO, TimeZone = UTC, IntervalStyle = postgres,
extra_float_digits = 3, lc_monetary = C, bytea_output = hex,
client_encoding = UTF8
```

so the text Postgres sends cannot vary with the server's or role's defaults.

Notes on how the settings reach the server:

- Rows are read through each column type's output function, so every path (the feed's `pgoutput` text, a `SELECT` for pull and rebuild, the `RETURNING` of push) sees Postgres's own text, never a driver's re-rendering.
- `lib/pq` forces `DateStyle` to `ISO, MDY` on its own connections. That is accepted: with the ISO style the output form of every date and time type is unaffected by the `MDY` field (it only orders the fields of input a session parses), so the text is the same as under plain `ISO`.
- `extra_float_digits` is also set directly in the DSN, because `lib/pq` sends its own value at startup and would otherwise override the one given in the connection `options`.

## One input form

Both paths canonicalize from Postgres's text output: the feed receives text from `pgoutput`, and pull, push and rebuild read rows in text format. The encoder never sees driver-specific Go types, so there is one conversion per type, not two that must agree.

A value a device pushes takes the same rule as the stored text it is compared with: a `real` is parsed at 64 bits and never rounded to `float32` on the way in, so the number pull delivered compares equal and writes nothing, while one with more precision than `real` holds is written and the database rounds it.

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

The type table below holds one vector per row of the Postgres type table, each with: the column type, the Postgres text value, the canonical tag and bytes, and the version of a one-column row. Each vector is checked against both paths (feed text and pull text) and under non-default server settings (`DateStyle = SQL, DMY`, `TimeZone = Asia/Kolkata`, `extra_float_digits = 0`), so the session settings above are proven to make them irrelevant. The same vectors are kept in `internal/version/testdata/vectors.json` and checked by a unit test that needs no database. Cases that must be covered: `numeric` scale (`1`, `1.0`, `1.50`, a 40-digit value), `numeric` `NaN`, float `-0`, `0.1`, `1e15`, `NaN`, `Infinity`; timestamps with and without zone, before 1970 and with microseconds; `jsonb` with reordered keys and nested numbers; an empty string versus NULL; an array of text with quotes; `char(3)` padding; a 1 MB `text` value.

### Type vectors

Each vector is a one-column row `{"v": value}`: the column type, the Postgres text value, the tag, the canonical bytes (hex, with spaces between the length-prefixed fields for reading), and the version. The 1 MB `text` value is the byte `78` repeated.

| Type | Postgres text | Tag | Canonical bytes of {"v": value} (hex) | Version of {"v": value} |
| --- | --- | --- | --- | --- |
| smallint | `-32768` | 2 | `00000001 76 02 00000006 2d3332373638` | `h:a5e83776de7a008a80f9aff92d5e39b6` |
| integer | `42` | 2 | `00000001 76 02 00000002 3432` | `h:6265564825e521a50829f3c44c15fbf7` |
| bigint | `9223372036854775807` | 2 | `00000001 76 02 00000013 39323233333732303336383534373735383037` | `h:99f81a075f4b463f0c6854d3f29505d8` |
| numeric | `1` | 2 | `00000001 76 02 00000001 31` | `h:d9e3065a15a3f26de9c0fc8afda9fb82` |
| numeric | `1.0` | 2 | `00000001 76 02 00000001 31` | `h:d9e3065a15a3f26de9c0fc8afda9fb82` |
| numeric | `1.50` | 3 | `00000001 76 03 00000003 312e35` | `h:1c51591dfa8d13d857d6aa3f45ea1486` |
| numeric (40 digits) | `1234567890123456789012345678901234567890` | 2 | `00000001 76 02 00000028 31323334353637383930313233343536373839303132333435363738393031323334353637383930` | `h:53114065edf654357c13d5bd6f838747` |
| numeric | `-0.000123` | 3 | `00000001 76 03 00000009 2d302e303030313233` | `h:cd15b813e0d0dd70b00f1bbf48aff0a4` |
| numeric NaN | `NaN` | 4 | `00000001 76 04 00000003 4e614e` | `h:9abcb9bfe10fa950e4c8a959a1569235` |
| numeric Infinity | `Infinity` | 4 | `00000001 76 04 00000008 496e66696e697479` | `h:71c1634f227191f33f3f52dd9889514f` |
| numeric -Infinity | `-Infinity` | 4 | `00000001 76 04 00000009 2d496e66696e697479` | `h:cba2056f7fe53a8eafa59b41d201c9f7` |
| real | `0.1` | 3 | `00000001 76 03 00000003 302e31` | `h:767c0a8fa59684dc963307288de6c49c` |
| real | `0.33333334` | 3 | `00000001 76 03 0000000a 302e3333333333333334` | `h:d8df9a4fab530e5b80d379c0489b6bc1` |
| real -0 | `-0` | 2 | `00000001 76 02 00000001 30` | `h:1d19afff2fcc5b25d6a7cac815a3e3f5` |
| double precision -0 | `-0` | 2 | `00000001 76 02 00000001 30` | `h:1d19afff2fcc5b25d6a7cac815a3e3f5` |
| double precision | `0.1` | 3 | `00000001 76 03 00000003 302e31` | `h:767c0a8fa59684dc963307288de6c49c` |
| double precision | `0.12345678901234568` | 3 | `00000001 76 03 00000013 302e3132333435363738393031323334353638` | `h:b055de0f1f81baea0ab3525aafb43738` |
| double precision | `100` | 2 | `00000001 76 02 00000003 313030` | `h:d356f412e48f6dd9c9bbed69e0dd8cb3` |
| double precision 1e15 | `1e+15` | 3 | `00000001 76 03 00000005 31652b3135` | `h:4d5aee9d3cf4f5586cd79bfbdc9013a5` |
| double precision NaN | `NaN` | 3 | `00000001 76 03 00000003 4e614e` | `h:3de0ae5c29a4f60a9055c4aa91853bab` |
| double precision Infinity | `Infinity` | 3 | `00000001 76 03 00000008 496e66696e697479` | `h:5ee6fa289b49bfad3c728499a34ed78b` |
| double precision -Infinity | `-Infinity` | 3 | `00000001 76 03 00000009 2d496e66696e697479` | `h:a29addf4cacb1acc03485a0304ce984e` |
| money | `$1,234.56` | 4 | `00000001 76 04 00000009 24312c3233342e3536` | `h:342e5753d60d88cab7f11f4c90ae48ee` |
| boolean | `t` | 1 | `00000001 76 01 00000001 31` | `h:45445f8a2c7f554b286cfae46d7ca2c5` |
| boolean | `f` | 1 | `00000001 76 01 00000001 30` | `h:1607982266b1501e5b48f235d402f327` |
| text (empty) | (empty) | 4 | `00000001 76 04 00000000` | `h:0073db32afb3460cc1084a726c516061` |
| text NULL | NULL | 0 | `00000001 76 00 00000000` | `h:c854c3825ebcb2830be66aaa6f0f7578` |
| text | `héllo` | 4 | `00000001 76 04 00000006 68c3a96c6c6f` | `h:7fb07115f8f2867d760fd13c253bddb1` |
| text (1 MB) | `x` repeated 1048576 times | 4 | `00000001 76 04 00100000 78 repeated 1048576 times` | `h:0763c7baee9e9ec758e9d440473526db` |
| varchar(20) | `Ana` | 4 | `00000001 76 04 00000003 416e61` | `h:983fdaff64b59bbb22785ac5110e27b0` |
| char(3) | `ab ` | 4 | `00000001 76 04 00000003 616220` | `h:07f9ab22349b3d78af01550497abc691` |
| uuid | `a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11` | 4 | `00000001 76 04 00000024 61306565626339392d396330622d346566382d626236642d366262396264333830613131` | `h:e21396e79c92f88486c8081fefc8e033` |
| bytea | `\x00de5c` | 5 | `00000001 76 05 00000003 00de5c` | `h:6162a48dd2566c0e1a39407a8745bc96` |
| date | `2026-10-20` | 6 | `00000001 76 06 00000014 323032362d31302d32305430303a30303a30305a` | `h:105368023d30a89a425a19c20dc55be7` |
| date (before 1970) | `1969-07-20` | 6 | `00000001 76 06 00000014 313936392d30372d32305430303a30303a30305a` | `h:851b4497d0667d597919ac8e3df3c297` |
| timestamp | `2026-10-17 10:00:00.123456` | 6 | `00000001 76 06 0000001b 323032362d31302d31375431303a30303a30302e3132333435365a` | `h:7db89301a67fdc3741d0b0847c2947e8` |
| timestamp (before 1970) | `1969-12-31 23:59:59.999999` | 6 | `00000001 76 06 0000001b 313936392d31322d33315432333a35393a35392e3939393939395a` | `h:c2707126a25960220f03c8f495901e30` |
| timestamptz | `2026-10-17 10:00:00.123456+00` | 6 | `00000001 76 06 0000001b 323032362d31302d31375431303a30303a30302e3132333435365a` | `h:7db89301a67fdc3741d0b0847c2947e8` |
| timestamptz (before 1970) | `1965-03-01 00:00:00.000001+00` | 6 | `00000001 76 06 0000001b 313936352d30332d30315430303a30303a30302e3030303030315a` | `h:3b89541718e6367c32196427871b539e` |
| time | `10:30:00.5` | 4 | `00000001 76 04 0000000a 31303a33303a30302e35` | `h:baf4cd1379f90543b31a3bcd757954b4` |
| timetz | `10:30:00+05:30` | 4 | `00000001 76 04 0000000e 31303a33303a30302b30353a3330` | `h:de679aef6d1bc66df20eee0aea1ffce2` |
| interval | `1 day 02:03:04.5` | 4 | `00000001 76 04 00000010 31206461792030323a30333a30342e35` | `h:e714c77f62a418f2ba33fe6ef07a6129` |
| json | `{"b": 1, "a": [1.50, 2]}` | 7 | `00000001 76 07 00000013 7b2261223a5b312e352c325d2c2262223a317d` | `h:4f3e74bc3a8f80df19848af5e7006ff8` |
| jsonb | `{"a": null, "b": {"x": 0.10, "y": 12345678901234567890}}` | 7 | `00000001 76 07 00000031 7b2261223a6e756c6c2c2262223a7b2278223a302e312c2279223a31323334353637383930313233343536373839307d7d` | `h:f395ac5d6830f3c2675d87ba475af89c` |
| jsonb (keys reordered) | `{"a": null, "b": {"x": 0.1, "y": 12345678901234567890}}` | 7 | `00000001 76 07 00000031 7b2261223a6e756c6c2c2262223a7b2278223a302e312c2279223a31323334353637383930313233343536373839307d7d` | `h:f395ac5d6830f3c2675d87ba475af89c` |
| text[] | `{a,"b c","d\"e"}` | 4 | `00000001 76 04 00000010 7b612c22622063222c22645c2265227d` | `h:132204b5ef93cdb6acc37ac3e8aa9d25` |
| enum | `happy` | 4 | `00000001 76 04 00000005 6861707079` | `h:01d64a17ba1c81c9c6547badbc69e540` |
| inet | `10.0.0.1` | 4 | `00000001 76 04 00000008 31302e302e302e31` | `h:3a40dcecfc1feb5e2c320191d10f2bc2` |
| domain over integer | `5` | 2 | `00000001 76 02 00000001 35` | `h:1c5f7f7eb5a40c43627aca880505c666` |

The JSON scalar exception above has its own vectors in the data file: `null` in a `json` column has the version of the `NULL` row, `"x"` is tag 4, `12` is tag 2, `1.50` is tag 3 (`1.5`) and `true` is tag 1.

## Changing it

A change to the canonical bytes or to a type's rule is spec v2. On upgrade, every row's version changes: Since rebuilds `since_changes` and devices receive every row once. That makes v1 worth getting right now.
