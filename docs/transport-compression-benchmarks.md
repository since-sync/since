# Transport compression: benchmark notes

A measurement pass for a future transport-compression feature. Pull responses are JSON; this compares gzip and zstd on real response payloads pulled from a customer-shaped dataset over the bootstrap and pull API, at several compression levels, for both compression and decompression. These measurements chose the design that is now built: pull and push responses are compressed with zstd at its default level when the client's `Accept-Encoding` allows it, gzip otherwise (see [Compression](reference/api/pull.md#compression)).

## What was measured

Two payload shapes, both captured as actual `pull` response bodies rather than raw database rows:

- **A typical page**: 3.6 MB, 2000 rows of ordinary columns (short strings, timestamps, small nested objects). No row exceeds 4 KB.
- **The full bootstrap set**: 1.80 GB across 18,120 rows. One configured table carries a column that holds a large base64-encoded blob (a scanned document or image) on a meaningful fraction of its rows; the largest single row observed was 1.96 MB, almost entirely that one column.

The two shapes are reported separately because they compress very differently, and conflating them would hide the reason why.

## Typical page (3.6 MB, ordinary rows)

| Tool | Level | Compressed size | Ratio | Compress time | Compress throughput | Decompress time | Decompress throughput |
| --- | --- | --- | --- | --- | --- | --- | --- |
| gzip | -6 | 576 KB | 6.26x | 63 ms | 57 MB/s | 11 ms | 328 MB/s |
| gzip | -9 | 566 KB | 6.38x | 91 ms | 40 MB/s | 12 ms | 302 MB/s |
| zstd | -3 | 401 KB | 9.00x | 38 ms | 95 MB/s | 32 ms | 114 MB/s |
| zstd | -9 | 357 KB | 10.09x | 63 ms | 57 MB/s | 26 ms | 136 MB/s |
| zstd | -19 | 316 KB | 11.43x | 1.68 s | 2.1 MB/s | 30 ms | 120 MB/s |

zstd beats gzip on both size and compression speed at every comparable level. gzip's one edge is decompression speed, 2 to 3x faster than zstd on this shape, but the absolute cost (11 to 32 ms for 3.6 MB) is a rounding error next to the network transfer it replaces.

## Full bootstrap set (1.80 GB, one wide blob column present)

| Tool | Level | Compressed size | Ratio | Compress time | Compress throughput | Decompress time | Decompress throughput |
| --- | --- | --- | --- | --- | --- | --- | --- |
| gzip | -1 | 1.16 GB | 1.56x | 44.6 s | 40 MB/s | 7.4 s | 244 MB/s |
| gzip | -6 | 1.11 GB | 1.62x | 84.9 s | 21 MB/s | 6.3 s | 287 MB/s |
| gzip | -9 | 1.11 GB | 1.62x | 123.7 s | 15 MB/s | (not measured) | |
| zstd | -1 | 1.03 GB | 1.75x | 1.3 s | 1372 MB/s | 3.0 s | 601 MB/s |
| zstd | -3 | 950 MB | 1.89x | 2.8 s | 641 MB/s | 3.2 s | 558 MB/s |
| zstd | -9 | 899 MB | 2.00x | 13.4 s | 135 MB/s | 3.6 s | 505 MB/s |
| zstd | -15 | 888 MB | 2.03x | 52.3 s | 34 MB/s | (not measured) | |

Here zstd wins on every axis: smaller output, faster to compress (2 to 1000x depending on level), and faster to decompress (gzip's typical-page advantage disappears once a blob column dominates the payload).

## Why the ratio caps around 2x on the full set, not 6 to 11x

One column, present on a meaningful share of rows in one table, holds a base64-encoded binary blob. Base64 inflates binary data by about a third and the result looks like high-entropy text to a general-purpose compressor: there is little repeated structure left to exploit. The largest single row observed was 1.96 MB, of which 1.955 MB (99.95%) was this one column; compressing that row alone got only 1.52x from gzip and 1.71x from zstd at its slowest setting, confirming the column, not the compressor, sets the ceiling.

This means transport compression is a win for ordinary rows (6 to 11x smaller) but cannot substitute for handling wide binary columns separately. A column like this is better served by excluding it from sync and fetching it through a dedicated path, or by a future large-column design, than by leaning on compression to shrink it.

## Recommendation

**zstd at level 3** as the default, if and when transport compression is implemented:

- Faster to compress than gzip at any level, on both payload shapes.
- Compresses better than gzip at any level, on both payload shapes (9.00x vs. gzip's best of 6.38x on ordinary rows; 1.89x vs. 1.62x on the blob-heavy set).
- Decompression cost on a mobile client is small in absolute terms even where gzip has a relative edge (32 ms for a 3.6 MB page).

gzip only has an argument if a target client cannot decode zstd and needs the HTTP-ubiquitous `Content-Encoding: gzip` for compatibility. If that is not a hard constraint, zstd dominates on every measured axis.

## Open items this raises

- Built: `Content-Encoding` negotiated through `Accept-Encoding` on pull and push, with no protocol change otherwise. A later run on a key-heavy dataset (48,014 rows, mostly UUIDs and short values) measured 5.0x for zstd and 4.7x for gzip, so the 9x above is the text-heavy end of the range.
- The wide-blob-column problem is tracked separately from compression; see the large-column / attachment-style sync discussion.
- These numbers are from one machine, one run each; they are useful for picking a direction, not for capacity planning.
