# HTTP API

Three endpoints, all taking `Authorization: Bearer <token>`:

| Endpoint | Purpose |
| --- | --- |
| [`GET /sync/check`](pull.md#check) | Is anything waiting for this device? |
| [`GET /sync/pull`](pull.md#pull) | The changed rows, a page at a time. |
| [`POST /sync/push`](push.md) | The device's edits and new rows. |

Plus two for operators, without a token: `GET /healthz` (204 while the server runs) and `GET /metrics` (Prometheus text; see [Monitoring](../../deployment.md#monitoring)).

Every response carries a `Since-Version` header with the server build and a `Since-Protocol` header with the protocol version (3); a client sends its own `Since-Protocol` so operators can see old clients. Paths are not versioned: the protocol only adds fields and never changes the meaning of existing ones, so a client ignores fields it does not know.

Pull and push responses are compressed with zstd or gzip when the request's `Accept-Encoding` allows it; see [Compression](pull.md#compression).

Errors are JSON: `{ "error": "<code>", "detail": "<human-readable>" }`, with the codes listed on each page.

[Row versions](version.md) defines the `version` string for anyone who needs to compute one.

The same three calls are described as [OpenAPI 3.1](openapi.yaml).
