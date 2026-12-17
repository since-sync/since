---
title: Logs and monitoring
parent: Server
nav_order: 6
description: "What the Since server logs for each pull and push, how to keep logs in a file, and the metrics it exposes."
---

# Logs and monitoring

<span class="label label-green">Available</span>

Every pull and every push writes one line to the server log, at info level. Row values and scope values are never logged. A row's key is logged only on the line for a change that was rejected or came back as a conflict.

## A pull line

```json
{"time":"2026-12-13T08:14:02Z","level":"INFO","msg":"pull","sub":"ana","device":"phone-1","device_source":"token","scopes":2,"from_position":"4120","to_position":"4388","rows":268,"tables":3,"bytes":51873,"protocol":"3","duration_ms":41,"status":200}
```

`from_position` is where the device started, `start` on a first sync. `bytes` is the response body as sent.

## A push line

```json
{"time":"2026-12-13T08:14:09Z","level":"INFO","msg":"push","sub":"ana","device":"phone-1","device_source":"token","rows":3,"applied":2,"rejected":1,"conflict":0,"bytes":214,"duration_ms":18,"status":200}
```

Every change that was rejected or came back as a conflict also gets its own line, with the table, key, status, reason, the token's `sub`, and the device.

## A refused token

```json
{"time":"2026-12-14T09:02:11Z","level":"WARN","msg":"token refused","reason":"bad-signature","remote_addr":"203.0.113.9","forwarded_for":"198.51.100.7, 10.0.0.1","user_agent":"since-test/1.0","device":"phone-1","path":"/sync/pull","method":"GET","protocol":"3","token_sub":"ana","token_exp":"2026-12-14T10:00:00Z","token_fingerprint":"9f2c41aa07be"}
```

The token itself is never logged. `token_fingerprint` is the first 12 hex characters of its SHA-256, so repeated tries with one token look different from tries with many. After 20 refusal lines from one address within a minute, that address gets one summary line a minute.

## Turn on check lines

A device checks every few seconds, so its check lines are debug level and hidden by default:

```json
"log": { "checks": true }
```

## Find one device's day

```sh
grep '"device":"phone-1"' since.log
```

## Metrics

`GET /metrics` serves Prometheus text on the same port, with no token. It exposes counts and table names, never keys or values. Useful series include `since_pull_rows_total`, `since_push_rows_total` (by `status`), `since_auth_refused_total` (by `reason`), `since_feed_up`, and `since_critical_events_total`. Device ids are never labels.

## Picking it up in Grafana or Datadog

The server speaks the Prometheus text format at `/metrics` (the deployment guide in the repository says so) and writes JSON lines to its log. The steps below are how these tools usually work; they were not tested with Since:

- **Grafana.** Grafana reads from a data source. Run a Prometheus server, add one scrape job whose target is your server's address and port (for example `since.internal:8080`), then add that Prometheus as a data source in Grafana. Chart `since_pull_rows_total`, `since_push_rows_total`, `since_auth_refused_total` and `since_feed_up`.
- **Datadog.** Datadog has an OpenMetrics check that reads a Prometheus-format address. Point one instance of it at `http://your-server:8080/metrics`. For logs, set `log.file` (see below) and tell Datadog to tail that file as JSON.

Check each tool's own documentation for the exact settings.

## Log to a file, with rotation

See the [Log to a file example]({% link examples/log-to-file.md %}) for the config and the rotation rules.
