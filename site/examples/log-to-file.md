---
title: Log to a file with rotation
parent: Examples
nav_order: 8
---

# Log to a file with rotation

<span class="label label-green">Available</span>

Keep the server's log in a file that survives a reboot, and let Since rotate it.

## Step 1: Pick an absolute path

Run `echo $HOME`. Use that path, plus a folder name, in the config below. The docs example uses `/var/lib/since/log/`. On a Mac, use a folder in your home directory instead, such as `$HOME/since-log/since.log` with `$HOME` replaced by the output of `echo $HOME`.

## Step 2: Add the log block to the config

Copy `examples/todo/since.json` to `since-log.json`, and add a `log` block:

```json
{
  "mode": "pull-push",
  "auth": {
    "issuer": "https://auth.example.com",
    "jwks": "secret:${SINCE_JWT_SECRET}"
  },
  "defaults": {
    "scopes": { "team_id": true },
    "conflictResolution": { "strategy": "latest", "timestamp": "updated_at" }
  },
  "tables": {
    "tasks": {}
  },
  "log": {
    "file": "/Users/you/since-log/since.log",
    "maxSizeMB": 1,
    "maxFiles": 4
  }
}
```

Replace `/Users/you/since-log/since.log` with your own absolute path. The directory is created if it is missing.

The config keys, from the reference:

- `file`: the log file. Every line goes here as JSON lines, and also to stderr.
- `maxSizeMB`: rotate when a line would take the file past this size.
- `maxFiles`: rotated files kept. The oldest is deleted.
- `compress`: gzip rotated files. It defaults to `true`.

## Step 3: Check and start

```sh
./since check-config --config since-log.json
./since serve --config since-log.json
```

You should see `ok` from the check. From the server, the log file appears.

## Step 4: Make some traffic

In a second terminal, with a token:

```sh
TOKEN=$(python3 examples/todo/token.py red)
for i in $(seq 1 8000); do curl -s -o /dev/null localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"; done
```

This takes about a minute and a half. Each pull line is about 230 bytes, so 8000 pulls are about 1.8 MB, which is more than the 1 MB limit. With fewer pulls the file stays under the limit and nothing rotates.

You should see: `ls -l` on the log folder (the folder from Step 1) shows `since.log` and at least one `since.log.1.gz`. A rotated file is a gzip copy, so `gunzip -c since.log.1.gz | tail -1` prints one JSON line.

## Step 5: Read the lines

Three samples, taken from the deployment page. A pull:

```json
{"time":"2026-12-13T08:14:02Z","level":"INFO","msg":"pull","sub":"ana","device":"phone-1","device_source":"token","scopes":2,"from_position":"4120","to_position":"4388","rows":268,"tables":3,"bytes":51873,"protocol":"3","duration_ms":41,"status":200}
```

A push:

```json
{"time":"2026-12-13T08:14:09Z","level":"INFO","msg":"push","sub":"ana","device":"phone-1","device_source":"token","rows":3,"applied":2,"rejected":1,"conflict":0,"bytes":214,"duration_ms":18,"status":200}
```

A refused token:

```json
{"time":"2026-12-14T09:02:11Z","level":"WARN","msg":"token refused","reason":"bad-signature","remote_addr":"203.0.113.9","forwarded_for":"198.51.100.7, 10.0.0.1","user_agent":"since-test/1.0","device":"phone-1","path":"/sync/pull","method":"GET","protocol":"3","token_sub":"ana","token_exp":"2026-12-14T10:00:00Z","token_fingerprint":"9f2c41aa07be"}
```

## What happens when the disk is full

The server keeps running and keeps syncing. It logs one error line, writes to stderr from then on, and tries the file again once a minute. The `since_log_write_errors_total` metric counts the failures.

## Rotation with logrotate

Use one rotation or the other, not both. For logrotate, set `maxSizeMB` to a large value such as 1024, and send `SIGHUP` after the rotation, as the deployment page shows.
