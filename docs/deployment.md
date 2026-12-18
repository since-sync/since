# Deployment

Since is a server process. The database connection comes from the environment ([configuration.md](reference/configuration.md#database-connection-environment)) and the behavior from the config file. Its state lives in your database, in one table, `since.since_changes`, which `since setup` creates (see [For the database administrator](dba.md)). The only file the server keeps is an optional local copy of that table.

## Setting up the database

`since setup` prints the SQL that creates the `since` schema, the table, its grants and the publication. It never connects. Apply it as a database administrator, with `pipefail` so that a failure in `since setup` stops the pipe into `psql`:

```sh
set -o pipefail
since setup -config since.json -role since | psql -v ON_ERROR_STOP=1 -U postgres -d mydb
```

Without `pipefail`, a failed `since setup` leaves `psql` an empty script, and the pipeline's exit status is `psql`'s. To have a DBA review it first, write it to a file: `since setup -config since.json -role since > since-setup.sql`. Running it again is safe; it only adds.

## The local journal

Each server keeps a local copy of `since_changes` in a SQLite file, `changes.localJournal` (default `since-changes.db`, relative to the working directory; `false` turns it off). It speeds up checks and page selection. It is never needed for correctness: it is filled only by reading `since_changes`, a pull reads the database whenever the copy is behind, and the copy never causes a device to download again.

| Check | What happens |
| --- | --- |
| Permissions | The file is readable by its owner alone (mode `0600`). |
| Integrity | On open, SQLite's `PRAGMA quick_check` runs over the whole file when it is up to 128 MiB, and over its header only above that, so the server starts quickly. A failed read later is followed by the whole check. |
| Damage | A damaged, unreadable or mismatched file is replaced and refilled from `since_changes`; the log says `local journal: ... rebuilding it`. Meanwhile pulls read the database. |
| Missing directory | The server creates it. If it cannot, the server warns and runs without the copy. |
| No cgo | A binary built without cgo (`CGO_ENABLED=0`, `make build-nocgo`) has no local journal at all: it needs no C compiler and can be built for any system Go supports (a Mac from Linux, a small router with `GOOS=linux GOARCH=arm`), and it starts with the line `the local journal is off: this binary was built without cgo`. Pull and check read `since_changes` in the database, which gives the same answers and costs the database more reads. Nothing else is missing; the databases' own drivers are pure Go. |
| Containers | The file can live on the container's own filesystem: losing it costs speed for a moment, nothing else. |

**Do not back it up.** It is rebuilt from the database. Back up the config, the secrets and the database (which includes `since.since_changes`).

**The `journal` config section is gone.** A config that still has it is refused at start, naming each key (`journal.path: was removed with the old journal; remove it ...`). Delete the section. `changes.retentionDays` now bounds how long deleted entries are kept, and `changes.localJournal` places the copy.

**Upgrading from the old design.** The old SQLite journal file (`since.db`, its `since.lock`, and any `since.db.corrupt-*`) is no longer read and can be deleted. Run `since setup` to create `since.since_changes`, then start the new version. The first start fills `since_changes` from your synced tables, and devices receive no changes until the fill finishes. Cursors from the old design cannot be read, so each device's first sync after the upgrade answers `409` with `detail` `malformed`, and the device pushes its pending changes and downloads its scope again. Use `since check-config` first; it says what the first start will do and the approximate row count.

## Monitoring

Devices learn what happened to their pushes from the response, but a response can be lost or ignored. Operators get the same facts three ways, all from the same events and none carrying row values:

- **Logs.** JSON lines on stderr when it is not a terminal (readable text when it is). Every sync request is one info line saying who synced, when, and how much; row values, keys and scope values are never logged. A pull line is one page:

  ```json
  {"time":"2026-12-13T08:14:02Z","level":"INFO","msg":"pull","sub":"ana","device":"phone-1","device_source":"token","scopes":2,"from_position":"4120","to_position":"4388","rows":268,"tables":3,"bytes":51873,"protocol":"3","duration_ms":41,"status":200}
  ```

  `from_position` is where the device started (`start` on a first sync), `bytes` is the response body as sent, and `pages_left` appears on the first page of a first sync, when the server could count it (an estimate). A push line adds up the request:

  ```json
  {"time":"2026-12-13T08:14:09Z","level":"INFO","msg":"push","sub":"ana","device":"phone-1","device_source":"token","rows":3,"applied":2,"rejected":1,"conflict":0,"bytes":214,"duration_ms":18,"status":200}
  ```

  Every push change that was rejected or came back `conflict` is also its own line with table, key, status, reason, the token's `sub`, and the device (from the token's `deviceClaim` when configured, else the `Since-Device` header, with `device_source` saying which). Failures (a busy or unavailable source database) carry the same `sub`, `device` and `device_source`, so one search by device tells the whole story. To see one device's day:

  ```sh
  grep '"device":"phone-1"' since.log
  ```

  A device checks every few seconds, so the check line is logged at debug level and does not show by default; set `log.checks` to `true` to log it at info level (see [`log`](reference/configuration.md#log)). Events that affect every device are logged at error level with an `event` field. `/metrics` counts the same traffic without any device label: `since_pull_rows_total`, `since_pull_bytes_total`, and `since_push_rows_total` by `status` (applied, rejected, conflict).
  **Refused tokens.** Every request to a sync route that gets a `401` or a `403` leaves one warn line, `token refused`, so an operator can see that someone tried. `reason` is the verifier's verdict: `missing`, `malformed`, `expired`, `bad-signature`, `wrong-issuer`, `wrong-audience`, `scope-missing`, `scope-invalid`, `bad-algorithm`, `unknown-key`, `not-yet-valid`, `scope-undecryptable`, `unverifiable` (Since could not fetch the keys; also logged as an error), or `tier-refused` (a `403` because the server does not take pushes). `remote_addr` is the TCP peer's address without the port. `forwarded_for` and `real_ip` are `X-Forwarded-For` and `X-Real-IP` as received: anyone can send those, so trust only `remote_addr`. `device` is the `Since-Device` header, cleaned like the request log cleans it, and `protocol` is the `Since-Protocol` header when the client sent one. When the token could be read but failed (an expired one, a wrong signature), `token_sub` and `token_exp` show what it claimed, unchecked. `token_fingerprint` is the first 12 hex characters of an HMAC-SHA-256 of the token under a random key made when the server starts, so repeated tries with one token look different from tries with many. Fingerprints compare only within one server run: after a restart the same token has another fingerprint, and nobody holding the log can test guesses of a token against it. The token, the `Authorization` header and cookies are never logged.

  ```json
  {"time":"2026-12-14T09:02:11Z","level":"WARN","msg":"token refused","reason":"bad-signature","remote_addr":"203.0.113.9","forwarded_for":"198.51.100.7, 10.0.0.1","user_agent":"since-test/1.0","device":"phone-1","path":"/sync/pull","method":"GET","protocol":"3","token_sub":"ana","token_exp":"2026-12-14T10:00:00Z","token_fingerprint":"9f2c41aa07be"}
  ```

  A flood does not flood the log. After 20 `token refused` lines from one `remote_addr` within a minute, that address gets one summary line a minute instead, `token refused, lines held back`, with `count` (all refusals that minute) and `held_back` (lines not written). When a minute ends with 20 or fewer refusals, the address gets full lines again. Behind a reverse proxy every client shares the proxy's address, which stays the bucket (anyone can send `X-Forwarded-For`), so the summary line also lists up to 8 `forwarded_for` values seen that minute, with `forwarded_for_more: true` when there were others. Across all addresses at most 100 `token refused` lines are written a minute; past that, the minute ends with one `token refused, lines held back across addresses` line with `count`, `held_back` and `addresses_tracked`, so many source addresses (IPv6, a botnet) cannot fill the log either. Every refusal is still counted in `since_auth_refused_total{reason}`. The server tracks at most 1024 addresses; the oldest are dropped first.
- **Metrics.** `GET /metrics` in the Prometheus text format, on the same port as the API:

| Series | Meaning |
| --- | --- |
| `since_push_changes_total{table,status,reason}` | Every pushed change by outcome. |
| `since_push_rows_total{status}` | Pushed rows by outcome (`applied`, `rejected`, `conflict`), from the request log. |
| `since_changes_feed_lag_seconds` | How far the feed is behind the database, in seconds. |
| `since_push_problem_devices` | Distinct devices with a push problem in the last hour. One series; which devices they are is in the log and the report. |
| `since_auth_refused_total{reason}` | Requests refused for their token or tier (`401`, `403`), by the `reason` in the `token refused` log line. Counts every refusal, including lines held back by the rate rule. |
| `since_http_requests_total{route,code}` | `check`, `pull`, `push` responses. |
| `since_pull_protocol_total{protocol}` | Pulls by the protocol the client sends in `Since-Protocol` (`2` when it sends none), so devices on an older client show. |
| `since_feed_up` | 1 while the change feed is streaming. |
| `since_feed_slot_retained_bytes` | WAL the replication slot holds back on the database server, sampled every 30 seconds. It grows while the feed is down or behind. |
| `since_feed_poll_seconds`, `since_feed_poll_rows` | SQL Server only. How long the last poll of Change Tracking took and how many changed rows it read. |
| `since_feed_split_polls_total` | SQL Server only. Polls that kept their snapshot open longer than `feed.pollSnapshotSeconds` and read the rest in fresh short snapshots. Rises after an outage. |
| `since_feed_postponed_rows` | SQL Server only. Changed rows the last poll left to the next one because they changed again while it read. Zero is normal; a number that stays above zero names a row updated faster than the poll can read it. |
| `since_feed_hot_rows_total` | SQL Server only. Rows delivered in their newest state after ten polls in a row postponed them, each with a `hot-rows` warning. Such a row is at most ten poll intervals late. |
| `since_critical_events_total{kind}` | Feed down or stopped, rebuilds needed (`rebuild-needed`), schema changes, disk low, slot at risk, and `source-unavailable`: requests failing with 503 because the source database refused or did not answer (unreachable, a revoked grant, a read-only database). |
| `since_warnings_total` | Warnings such as missing indexes. |
| `since_alert_emails_total{result}` | Alert emails sent and failed. |
| `since_log_write_errors_total` | Only with `log.file` set. Failures to write the log file, plus the lines they cost. Rises while the disk is full or read-only. See [Keeping logs on the device](#keeping-logs-on-the-device). |
| `since_process_cpu_ratio` | CPU over the last 15 seconds, as a share of the cores available. |
| `since_process_memory_bytes` | Resident memory. |
| `since_disk_free_bytes`, `since_disk_total_bytes` | Space on the local journal's disk. |
| `since_changes_purge_horizon`, `since_changes_purged_total` | The purge horizon and the entries purged. |
| `since_local_journal_behind_positions` | How far the local copy lags `since_changes`. |
| `since_push_contended_total{reason}` | Pushes answered 503 `contended`, `locked` or `busy`. |
| `since_requests_cancelled_total{route}` | Requests the device cancelled while they ran (it went offline). Logged at info as `request cancelled by the client`; not an error and not `source-unavailable`. |

  Device ids are never metric labels: a label per device would turn thousands of devices into thousands of series and burden whatever scrapes them. Counts live on `/metrics`; names live in the log and the email report.

  `/metrics` needs no token. It exposes table names and counts, never keys or values; if that is too much for your network, keep the port private and let the load balancer route only `/sync/*` and `/healthz`.

- **Email.** A scheduled report (server stats plus any push problems, sent every interval so its absence is itself an alert) and immediate notices over SMTP, configured under `alerts` ([configuration.md](reference/configuration.md#alerts)). For teams without a monitoring stack this is the whole story; teams with one can alert from `/metrics` instead and leave email off.

### Keeping logs on the device

On a small Linux router or an industrial gateway, stderr often goes nowhere that lasts. journald may keep its log in `/run`, which is gone after a reboot, and a BusyBox system may have no journal at all. The sync lines, the push rejections and the refused tokens are exactly what you want after a reboot, so Since can keep its own log file. Set `log.file` and nothing else changes: lines still go to stderr, and the file gets a copy.

```json
{
  "log": {
    "file": "/var/lib/since/log/since.log",
    "maxSizeMB": 5,
    "maxFiles": 4
  }
}
```

That keeps at most 5 MB in `since.log` and four older files of up to 5 MB each (gzip makes them much smaller on disk), so the log never takes more than about 25 MB. The directory is created if it is missing. A log file Since creates is private to the user running Since (mode `0600`, directory `0700`). Since never changes the mode of a file that is already there, so you can give an existing `since.log` group read for a log shipper and it stays so. A symbolic link at the log path is refused on Linux and macOS (the file is opened with `O_NOFOLLOW`): Since logs the failure to stderr and keeps running, and never writes through the link. The file is always JSON lines, one object per line, even when stderr is a terminal and shows text. Add `"stderr": false` to stop copying to stderr. Rotation, flushing and failures:

- **Rotation.** When a line would take `since.log` past `maxSizeMB`, Since renames it and starts a new one. Rotated files are numbered, newest first: `since.log.1.gz`, `since.log.2.gz`, up to `maxFiles`. The oldest is deleted. With `"compress": false` the names are `since.log.1`, `since.log.2` and so on. `maxAgeDays` also deletes rotated files that were last written more than that many days ago; the default `0` keeps them until `maxFiles` pushes them out.
- **If Since is killed in the middle of a rotation.** Nothing is lost and no two files get the same number. Files move up one number at a time, highest first, so a name is always free before it is used. The old file is compressed into a temporary name and only renamed to `.gz` when complete. At the worst the new `since.log` is missing for a moment, and the lines are in `since.log.1.gz`. On the next start Since finishes what was left over.
- **Flash and SD-card wear.** Since never writes to the card once per line. Lines are collected in memory and handed to the system at least once a second, and at once for every error-level line. The file is forced to disk when Since shuts down cleanly and when a rotated file is finished, and at no other time. A larger `maxSizeMB` means fewer rotations, and each rotation rewrites the whole file once to compress it, so on a card that matters for wear, prefer a larger file with fewer files over a small file that rotates every hour.
- **Power loss.** A power cut can lose up to one second of info lines that Since had not yet handed to the system. The system keeps recently written data in memory for a while before it writes it to the card (on Linux often up to 30 seconds), and Since does not force that, because forcing it is what wears flash. So after a hard power cut the end of the log may be missing by more than a second; it is never garbled, because a line is written whole.
- **If the file cannot be written** (disk full, read-only mount, directory removed), Since keeps running and serves sync as usual. It logs one error line that says so, writes to stderr from then on even if `stderr` is `false`, tries the file again once a minute, and logs one info line when it works again. `since_log_write_errors_total` counts the failures and the lines they cost. A full disk never stops sync.
- **Checking before you start.** `since check-config` refuses a log directory that is missing and cannot be created, or that the running user cannot write to. It warns when `maxSizeMB` times (`maxFiles` plus one) is more than the free space on that disk. It does not create anything.

You can also let the system rotate the file. Two ways work, and you should use one rotation or the other, not both:

1. **Let Since do it.** The settings above. Nothing else to set up.
2. **Use logrotate.** Set `log.file` and a very large `maxSizeMB` (for example 1024) so Since's own rotation never starts, and let logrotate do the work. Either style below works, and both tell Since to reopen the file with SIGHUP:

   ```
   # move and signal: the old file is renamed, Since opens a new one
   /var/lib/since/log/since.log {
       weekly
       rotate 4
       compress
       postrotate
           kill -HUP "$(pidof since)"
       endscript
   }

   # copytruncate: the file is copied and emptied in place, the signal is optional but tidy
   /var/lib/since/log/since.log {
       weekly
       rotate 4
       compress
       copytruncate
       postrotate
           kill -HUP "$(pidof since)"
       endscript
   }
   ```

   Without `log.file`, SIGHUP still stops Since as before. With it, SIGHUP only reopens the file. Use `kill -TERM` to stop. With `copytruncate`, up to a second of lines written between the copy and the truncate can be lost; that is how copytruncate works, not something Since can change.

`since rebuild` and `since purge` log to stderr only; they do not use the log file.

## Sizing

Since is light on CPU and memory; the database and the network set the limits.

**Compression.** Pull and push responses are compressed when the device asks (`Accept-Encoding`), with zstd at its default level or gzip. There is no level to configure: higher zstd levels cost many times the CPU for a few percent less data. Measured on one machine, single core ([benchmarks](transport-compression-benchmarks.md)):

| Payload | zstd compress | Decompress on the device | Size |
| --- | --- | --- | --- |
| A page of 2,000 ordinary rows (3.6 MB of JSON) | about 38 ms, 95 MB/s | about 30 ms | 5x to 9x smaller (key-heavy rows nearer 5x) |
| Rows dominated by a base64 blob column | about 640 MB/s | about 560 MB/s | about 1.9x smaller |

Plan for about one core per 100 MB/s of ordinary pull traffic, which is more than most network links carry. Slower phones decompress several times slower than the test machine, still small next to downloading the uncompressed page. Blob columns barely compress at all; exclude them from sync and fetch them separately. The preview has no optimized transport for wide rows: pages are capped by row count, not size ([Large rows](reference/api/pull.md#large-rows)).

## Docker

The image runs as an unprivileged user (uid 65532) and keeps the local journal in `/var/lib/since`, which is a declared volume. Pull the published image (linux/amd64 and linux/arm64), or build it from the repository:

```sh
docker pull ghcr.io/since-sync/since          # or a version tag, such as :v0.3.0-beta.2
docker build -t since --build-arg VERSION=$(git describe --tags --always) .
```

The commands below use the name `since`; with the published image, write `ghcr.io/since-sync/since` in its place.

Then run it with a named volume on that directory (optional: the local journal is rebuilt if it is lost):

```sh
docker volume create since-data
docker run -d --name since \
  -v since-data:/var/lib/since \
  -v "$PWD/since.json:/etc/since/since.json:ro" \
  -e SYNC_DB_TYPE=postgres -e SYNC_DB_HOST=db.internal -e SYNC_DB_NAME=app \
  -e SYNC_DB_USER=since -e SYNC_DB_PASSWORD="$SINCE_DB_PASSWORD" \
  -p 8080:8080 \
  since
```

Leave `changes.localJournal` unset in the config (it defaults to `since-changes.db`, relative to `/var/lib/since`) or give it an absolute path inside the volume.

A named volume gets the right owner automatically. A bind mount (`-v /srv/since:/var/lib/since`) needs the host directory owned by uid 65532 with mode `0700`: `sudo install -d -m 0700 -o 65532 -g 65532 /srv/since`.

Docker Desktop on macOS and Windows serves bind mounts through a file-sharing layer; use a named volume there.

### Compose

```yaml
services:
  since:
    image: since
    restart: unless-stopped
    ports: ["8080:8080"]
    environment:
      SYNC_DB_TYPE: postgres
      SYNC_DB_HOST: db.internal
      SYNC_DB_NAME: app
      SYNC_DB_USER: since
      SYNC_DB_PASSWORD: ${SINCE_DB_PASSWORD}
    volumes:
      - since-data:/var/lib/since
      - ./since.json:/etc/since/since.json:ro
    stop_grace_period: 30s

volumes:
  since-data:
```

## Kubernetes

One replica is enough; a StatefulSet with a small volume keeps the local journal across restarts:

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: since
spec:
  replicas: 1
  serviceName: since
  selector:
    matchLabels: { app: since }
  template:
    metadata:
      labels: { app: since }
    spec:
      securityContext:
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
      terminationGracePeriodSeconds: 30
      containers:
        - name: since
          image: since   # your registry's copy of the built image
          ports: [{ containerPort: 8080 }]
          envFrom:
            - secretRef: { name: since-db }
          volumeMounts:
            - { name: data, mountPath: /var/lib/since }
            - { name: config, mountPath: /etc/since, readOnly: true }
          readinessProbe:
            httpGet: { path: /healthz, port: 8080 }
          livenessProbe:
            httpGet: { path: /healthz, port: 8080 }
            initialDelaySeconds: 30
      volumes:
        - name: config
          configMap: { name: since-config }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        accessModes: [ReadWriteOnce]
        resources: { requests: { storage: 1Gi } }
```

- **Storage class:** any local or block storage will do for the local journal. Avoid network filesystems (EFS, Filestore, Azure Files) for a SQLite file; if it is slow or damaged it is replaced from the database.
- **Size:** the local journal is a copy of `since_changes`, so it grows with the number of synced documents plus the deleted entries kept for `changes.retentionDays`. The table itself is in your database; size that disk for it (see [the DBA page](dba.md#purge)).
- **More replicas.** Every instance serves pulls and pushes; one at a time, the holder of the writer lease, reads the change feed. Each instance needs its own local journal path, not a shared one. A second pod takes over the lease within `changes.leaseSeconds` of the first stopping.
- **Rolling updates** work with a Deployment: the new pod serves immediately and takes the writer lease once the old pod has released it or the lease has lapsed.

## Without containers

Run the binary under a service manager as a dedicated user, with the local journal under that user's state directory:

```ini
# /etc/systemd/system/since.service
[Unit]
Description=Since sync server
After=network-online.target
Wants=network-online.target

[Service]
User=since
StateDirectory=since
StateDirectoryMode=0700
WorkingDirectory=/var/lib/since
EnvironmentFile=/etc/since/env
ExecStart=/usr/local/bin/since serve --config /etc/since/since.json
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

`StateDirectory` creates `/var/lib/since` owned by the service user with the right mode on first start.
