# Deployment

Since is one process with one journal file. The database connection comes from the environment ([configuration.md](reference/configuration.md#database-connection-environment)), the behavior from the config file, and the journal is the only state the server keeps.

## The journal

The journal records which rows changed, never what they contain: table, primary key, operation, scope values, and the row's version hash. Push relies on it to tell a new row from one the server deleted, so it is guarded before the server starts:

| Check | What happens |
| --- | --- |
| Permissions | The file is created `0600` in a `0700` directory. A journal that group or others can read is refused, with the `chmod` that fixes it. |
| Integrity | SQLite's `quick_check` runs on start. A damaged journal is moved aside as `since.db.corrupt-<time>` for inspection and a fresh one starts. |
| One writer | The server takes an exclusive lock on the journal's directory (a `since.lock` file beside the journal) and holds it while it runs. Two servers need two directories, not just two file names. A second server pointed at the same journal waits, serving nothing and opening no database connections, until the first stops. |
| Network filesystems | NFS, SMB, CIFS, and cluster filesystems are refused: SQLite's locking is not reliable there and corruption is silent. Use local or block storage. |
| Containers | When the server runs in a container and the journal is on the container's own filesystem, it logs a warning on every start naming the volume to mount. |

**Losing the journal is safe and costs a re-sync.** A new or replaced journal starts a new epoch. Every client cursor belongs to the old one, so the next pull returns `409 cursor-too-old` and the client bootstraps. Its pending pushes are decided as usual meanwhile; push never answers 409. No change is skipped, and an edit to a deleted row still comes back `gone`. What it costs is every device downloading its whole scope again, and the memory of deleted keys: a create a device retries for a row deleted before the loss is written again. That is why the journal belongs on storage that survives a redeploy.

**Do not back it up, and never restore it.** A restored journal is older than the replication slot it was paired with. The server notices that on start (the slot's position is ahead of the journal's) and starts a new epoch anyway, so a restore buys nothing over losing the file. Back up the config and the secrets; let the journal be recreated.

## Monitoring

Devices learn what happened to their pushes from the response, but a response can be lost or ignored. Operators get the same facts three ways, all from the same events and none carrying row values:

- **Logs.** JSON lines on stderr when it is not a terminal (readable text when it is). Every push change that was rejected, came back `conflict`, or lost a column to a conflict rule is one line with table, key, status, reason, the token's `sub`, and the device (from the token's `deviceClaim` when configured, else the `Since-Device` header, with `device_source` saying which). Events that affect every device are logged at error level with an `event` field.
- **Metrics.** `GET /metrics` in the Prometheus text format, on the same port as the API:

| Series | Meaning |
| --- | --- |
| `since_push_changes_total{table,status,reason}` | Every pushed change by outcome. |
| `since_push_overridden_columns_total{table}` | Device values that lost to a conflict rule. |
| `since_push_problem_devices` | Distinct devices with a push problem in the last hour. One series; which devices they are is in the log and the report. |
| `since_http_requests_total{route,code}` | `check`, `pull`, `push` responses. |
| `since_feed_up` | 1 while the change feed is streaming. |
| `since_feed_entries_total` | Journal entries appended by the feed. |
| `since_feed_slot_retained_bytes` | WAL the replication slot holds back on the database server, sampled every 30 seconds. It grows while the feed is down or behind. |
| `since_critical_events_total{kind}` | Feed down or stopped, epoch rotations, damaged journal, schema changes, disk low, slot at risk, and `source-unavailable`: requests failing with 503 because the source database refused or did not answer (unreachable, a revoked grant, a read-only database). |
| `since_warnings_total` | Warnings such as missing indexes. |
| `since_alert_emails_total{result}` | Alert emails sent and failed. |
| `since_process_cpu_ratio` | CPU over the last 15 seconds, as a share of the cores available. |
| `since_process_memory_bytes` | Resident memory. |
| `since_journal_bytes` | Journal size on disk, including its WAL. |
| `since_disk_free_bytes`, `since_disk_total_bytes` | Space on the journal's disk. |

  Device ids are never metric labels: a label per device would turn thousands of devices into thousands of series and burden whatever scrapes them. Counts live on `/metrics`; names live in the log and the email report.

  `/metrics` needs no token. It exposes table names and counts, never keys or values; if that is too much for your network, keep the port private and let the load balancer route only `/sync/*` and `/healthz`.

- **Email.** A scheduled report (server stats plus any push problems, sent every interval so its absence is itself an alert) and immediate notices over SMTP, configured under `alerts` ([configuration.md](reference/configuration.md#alerts)). For teams without a monitoring stack this is the whole story; teams with one can alert from `/metrics` instead and leave email off.

## Sizing

Since is light on CPU and memory; the database and the network set the limits.

**Compression.** Pull and push responses are compressed when the device asks (`Accept-Encoding`), with zstd at its default level or gzip. There is no level to configure: higher zstd levels cost many times the CPU for a few percent less data. Measured on one machine, single core ([benchmarks](transport-compression-benchmarks.md)):

| Payload | zstd compress | Decompress on the device | Size |
| --- | --- | --- | --- |
| A page of 2,000 ordinary rows (3.6 MB of JSON) | about 38 ms, 95 MB/s | about 30 ms | 5x to 9x smaller (key-heavy rows nearer 5x) |
| Rows dominated by a base64 blob column | about 640 MB/s | about 560 MB/s | about 1.9x smaller |

Plan for about one core per 100 MB/s of ordinary pull traffic, which is more than most network links carry. Slower phones decompress several times slower than the test machine, still small next to downloading the uncompressed page. Blob columns barely compress at all; exclude them from sync and fetch them separately. The preview has no optimized transport for wide rows: pages are capped by row count, not size ([Large rows](reference/api/pull.md#large-rows)).

## Docker

The image runs as an unprivileged user (uid 65532) and keeps the journal in `/var/lib/since`, which is a declared volume. No image is published yet; build it from the repository:

```sh
docker build -t since --build-arg VERSION=$(git describe --tags --always) .
```

Then run it with a named volume on the journal directory:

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

Leave `journal.path` unset in the config (it defaults to `since.db`, relative to `/var/lib/since`) or give it an absolute path inside the volume.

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

One replica with a persistent volume. A StatefulSet is the natural fit:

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

- **Storage class:** block storage (EBS, Persistent Disk, Azure Disk). Not EFS, Filestore, or Azure Files; those are network filesystems and the server refuses them.
- **Size:** the journal grows with change rate times retention, never with table size. Each entry takes about 190 bytes with its indexes, so 1 GiB holds about five million entries: a week of retention at eight changes a second.
- **More replicas do not help yet.** One journal has one writer. A second pod on the same volume waits; a second pod with its own volume would be a second server with its own epoch. Horizontal scaling (a shared journal in Postgres and one elected feed consumer) is planned.
- **Rolling updates** work with a Deployment too, as long as the volume can attach to the new pod: the new pod waits for the lock, is not ready while it waits, and takes over when the old pod stops. With `ReadWriteOnce` volumes on most clouds, use `strategy: Recreate` on a Deployment, or the StatefulSet above.

## Without containers

Run the binary under a service manager as a dedicated user, with the journal under that user's state directory:

```ini
# /etc/systemd/system/since.service
[Service]
User=since
StateDirectory=since
StateDirectoryMode=0700
WorkingDirectory=/var/lib/since
EnvironmentFile=/etc/since/env
ExecStart=/usr/local/bin/since serve --config /etc/since/since.json
Restart=on-failure
```

`StateDirectory` creates `/var/lib/since` owned by the service user with the right mode on first start.
