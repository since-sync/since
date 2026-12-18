---
title: Install
parent: Server
nav_order: 0
description: "Four ways to get the Since server: a one-command quickstart, a container image, a ready-made binary, or a build from source."
---

# Install the server

Pick the row that fits.

| Way | For | You need |
| --- | --- | --- |
| [Quickstart](#quickstart) | Trying it in five minutes, with an example database | Docker |
| [Container image](#container-image) | Running it against your own database | Docker |
| [Binary](#binary) | A small box, or a machine without Docker | Nothing |
| [From source](#from-source) | Changing the server | Go 1.24 |

## Quickstart

```sh
git clone https://github.com/since-sync/since
cd since/quickstart
docker compose up -d --build
```

You should see: `postgres` becomes healthy and `since` starts. The first run builds the server inside Docker and takes a few minutes. The server is then at `http://localhost:8080`, in front of a Postgres with a small to-do table.

If port 8080 is already in use, pick another one in front of the command, `SINCE_PORT=8082 docker compose up -d --build`, and use that port in place of 8080 below.

Check that it is up:

```sh
curl -i localhost:8080/healthz
```

You should see: output starting with `HTTP/1.1 204 No Content`.

Make a token and pull:

```sh
TOKEN=$(docker compose run --rm token red)
curl -s localhost:8080/sync/pull -H "Authorization: Bearer $TOKEN"
```

You should see: JSON with two tasks, "Buy milk" and "Fix the gate".

The `README.md` in the `quickstart` folder has the rest: changing a row, the settings, and how to stop it. Everything in the quickstart uses fixed, public passwords, so keep it on your own machine.

## Container image

```sh
docker pull ghcr.io/since-sync/since
```

That is the newest release. To stay on one version, name it: `ghcr.io/since-sync/since:v0.3.0-beta.2`. The versions are on the [Releases page](https://github.com/since-sync/since/releases).

The image is for linux/amd64 and linux/arm64. It needs your config file and your database's address:

```sh
docker run -d --name since \
  -v since-data:/var/lib/since \
  -v "$PWD/since.json:/etc/since/since.json:ro" \
  -e SYNC_DB_TYPE=postgres -e SYNC_DB_HOST=db.example.com -e SYNC_DB_NAME=app \
  -e SYNC_DB_USER=since -e SYNC_DB_PASSWORD=... \
  -p 8080:8080 ghcr.io/since-sync/since
```

`SYNC_DB_TYPE` is `postgres`, `mongodb` or `sqlserver`. The health check from the Quickstart works here too: `curl -i localhost:8080/healthz`.

Before the first start, the database needs Since's own table. [Quick start]({% link server/quick-start.md %}) shows how to write `since.json` and apply the setup SQL. The same `since` commands run in the image. This one prints the setup SQL for a `since.json` in the current folder. It writes `since-setup.sql` there, over any file of that name, so run it in a folder of your own:

```sh
docker run --rm -v "$PWD/since.json:/etc/since/since.json:ro" \
  -e SYNC_DB_TYPE=postgres ghcr.io/since-sync/since \
  setup --config /etc/since/since.json --role since > since-setup.sql
```

### Check the image

To be sure you run exactly the image you looked at, pull it by its digest. A digest is the fingerprint of one image. Find it with:

```sh
docker images --digests ghcr.io/since-sync/since
```

You should see: a `DIGEST` column with a value that starts with `sha256:`. The same value is on the package page of the repository on GitHub. Then pull and run by that value:

```sh
docker pull ghcr.io/since-sync/since@sha256:...
```

Replace `sha256:...` with the whole digest. Docker refuses an image whose content does not match it. The image is not signed.

## Binary

Download the file for your system from the [Releases page](https://github.com/since-sync/since/releases). While Since is in beta, every release there is marked "Pre-release"; take the newest.

| System | File name ends in |
| --- | --- |
| Linux, x86-64 | `linux_amd64.tar.gz` |
| Linux, arm64 | `linux_arm64.tar.gz` |
| Linux, armv7 (many routers) | `linux_armv7.tar.gz` |
| macOS, Apple chip | `darwin_arm64.tar.gz` |
| macOS, Intel chip | `darwin_amd64.tar.gz` |
| Windows | `windows_amd64.zip` |

To check the download, get `checksums.txt` from the same release into the same folder and run `sha256sum -c --ignore-missing checksums.txt` (on macOS, `shasum -a 256 -c --ignore-missing checksums.txt`). You should see the file's name followed by `OK`.

Then unpack it and run it. With the Linux arm64 file:

```sh
tar -xzf since_*_linux_arm64.tar.gz
cd since_*_linux_arm64
./since version
```

You should see: `since` followed by the version you downloaded and your system, for example `since v0.3.0-beta.2 linux/arm64`.

On macOS, a program downloaded with a browser can be stopped with "Apple could not verify". The binaries are not signed with an Apple developer account. Allow it once with `xattr -d com.apple.quarantine ./since`, or under System Settings, Privacy & Security. On Windows, unpack the zip and run `since.exe version` in a terminal.

There is one file for each system in the table. Each is a single static program with nothing to install beside it, which is what a router or another small box needs.

{: .note }
The binaries are built without a C compiler so that they run anywhere. Built that way the server has no local journal and reads its table in your database directly. It syncs the same; the journal only makes pulls cheaper for the database. The container image and a build from source have the journal. The Windows binary is built but not tested.

## From source

```sh
git clone https://github.com/since-sync/since && cd since
make build
```

You need Go 1.24 and a C compiler. `make build-nocgo` needs no compiler and gives the same program as the binaries above. [Quick start]({% link server/quick-start.md %}) continues from here.

## Next

- [Quick start with Postgres]({% link server/quick-start.md %}) for your own database.
- [Running it]({% link server/running.md %}) to keep the server running as a service, on Linux or macOS.
- [Upgrade and remove]({% link server/upgrade-and-remove.md %}) to move to a newer version, or to take Since out of your database.
- [Install the client]({% link client/install.md %}).
