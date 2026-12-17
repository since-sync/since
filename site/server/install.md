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

The image is for linux/amd64 and linux/arm64. It needs your config file and your database's address:

```sh
docker run -d --name since \
  -v since-data:/var/lib/since \
  -v "$PWD/since.json:/etc/since/since.json:ro" \
  -e SYNC_DB_TYPE=postgres -e SYNC_DB_HOST=db.example.com -e SYNC_DB_NAME=app \
  -e SYNC_DB_USER=since -e SYNC_DB_PASSWORD=... \
  -p 8080:8080 ghcr.io/since-sync/since
```

Before the first start, the database needs Since's own table. [Quick start]({% link server/quick-start.md %}) shows how to write `since.json` and apply the setup SQL; the same `since` commands run in the image, for example `docker run --rm -v "$PWD/since.json:/etc/since/since.json:ro" -e SYNC_DB_TYPE=postgres ghcr.io/since-sync/since setup --config /etc/since/since.json --role since > since-setup.sql`.

## Binary

Download the file for your system from the [Releases page](https://github.com/since-sync/since/releases), unpack it and run it:

```sh
tar -xzf since_*_linux_arm64.tar.gz
cd since_*_linux_arm64
./since version
```

You should see: `since` followed by the version and your system, for example `since v0.3.0-beta.2 linux/arm64`.

There is one file for each of Linux x86-64, Linux arm64, Linux armv7, macOS (Apple and Intel chips) and Windows. Each is a single static program with nothing to install beside it, which is what a router or another small box needs.

{: .note }
The binaries are built without a C compiler so that they run anywhere. Built that way the server has no local journal and reads its table in your database directly. It syncs the same; the journal only makes pulls cheaper for the database. The container image and a build from source have the journal. The Windows binary is built but not tested.

## From source

```sh
git clone https://github.com/since-sync/since && cd since
make build
```

You need Go 1.24 and a C compiler. `make build-nocgo` needs no compiler and gives the same program as the binaries above. [Quick start]({% link server/quick-start.md %}) continues from here.

## Next

[Quick start with Postgres]({% link server/quick-start.md %}) for your own database, or [Install the client]({% link client/install.md %}).
