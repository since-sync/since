# The test runner for `make test-docker`: everything the server's tests run,
# so a laptop needs nothing but Docker. Built for the machine's own
# architecture (linux/amd64 or linux/arm64) by `docker compose build`.
#
# Why Ubuntu with Go copied in: the same apt repositories CI uses (PGDG and
# MongoDB's Ubuntu "noble" repository) publish both amd64 and arm64
# packages. MongoDB's Debian repository does not list arm64 for every
# release, so a golang (Debian) base would risk a missing mongosh on Apple
# chips. Go itself comes from the official golang image, which is
# multi-arch, so the version is the one go.mod asks for.
ARG GO_VERSION=1.24
FROM golang:${GO_VERSION} AS go

FROM ubuntu:24.04
ARG DEBIAN_FRONTEND=noninteractive

# What the tests run (grep exec.Command / LookPath in the test code):
#   go          builds the binary the end-to-end tests start
#   gcc         the local journal driver is cgo
#   psql        applies setup scripts and restores a dump (PostgreSQL 16)
#   pg_dump     the restore test; must be 16 to restore on the 16 test server
#   mongosh     applies the MongoDB setup script
# sqlcmd is not needed: no test runs it (the SQL Server tests apply the
# setup script through the Go driver), so mssql-tools is not installed.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg git gcc libc6-dev make tzdata procps \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor -o /usr/share/keyrings/pgdg.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/pgdg.gpg] https://apt.postgresql.org/pub/repos/apt noble-pgdg main" > /etc/apt/sources.list.d/pgdg.list \
 && curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | gpg --dearmor -o /usr/share/keyrings/mongodb-server-8.0.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg] https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" > /etc/apt/sources.list.d/mongodb-org-8.0.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends postgresql-client-16 mongodb-mongosh \
 && rm -rf /var/lib/apt/lists/*

COPY --from=go /usr/local/go /usr/local/go
ENV PATH=/usr/lib/postgresql/16/bin:/usr/local/go/bin:$PATH \
    GOTOOLCHAIN=local \
    GOFLAGS=-buildvcs=false \
    GOCACHE=/cache/go-build \
    GOMODCACHE=/cache/go-mod \
    CGO_ENABLED=1

WORKDIR /src
CMD ["dev/test/run.sh"]
