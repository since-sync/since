# Since server image.
#
#   docker pull ghcr.io/since-sync/since        (or: docker build -t since .)
#   docker run -v since-data:/var/lib/since -v ./since.json:/etc/since/since.json:ro \
#     -e SYNC_DB_TYPE=postgres -e SYNC_DB_HOST=... -e SYNC_DB_NAME=... \
#     -e SYNC_DB_USER=... -e SYNC_DB_PASSWORD=... -p 8080:8080 since
#
# The journal lives in /var/lib/since. Mount a volume there: without one the
# journal is lost on every redeploy and every client downloads everything
# again. See docs/deployment.md.

FROM golang:1.24-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
# cgo: the SQLite driver is C. The result links glibc, which the runtime
# image provides.
RUN CGO_ENABLED=1 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/since ./cmd/since
# The journal directory, owned by the runtime user, private to it.
RUN install -d -m 0700 -o 65532 -g 65532 /out/var/lib/since

FROM gcr.io/distroless/base-debian12:nonroot
LABEL org.opencontainers.image.source="https://github.com/since-sync/since" \
      org.opencontainers.image.description="Since: offline sync server for an existing Postgres, MongoDB or SQL Server database" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/since /usr/local/bin/since
COPY --from=build --chown=65532:65532 /out/var/lib/since /var/lib/since
USER 65532:65532
WORKDIR /var/lib/since
VOLUME /var/lib/since
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/since"]
CMD ["serve", "--config", "/etc/since/since.json", "--listen", ":8080"]
