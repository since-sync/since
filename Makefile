VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: build build-nocgo test vet lint clean dev-up-postgres

# cgo: the SQLite journal driver is C. The binary links the C library of the
# build machine, so build on (or for) the system it will run on.
build:
	CGO_ENABLED=1 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o since ./cmd/since
	SINCE_JWT_SECRET=smoke-test-secret-smoke-test-secret ./since check-config --offline --config examples/todo/since.json >/dev/null

# Without cgo: no C compiler needed, and the binary can be cross-built for any
# system Go supports (a small router, or a Mac from Linux). It runs with the
# local journal off: pull and check read since_changes. The same flags build
# for another system, for example GOOS=linux GOARCH=arm.
build-nocgo:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o since-nocgo ./cmd/since
	CGO_ENABLED=0 go vet ./...

test:
	go test ./...

vet:
	go vet ./...

lint: vet
	@if grep -rn "$$(printf '\342\200\224')" --exclude-dir=.git --exclude-dir=node_modules . ; then echo "em-dash found" >&2; exit 1; fi

clean:
	rm -f since

# The dev targets publish PostgreSQL and MongoDB on 127.0.0.1 through the
# second file; test-docker does not use it and publishes nothing.
DEV_COMPOSE = docker compose -f docker-compose.yml -f docker-compose.dev.yml

# Integration tests against the databases in docker-compose.yml. They are
# for contributors: they need Docker, mongosh, psql and a PostgreSQL 16
# pg_dump (see CONTRIBUTING.md).
.PHONY: test-docker test-docker-down test-integration dev-up dev-down preflight preflight-tools
# mongo-init is a one-shot container that exits when it is done, and
# `up --wait` treats any exited container as a failure. So the long-running
# databases are started with --wait, and the one-shot runs on its own after.
dev-up:
	$(DEV_COMPOSE) up -d --wait postgres mongo
	$(DEV_COMPOSE) run --rm mongo-init

# Postgres only: enough for trying Since with Postgres.
dev-up-postgres:
	$(DEV_COMPOSE) up -d --wait postgres

dev-down:
	$(DEV_COMPOSE) down -v

# One line per problem, each with its fix for macOS and Linux, then exit 1.
# preflight-tools needs no Docker; preflight also checks the services.
preflight-tools:
	@dev/preflight.sh tools

preflight:
	@dev/preflight.sh

# CI uses the same 30 minute timeout; the MongoDB suites run longer than the
# default 10 minutes.
test-integration: preflight-tools dev-up preflight
	SINCE_TEST_PG=localhost:$${SINCE_PG_PORT:-54329} SINCE_TEST_MONGO=localhost:27019 go test ./... -count=1 -timeout 30m

# Everything in containers, nothing installed on the host but Docker: unit
# tests, the integration tests of every database and the acceptance matrix.
#   make test-docker                      all of it
#   make test-docker DB=postgres          one of postgres, mongodb, sqlserver
# Output: .test-output/ (git-ignored). Honours COMPOSE_PROJECT_NAME.
test-docker:
	@dev/test/docker.sh $(DB)

test-docker-down:
	docker compose --profile test --profile init down -v --remove-orphans
