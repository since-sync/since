VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: build test vet lint clean

# cgo: the SQLite journal driver is C. The binary links the C library of the
# build machine, so build on (or for) the system it will run on.
build:
	CGO_ENABLED=1 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o since ./cmd/since
	SINCE_JWT_SECRET=smoke-test-secret-smoke-test-secret ./since check-config --offline --config examples/todo/since.json >/dev/null

test:
	go test ./...

vet:
	go vet ./...

lint: vet
	@if grep -rn $$'\xe2\x80\x94' --exclude-dir=.git --exclude-dir=node_modules . ; then echo "em-dash found" >&2; exit 1; fi

clean:
	rm -f since

# Integration tests against the databases in docker-compose.yml.
.PHONY: test-integration dev-up dev-down
dev-up:
	docker compose up -d --wait

dev-down:
	docker compose down -v

test-integration: dev-up
	SINCE_TEST_PG=localhost:54329 SINCE_TEST_MONGO=localhost:27019 go test ./... -count=1
