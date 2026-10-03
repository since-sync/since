VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: build test vet clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o since ./cmd/since

test:
	go test ./...

vet:
	go vet ./...

clean:
	rm -f since

# Integration tests against the databases in docker-compose.yml.
.PHONY: test-integration dev-up dev-down
dev-up:
	docker compose up -d --wait

dev-down:
	docker compose down -v

test-integration: dev-up
	SINCE_TEST_PG=localhost:54329 SINCE_TEST_MONGO=localhost:27019 go test ./internal/connector/... -count=1
