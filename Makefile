GO        ?= go
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS   := -s -w -X main.version=$(VERSION)

.PHONY: all build test test-race test-differential cover bench lint mongod scaling clean

all: lint cover build

## build: compile bin/shardshim, bin/shimbench and bin/shimverify
build:
	$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o bin/ ./cmd/...

## test: run every test (needs mongod, see `make mongod`)
test:
	$(GO) test ./...

## test-race: run every test with the race detector
test-race:
	$(GO) test -race ./...

## test-differential: compare the shim with an unsharded mongod (see README, "Differential tests")
test-differential:
	$(GO) test -count=1 -v ./test/differential

## cover: run every test with module-wide coverage and fail below 100%
# -count=1 disables cached test results: with -coverpkg=./... every package's
# profile covers the whole module, and Go 1.25 reuses a package's cached
# profile even when other covered packages changed, leaving stale blocks.
cover:
	$(GO) test -count=1 -coverpkg=./... -coverprofile=coverage.out ./...
	scripts/check-coverage.sh coverage.out

## bench: run the Go micro-benchmarks (routing, hashing) without any database
bench:
	$(GO) test -run '^$$' -bench . -benchmem ./internal/...

## lint: gofmt and go vet
lint:
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	$(GO) vet ./...

## mongod: download MongoDB server binaries to ~/.local/mongodb for the tests
mongod:
	scripts/install-mongod.sh

## scaling: run the cluster scaling benchmark (see scripts/scaling.sh)
scaling:
	scripts/scaling.sh

clean:
	rm -rf bin coverage.out

help:
	@grep -E '^## ' Makefile | sed 's/## //'
