# raftkv — developer targets.
#
# Run `make` or `make help` to list every target with a one-line description.

GO ?= go

.PHONY: help build fmt fmt-check vet lint test race integration bench fuzz-short coverage docker check clean

help: ## List available targets
	@echo 'Usage: make <target>'
	@echo
	@echo 'Targets:'
	@awk 'BEGIN { FS = ": ## " } /^[a-zA-Z_0-9-]+: ## / { printf "  %-14s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

build: ## Build server and client binaries into bin/
	$(GO) build -trimpath -ldflags '-s -w' -o bin/raftkv-server ./cmd/raftkv-server
	$(GO) build -trimpath -ldflags '-s -w' -o bin/raftkv-client ./cmd/raftkv-client

fmt: ## Rewrite all Go sources with gofmt and gofumpt
	gofmt -w .
	@if command -v gofumpt >/dev/null 2>&1; then gofumpt -w .; else echo 'gofumpt not installed; skipped (go install mvdan.cc/gofumpt@v0.7.0)'; fi

fmt-check: ## Fail if any Go source is not gofmt/gofumpt clean
	@test -z "$$(gofmt -l .)" || { echo 'gofmt would reformat:'; gofmt -l .; exit 1; }
	@if command -v gofumpt >/dev/null 2>&1; then \
		test -z "$$(gofumpt -l .)" || { echo 'gofumpt would reformat:'; gofumpt -l .; exit 1; }; \
	else \
		echo 'gofumpt not installed; check skipped (go install mvdan.cc/gofumpt@v0.7.0)'; \
	fi

vet: ## Run go vet over every package
	$(GO) vet ./...

lint: ## Run staticcheck and golangci-lint when installed
	@if command -v staticcheck >/dev/null 2>&1; then staticcheck ./...; else echo 'staticcheck not installed; skipped (go install honnef.co/go/tools/cmd/staticcheck@v0.5.1)'; fi
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run; else echo 'golangci-lint not installed; skipped (go install github.com/golangci/golangci-lint/cmd/golangci-lint@v1.62.2)'; fi

test: ## Run unit tests
	$(GO) test -count=1 ./internal/...

race: ## Run all tests with the race detector
	$(GO) test -race -count=1 ./...

integration: ## Run the 3-node end-to-end integration tests
	$(GO) test -tags integration -count=1 -timeout 10m ./internal/integration/...

bench: ## Compile and briefly run every benchmark (10 iterations each)
	$(GO) test -run '^$$' -bench . -benchtime 10x ./internal/...

fuzz-short: ## Fuzz the command decoder and WAL replay (30s each)
	$(GO) test -run '^$$' -fuzz '^FuzzDecodeCommand$$' -fuzztime 30s ./internal/store
	$(GO) test -run '^$$' -fuzz '^FuzzWALReplay$$' -fuzztime 30s ./internal/wal

coverage: ## Produce coverage.out and print the per-function summary
	$(GO) test -coverprofile=coverage.out -covermode=atomic ./internal/...
	$(GO) tool cover -func=coverage.out

docker: ## Build the release image locally
	docker build -t raftkv:dev .

check: ## fmt-check + vet + test + race (pre-push gate)
	@$(MAKE) --no-print-directory fmt-check
	@$(MAKE) --no-print-directory vet
	@$(MAKE) --no-print-directory test
	@$(MAKE) --no-print-directory race

clean: ## Remove binaries, coverage output and local cluster data
	rm -rf bin dist coverage.out data
