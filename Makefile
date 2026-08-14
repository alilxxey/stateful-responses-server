SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

GO ?= go
BINARY ?= stateful-responses-server
BIN_DIR ?= bin
CHART_DIR ?= chart
MIGRATIONS_DIR ?= migrations
DOCKERFILE ?= Dockerfile

# The last word is a literal fallback so MAIN_PKG is never empty on a fresh
# checkout where the command directory has not been created yet.
MAIN_PKG ?= $(firstword $(wildcard ./cmd/$(BINARY) ./cmd/server) ./cmd/server)

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
REVISION ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS ?= -s -w -X main.version=$(VERSION) -X main.revision=$(REVISION)

IMAGE ?= $(BINARY):$(VERSION)

DATABASE_URL ?= postgres://postgres:postgres@localhost:5432/stateful_responses?sslmode=disable
INTEGRATION_TAGS ?= integration
ACCEPTANCE_TAGS ?= acceptance

GOOSE_VERSION ?= latest
# Pinned, not latest: sqlc's own type catalog is what decides whether the
# json/jsonb columns in migrations/00001_core_schema.sql generate as
# json.RawMessage or silently widen to []byte (see sqlc.yaml's
# pg_catalog.json override comment). "latest" would let a routine tooling
# upgrade change that mapping under a checked-in file nobody touched; only
# sqlc-check (below) catches that, and only if this is pinned to begin
# with, since "latest" regenerating identical-looking output today is not a
# guarantee it does so tomorrow.
SQLC_VERSION ?= v1.31.1
GOOSE ?= $(GO) run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
SQLC ?= $(GO) run github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)

.PHONY: build run test test-integration acceptance lint fmt migrate-up migrate-down sqlc sqlc-check docker chart-lint help

build: ## Build the server binary into bin/
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(MAIN_PKG)

run: ## Run the server from source
	$(GO) run -ldflags "$(LDFLAGS)" $(MAIN_PKG)

test: ## Run unit tests with the race detector and coverage
	$(GO) test -race -covermode=atomic -coverprofile=coverage.out -timeout 10m ./...
	$(GO) tool cover -func=coverage.out | tail -n 1

test-integration: ## Run store and client contract tests against a real Postgres
	DATABASE_URL="$(DATABASE_URL)" TEST_DATABASE_URL="$(DATABASE_URL)" \
		$(GO) test -race -count=1 -tags=$(INTEGRATION_TAGS) -timeout 20m ./...

acceptance: build ## Drive the built binary with the real OpenAI Python and Node SDKs
	DATABASE_URL="$(DATABASE_URL)" TEST_DATABASE_URL="$(DATABASE_URL)" \
	SRS_ACCEPTANCE_BINARY="$(CURDIR)/$(BIN_DIR)/$(BINARY)" \
		$(GO) test -count=1 -tags=$(ACCEPTANCE_TAGS) -timeout 20m ./test/acceptance/...

lint: ## Run golangci-lint over the whole module
	golangci-lint run ./...

fmt: ## Rewrite Go sources with gofmt -s
	gofmt -s -w .

migrate-up: ## Apply all pending migrations to DATABASE_URL
	$(GOOSE) -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" up

migrate-down: ## Roll back the most recent migration on DATABASE_URL
	$(GOOSE) -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down

sqlc: ## Regenerate the typed database layer from SQL
	$(SQLC) generate

sqlc-check: ## Fail if regenerating internal/store/sqlcgen would change it
	$(SQLC) generate
	@changes="$$(git status --porcelain -- internal/store/sqlcgen)"; \
	if [ -n "$$changes" ]; then \
		echo "internal/store/sqlcgen is stale: run 'make sqlc' and commit the result" >&2; \
		echo "$$changes" >&2; \
		exit 1; \
	fi

docker: ## Build the container image locally
	docker build -f $(DOCKERFILE) -t $(IMAGE) \
		--build-arg VERSION=$(VERSION) \
		--build-arg REVISION=$(REVISION) \
		--build-arg MAIN_PACKAGE=$(MAIN_PKG) .

chart-lint: ## Lint and render the Helm chart with default values
	helm lint $(CHART_DIR)
	helm template $(BINARY) $(CHART_DIR) >/dev/null

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "; printf "Targets:\n"} \
		/^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)
