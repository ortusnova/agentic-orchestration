SHELL := bash
LINTER ?= $(shell if [ -z "$$CI" ] && command -v guff >/dev/null 2>&1; then echo guff; else echo golangci-lint; fi)

.PHONY: help build test lint

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

build: ## Build bin/archlint
	mkdir -p bin
	go build -o bin/archlint ./cmd/archlint

test: ## Run archlint analyzer unit and analysistest suites
	go test -race -count=1 ./...

lint: ## Lint tools/archlint
	$(LINTER) run ./...
