# Test and lint the shared WorkClass policy module (pkg/workclass).
# The root Makefile's test, lint, and licenses targets run these too.

SHELL := bash
LINTER ?= $(shell if [ -z "$$CI" ] && command -v guff >/dev/null 2>&1; then echo guff; else echo golangci-lint; fi)

.PHONY: help test lint check-latest dist

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

test: ## Run the tests with the race detector (RUN=TestFoo to pick tests)
	go test -race -count=1 $(if $(RUN),-run '$(RUN)') ./...

lint: ## Lint the Go code
	$(LINTER) run ./...

check-latest: ## Report dependency currency (stdlib-only module)
	@echo "pkg/workclass: stdlib only"

dist: ## Library module produces no standalone release archive
	@echo "pkg/workclass: library module (no standalone release archive)"
