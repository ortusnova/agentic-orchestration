.PHONY: help build test lint

LINTER ?= $(shell if [ -z "$$CI" ] && command -v guff >/dev/null 2>&1; then echo guff; else echo golangci-lint; fi)

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

build: ## Build bin/openspec-plan
	CGO_ENABLED=0 GOWORK=off go build -o bin/openspec-plan ./cmd/openspec-plan

test: ## Run the tests with the race detector (RUN=TestFoo to pick tests)
	go test -race -count=1 $(if $(RUN),-run '$(RUN)') ./...

lint: ## Lint the Go code
	$(LINTER) run ./...
