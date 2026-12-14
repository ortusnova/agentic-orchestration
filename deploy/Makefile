# Test and lint the deploy kit: environment schema validation (envfile/),
# egress/nono profile checks (workflow/), smolvm pack scripts, and warm-vm
# rehearsal helper. The root Makefile's test and lint run these too.

SHELL := bash

.PHONY: help test lint check-environments check-latest check-forge-rules

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-20s %s\n", $$1, $$2}'

KIT_TESTS := $(wildcard test-*.sh)

test: check-environments ## Run the envfile, workflow, and kit script tests
	cd envfile && go test -race -count=1 ./...
	cd workflow && go test -race -count=1 ./...
	@set -e; for t in $(KIT_TESTS); do echo "== $$t"; ./$$t; done

check-environments: ## Check every environments/<env>.yml against the schema, and that no two share a port or a local name
	cd envfile && go run . check ../environments

check-forge-rules: ## Report, for each repository a forge_ceiling grants write on, whether GitHub's rules bound its default branch
	./check-forge-rules.py

lint: ## Lint the Go packages and shellcheck the kit's scripts
	cd envfile && golangci-lint run ./...
	cd workflow && golangci-lint run ./...
	shellcheck -x *.sh ci/*.sh

check-latest: ## Fail when a module envfile requires, or nono, is behind its latest stable release (network)
	@cd envfile && out=$$(go list -m -u -f '{{if .Update}}{{.Path}} {{.Version}} -> {{.Update.Version}}{{end}}' $$(go mod edit -json | jq -r '.Require[].Path') | grep . || true); \
	if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi; echo "envfile: every dependency is the latest"
	@. ./nono-version.sh; latest=$$(nono_latest); \
	if [ -z "$$latest" ]; then echo "could not read nono's latest release" >&2; exit 1; fi; \
	if [ "$$latest" != "$$NONO_VERSION" ]; then echo "nono $$latest is out; the kit pins $$NONO_VERSION (nono-version.sh)" >&2; exit 1; fi; \
	echo "nono: $$NONO_VERSION is the latest release"
