# Test and lint the deploy kit: environment schema validation (envfile/),
# egress/nono profile checks (workflow/), kind fixture servers (fake-git,
# fake-llm), smolvm pack scripts, and warm-vm rehearsal helper.
# The root Makefile's test and lint run these too.

SHELL := bash
LINTER ?= $(shell if [ -z "$$CI" ] && command -v guff >/dev/null 2>&1; then echo guff; else echo golangci-lint; fi)

.PHONY: help test test-egress-live lint check-environments check-latest

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-20s %s\n", $$1, $$2}'

KIT_TESTS := $(filter-out test-egress-live.sh,$(wildcard test-*.sh))

test: check-environments ## Run envfile, workflow, kind fixture Go tests, and offline kit script tests
	cd envfile && GOWORK=off go test -race -count=1 ./...
	cd workflow && GOWORK=off go test -race -count=1 ./...
	cd kind/fixtures/fake-git && GOWORK=off go test -race -count=1 ./...
	cd kind/fixtures/fake-llm && GOWORK=off go test -race -count=1 ./...
	@set -e; for t in $(KIT_TESTS); do echo "== $$t"; ./$$t; done

test-egress-live: ## Run live credential-proxy proof against real nono + ao-control --role=egress
	./test-egress-live.sh

check-environments: ## Check every environments/<env>.yml against the schema, and that no two share a port or a local name
	cd envfile && GOWORK=off go run . check ../environments

lint: ## Lint the Go packages and shellcheck all deploy/pack/kind/ci scripts
	cd envfile && GOWORK=off $(LINTER) run ./...
	cd workflow && GOWORK=off $(LINTER) run ./...
	cd kind/fixtures/fake-git && GOWORK=off $(LINTER) run ./...
	cd kind/fixtures/fake-llm && GOWORK=off $(LINTER) run ./...
	shellcheck -x *.sh ci/*.sh kind/*.sh pack/*.sh live-proof-pack/*.sh

check-latest: ## Fail when a module envfile requires, or nono, is behind its latest stable release (network)
	@cd envfile && out=$$(go list -m -u -f '{{if .Update}}{{.Path}} {{.Version}} -> {{.Update.Version}}{{end}}' $$(go mod edit -json | jq -r '.Require[].Path') | grep . || true); \
	if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi; echo "envfile: every dependency is the latest"
	@. ./nono-version.sh; latest=$$(nono_latest); \
	if [ -z "$$latest" ]; then echo "could not read nono's latest release" >&2; exit 1; fi; \
	if [ "$$latest" != "$$NONO_VERSION" ]; then echo "nono $$latest is out; the kit pins $$NONO_VERSION (nono-version.sh)" >&2; exit 1; fi; \
	echo "nono: $$NONO_VERSION is the latest release"
