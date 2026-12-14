# Build, test, and lint every component of this repository. Each component
# also has its own Makefile, with build and release targets.

GO_LIBS := pkg/workclass pkg/openspec
GO_MODULES := acp-broker smol-builder worker-daemon
COMPONENTS := $(GO_LIBS) workbench org-context control-plane $(GO_MODULES)

.PHONY: help test lint check-latest check-forge-rules licenses no-placeholder specs dist

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

test: ## Run every component's tests and the deploy kit's
	@set -e; for c in $(COMPONENTS); do echo "== $$c: test"; $(MAKE) -s -C $$c test; done
	@echo "== deploy: test"; $(MAKE) -s -C deploy test

lint: licenses no-placeholder specs ## Lint every component, check the license copies and placeholders, and validate the specs
	@set -e; for c in $(COMPONENTS); do echo "== $$c: lint"; $(MAKE) -s -C $$c lint; done
	@echo "== deploy: lint"; $(MAKE) -s -C deploy lint

check-forge-rules: ## Report, for each repository a forge_ceiling grants write on, whether GitHub's rules bound its default branch (recommended, not required); fail only on a ruleset the App bypasses (deploy, GitHub API, read only)
	@$(MAKE) -s -C deploy check-forge-rules

check-latest: ## Fail when a Go component's dependency, or the control plane's Pomerium or nono, is behind its latest stable release (network)
	@set -e; for m in $(GO_MODULES) control-plane deploy; do echo "== $$m: check-latest"; $(MAKE) -s -C $$m check-latest; done

# smolvm rejects every request that carries its credential-placeholder prefix,
# so an agent that reads it in this repository breaks its own session. The
# needle is split so that this file does not spell it either.
PLACEHOLDER_NEEDLE := SMOL_$(strip )PLACEHOLDER_

no-placeholder: ## Fail if a tracked file spells smolvm's credential-placeholder prefix
	@if git grep -n -F "$(PLACEHOLDER_NEEDLE)"; then echo "a tracked file spells smolvm's credential-placeholder prefix; write <smolvm placeholder> instead" >&2; exit 1; fi; echo "no-placeholder: ok"

licenses: ## Check that each component ships the repository's LICENSE unchanged
	@set -e; for c in $(COMPONENTS); do cmp -s LICENSE $$c/LICENSE || { echo "$$c/LICENSE differs from LICENSE"; exit 1; }; done; echo "licenses: ok"

SPEC_STORE ?= specs

specs: ## Validate the OpenSpec store in SPEC_STORE (Go pkg/openspec openspec-plan for planning stores; openspec CLI otherwise)
	@set -e; \
	if [ -f "$(SPEC_STORE)/openspec/schemas/planning/plan.schema.json" ]; then \
	  store="$$(cd "$(SPEC_STORE)" && pwd)"; \
	  (cd pkg/openspec && GOWORK=off go run ./cmd/openspec-plan validate --store "$$store" > /dev/null); \
	  echo "specs (openspec-plan): ok"; \
	elif command -v openspec > /dev/null 2>&1; then \
	  (cd "$(SPEC_STORE)" && openspec validate --all --no-interactive > /dev/null); \
	  echo "specs: ok"; \
	else \
	  echo "specs: neither planning schema ($(SPEC_STORE)/openspec/schemas/planning/plan.schema.json) nor openspec CLI found" >&2; exit 1; \
	fi

dist: ## Build the release artifacts: Go archives (acp-broker, smol-builder, worker-daemon, ao, ao-control) and the workbench wheel
	@set -e; for m in $(GO_MODULES) control-plane; do $(MAKE) -s -C $$m dist; done; $(MAKE) -s -C workbench wheel
