# Build, test, and lint every component of this repository. Each component
# also has its own Makefile, with build and release targets.

GO_LIBS := pkg/httpx pkg/secret pkg/workclass pkg/openspec
GO_MODULES := acp-broker smol-builder worker-daemon
ARCHLINT_MODULES := $(GO_LIBS) control-plane $(GO_MODULES) org-context deploy/envfile deploy/workflow tools/archlint
COMPONENTS := $(GO_LIBS) workbench org-context control-plane $(GO_MODULES) tools/archlint

.PHONY: help test lint ael-check ael-check-arch ael-hooks check-latest licenses no-placeholder no-personal-hostnames no-retired-names golangci-parity arch-lint arch-test features review-metrics specs dist dev-up dev-setup dev-down dev-destroy dev-reload dev-reset dev-status dev-logs e2e

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

test: ## Run every component's tests and the deploy kit's
	@set -e; for c in $(COMPONENTS); do echo "== $$c: test"; $(MAKE) -s -C $$c test; done
	@echo "== deploy: test"; $(MAKE) -s -C deploy test
	@echo "== ci-scripts: test"; python3 .github/scripts/test_ci_changes.py
	@echo "== golangci-parity: test"; python3 .github/scripts/test_golangci_parity.py
	@echo "== no-retired-names: test"; python3 .github/scripts/test_no_retired_names.py
	@echo "== ael-gates: test"; python3 .github/scripts/test_ael_gates.py
	@echo "== ratchet-guard: test"; python3 .github/scripts/test_ratchet_guard.py
	@echo "== review-metrics: test"; python3 .github/scripts/test_review_metrics.py

lint: licenses no-placeholder no-personal-hostnames no-retired-names golangci-parity arch-lint arch-test specs ael-check ## Lint every component, check licenses, placeholders, hostnames, retired names, golangci parity, cross-module go/analysis archlint rules, typed Go AST architecture rules, specs, and AEL architecture gates
	@set -e; for c in $(COMPONENTS); do echo "== $$c: lint"; $(MAKE) -s -C $$c lint; done
	@echo "== deploy: lint"; $(MAKE) -s -C deploy lint

check-latest: ## Fail when a Go component's dependency or nono is behind its latest stable release (network)
	@set -e; for m in $(GO_MODULES) control-plane deploy; do echo "== $$m: check-latest"; $(MAKE) -s -C $$m check-latest; done

# smolvm rejects every request that carries its credential-placeholder prefix,
# so an agent that reads it in this repository breaks its own session. The
# needle is split so that this file does not spell it either.
PLACEHOLDER_NEEDLE := SMOL_$(strip )PLACEHOLDER_

no-placeholder: ## Fail if a tracked file spells smolvm's credential-placeholder prefix
	@if git grep -n -F "$(PLACEHOLDER_NEEDLE)"; then echo "a tracked file spells smolvm's credential-placeholder prefix; write <smolvm placeholder> instead" >&2; exit 1; fi; echo "no-placeholder: ok"

no-personal-hostnames: ## Fail if a tracked source, config, or test file leaks personal hostnames, domains, or usernames
	@python3 .github/scripts/check-no-personal-hostnames.py

no-retired-names: ## Fail if any tracked path or content references retired orchestrator names
	@python3 .github/scripts/check-no-retired-names.py

golangci-parity: ## Fail if any Go module lacks .golangci.yml or drifts from the canonical strict linter baseline
	@python3 .github/scripts/check-golangci-parity.py

arch-lint: ## Run cross-module go/analysis architectural analyzers (pass ARCHLINT_FLAGS=-fix to apply SuggestedFixes)
	@set -eu; \
	$(MAKE) -s -C tools/archlint build; \
	bin="$$(pwd)/tools/archlint/bin/archlint"; \
	for m in $(ARCHLINT_MODULES); do \
	  echo "== $$m: arch-lint"; \
	  (cd "$$m" && "$$bin" $(ARCHLINT_FLAGS) ./...); \
	done; \
	echo "arch-lint: ok"

arch-test: ## Run typed Go AST architecture tests (dead-end resource detector, layer/transport boundaries, HTTP auth coverage)
	@cd control-plane && go test -race -count=1 ./internal/archtest/...

features: ## Run Godog executable behavioral acceptance specs against real control-plane and ao CLI components
	@cd control-plane && go test -race -count=1 ./features/...

review-metrics: ## Emit deterministic JSON guardrail & anti-bypass scorecard for reviewing agents (pass REVIEW_METRICS_ARGS=--markdown for Markdown)
	@python3 .github/scripts/review-metrics.py $(REVIEW_METRICS_ARGS)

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

ael-check: ## Enforce AEL architecture check, native vet --fail-on all, and diff-scoped manifest/surface ratchet (set AEL_ALLOW_SPEC_EDIT=1 for Stage 1 .ael/ PRs)
	@set -eu; \
	if ! command -v ael > /dev/null 2>&1; then \
	  echo "ael-check: 'ael' binary not found on PATH. Install the pinned ortusnova/ael@ortusnova release from https://github.com/ortusnova/ael/releases" >&2; \
	  exit 1; \
	fi; \
	base="$(AEL_BASE)"; \
	if [ -z "$$base" ]; then \
	  if git rev-parse --verify origin/main > /dev/null 2>&1; then \
	    base="$$(git merge-base origin/main HEAD 2>/dev/null || true)"; \
	  elif git rev-parse --verify main > /dev/null 2>&1; then \
	    base="$$(git merge-base main HEAD 2>/dev/null || true)"; \
	  fi; \
	fi; \
	if [ -z "$$base" ] && [ "$(AEL_ALLOW_EMPTY_BASE)" != "1" ]; then \
	  echo "ael-check: unable to resolve git base (origin/main or main merge-base); fetch main, set AEL_BASE=<sha>, or pass AEL_ALLOW_EMPTY_BASE=1 explicitly" >&2; \
	  exit 1; \
	fi; \
	check_flags="--no-daemon check --strict"; \
	if [ "$(AEL_ALLOW_SPEC_EDIT)" = "1" ]; then \
	  check_flags="$$check_flags --allow-spec-edit"; \
	fi; \
	if [ -n "$$base" ]; then \
	  ael $$check_flags --base "$$base"; \
	else \
	  ael $$check_flags; \
	fi; \
	ael --no-daemon vet --git-window 0 --limit 0 --fail-on all > /dev/null; \
	if [ -n "$$base" ]; then \
	  python3 .github/scripts/check-ael-diff-coverage.py --base "$$base" --include-worktree; \
	fi; \
	echo "ael-check: ok"

ael-check-arch: ## Architect opt-in: run ael-check with --allow-spec-edit while authoring a Stage 1 .ael/ PR
	@$(MAKE) --no-print-directory ael-check AEL_ALLOW_SPEC_EDIT=1

ael-hooks: ## Install the idempotent AEL git pre-commit hook locally
	@set -eu; \
	if ! command -v ael > /dev/null 2>&1; then \
	  echo "ael-hooks: 'ael' binary not found on PATH. Install the pinned ortusnova/ael@ortusnova release from https://github.com/ortusnova/ael/releases" >&2; \
	  exit 1; \
	fi; \
	ael hook install git-pre-commit

dist: ## Build the release artifacts: Go archives (acp-broker, smol-builder, worker-daemon, ao, ao-control)
	@set -e; for m in $(GO_MODULES) control-plane; do $(MAKE) -s -C $$m dist; done

dev-up: ## Start the local kind split-role AO dev stack (runs first-run onboarding wizard once; auto-detects Docker or rootless Podman)
	@./deploy/kind/dev.sh up

dev-setup: ## Re-run the interactive local dev onboarding wizard (config.yml, LLM providers, ao login)
	@./deploy/kind/dev.sh setup

dev-down: ## Stop the local kind dev cluster without deleting it (preserves cluster state)
	@./deploy/kind/dev.sh down

dev-destroy: ## Delete the local kind dev cluster completely
	@./deploy/kind/dev.sh destroy

dev-reload: ## Rebuild and reload one component in kind (usage: make dev-reload COMPONENT=ao-control)
	@./deploy/kind/dev.sh reload "$(COMPONENT)"

dev-reset: ## Interactively reset local AO config, in-cluster DB/vault, and/or fixtures (prompts to confirm each)
	@./deploy/kind/dev.sh reset $(RESET_ARGS)

dev-status: ## Show kind pod status, *.localhost URLs, Dex personas, and ao CLI quickstart
	@./deploy/kind/dev.sh status

dev-logs: ## Tail logs for a local kind component (usage: make dev-logs [COMPONENT=ao-control])
	@./deploy/kind/dev.sh logs "$(COMPONENT)"

e2e: ## Run portable E2E suite against the active local kind stack with --enforce-ratchet
	@./deploy/kind/dev.sh e2e $(E2E_ARGS)
