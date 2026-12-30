# Build, test and lint the lean Go control plane (ao-control and ao CLI) and
# its 5 production container images. The root Makefile's test and lint run these too.

SHELL := bash
LINTER ?= $(shell if [ -z "$$CI" ] && command -v guff >/dev/null 2>&1; then echo guff; else echo golangci-lint; fi)

.PHONY: help build dist test lint check-latest stage-bins images lean-images live-test pins

# The commit the images are built from, and their tag.
TAG ?= $(shell git rev-parse HEAD)
ROOT := $(abspath ..)
IMAGES := ao-control ao-acp worker-daemon org-context ao-sandbox
LEAN_IMAGES := $(IMAGES)
IMAGE_JOBS ?= 4
CONTAINER_ENGINE ?= $(shell if command -v podman >/dev/null 2>&1; then echo podman; elif command -v docker >/dev/null 2>&1; then echo docker; else echo podman; fi)
DOCKER_BUILDX_CACHE_FLAGS ?=
TARGET_ARCH ?= $(shell go env GOARCH)
STAGE_DIR := $(CURDIR)/bin/linux-$(TARGET_ARCH)
PLATFORMS ?= linux/amd64 linux/arm64 darwin/arm64
VERSION ?= $(shell git describe --tags --match 'control-plane/v*' --always --dirty 2>/dev/null | sed 's#^control-plane/##')
DIST_BINS := ao ao-control

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

build: ## Build bin/ao-control and bin/ao for this host
	CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/ ./cmd/ao-control ./cmd/ao

dist: ## Build release archives for ao and ao-control per platform, with LICENSE, README, and SHA256SUMS, into dist/
	rm -rf dist && mkdir -p dist
	@set -e; for bin in $(DIST_BINS); do \
	  for p in $(PLATFORMS); do \
	    os=$${p%/*}; arch=$${p#*/}; dir=$${bin}_$(VERSION)_$${os}_$${arch}; \
	    mkdir -p dist/$$dir; \
	    CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch GOWORK=off go build -trimpath -ldflags='-s -w' -o dist/$$dir/$$bin ./cmd/$$bin; \
	    cp LICENSE README.md dist/$$dir/; \
	    tar -C dist -czf dist/$$dir.tar.gz $$dir; rm -r dist/$$dir; \
	    echo "dist/$$dir.tar.gz"; \
	  done; \
	done
	cd dist && sha256sum *.tar.gz > SHA256SUMS

test: ## Run all control-plane unit and integration tests with -race
	go test -race -count=1 $(if $(RUN),-run '$(RUN)') ./...

lint: ## Lint the Go code and shellcheck scripts
	$(LINTER) run ./...
	shellcheck -x pin-images.sh

pins: ## Verify every Dockerfile base image is pinned by digest
	./pin-images.sh --check
	GOWORK=off go test -count=1 -run '^TestBaseImagesPinned$$' ./cmd/ao-control

check-latest: ## Fail when nono (in ao-control.Dockerfile) has a newer stable release (network)
	@set -e; \
	latest_nono=$$(curl -fsSL "https://api.github.com/repos/nolabs-ai/nono/releases/latest" | sed -n 's/^ *"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p'); \
	[[ -n $$latest_nono ]] || { echo "could not read nolabs-ai/nono's latest release" >&2; exit 1; }; \
	pinned_nono=$$(sed -n 's#^FROM[[:space:]]\{1,\}ghcr\.io/nolabs-ai/nono:v\{0,1\}\([^@[:space:]]*\).*#\1#p' images/ao-control.Dockerfile); \
	if [[ $$latest_nono != "$$pinned_nono" ]]; then echo "nolabs-ai/nono $$latest_nono is out; images/ao-control.Dockerfile runs $$pinned_nono" >&2; exit 1; fi; \
	echo "nolabs-ai/nono: $$pinned_nono is the latest release"

stage-bins: ## Compile static Linux binaries needed by IMAGES once into bin/linux-<arch>/
	@set -euo pipefail; \
	mkdir -p "$(STAGE_DIR)"; \
	rm -f "$(STAGE_DIR)/.tag"; \
	need_worker_daemon=0; need_ao_control=0; need_ao_control_ui=0; need_acp_broker=0; need_org_context=0; \
	for img in $(IMAGES); do \
	  case $$img in \
	    worker-daemon) need_worker_daemon=1 ;; \
	    ao-acp) need_ao_control=1 ;; \
	    ao-control) need_ao_control=1; need_ao_control_ui=1 ;; \
	    ao-sandbox) need_acp_broker=1 ;; \
	    org-context) need_org_context=1 ;; \
	  esac; \
	done; \
	if [[ $$need_ao_control == 1 ]]; then \
	  if [[ $$need_ao_control_ui == 1 ]]; then \
	    if command -v npm >/dev/null 2>&1; then \
	      echo "== building workbench/frontend SPA for staged ao-control"; \
	      (cd "$(ROOT)/workbench/frontend" && npm ci --no-audit --no-fund && npx vite build --logLevel warn); \
	      dist_bak=$$(mktemp -d); \
	      cp -a "$(CURDIR)/internal/web_ui/dist" "$$dist_bak/dist"; \
	      restore_dist() { rm -rf "$(CURDIR)/internal/web_ui/dist" && cp -a "$$dist_bak/dist" "$(CURDIR)/internal/web_ui/dist" && rm -rf "$$dist_bak"; }; \
	      trap restore_dist EXIT; \
	      rm -rf "$(CURDIR)/internal/web_ui/dist"; \
	      cp -a "$(ROOT)/workbench/frontend/dist" "$(CURDIR)/internal/web_ui/dist"; \
	      echo "== building linux/$(TARGET_ARCH) ao-control (with embedded SPA)"; \
	      (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/ao-control" ./cmd/ao-control); \
	      restore_dist; \
	      trap - EXIT; \
	    else \
	      echo "== npm unavailable on host; skipping staged ao-control so ao-control.Dockerfile builds embedded SPA"; \
	      rm -f "$(STAGE_DIR)/ao-control"; \
	    fi; \
	  else \
	    echo "== building linux/$(TARGET_ARCH) ao-control"; \
	    (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/ao-control" ./cmd/ao-control); \
	  fi; \
	fi; \
	if [[ $$need_worker_daemon == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) worker-daemon"; \
	  (cd "$(ROOT)/worker-daemon" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w -X main.version=$(TAG)" -o "$(STAGE_DIR)/worker-daemon" ./cmd/worker-daemon); \
	fi; \
	if [[ $$need_acp_broker == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) acp-broker"; \
	  (cd "$(ROOT)/acp-broker" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/acp-broker" ./cmd/acp-broker); \
	fi; \
	if [[ $$need_org_context == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) org-context"; \
	  (cd "$(ROOT)/org-context" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w -X main.version=$(TAG)" -o "$(STAGE_DIR)/org-context" ./cmd/org-context); \
	fi; \
	printf '%s\n' "$(TAG)" > "$(STAGE_DIR)/.tag"

images: $(if $(filter podman,$(CONTAINER_ENGINE)),stage-bins) ## Build the lean production images, tagged with the commit (TAG), with podman or docker buildx
	@set -euo pipefail; \
	engine="$(CONTAINER_ENGINE)"; \
	case "$$engine" in \
	  podman|docker) ;; \
	  *) echo "unsupported CONTAINER_ENGINE=$$engine (expected podman or docker)" >&2; exit 2 ;; \
	esac; \
	build_cmd=(); \
	if [[ $$engine == podman ]]; then \
	  build_cmd=(podman build -v "$(STAGE_DIR):/staged:ro,z"); \
	  if [[ -n $${CP_NPM_CACHE:-} ]]; then \
	    mkdir -p "$$CP_NPM_CACHE"; \
	    build_cmd+=(-v "$$CP_NPM_CACHE:/root/.npm:z"); \
	  fi; \
	  if [[ -n $${CP_UV_CACHE:-} ]]; then \
	    mkdir -p "$$CP_UV_CACHE"; \
	    build_cmd+=(-v "$$CP_UV_CACHE:/root/.cache/uv:z"); \
	  fi; \
	else \
	  build_cmd=(docker buildx build --load); \
	  if [[ -n "$(DOCKER_BUILDX_CACHE_FLAGS)" ]]; then \
	    read -r -a cache_flags <<< "$(DOCKER_BUILDX_CACHE_FLAGS)"; \
	    build_cmd+=("$${cache_flags[@]}"); \
	  fi; \
	fi; \
	imgs=($(IMAGES)); \
	if [[ $${#imgs[@]} -eq 0 ]]; then exit 0; fi; \
	jobs=$(IMAGE_JOBS); \
	if ! [[ $$jobs =~ ^[0-9]+$$ ]] || ((jobs < 1)); then jobs=1; fi; \
	if ((jobs > 1 && $${#imgs[@]} > 1)); then \
	  base_refs=$$({ \
	    for img in "$${imgs[@]}"; do \
	      awk ' \
	        { sub(/\r$$/, "") } \
	        toupper($$1) == "FROM" { \
	          ref = ""; \
	          for (i = 2; i <= NF; i++) { if ($$i !~ /^--/) { ref = $$i; break } } \
	          if (ref != "" && !(tolower(ref) in stages) && ref ~ /@sha256:/) print ref; \
	          for (i = 2; i < NF; i++) { if (toupper($$i) == "AS") stages[tolower($$(i+1))] = 1 } \
	        }' "images/$$img.Dockerfile"; \
	    done; \
	  } | sort -u); \
	  pull_pids=(); \
	  for ref in $$base_refs; do \
	    if [[ $$engine == podman ]]; then \
	      has_img=0; podman image exists "$$ref" && has_img=1 || true; \
	    else \
	      has_img=0; docker image inspect "$$ref" >/dev/null 2>&1 && has_img=1 || true; \
	    fi; \
	    if ((has_img == 0)); then \
	      echo "== pulling base $$ref"; \
	      "$$engine" pull -q "$$ref" > /dev/null & \
	      pull_pids+=($$!); \
	      if (("$${#pull_pids[@]}" >= jobs)); then \
	        wait "$${pull_pids[0]}"; \
	        pull_pids=("$${pull_pids[@]:1}"); \
	      fi; \
	    fi; \
	  done; \
	  for pid in "$${pull_pids[@]}"; do wait "$$pid"; done; \
	  log_dir=$$(mktemp -d); \
	  trap 'rm -rf "$$log_dir"' EXIT; \
	  declare -A pid_by_img=(); \
	  active_pids=(); \
	  for img in "$${imgs[@]}"; do \
	    echo "== queueing localhost/ortus-nova/$$img:$(TAG) ($$engine)"; \
	    "$${build_cmd[@]}" -f "images/$$img.Dockerfile" --build-arg "REVISION=$(TAG)" -t "localhost/ortus-nova/$$img:$(TAG)" "$(ROOT)" > "$$log_dir/$$img.log" 2>&1 & \
	    pid=$$!; \
	    pid_by_img["$$img"]=$$pid; \
	    active_pids+=($$pid); \
	    if (("$${#active_pids[@]}" >= jobs)); then \
	      wait "$${active_pids[0]}" || true; \
	      active_pids=("$${active_pids[@]:1}"); \
	    fi; \
	  done; \
	  failed=0; \
	  for img in "$${imgs[@]}"; do \
	    rc=0; \
	    wait "$${pid_by_img[$$img]}" || rc=$$?; \
	    echo "== localhost/ortus-nova/$$img:$(TAG)"; \
	    cat "$$log_dir/$$img.log"; \
	    if ((rc != 0)); then failed=1; fi; \
	  done; \
	  exit $$failed; \
	else \
	  for img in "$${imgs[@]}"; do \
	    echo "== localhost/ortus-nova/$$img:$(TAG) ($$engine)"; \
	    "$${build_cmd[@]}" -f "images/$$img.Dockerfile" --build-arg "REVISION=$(TAG)" -t "localhost/ortus-nova/$$img:$(TAG)" "$(ROOT)"; \
	  done; \
	fi

lean-images: ## Build the lean production images with CONTAINER_ENGINE (podman or docker)
	$(MAKE) images IMAGES="$(LEAN_IMAGES)"

live-test: ## Run the lean Go ao-control end-to-end integration tests
	go test -race -count=1 -v -run '^Test(AllRoleEndToEndIntegration|ControlRoleSplitModeWithHTTPEgressAndACP|EgressRoleStartsWithZeroDBOrHatchetCredentials|ACPRoleIsolatedAndProtectsStatus|OperatorTokenDefaultLeastPrivilegeAndRoleValidation)$$' ./cmd/ao-control
