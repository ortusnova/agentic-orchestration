# Build, test and lint the control plane: its tools (cpctl, the egress gate,
# cp-probe), the compose project and its images. The root Makefile's test and
# lint run these too.

SHELL := bash

.PHONY: help build dist test lint check-latest stage-bins images lean-images live-test pins

# The commit the images are built from, and their tag.
TAG ?= $(shell git rev-parse HEAD)
ROOT := $(abspath ..)
IMAGES := sortie acp-broker workbench control-plane acp-gateway worker-daemon-k8s org-context
LEAN_IMAGES := ao-control ao-acp worker-daemon org-context
IMAGE_JOBS ?= 4
TARGET_ARCH ?= $(shell go env GOARCH)
STAGE_DIR := $(CURDIR)/bin/linux-$(TARGET_ARCH)
PLATFORMS ?= linux/amd64 linux/arm64 darwin/arm64
VERSION ?= $(shell git describe --tags --match 'control-plane/v*' --always --dirty 2>/dev/null | sed 's#^control-plane/##')
DIST_BINS := ao ao-control

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-13s %s\n", $$1, $$2}'

build: ## Build bin/ao-control, bin/ao, and legacy control-plane binaries for this host
	CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/ ./cmd/ao-control ./cmd/ao ./cmd/cpctl ./cmd/cp-egress ./cmd/cp-probe ./cmd/acp-gateway ./cmd/acp-gateway-relay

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

test: ## Run the tests (the live scenarios skip; live-test runs them)
	go test -race -count=1 $(if $(RUN),-run '$(RUN)') ./...

lint: ## Lint the Go code and shellcheck the scripts
	golangci-lint run ./...
	shellcheck -x cp.sh pin-images.sh livetest/run.sh

pins: ## Verify every Dockerfile base image and upstream compose image is pinned by digest
	./pin-images.sh --check
	GOWORK=off go test -count=1 -run '^TestBaseImagesPinned$$' ./cmd/ao-control

check-latest: ## Fail when nono (in ao-control.Dockerfile) or Pomerium (while compose.yaml exists) has a newer stable release (network)
	@set -e; \
	latest_nono=$$(curl -fsSL "https://api.github.com/repos/nolabs-ai/nono/releases/latest" | sed -n 's/^ *"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p'); \
	[[ -n $$latest_nono ]] || { echo "could not read nolabs-ai/nono's latest release" >&2; exit 1; }; \
	pinned_nono=$$(sed -n 's#^FROM[[:space:]]\{1,\}ghcr\.io/nolabs-ai/nono:v\{0,1\}\([^@[:space:]]*\).*#\1#p' images/ao-control.Dockerfile); \
	if [[ $$latest_nono != "$$pinned_nono" ]]; then echo "nolabs-ai/nono $$latest_nono is out; images/ao-control.Dockerfile runs $$pinned_nono" >&2; exit 1; fi; \
	echo "nolabs-ai/nono: $$pinned_nono is the latest release"; \
	if [[ -f compose.yaml ]]; then \
	  latest_pom=$$(curl -fsSL "https://api.github.com/repos/pomerium/pomerium/releases/latest" | sed -n 's/^ *"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p'); \
	  [[ -n $$latest_pom ]] || { echo "could not read pomerium/pomerium's latest release" >&2; exit 1; }; \
	  pinned_pom=$$(sed -n 's#^ *image: *docker\.io/pomerium/pomerium:v\{0,1\}\([^@ ]*\).*#\1#p' compose.yaml); \
	  if [[ $$latest_pom != "$$pinned_pom" ]]; then echo "pomerium/pomerium $$latest_pom is out; compose.yaml runs $$pinned_pom" >&2; exit 1; fi; \
	  echo "pomerium/pomerium: $$pinned_pom is the latest release"; \
	fi

stage-bins: ## Compile static Linux binaries needed by IMAGES once into bin/linux-<arch>/
	@set -euo pipefail; \
	mkdir -p "$(STAGE_DIR)"; \
	rm -f "$(STAGE_DIR)/.tag"; \
	need_sortie=0; need_broker=0; need_cp=0; need_probe=0; need_acp_gateway=0; need_worker_daemon=0; need_ao_control=0; \
	for img in $(IMAGES); do \
	  case $$img in \
	    sortie) need_sortie=1; need_broker=1; need_probe=1 ;; \
	    acp-broker) need_broker=1 ;; \
	    workbench) need_broker=1; need_probe=1 ;; \
	    control-plane) need_cp=1; need_probe=1 ;; \
	    acp-gateway) need_acp_gateway=1; need_probe=1 ;; \
	    worker-daemon-k8s) need_worker_daemon=1; need_probe=1 ;; \
	    worker-daemon) need_worker_daemon=1 ;; \
	    ao-acp) need_ao_control=1 ;; \
	    ao-control|org-context) ;; \
	  esac; \
	done; \
	if [[ $$need_sortie == 1 && ! -f "$(ROOT)/sortie/go.mod" ]]; then \
	  echo "== initializing sortie submodule"; \
	  git -C "$(ROOT)" submodule update --init sortie; \
	fi; \
	if [[ $$need_broker == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) acp-broker"; \
	  (cd "$(ROOT)/acp-broker" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/acp-broker" ./cmd/acp-broker); \
	fi; \
	if [[ $$need_cp == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) cpctl cp-egress cp-probe"; \
	  (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/" ./cmd/cpctl ./cmd/cp-egress ./cmd/cp-probe); \
	elif [[ $$need_probe == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) cp-probe"; \
	  (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/cp-probe" ./cmd/cp-probe); \
	fi; \
	if [[ $$need_ao_control == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) ao-control"; \
	  (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/ao-control" ./cmd/ao-control); \
	fi; \
	if [[ $$need_acp_gateway == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) acp-gateway"; \
	  (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/acp-gateway" ./cmd/acp-gateway); \
	fi; \
	if [[ $$need_worker_daemon == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) worker-daemon"; \
	  (cd "$(ROOT)/worker-daemon" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w -X main.version=$(TAG)" -o "$(STAGE_DIR)/worker-daemon" ./cmd/worker-daemon); \
	fi; \
	if [[ $$need_sortie == 1 ]]; then \
	  echo "== building linux/$(TARGET_ARCH) acp-gateway-relay"; \
	  (cd "$(CURDIR)" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -ldflags "-s -w" -o "$(STAGE_DIR)/acp-gateway-relay" ./cmd/acp-gateway-relay); \
	  echo "== building linux/$(TARGET_ARCH) sortie"; \
	  (cd "$(ROOT)/sortie" && CGO_ENABLED=0 GOOS=linux GOARCH="$(TARGET_ARCH)" GOWORK=off go build -trimpath -tags osusergo,netgo -ldflags "-s -w -X main.Commit=$(TAG)" -o "$(STAGE_DIR)/sortie" ./cmd/sortie); \
	fi; \
	printf '%s\n' "$(TAG)" > "$(STAGE_DIR)/.tag"

images: stage-bins ## Build the images built here, tagged with the commit (TAG), with podman
	@set -euo pipefail; \
	build_flags=(-v "$(STAGE_DIR):/staged:ro,z"); \
	if [[ -n $${CP_NPM_CACHE:-} ]]; then \
	  mkdir -p "$$CP_NPM_CACHE"; \
	  build_flags+=(-v "$$CP_NPM_CACHE:/root/.npm:z"); \
	fi; \
	if [[ -n $${CP_UV_CACHE:-} ]]; then \
	  mkdir -p "$$CP_UV_CACHE"; \
	  build_flags+=(-v "$$CP_UV_CACHE:/root/.cache/uv:z"); \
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
	    if ! podman image exists "$$ref"; then \
	      echo "== pulling base $$ref"; \
	      podman pull -q "$$ref" > /dev/null & \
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
	    echo "== queueing localhost/ortus-nova/$$img:$(TAG)"; \
	    podman build "$${build_flags[@]}" -f "images/$$img.Dockerfile" --build-arg "REVISION=$(TAG)" -t "localhost/ortus-nova/$$img:$(TAG)" "$(ROOT)" > "$$log_dir/$$img.log" 2>&1 & \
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
	    echo "== localhost/ortus-nova/$$img:$(TAG)"; \
	    podman build "$${build_flags[@]}" -f "images/$$img.Dockerfile" --build-arg "REVISION=$(TAG)" -t "localhost/ortus-nova/$$img:$(TAG)" "$(ROOT)"; \
	  done; \
	fi

lean-images: ## Build the lean production images (ao-control, ao-acp, worker-daemon, org-context) with podman
	$(MAKE) images IMAGES="$(LEAN_IMAGES)"

live-test: ## Start the compose project under rootless podman with test certificates and fake credentials, run every scenario, stop it
	CP_TAG=$(TAG) ./livetest/run.sh
