# Hardened non-nested gVisor sandbox toolchain image (ao-sandbox) for
# kubernetes-sigs/agent-sandbox (`SandboxTemplate/agent-gvisor-standard`).
# Ships git, Go, Python 3 + uv, Node.js/npm, bash, jq, ripgrep, make, and
# shellcheck in a PodSecurity: restricted (UID/GID 1000:1000),
# readOnlyRootFilesystem-ready container with zero host credentials or SSH.
# Build from the repository root: make -C control-plane images IMAGES=ao-sandbox.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS go
FROM docker.io/library/node:26.14.0-bookworm@sha256:9f86aa4ebc43c4d83c6c53ed61ec5b969a5204c6c59af9ff36a1d566b9b6218f AS node

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="ao-sandbox" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      git \
      jq \
      libatomic1 \
      make \
      patch \
      python3 \
      python3-pip \
      python3-venv \
      ripgrep \
      shellcheck \
      tar \
      unzip \
      xz-utils \
 && pip install --no-cache-dir --break-system-packages 'uv>=0.9' \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 1000 sandbox \
 && useradd --uid 1000 --gid 1000 --home-dir /workspace --no-create-home --shell /bin/bash sandbox \
 && install -d -o 1000 -g 1000 -m 0755 /workspace /run/worker \
 && install -d -m 1777 /tmp
COPY --from=go /usr/local/go /usr/local/go
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/go/bin/go /usr/local/bin/go \
 && ln -s /usr/local/go/bin/gofmt /usr/local/bin/gofmt \
 && ln -s /usr/local/bin/node /usr/local/bin/nodejs \
 && ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx
ENV PATH=/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin \
    HOME=/workspace \
    TMPDIR=/tmp \
    XDG_CACHE_HOME=/tmp/cache \
    GOPATH=/tmp/go \
    GOCACHE=/tmp/go-build \
    GOMODCACHE=/tmp/go/pkg/mod \
    UV_CACHE_DIR=/tmp/uv-cache \
    npm_config_cache=/tmp/npm-cache \
    PYTHONDONTWRITEBYTECODE=1 \
    GIT_TERMINAL_PROMPT=0
USER 1000:1000
WORKDIR /workspace
CMD ["/bin/sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done"]
