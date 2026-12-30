# Hardened non-nested gVisor sandbox toolchain image (ao-sandbox) for
# kubernetes-sigs/agent-sandbox (`SandboxTemplate/agent-gvisor-standard`).
# Ships git, Go, Python 3 + uv, Node.js/npm, bash, jq, ripgrep, make, and
# shellcheck in a PodSecurity: restricted (UID/GID 1000:1000),
# readOnlyRootFilesystem-ready container with zero host credentials or SSH.
# Build from the repository root: make -C control-plane images IMAGES=ao-sandbox.
FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/secret/ pkg/secret/
COPY acp-broker/ acp-broker/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && if [ -x /staged/acp-broker ]; then \
      cp /staged/acp-broker /out/acp-broker; \
    else \
      cd acp-broker && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w" -o /out/acp-broker ./cmd/acp-broker; \
    fi

FROM docker.io/library/node:26.15.1-trixie@sha256:92161bd46fb90ae229ff170d73c37f231bb152f52d2264b72b8ac5d00c760f21 AS node

FROM docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
ARG TARGETARCH
ARG UV_VERSION=0.13.6
ARG UV_SHA256_AMD64=f29c3e94ffabd7e6f3ba521dba169a9b7ec12100bf3257087f0f24f6123f3645
ARG UV_SHA256_ARM64=229e194255c7958d86d56e8790d969a6f74736592133f0dfd0076f754c642c1d
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      gh \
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
 && rm -rf /var/lib/apt/lists/* \
 && set -eu; \
    arch="${TARGETARCH:-$(uname -m)}"; \
    case "${arch}" in \
      amd64|x86_64) uv_triple="x86_64-unknown-linux-gnu"; uv_sum="${UV_SHA256_AMD64}" ;; \
      arm64|aarch64) uv_triple="aarch64-unknown-linux-gnu"; uv_sum="${UV_SHA256_ARM64}" ;; \
      *) echo "unsupported architecture for uv: ${arch}" >&2; exit 1 ;; \
    esac; \
    test -n "${uv_sum}"; \
    curl -fsSLo /tmp/uv.tgz "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-${uv_triple}.tar.gz"; \
    printf '%s  /tmp/uv.tgz\n' "${uv_sum}" | sha256sum -c -; \
    tar --no-same-owner -xzf /tmp/uv.tgz -C /usr/local/bin --strip-components=1; \
    chmod 0755 /usr/local/bin/uv /usr/local/bin/uvx; \
    rm -f /tmp/uv.tgz; \
    /usr/local/bin/uv --version \
 && groupadd --gid 1000 sandbox \
 && useradd --uid 1000 --gid 1000 --home-dir /workspace --no-create-home --shell /bin/bash sandbox \
 && install -d -o 1000 -g 1000 -m 0755 /workspace /run/worker \
 && install -d -m 1777 /tmp
COPY --from=go /usr/local/go /usr/local/go
COPY --from=go /out/acp-broker /usr/local/bin/acp-broker
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/go/bin/go /usr/local/bin/go \
 && ln -s /usr/local/go/bin/gofmt /usr/local/bin/gofmt \
 && ln -s /usr/local/bin/node /usr/local/bin/nodejs \
 && ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && printf '#!/bin/sh\nexec /usr/local/bin/acp-broker sandbox-agent "$@"\n' > /usr/local/bin/agent-acp \
 && chmod 0755 /usr/local/bin/agent-acp \
 && git config --system --add safe.directory '*'
ARG REVISION=unknown
LABEL org.opencontainers.image.title="ao-sandbox" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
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
