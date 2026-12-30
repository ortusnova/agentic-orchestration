# Unified lean Go control-plane image (ao-control): embedded pruned Svelte SPA,
# single static ao-control binary (supporting --role=all|control|egress and
# built-in `ao-control probe`), ca-certificates, git, and unmodified upstream
# nono for per-attempt forge-token subprocesses (-forge-nono).
# Zero Python, zero Node.js, zero openssh-client.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready.
# Build from the repository root: make -C control-plane lean-images.
FROM docker.io/library/node:26.15.1-trixie@sha256:92161bd46fb90ae229ff170d73c37f231bb152f52d2264b72b8ac5d00c760f21 AS frontend
WORKDIR /src/workbench/frontend
COPY workbench/frontend/package.json workbench/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY workbench/frontend/ ./
RUN npx vite build --logLevel warn

FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/httpx/go.mod pkg/httpx/
COPY pkg/openspec/go.mod pkg/openspec/go.sum pkg/openspec/
COPY pkg/secret/go.mod pkg/secret/
COPY pkg/workclass/go.mod pkg/workclass/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN --mount=type=cache,target=/go/pkg/mod \
    cd control-plane && ([ -x /staged/ao-control ] || go mod download)
COPY pkg/ pkg/
COPY control-plane/ control-plane/
RUN rm -rf control-plane/internal/web_ui/dist
COPY --from=frontend /src/workbench/frontend/dist/ control-plane/internal/web_ui/dist/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && if [ -x /staged/ao-control ]; then \
      cp /staged/ao-control /out/ao-control; \
    else \
      cd control-plane && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w" -o /out/ao-control ./cmd/ao-control; \
    fi

FROM ghcr.io/nolabs-ai/nono:0.84.0@sha256:a9597cbe13e04655a07cc139dd05bb8872c8664f35979d737212caf883f38c98 AS nono

FROM docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 ao-control \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/ao-control --no-create-home ao-control \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/ao-control /run/forge-tokens \
 && install -d -m 1777 /tmp
COPY --from=go /out/ao-control /usr/local/bin/ao-control
COPY --from=nono /usr/bin/nono /usr/local/bin/nono
ARG REVISION=unknown
LABEL org.opencontainers.image.title="ao-control" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/ao-control \
    TMPDIR=/tmp \
    GIT_TERMINAL_PROMPT=0 \
    NONO_NO_UPDATE_CHECK=1
USER 10001:10001
WORKDIR /var/lib/ao-control
EXPOSE 8793 7691
ENTRYPOINT ["/usr/local/bin/ao-control"]
CMD ["--role=control"]
