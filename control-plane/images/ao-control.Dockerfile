# Unified lean Go control-plane image (ao-control): embedded pruned Svelte SPA,
# single static ao-control binary (supporting --role=all|control|egress and
# built-in `ao-control probe`), ca-certificates, git, and unmodified upstream
# nono for per-attempt forge-token subprocesses (-forge-nono).
# Zero Python, zero Node.js, zero openssh-client.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready.
# Build from the repository root: make -C control-plane lean-images.
FROM docker.io/library/node:26.14.0-bookworm@sha256:9f86aa4ebc43c4d83c6c53ed61ec5b969a5204c6c59af9ff36a1d566b9b6218f AS frontend
WORKDIR /src/workbench/frontend
COPY workbench/frontend/package.json workbench/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY workbench/frontend/ ./
RUN npx vite build --logLevel warn

FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && go mod download
COPY control-plane/ control-plane/
RUN rm -rf control-plane/internal/web_ui/dist
COPY --from=frontend /src/workbench/frontend/dist/ control-plane/internal/web_ui/dist/
RUN mkdir -p /out \
 && cd control-plane \
 && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w" -o /out/ao-control ./cmd/ao-control

FROM ghcr.io/nolabs-ai/nono:0.83.0@sha256:e5d5b91dc7a7ade7d413b72cb3d93d69d8a2f0d19610d339895343b3663b510d AS nono

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="ao-control" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 ao-control \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/ao-control --no-create-home ao-control \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/ao-control /run/forge-tokens \
 && install -d -m 1777 /tmp
COPY --from=go /out/ao-control /usr/local/bin/ao-control
COPY --from=nono /usr/bin/nono /usr/local/bin/nono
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
