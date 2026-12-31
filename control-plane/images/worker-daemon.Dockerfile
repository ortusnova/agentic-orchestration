# Unified lean pure-compute worker daemon image (worker-daemon): single static
# worker-daemon binary, ca-certificates, and git. Zero openssh-client, zero
# cp-probe, zero host credentials.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/worker-daemon and /tmp.
# Build from the repository root: make -C control-plane lean-images.
FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/httpx/go.mod pkg/httpx/
COPY pkg/secret/go.mod pkg/secret/
COPY pkg/workclass/go.mod pkg/workclass/
COPY worker-daemon/go.mod worker-daemon/go.sum worker-daemon/
RUN --mount=type=cache,target=/go/pkg/mod \
    cd worker-daemon && ([ -x /staged/worker-daemon ] || go mod download)
COPY pkg/ pkg/
COPY worker-daemon/ worker-daemon/
ARG REVISION=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && if [ -x /staged/worker-daemon ]; then \
      cp /staged/worker-daemon /out/worker-daemon; \
    else \
      cd worker-daemon && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w -X main.version=${REVISION}" -o /out/worker-daemon ./cmd/worker-daemon; \
    fi

FROM docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 worker-daemon \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/worker-daemon --no-create-home worker-daemon \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/worker-daemon \
 && install -d -m 1777 /tmp
COPY --from=go /out/worker-daemon /usr/local/bin/worker-daemon
ARG REVISION=unknown
LABEL org.opencontainers.image.title="worker-daemon" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/worker-daemon \
    TMPDIR=/tmp \
    GIT_TERMINAL_PROMPT=0
USER 10001:10001
WORKDIR /var/lib/worker-daemon
ENTRYPOINT ["/usr/local/bin/worker-daemon"]
