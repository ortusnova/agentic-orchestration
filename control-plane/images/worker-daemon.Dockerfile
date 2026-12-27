# Unified lean pure-compute worker daemon image (worker-daemon): single static
# worker-daemon binary, ca-certificates, and git. Zero openssh-client, zero
# cp-probe, zero host credentials.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/worker-daemon and /tmp.
# Build from the repository root: make -C control-plane lean-images.
FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY worker-daemon/go.mod worker-daemon/go.sum worker-daemon/
RUN cd worker-daemon && ([ -x /staged/worker-daemon ] || go mod download)
COPY worker-daemon/ worker-daemon/
ARG REVISION=unknown
RUN mkdir -p /out && if [ -x /staged/worker-daemon ]; then \
      cp /staged/worker-daemon /out/worker-daemon; \
    else \
      cd worker-daemon && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w -X main.version=${REVISION}" -o /out/worker-daemon ./cmd/worker-daemon; \
    fi

FROM docker.io/library/debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG REVISION=unknown
LABEL org.opencontainers.image.title="worker-daemon" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 worker-daemon \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/worker-daemon --no-create-home worker-daemon \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/worker-daemon \
 && install -d -m 1777 /tmp
COPY --from=go /out/worker-daemon /usr/local/bin/worker-daemon
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/worker-daemon \
    TMPDIR=/tmp \
    GIT_TERMINAL_PROMPT=0
USER 10001:10001
WORKDIR /var/lib/worker-daemon
ENTRYPOINT ["/usr/local/bin/worker-daemon"]
