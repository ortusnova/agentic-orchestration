# Thin compatibility wrapper image for steward-worker building the unified
# cmd/worker-daemon binary (kept non-breaking until Step C4/D1 migrates
# deployment manifests and image builds onto worker-daemon-k8s).
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/steward-worker and /tmp,
# and zero host credentials.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && ([ -x /staged/cp-probe ] || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/cp-probe ]; then \
      cp /staged/cp-probe /out/cp-probe; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/cp-probe ./cmd/cp-probe; \
    fi
COPY worker-daemon/go.mod worker-daemon/go.sum worker-daemon/
RUN cd worker-daemon && ([ -x /staged/worker-daemon ] || go mod download)
COPY worker-daemon/ worker-daemon/
ARG REVISION=unknown
RUN if [ -x /staged/worker-daemon ]; then \
      cp /staged/worker-daemon /out/worker-daemon; \
    else \
      cd worker-daemon && go build -ldflags "-s -w -X main.version=${REVISION}" -o /out/worker-daemon ./cmd/worker-daemon; \
    fi

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="steward-worker" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/steward-worker --no-create-home steward-worker \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/steward-worker \
 && install -d -m 1777 /tmp
COPY --from=build /out/ /usr/local/bin/
RUN ln -s /usr/local/bin/worker-daemon /usr/local/bin/steward-worker
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/steward-worker \
    TMPDIR=/tmp
USER 10001:10001
WORKDIR /var/lib/steward-worker
ENTRYPOINT ["/usr/local/bin/worker-daemon"]
CMD ["run", "-workflows", "/etc/steward-worker/steward-workflows.yaml"]
