# Standalone control-plane workstream intake service (workstream-intake)
# with cp-probe for internal health probes. Outbound-only Socket Mode and
# Gateway WebSocket connectors operate with zero public inbound ports.
# Multi-arch digest-pinned, non-root (10001:10001), readOnlyRootFilesystem-ready.
# Standalone build from the repository root:
#   podman build -f control-plane/images/workstream-intake.Dockerfile .
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && (([ -x /staged/workstream-intake ] && [ -x /staged/cp-probe ]) || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/workstream-intake ] && [ -x /staged/cp-probe ]; then \
      cp /staged/workstream-intake /staged/cp-probe /out/; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/ ./cmd/workstream-intake ./cmd/cp-probe; \
    fi

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="workstream-intake" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/workstream-intake --no-create-home workstream-intake \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/workstream-intake \
 && install -d -m 1777 /tmp
COPY --from=build /out/ /usr/local/bin/
ENV PATH=/usr/local/bin:/usr/bin:/bin HOME=/var/lib/workstream-intake TMPDIR=/tmp
USER 10001:10001
WORKDIR /var/lib/workstream-intake
ENTRYPOINT ["/usr/local/bin/workstream-intake"]
