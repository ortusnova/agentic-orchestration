# Centralized control-plane ACP gateway service (acp-gateway) with cp-probe
# for health checks. Multi-arch digest-pinned, non-root (10001:10001), and
# readOnlyRootFilesystem-ready.
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY control-plane/go.mod control-plane/
RUN cd control-plane && (([ -x /staged/acp-gateway ] && [ -x /staged/cp-probe ]) || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/acp-gateway ] && [ -x /staged/cp-probe ]; then \
      cp /staged/acp-gateway /staged/cp-probe /out/; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/ ./cmd/acp-gateway ./cmd/cp-probe; \
    fi

FROM docker.io/library/debian:bookworm-slim@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8
ARG REVISION=unknown
LABEL org.opencontainers.image.title="acp-gateway" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/acp-gateway --no-create-home acp-gateway \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/acp-gateway /run/acp-gateway \
 && install -d -m 1777 /tmp
COPY --from=build /out/ /usr/local/bin/
ENV PATH=/usr/local/bin:/usr/bin:/bin HOME=/var/lib/acp-gateway TMPDIR=/tmp
USER 10001:10001
WORKDIR /var/lib/acp-gateway
ENTRYPOINT ["/usr/local/bin/acp-gateway"]
