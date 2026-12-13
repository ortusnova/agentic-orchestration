# The control plane's own tools: cpctl, the egress gate (cp-egress),
# cp-probe, and the pinned unmodified upstream nono binary for per-attempt
# GitHub forge-token subprocesses (-forge-nono).
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && (([ -x /staged/cpctl ] && [ -x /staged/cp-egress ] && [ -x /staged/cp-probe ]) || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/cpctl ] && [ -x /staged/cp-egress ] && [ -x /staged/cp-probe ]; then \
      cp /staged/cpctl /staged/cp-egress /staged/cp-probe /out/; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/ ./cmd/cpctl ./cmd/cp-egress ./cmd/cp-probe; \
    fi

FROM ghcr.io/nolabs-ai/nono:0.83.0@sha256:e5d5b91dc7a7ade7d413b72cb3d93d69d8a2f0d19610d339895343b3663b510d AS nono

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="control-plane" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /tmp --no-create-home cp-egress \
 && install -d -o 10001 -g 10001 -m 0700 /run/forge-tokens \
 && install -d -m 1777 /tmp
COPY --from=build /out/ /usr/local/bin/
COPY --from=nono /usr/bin/nono /usr/local/bin/nono
ENV PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp TMPDIR=/tmp NONO_NO_UPDATE_CHECK=1
USER 10001:10001
ENTRYPOINT []
CMD ["cp-egress"]
