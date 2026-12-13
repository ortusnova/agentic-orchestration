# Centralized control-plane unified Provider Router & ACP gateway service
# (acp-gateway) with pinned `pi` runtime for pi-http adapters and cp-probe for
# health checks. Multi-arch digest-pinned, non-root (10001:10001),
# readOnlyRootFilesystem-ready, and stateless (pod-local emptyDir credential
# hydration from OpenBao, no RWO PVC).
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && (([ -x /staged/acp-gateway ] && [ -x /staged/cp-probe ]) || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/acp-gateway ] && [ -x /staged/cp-probe ]; then \
      cp /staged/acp-gateway /staged/cp-probe /out/; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/ ./cmd/acp-gateway ./cmd/cp-probe; \
    fi

FROM docker.io/library/node:26.13.1-bookworm@sha256:893ea48106e988a5f91e69629d6472600daa9d0494adf7db87eb0b886ce82255
ARG REVISION=unknown
ARG PI_CODING_AGENT_PKG=@earendil-works/pi-coding-agent@1.0.0
LABEL org.opencontainers.image.title="acp-gateway" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN npm install -g --ignore-scripts --no-audit --no-fund "${PI_CODING_AGENT_PKG}" \
 && npm cache clean --force \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/acp-gateway --no-create-home acp-gateway \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/acp-gateway /run/acp-gateway /run/acp-gateway/creds \
 && install -d -m 1777 /tmp
COPY --from=build /out/ /usr/local/bin/
ENV PATH=/usr/local/bin:/usr/bin:/bin HOME=/var/lib/acp-gateway TMPDIR=/tmp ACP_GATEWAY_CRED_DIR=/run/acp-gateway/creds
USER 10001:10001
WORKDIR /var/lib/acp-gateway
ENTRYPOINT ["/usr/local/bin/acp-gateway"]
