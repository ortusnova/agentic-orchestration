# Isolated ACP gateway role image (ao-acp): runs the unified ao-control binary
# with --role=acp alongside the pinned Node.js runtime and
# @earendil-works/pi-coding-agent package so API/UI rollouts never interrupt
# live ACP turns.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready.
# Build from the repository root: make -C control-plane lean-images.
FROM docker.io/library/golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && ([ -x /staged/ao-control ] || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/ao-control ]; then \
      cp /staged/ao-control /out/ao-control; \
    else \
      cd control-plane && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w" -o /out/ao-control ./cmd/ao-control; \
    fi

FROM docker.io/library/node:26.14.0-trixie@sha256:7cac8c49096be811e6fd4b965ace0998580f863837b09ad882cc236c461ac48a
ARG REVISION=unknown
ARG PI_CODING_AGENT_PKG=@earendil-works/pi-coding-agent@1.0.0
LABEL org.opencontainers.image.title="ao-acp" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN npm install -g --ignore-scripts --no-audit --no-fund "${PI_CODING_AGENT_PKG}" \
 && npm cache clean --force \
 && groupadd --system --gid 10001 acp-gateway \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/acp-gateway --no-create-home acp-gateway \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/acp-gateway /run/acp-gateway /run/acp-gateway/creds \
 && install -d -m 1777 /tmp
COPY --from=go /out/ao-control /usr/local/bin/ao-control
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/acp-gateway \
    TMPDIR=/tmp \
    ACP_GATEWAY_CRED_DIR=/run/acp-gateway/creds
USER 10001:10001
WORKDIR /var/lib/acp-gateway
EXPOSE 7692
ENTRYPOINT ["/usr/local/bin/ao-control"]
CMD ["--role=acp"]
