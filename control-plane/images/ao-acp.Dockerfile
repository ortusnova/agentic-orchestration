# Isolated ACP gateway role image (ao-acp): runs the unified ao-control binary
# with --role=acp alongside the pinned Node.js runtime and
# @earendil-works/pi-coding-agent package so API/UI rollouts never interrupt
# live ACP turns.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready.
# Build from the repository root: make -C control-plane lean-images.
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
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && if [ -x /staged/ao-control ]; then \
      cp /staged/ao-control /out/ao-control; \
    else \
      cd control-plane && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w" -o /out/ao-control ./cmd/ao-control; \
    fi

FROM docker.io/library/node:26.15.1-trixie@sha256:92161bd46fb90ae229ff170d73c37f231bb152f52d2264b72b8ac5d00c760f21
ARG TARGETARCH
ARG PI_CODING_AGENT_PKG=@earendil-works/pi-coding-agent@1.0.0
ARG AGY_VERSION=1.6.3-6436761342181376
ARG AGY_AMD64_SHA512=f54007ef7aaafea36535459780c4450f86bf37c402503a87d880363645400eab63fda19fcf2deb55e451bbf901968ece1590e648a91e43be3ac072314ce1104f
ARG AGY_ARM64_SHA512=2dfabab22d081f94d9b6abfddd2a06dc2afacbd64fc13889d128f644c1cdc1742db510351c38925a12d1f5da2c7c9bab5ce88f938df62517d8205e4e25b741a6
RUN set -eu; \
    arch="${TARGETARCH:-$(uname -m)}"; \
    case "${arch}" in \
      amd64|x86_64) agy_rel="linux-x64/cli_linux_x64.tar.gz"; agy_sha512="${AGY_AMD64_SHA512}" ;; \
      arm64|aarch64) agy_rel="linux-arm/cli_linux_arm64.tar.gz"; agy_sha512="${AGY_ARM64_SHA512}" ;; \
      *) echo "unsupported architecture for agy: ${arch}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://storage.googleapis.com/antigravity-public/antigravity-cli/${AGY_VERSION}/${agy_rel}" -o /tmp/agy.tar.gz; \
    printf '%s  /tmp/agy.tar.gz\n' "${agy_sha512}" | sha512sum -c -; \
    tar -xzf /tmp/agy.tar.gz -C /tmp antigravity; \
    install -m 0755 /tmp/antigravity /usr/local/bin/agy; \
    rm -f /tmp/agy.tar.gz /tmp/antigravity; \
    /usr/local/bin/agy --version
RUN npm install -g --ignore-scripts --no-audit --no-fund "${PI_CODING_AGENT_PKG}" \
 && npm cache clean --force \
 && groupadd --system --gid 10001 acp-gateway \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/acp-gateway --no-create-home acp-gateway \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/acp-gateway /run/acp-gateway /run/acp-gateway/creds \
 && install -d -m 1777 /tmp
COPY --from=go /out/ao-control /usr/local/bin/ao-control
ARG REVISION=unknown
LABEL org.opencontainers.image.title="ao-acp" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/acp-gateway \
    TMPDIR=/tmp \
    ACP_GATEWAY_CRED_DIR=/run/acp-gateway/creds
USER 10001:10001
WORKDIR /var/lib/acp-gateway
EXPOSE 7692
ENTRYPOINT ["/usr/local/bin/ao-control"]
CMD ["--role=acp"]
