# Organizational context indexer and permission-scoped MCP server (org-context):
# standalone static pure-Go binary, ca-certificates, and git. Zero Python/uv,
# zero cp-probe, zero coupling to control-plane or pkg/{workclass,openspec}.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/org-context and /tmp, and
# zero upstream LLM provider keys.
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/httpx/go.mod pkg/httpx/
COPY pkg/secret/go.mod pkg/secret/
COPY org-context/go.mod org-context/go.sum org-context/
RUN --mount=type=cache,target=/go/pkg/mod \
    cd org-context && ([ -x /staged/org-context ] || go mod download)
COPY pkg/httpx/ pkg/httpx/
COPY pkg/secret/ pkg/secret/
COPY org-context/ org-context/
ARG REVISION=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && if [ -x /staged/org-context ]; then \
      cp /staged/org-context /out/org-context; \
    else \
      cd org-context && CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags="-s -w -X main.version=${REVISION}" -o /out/org-context ./cmd/org-context; \
    fi

FROM docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 org-context \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/org-context --no-create-home org-context \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/org-context /var/lib/org-context/repos /var/lib/org-context/run \
 && install -d -m 1777 /tmp
COPY --from=go /out/org-context /usr/local/bin/org-context
ARG REVISION=unknown
LABEL org.opencontainers.image.title="org-context" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/org-context \
    XDG_RUNTIME_DIR=/var/lib/org-context/run \
    TMPDIR=/tmp \
    ORG_CONTEXT_WORKDIR=/var/lib/org-context/repos \
    GOGC=50 \
    GIT_TERMINAL_PROMPT=0
USER 10001:10001
WORKDIR /var/lib/org-context
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/org-context"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8090"]
