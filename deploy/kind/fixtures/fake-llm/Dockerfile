# Deterministic TLS-enabled fake-llm fixture for local kind development and E2E.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready.
# Build: docker build -t fake-llm deploy/kind/fixtures/fake-llm
FROM docker.io/library/golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY go.mod *.go ./
ARG REVISION=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out \
 && go build -trimpath -ldflags="-s -w" -o /out/fake-llm .

FROM docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 fake-llm \
 && useradd --system --uid 10001 --gid 10001 --home-dir /tmp --no-create-home fake-llm \
 && install -d -m 1777 /tmp
COPY --from=go /out/fake-llm /usr/local/bin/fake-llm
ARG REVISION=unknown
LABEL org.opencontainers.image.title="fake-llm" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/tmp \
    TMPDIR=/tmp
USER 10001:10001
WORKDIR /tmp
EXPOSE 8443 8090
ENTRYPOINT ["/usr/local/bin/fake-llm"]
