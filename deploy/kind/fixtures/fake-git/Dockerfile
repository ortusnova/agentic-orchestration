# Deterministic fake-git fixture (Git smart-HTTP + GitHub-compatible REST API)
# for local kind development and E2E.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/fake-git/repos and /tmp.
# Build: docker build -t fake-git deploy/kind/fixtures/fake-git
FROM docker.io/library/golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY go.mod *.go ./
ARG REVISION=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out \
 && go build -trimpath -ldflags="-s -w" -o /out/fake-git .

FROM docker.io/library/debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git tini \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 fake-git \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/fake-git --no-create-home fake-git \
 && install -d -o 10001 -g 10001 -m 0750 /var/lib/fake-git/repos \
 && install -d -m 1777 /tmp
COPY --from=go /out/fake-git /usr/local/bin/fake-git
ARG REVISION=unknown
LABEL org.opencontainers.image.title="fake-git" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
ENV PATH=/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/fake-git \
    TMPDIR=/tmp \
    GIT_TERMINAL_PROMPT=0
USER 10001:10001
WORKDIR /var/lib/fake-git
EXPOSE 8091 8444
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/fake-git"]
