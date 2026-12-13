# Composite-CI Dockerfile for Sortie + acp-broker + acp-gateway-relay + cp-probe.
#
# Matches homelab's composite multi-image checkout layout (`--local context=.`
# inside `src/`):
#   sortie/                  (companion repo homelab/sortie)
#   agentic-orchestration/   (build_source repo homelab/agentic-orchestration)
#
# For local single-repo builds with the git submodule populated, use
# `control-plane/images/sortie.Dockerfile` via `make -C control-plane images`.
FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY agentic-orchestration/acp-broker/go.mod acp-broker/
RUN cd acp-broker && go mod download
COPY agentic-orchestration/acp-broker/ acp-broker/
RUN cd acp-broker && go build -ldflags "-s -w" -o /out/acp-broker ./cmd/acp-broker
COPY agentic-orchestration/pkg/ pkg/
COPY agentic-orchestration/control-plane/go.mod agentic-orchestration/control-plane/go.sum* control-plane/
RUN cd control-plane && go mod download
COPY agentic-orchestration/control-plane/ control-plane/
RUN cd control-plane && go build -ldflags "-s -w" -o /out/cp-probe ./cmd/cp-probe \
 && go build -ldflags "-s -w" -o /out/acp-gateway-relay ./cmd/acp-gateway-relay
COPY sortie/go.mod sortie/go.sum sortie/
RUN cd sortie && go mod download
COPY sortie/ sortie/
ARG REVISION=unknown
RUN cd sortie && go build -tags osusergo,netgo -ldflags "-s -w -X main.Commit=${REVISION}" -o /out/sortie ./cmd/sortie

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG REVISION=unknown
LABEL org.opencontainers.image.title="sortie" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/sortie --create-home sortie \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/sortie /var/lib/sortie/run \
 && install -d -m 1777 /tmp
COPY agentic-orchestration/control-plane/images/sortie-gitconfig /etc/gitconfig
COPY --from=build /out/ /usr/local/bin/
ENV HOME=/var/lib/sortie XDG_RUNTIME_DIR=/var/lib/sortie/run TMPDIR=/tmp
USER 10001:10001
WORKDIR /var/lib/sortie
ENTRYPOINT ["/usr/local/bin/sortie"]
