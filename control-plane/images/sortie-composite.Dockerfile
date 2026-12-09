# Composite-CI Dockerfile for Sortie + acp-broker + cp-probe.
#
# Matches homelab's composite multi-image checkout layout (`--local context=.`
# inside `src/`):
#   sortie/                  (companion repo homelab/sortie)
#   agentic-orchestration/   (build_source repo homelab/agentic-orchestration)
#
# For local single-repo builds with the git submodule populated, use
# `control-plane/images/sortie.Dockerfile` via `make -C control-plane images`.
FROM docker.io/library/golang:1.26.10-bookworm@sha256:632dff7351799a5a9954a48dc06670ade72ee44e8c351cdc0e5a57af2fea21af AS build
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
ARG REVISION=unknown
WORKDIR /src
COPY sortie/ sortie/
COPY agentic-orchestration/acp-broker/ acp-broker/
COPY agentic-orchestration/control-plane/ control-plane/
RUN cd sortie && go build -tags osusergo,netgo -ldflags "-s -w -X main.Commit=${REVISION}" -o /out/sortie ./cmd/sortie
RUN cd acp-broker && go build -ldflags "-s -w" -o /out/acp-broker ./cmd/acp-broker
RUN cd control-plane && go build -ldflags "-s -w" -o /out/cp-probe ./cmd/cp-probe

FROM docker.io/library/debian:bookworm-slim@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8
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
