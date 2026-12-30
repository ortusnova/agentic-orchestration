ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG GO_VERSION=1.27.5
ARG GO_SHA256_AMD64=174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91
ARG GO_SHA256_ARM64=6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) GO_ARCH="amd64"; GO_SUM="${GO_SHA256_AMD64}" ;; \
      arm64) GO_ARCH="arm64"; GO_SUM="${GO_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    test -n "${GO_SUM}"; \
    curl -fsSLo /tmp/go.tgz "https://go.dev/dl/go${GO_VERSION}.linux-${GO_ARCH}.tar.gz"; \
    echo "${GO_SUM}  /tmp/go.tgz" | sha256sum -c -; \
    tar -xzf /tmp/go.tgz -C /usr/local; \
    rm /tmp/go.tgz; \
    mkdir -p /home/sandbox/go && chown -R 1000:1000 /home/sandbox/go

ENV GOPATH=/home/sandbox/go
ENV PATH=/usr/local/go/bin:/home/sandbox/go/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+go
USER 1000:1000
RUN go version
