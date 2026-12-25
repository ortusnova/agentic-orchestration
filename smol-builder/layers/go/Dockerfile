ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG GO_VERSION=1.27.3
ARG GO_SHA256_AMD64=65efbc80fdc1fa2cd2631cad5b481777a68e8725f34e89f50fc6ac714e379b40
ARG GO_SHA256_ARM64=
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) GO_ARCH="amd64"; GO_SUM="${GO_SHA256_AMD64}" ;; \
      arm64) GO_ARCH="arm64"; GO_SUM="${GO_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSLo /tmp/go.tgz "https://go.dev/dl/go${GO_VERSION}.linux-${GO_ARCH}.tar.gz"; \
    if [ -n "${GO_SUM}" ]; then echo "${GO_SUM}  /tmp/go.tgz" | sha256sum -c -; fi; \
    tar -xzf /tmp/go.tgz -C /usr/local; \
    rm /tmp/go.tgz; \
    mkdir -p /home/sandbox/go && chown -R 1000:1000 /home/sandbox/go

ENV GOPATH=/home/sandbox/go
ENV PATH=/usr/local/go/bin:/home/sandbox/go/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+go
USER 1000:1000
RUN go version
