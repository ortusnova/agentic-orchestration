ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG GO_VERSION=1.27.4
ARG GO_SHA256_AMD64=7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840
ARG GO_SHA256_ARM64=3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92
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
