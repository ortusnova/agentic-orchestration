ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG NODE_VERSION=26.13.0
ARG NODE_SHA256_AMD64=d28a96af6c38596f6d9d97c0ee531c13d238d757742387d1928de822d959e997
ARG NODE_SHA256_ARM64=
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) NODE_ARCH="x64"; NODE_SUM="${NODE_SHA256_AMD64}" ;; \
      arm64) NODE_ARCH="arm64"; NODE_SUM="${NODE_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSLo /tmp/node.txz "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${NODE_ARCH}.tar.xz"; \
    if [ -n "${NODE_SUM}" ]; then echo "${NODE_SUM}  /tmp/node.txz" | sha256sum -c -; fi; \
    mkdir -p /opt/node; \
    tar -xJf /tmp/node.txz -C /opt/node --strip-components=1; \
    rm /tmp/node.txz

ENV PATH=/opt/node/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+node
USER 1000:1000
RUN node --version && npm --version
