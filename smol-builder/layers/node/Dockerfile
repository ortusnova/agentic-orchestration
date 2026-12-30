ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG NODE_VERSION=26.15.1
ARG NODE_SHA256_AMD64=382e7f8a496c242fcfa2063d23d7904cb5b0629a6cb059e26548f047511e41ae
ARG NODE_SHA256_ARM64=47740c479c839dec174bfffccda8207540211c4d33031759fa168472f2fa6420
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) NODE_ARCH="x64"; NODE_SUM="${NODE_SHA256_AMD64}" ;; \
      arm64) NODE_ARCH="arm64"; NODE_SUM="${NODE_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    test -n "${NODE_SUM}"; \
    curl -fsSLo /tmp/node.txz "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${NODE_ARCH}.tar.xz"; \
    echo "${NODE_SUM}  /tmp/node.txz" | sha256sum -c -; \
    mkdir -p /opt/node; \
    tar -xJf /tmp/node.txz -C /opt/node --strip-components=1; \
    rm /tmp/node.txz

ENV PATH=/opt/node/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+node
USER 1000:1000
RUN node --version && npm --version
