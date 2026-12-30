ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG NODE_VERSION=26.15.0
ARG NODE_SHA256_AMD64=8cca2e7a67e8e7d21ba7929638b18c5ad1c77a3229c1105b687dd1522b7c3fc6
ARG NODE_SHA256_ARM64=9e5b85bcf94d014fa1790a3215f9d72974ad5832fa9f9b9459fa01d415fd30af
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
