ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG UV_VERSION=0.14.0
ARG UV_SHA256_AMD64=5ef099434875a9c9178db4c6d058b829f9b0619aaf9258ee38dec848acc216b9
ARG UV_SHA256_ARM64=8c02faed8eca1fba99194a9ee56c4795ff78d894bb28559cc2898257d7a88fef
ARG PYTHON_VERSION=3.15.2
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) UV_TRIPLE="x86_64-unknown-linux-gnu"; UV_SUM="${UV_SHA256_AMD64}" ;; \
      arm64) UV_TRIPLE="aarch64-unknown-linux-gnu"; UV_SUM="${UV_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    test -n "${UV_SUM}"; \
    curl -fsSLo /tmp/uv.tgz "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-${UV_TRIPLE}.tar.gz"; \
    echo "${UV_SUM}  /tmp/uv.tgz" | sha256sum -c -; \
    tar -xzf /tmp/uv.tgz -C /usr/local/bin --strip-components=1; \
    rm /tmp/uv.tgz

# uv verifies the interpreter download against its own pinned hashes.
ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python UV_PYTHON_BIN_DIR=/usr/local/bin
RUN uv python install "${PYTHON_VERSION}" --default \
 && chmod -R a+rX /opt/uv-python

ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+python
USER 1000:1000
RUN python3 --version && uv --version
