ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG UV_VERSION=0.13.6
ARG UV_SHA256_AMD64=f29c3e94ffabd7e6f3ba521dba169a9b7ec12100bf3257087f0f24f6123f3645
ARG UV_SHA256_ARM64=
ARG PYTHON_VERSION=3.15.2
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) UV_TRIPLE="x86_64-unknown-linux-gnu"; UV_SUM="${UV_SHA256_AMD64}" ;; \
      arm64) UV_TRIPLE="aarch64-unknown-linux-gnu"; UV_SUM="${UV_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSLo /tmp/uv.tgz "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-${UV_TRIPLE}.tar.gz"; \
    if [ -n "${UV_SUM}" ]; then echo "${UV_SUM}  /tmp/uv.tgz" | sha256sum -c -; fi; \
    tar -xzf /tmp/uv.tgz -C /usr/local/bin --strip-components=1; \
    rm /tmp/uv.tgz

# uv verifies the interpreter download against its own pinned hashes.
ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python UV_PYTHON_BIN_DIR=/usr/local/bin
RUN uv python install "${PYTHON_VERSION}" --default \
 && chmod -R a+rX /opt/uv-python

ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+python
USER 1000:1000
RUN python3 --version && uv --version
