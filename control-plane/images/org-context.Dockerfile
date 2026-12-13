# Organizational context indexer and permission-scoped MCP server (org-context)
# with git for repository syncing and cp-probe for health checks.
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/org-context and /tmp, and
# zero upstream LLM provider keys.
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/debian:bookworm-slim@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8 AS wheel
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_PYTHON_PREFERENCE=only-managed UV_LINK_MODE=copy
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3-pip && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir --break-system-packages 'uv>=0.9' \
 && uv python install 3.12
WORKDIR /src/org-context
COPY org-context/pyproject.toml org-context/uv.lock ./
RUN uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
 && uv venv --python 3.12 /opt/org-context \
 && uv pip install --compile-bytecode --python /opt/org-context/bin/python -r /tmp/requirements.txt
COPY org-context/README.md org-context/LICENSE ./
COPY org-context/src/ src/
RUN uv build --wheel --python 3.12 \
 && uv pip install --compile-bytecode --python /opt/org-context/bin/python --no-deps dist/*.whl

FROM docker.io/library/golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS go
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY pkg/ pkg/
COPY control-plane/go.mod control-plane/go.sum* control-plane/
RUN cd control-plane && ([ -x /staged/cp-probe ] || go mod download)
COPY control-plane/ control-plane/
RUN mkdir -p /out && if [ -x /staged/cp-probe ]; then \
      cp /staged/cp-probe /out/cp-probe; \
    else \
      cd control-plane && go build -ldflags "-s -w" -o /out/cp-probe ./cmd/cp-probe; \
    fi

FROM docker.io/library/debian:bookworm-slim@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8
ARG REVISION=unknown
LABEL org.opencontainers.image.title="org-context" \
      org.opencontainers.image.source="https://github.com/ortusnova/agentic-orchestration" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 org-context \
 && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/org-context --no-create-home org-context \
 && install -d -o 10001 -g 10001 -m 0700 /var/lib/org-context /var/lib/org-context/repos /var/lib/org-context/run \
 && install -d -m 1777 /tmp
COPY --from=wheel /opt/python/ /opt/python/
COPY --from=wheel /opt/org-context/ /opt/org-context/
COPY --from=go /out/cp-probe /usr/local/bin/cp-probe
ENV PATH=/opt/org-context/bin:/usr/local/bin:/usr/bin:/bin \
    HOME=/var/lib/org-context \
    XDG_RUNTIME_DIR=/var/lib/org-context/run \
    TMPDIR=/tmp \
    ORG_CONTEXT_WORKDIR=/var/lib/org-context/repos \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    GIT_TERMINAL_PROMPT=0
USER 10001:10001
WORKDIR /var/lib/org-context
EXPOSE 8090
ENTRYPOINT ["/opt/org-context/bin/org-context"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8090"]
