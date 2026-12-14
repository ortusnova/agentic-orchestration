# Organizational context indexer and permission-scoped MCP server (org-context)
# with git for repository syncing (uses native Kubernetes httpGet probes;
# decoupled from Go modules and pkg/).
# Multi-arch digest-pinned, non-root PodSecurity: restricted (10001:10001),
# readOnlyRootFilesystem-ready with writable /var/lib/org-context and /tmp, and
# zero upstream LLM provider keys.
# Build from the repository root: make -C control-plane images.
FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS wheel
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

FROM docker.io/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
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
