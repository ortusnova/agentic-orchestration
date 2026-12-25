ARG BASE
FROM ${BASE}
# Claude Code behind ACP, agent-acp and both harnesses' policy files, for root
# (install-harness.sh, shared across agent packs).
COPY install-harness.sh install-opencode-plugins.sh agent-acp agent-usage sortie-usage.js claude-settings.json git-credential-sortie-github gitconfig-github opencode.json check-tools.sh /opt/stage0-harness/
RUN chmod 0755 /opt/stage0-harness/check-tools.sh \
 && /opt/stage0-harness/install-harness.sh root /root
# The linters `make lint` runs in Go and shell repositories (multi-arch, SHA-256 verified fail-closed).
ARG TARGETARCH=amd64
ARG GOLANGCI_LINT_VERSION=2.15.0
ARG GOLANGCI_LINT_SHA256=9b7fe6a6bf6334b98decf8d86b11415ea7889afdabdd1959fdce23af2a9ebcea
ARG GOLANGCI_LINT_SHA256_ARM64=b4d8f17068b35ee6060cc2f69a16fb48740d706fbba81661c318649c114a6998
ARG SHELLCHECK_VERSION=0.11.0
ARG SHELLCHECK_SHA256=8c3be12b05d5c177a04c29e3c78ce89ac86f1595681cab149b65b97c4e227198
ARG SHELLCHECK_SHA256_ARM64=12b331c1d2db6b9eb13cfca64306b1b157a86eb69db83023e261eaa7e7c14588
RUN set -eu; \
    arch="${TARGETARCH:-$(uname -m)}"; \
    case "${arch}" in \
      amd64|x86_64) \
        gl_arch="amd64"; gl_sum="${GOLANGCI_LINT_SHA256}"; \
        sc_arch="x86_64"; sc_sum="${SHELLCHECK_SHA256}" ;; \
      arm64|aarch64) \
        gl_arch="arm64"; gl_sum="${GOLANGCI_LINT_SHA256_ARM64}"; \
        sc_arch="aarch64"; sc_sum="${SHELLCHECK_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${arch}" >&2; exit 1 ;; \
    esac; \
    test -n "${gl_sum}" && test -n "${sc_sum}"; \
    curl -fsSLo /tmp/gl.tgz "https://github.com/golangci/golangci-lint/releases/download/v${GOLANGCI_LINT_VERSION}/golangci-lint-${GOLANGCI_LINT_VERSION}-linux-${gl_arch}.tar.gz"; \
    echo "${gl_sum}  /tmp/gl.tgz" | sha256sum -c -; \
    tar --no-same-owner -xzf /tmp/gl.tgz -C /usr/local/bin --strip-components=1 "golangci-lint-${GOLANGCI_LINT_VERSION}-linux-${gl_arch}/golangci-lint"; \
    chmod 0755 /usr/local/bin/golangci-lint; \
    rm -f /tmp/gl.tgz; \
    curl -fsSLo /tmp/sc.txz "https://github.com/koalaman/shellcheck/releases/download/v${SHELLCHECK_VERSION}/shellcheck-v${SHELLCHECK_VERSION}.linux.${sc_arch}.tar.xz"; \
    echo "${sc_sum}  /tmp/sc.txz" | sha256sum -c -; \
    tar --no-same-owner -xJf /tmp/sc.txz -C /usr/local/bin --strip-components=1 "shellcheck-v${SHELLCHECK_VERSION}/shellcheck"; \
    chmod 0755 /usr/local/bin/shellcheck; \
    rm -f /tmp/sc.txz; \
    /opt/stage0-harness/check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}"; \
    runuser -u nobody -- /opt/stage0-harness/check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}"
# Claude Code accepts bypassPermissions as root only with IS_SANDBOX=1 (the worker image's env, worker-config.sh).
