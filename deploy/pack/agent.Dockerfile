ARG BASE
FROM ${BASE}
# Claude Code behind ACP, agent-acp and both harnesses' policy files, for root
# (install-harness.sh, shared across agent packs).
COPY install-harness.sh install-opencode-plugins.sh agent-acp agent-usage ao-usage.js claude-settings.json git-credential-ao-github gitconfig-github opencode.json check-tools.sh /opt/stage0-harness/
RUN chmod 0755 /opt/stage0-harness/check-tools.sh \
 && /opt/stage0-harness/install-harness.sh root /root
# The linters `make lint` runs in Go and shell repositories (multi-arch, SHA-256 verified fail-closed).
ARG TARGETARCH=amd64
ARG GOLANGCI_LINT_VERSION=2.16.0
ARG GOLANGCI_LINT_SHA256=9bb2f6f4a1d527a30f4dbf185efcb6435e86578f3bef62eb0a476467ca15e758
ARG GOLANGCI_LINT_SHA256_ARM64=528fd13315d32c624407cbd1f8e0193cbb469c3911ff5c998fbc5a40091e1066
ARG SHELLCHECK_VERSION=0.12.0
ARG SHELLCHECK_SHA256=28827970d4166f58329182a0593f506ea54b40e34f18414ff43392baff9dc754
ARG SHELLCHECK_SHA256_ARM64=ce1d8583a588c1065afc6808ee2d80746d463228323281e625300b3c5df35491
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
