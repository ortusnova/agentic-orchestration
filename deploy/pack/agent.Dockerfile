ARG BASE
FROM ${BASE}
# Claude Code behind ACP, agent-acp and both harnesses' policy files, for root
# (install-harness.sh, shared with the homelab pack).
COPY install-harness.sh install-opencode-plugins.sh agent-acp agent-usage sortie-usage.js claude-settings.json git-credential-sortie-github gitconfig-github opencode.json check-tools.sh /opt/stage0-harness/
RUN chmod 0755 /opt/stage0-harness/check-tools.sh \
 && /opt/stage0-harness/install-harness.sh root /root
# The linters `make lint` runs in Go and shell repositories (sortie,
# agentic-orchestration, homelab).
ARG GOLANGCI_LINT_VERSION=2.15.0
ARG GOLANGCI_LINT_SHA256=9b7fe6a6bf6334b98decf8d86b11415ea7889afdabdd1959fdce23af2a9ebcea
ARG SHELLCHECK_VERSION=0.11.0
ARG SHELLCHECK_SHA256=8c3be12b05d5c177a04c29e3c78ce89ac86f1595681cab149b65b97c4e227198
RUN curl -fsSLo /tmp/gl.tgz "https://github.com/golangci/golangci-lint/releases/download/v${GOLANGCI_LINT_VERSION}/golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64.tar.gz" \
 && echo "${GOLANGCI_LINT_SHA256}  /tmp/gl.tgz" | sha256sum -c - \
 && tar --no-same-owner -xzf /tmp/gl.tgz -C /usr/local/bin --strip-components=1 "golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64/golangci-lint" \
 && chmod 0755 /usr/local/bin/golangci-lint \
 && rm /tmp/gl.tgz \
 && curl -fsSLo /tmp/sc.txz "https://github.com/koalaman/shellcheck/releases/download/v${SHELLCHECK_VERSION}/shellcheck-v${SHELLCHECK_VERSION}.linux.x86_64.tar.xz" \
 && echo "${SHELLCHECK_SHA256}  /tmp/sc.txz" | sha256sum -c - \
 && tar --no-same-owner -xJf /tmp/sc.txz -C /usr/local/bin --strip-components=1 "shellcheck-v${SHELLCHECK_VERSION}/shellcheck" \
 && chmod 0755 /usr/local/bin/shellcheck \
 && rm /tmp/sc.txz \
 && /opt/stage0-harness/check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}" \
 && runuser -u nobody -- /opt/stage0-harness/check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}"
# Claude Code accepts bypassPermissions as root only with IS_SANDBOX=1 (the worker image's env, worker-config.sh).
