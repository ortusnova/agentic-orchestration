ARG BASE
FROM ${BASE}
# The tools a live proof that needs nested KVM or smolvm runs: smolvm, which
# starts a machine inside the job's machine (/dev/kvm, with the worker's
# nested virtualization), pasta, its user-mode network, and dnsmasq, which
# answers a nested machine's DHCP and DNS. Go is smol-builder's go layer;
# check-tools.sh fails the build when a tool is not at its pin.
USER root
ARG TARGETARCH=amd64
ARG PASST_VERSION=0.0~git20250503.587980c-2+deb13u1
ARG DNSMASQ_VERSION=2.91-1+deb13u2
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      "passt=${PASST_VERSION}" "dnsmasq-base=${DNSMASQ_VERSION}" iproute2 \
 && rm -rf /var/lib/apt/lists/*
ARG SMOLVM_VERSION=1.46.5
ARG SMOLVM_SHA256=809d95cf62c92e845305c5e56014f30b933f8ffb47e624c7738bcb9580e094ba
ARG SMOLVM_SHA256_ARM64=ab0a96b1b439412e23a901e31d49863f372e74501c2677067ce022b2adad4daa
RUN set -eu; \
    arch="${TARGETARCH:-$(uname -m)}"; \
    case "${arch}" in \
      amd64|x86_64) smol_arch="x86_64"; smol_sum="${SMOLVM_SHA256}" ;; \
      arm64|aarch64) smol_arch="arm64"; smol_sum="${SMOLVM_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${arch}" >&2; exit 1 ;; \
    esac; \
    test -n "${smol_sum}"; \
    curl -fsSLo /tmp/smolvm.tgz "https://github.com/smol-machines/smolvm/releases/download/v${SMOLVM_VERSION}/smolvm-${SMOLVM_VERSION}-linux-${smol_arch}.tar.gz"; \
    echo "${smol_sum}  /tmp/smolvm.tgz" | sha256sum -c -; \
    mkdir -p /opt/smolvm; \
    tar --no-same-owner -xzf /tmp/smolvm.tgz -C /opt/smolvm --strip-components=1; \
    ln -s /opt/smolvm/smolvm /usr/local/bin/smolvm; \
    rm -f /tmp/smolvm.tgz
ARG GO_VERSION=1.27.4
COPY check-tools.sh nested-probe.sh /opt/live-proof/
RUN /opt/live-proof/check-tools.sh "${GO_VERSION}" "${SMOLVM_VERSION}" "${PASST_VERSION}" "${DNSMASQ_VERSION}"
# The agent harness, for root, as in the stage-0 pack (install-harness.sh).
COPY harness/ /opt/stage0-harness/
RUN /opt/stage0-harness/install-harness.sh root /root
WORKDIR /workspace
