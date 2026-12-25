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
ARG SMOLVM_VERSION=1.33.0
ARG SMOLVM_SHA256=97e0c64d50abc407499802daa6c849ac010ef29d44e1d97664d8a78067927274
ARG SMOLVM_SHA256_ARM64=ca80082c399b71b8f4afe405f1325e01fad6ca2c4817c89723ede92bee8f2737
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
ARG GO_VERSION=1.27.3
COPY check-tools.sh nested-probe.sh /opt/live-proof/
RUN /opt/live-proof/check-tools.sh "${GO_VERSION}" "${SMOLVM_VERSION}" "${PASST_VERSION}" "${DNSMASQ_VERSION}"
# The agent harness, for root, as in the stage-0 pack (install-harness.sh).
COPY harness/ /opt/stage0-harness/
RUN /opt/stage0-harness/install-harness.sh root /root
WORKDIR /workspace
