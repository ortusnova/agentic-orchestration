ARG BASE
FROM ${BASE}
# Nested-VM CI sandbox pack template: expects an operator-staged sandbox/
# directory (providing install-tools.sh and guest-setup.sh for the unprivileged
# builder user) alongside the agent harness staged under harness/.
USER root
COPY homelab/ /opt/homelab-sandbox/
RUN /opt/homelab-sandbox/install-tools.sh \
 && /opt/homelab-sandbox/guest-setup.sh \
 && rm -rf /var/lib/apt/lists/*
# Install the agent harness for the unprivileged builder user (HOME=/home/builder);
# machines run with `--user builder` and mount /workspace (mode 1777).
COPY harness/ /opt/stage0-harness/
RUN /opt/stage0-harness/install-harness.sh builder /home/builder
WORKDIR /workspace
