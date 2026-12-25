# Base layer for every stack: Linux, non-root UID 1000 (PodSecurity restricted
# compatible for k8s-sandbox/gVisor and smolvm), and core build tools.
# Harness-agnostic: agent harnesses are layered cleanly by downstream stacks.
FROM docker.io/library/debian:trixie-slim@sha256:1e1a22175fbf1b32157ddaf0219e1db4e5401fab2b94ed285add64d18587cd2d

ARG TARGETARCH=amd64

# A C toolchain is in the base because rust, cgo, and native npm/pip builds need it.
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates curl git xz-utils procps jq ripgrep make build-essential pkg-config socat \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 1000 sandbox \
 && useradd --uid 1000 --gid 1000 --create-home --home-dir /home/sandbox --shell /bin/bash sandbox \
 && mkdir -p /workspace \
 && chown -R 1000:1000 /workspace /home/sandbox

ENV HOME=/home/sandbox
ENV AO_STACK_LAYERS=base
USER 1000:1000
WORKDIR /workspace
