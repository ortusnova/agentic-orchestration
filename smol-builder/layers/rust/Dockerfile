ARG BASE
FROM ${BASE}

USER root

ARG TARGETARCH=amd64
ARG RUSTUP_VERSION=1.29.2
ARG RUSTUP_SHA256_AMD64=5be191e8c70a5007074254cb74d78dbfdd25cd5a61c27de7b8e5410122ec24f4
ARG RUSTUP_SHA256_ARM64=
ARG RUST_TOOLCHAIN=1.99.1
ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) RUST_TRIPLE="x86_64-unknown-linux-gnu"; RUSTUP_SUM="${RUSTUP_SHA256_AMD64}" ;; \
      arm64) RUST_TRIPLE="aarch64-unknown-linux-gnu"; RUSTUP_SUM="${RUSTUP_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSLo /tmp/rustup-init "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/${RUST_TRIPLE}/rustup-init"; \
    if [ -n "${RUSTUP_SUM}" ]; then echo "${RUSTUP_SUM}  /tmp/rustup-init" | sha256sum -c -; fi; \
    chmod +x /tmp/rustup-init; \
    /tmp/rustup-init -y --no-modify-path --profile minimal --default-toolchain "${RUST_TOOLCHAIN}" -c clippy -c rustfmt; \
    rm /tmp/rustup-init; \
    chmod -R a+rX /usr/local/rustup /usr/local/cargo

ENV PATH=/usr/local/cargo/bin:${PATH}
ENV AO_STACK_LAYERS=${AO_STACK_LAYERS}+rust
USER 1000:1000
RUN cargo --version && rustc --version
