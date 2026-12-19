# Maintainer: M.R. Siavash Katebzadeh
# Base image: Cross-compilation for AArch64 using ghcr.io/cross-rs
FROM --platform=linux/amd64 ghcr.io/cross-rs/aarch64-unknown-linux-gnu:main

RUN dpkg --add-architecture arm64 && \
    apt-get update && \
    apt-get install --assume-yes \
        libclang-dev clang cmake libssl-dev:arm64 \
        libnl-3-dev:arm64 libnl-route-3-dev:arm64 \
        gcc-aarch64-linux-gnu g++-aarch64-linux-gnu \
        libc6-dev:arm64 libgcc-9-dev:arm64 \
        libstdc++6:arm64 libpthread-stubs0-dev:arm64 \
        libibverbs-dev:arm64 rdma-core:arm64

LABEL maintainer="M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>"
LABEL description="Cross-compilation environment for AArch64"
