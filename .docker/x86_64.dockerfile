# Maintainer: M.R. Siavash Katebzadeh
# Base image: Cross-compilation for X86_64 using ghcr.io/cross-rs
FROM --platform=linux/amd64 ghcr.io/cross-rs/x86_64-unknown-linux-gnu:main

RUN dpkg --add-architecture amd64 && \
    apt-get update && \
    apt-get install --assume-yes \
        libclang-dev clang cmake libssl-dev libnl-3-dev:amd64 libnl-route-3-dev:amd64 \
        gcc-aarch64-linux-gnu g++-aarch64-linux-gnu \
        libc6-dev:amd64 libgcc-9-dev:amd64 \
        libstdc++6:amd64 libpthread-stubs0-dev:amd64 \
        libibverbs-dev:amd64 rdma-core:amd64

LABEL maintainer="M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>"
LABEL description="Cross-compilation environment for X86_64"
