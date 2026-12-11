# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.98.1
ARG CELLOBJECTS_COMMIT=unknown

FROM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
# `release` for shipped artifacts; a fast-loop caller passes `lab` to skip
# the fat-LTO relink and keep incremental state in the target cache.
ARG CELLOBJECTS_PROFILE=release
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,id=cellobjects-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cellobjects-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cellobjects-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build --profile "${CELLOBJECTS_PROFILE}" --locked -p cellobjects && \
    install -m 755 "target/${CELLOBJECTS_PROFILE}/cellobjects" /out/cellobjects

# The final image depends on this stage, so a break in the engine's tests or
# lints stops the build.
FROM build AS test
ARG TARGETARCH
RUN rustup component add clippy
# The ltx fault-injection oracle diffs databases with the sqlite3 CLI.
RUN apt-get update && \
    apt-get install -y --no-install-recommends sqlite3 && \
    rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,id=cellobjects-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cellobjects-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cellobjects-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --profile "${CELLOBJECTS_PROFILE}" --locked && \
    cargo clippy --profile "${CELLOBJECTS_PROFILE}" --all-targets --locked -- -D warnings

FROM debian:bookworm-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
ARG CELLOBJECTS_COMMIT
ARG CELLOBJECTS_VERSION=unknown
LABEL org.opencontainers.image.title="cellobjects" \
      org.opencontainers.image.revision="${CELLOBJECTS_COMMIT}" \
      org.opencontainers.image.version="${CELLOBJECTS_VERSION}"
COPY LICENSE NOTICE /usr/share/doc/cellobjects/
COPY --from=test /out/cellobjects /usr/local/bin/cellobjects
ENTRYPOINT ["/usr/local/bin/cellobjects"]
