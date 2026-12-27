# Docker Hub has no rust:1.101 image yet, so rustup installs 1.101 (the version
# pinned in rust-toolchain.toml) on top of 1.100.
FROM rust:1.100 AS builder
ENV RUSTUP_TOOLCHAIN=1.101
RUN apt-get update \
    && apt-get install -y --no-install-recommends musl-tools \
    && rm -rf /var/lib/apt/lists/* \
    && rustup toolchain install 1.101 --profile minimal --target x86_64-unknown-linux-musl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --locked --target x86_64-unknown-linux-musl -p rtmp-router

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /src/target/x86_64-unknown-linux-musl/release/rtmp-router /rtmp-router
EXPOSE 1935 8080
USER nonroot
ENTRYPOINT ["/rtmp-router"]
