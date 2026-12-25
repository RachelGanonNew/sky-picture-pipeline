# syntax=docker/dockerfile:1
# Build from the repository root: the whole workspace is needed to compile one crate.

# --- Build stage: full Rust toolchain, thrown away after the build. ---
FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
# The cache mounts keep downloaded crates and compiled dependencies between builds,
# so a code change does not rebuild every dependency.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p resource-exchange-manager \
    && cp target/release/resource-exchange-manager /usr/local/bin/resource-exchange-manager

# --- Runtime stage: only the binary on a small Debian (same as the build's glibc). ---
FROM debian:bookworm-slim
RUN useradd --system --no-create-home app
COPY --from=build /usr/local/bin/resource-exchange-manager /usr/local/bin/resource-exchange-manager
USER app
EXPOSE 7000
# Exec form: the binary is PID 1 and receives SIGTERM from `docker stop` directly.
ENTRYPOINT ["/usr/local/bin/resource-exchange-manager"]
