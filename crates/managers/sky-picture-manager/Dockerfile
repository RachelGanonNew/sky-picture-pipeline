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
    cargo build --release --locked -p sky-picture-manager \
    && cp target/release/sky-picture-manager /usr/local/bin/sky-picture-manager

# --- Runtime stage: only the binary on a small Debian (same as the build's glibc). ---
FROM debian:bookworm-slim
RUN useradd --system --no-create-home app
COPY --from=build /usr/local/bin/sky-picture-manager /usr/local/bin/sky-picture-manager
USER app

# Exec form: the binary is PID 1 and receives SIGTERM from `docker stop` directly.
ENTRYPOINT ["/usr/local/bin/sky-picture-manager"]
