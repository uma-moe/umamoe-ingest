# syntax=docker/dockerfile:1.7

FROM rust:1-bookworm AS builder

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential ca-certificates pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY src ./src

# Only the changed parts of our own code compile again. 16 parts are Cargo's default for a release.
# An incremental build would otherwise use 256, and the program would be less optimized.
ENV CARGO_INCREMENTAL=1 CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
# The cache mounts keep the compiled dependencies while the build server stays the same. Cargo compares
# file times only, and after a revert Docker reuses files that are older than the cached program. The touch
# makes Cargo look at all of our code, otherwise the image would contain the reverted code.
# The lock keeps two builds side by side from swapping their programs.
RUN --mount=type=cache,id=umamoe-ingest-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=umamoe-ingest-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=umamoe-ingest-target,target=/app/target,sharing=locked \
    find src -type f -exec touch {} + \
    && cargo build --release --locked \
    && install -D -t /app/bin target/release/umamoe-ingest target/release/check-run-logs

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin appuser

COPY --from=builder /app/bin/ /usr/local/bin/

ENV HOST=0.0.0.0 \
    PORT=3003

EXPOSE 3003

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PORT:-3003}/health" >/dev/null || exit 1

USER appuser

CMD ["umamoe-ingest"]