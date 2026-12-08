FROM rust:1.91-bookworm AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends musl-tools \
    && rm -rf /var/lib/apt/lists/*
RUN rustup target add x86_64-unknown-linux-musl wasm32-unknown-unknown

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY wasm-dsp/Cargo.toml wasm-dsp/Cargo.lock ./wasm-dsp/
COPY wasm-dsp/src ./wasm-dsp/src
COPY web ./web

RUN cargo build --locked --release --target x86_64-unknown-linux-musl \
    && cargo build --locked --manifest-path wasm-dsp/Cargo.toml --target wasm32-unknown-unknown --release \
    && cp wasm-dsp/target/wasm32-unknown-unknown/release/prana_dsp.wasm web/prana_dsp.wasm \
    && strip target/x86_64-unknown-linux-musl/release/prana-grid \
    && mkdir -p /runtime/data \
    && chown 65532:65532 /runtime/data

FROM scratch
WORKDIR /app
COPY --from=build --chown=65532:65532 /src/target/x86_64-unknown-linux-musl/release/prana-grid /usr/local/bin/prana-grid
COPY --from=build --chown=65532:65532 /src/web /app/web
COPY --from=build --chown=65532:65532 /runtime/data /app/data
ENV PORT=9001
EXPOSE 9001
USER 65532:65532
CMD ["/usr/local/bin/prana-grid", "--chaos"]
