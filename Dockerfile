FROM rust:bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY proto/ proto/
COPY raft/ raft/
COPY runtime/ runtime/
COPY server/ server/
COPY testkit/ testkit/
RUN cargo build --locked --release -p server

FROM debian:bookworm-slim

COPY --from=builder /build/target/release/tiny-coordinator /usr/local/bin/

EXPOSE 9000 9001

ENV RAFT_NODE_ID=1 \
    RAFT_DATA_DIR=/data \
    RAFT_MEMBERS=1=127.0.0.1:9000 \
    ENGINE_GRPC_PORT=9000 \
    ENGINE_MGMT_PORT=9001

ENTRYPOINT ["tiny-coordinator"]
