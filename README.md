# Tiny Coordinator

Tiny Coordinator is a small distributed key-value store for learning Raft. Both
the store and the Raft implementation are written in Rust. You can follow a
write from the gRPC handler to the Raft log, then see how each node applies it
to its local copy of the store.

The store supports transactions, watches, and leases. It keeps older versions
of keys until compaction, so clients can read at an earlier revision or resume
a watch from one. Nodes save their logs and snapshots to disk, and you can add
or remove nodes while the cluster is running.

## Repository layout

```text
proto/    Protobuf definitions and generated gRPC bindings
raft/     Raft state machine, independent of the clock, network, and disk
runtime/  Raft event loop, peer connections, log storage, and snapshots
server/   Key-value store and public gRPC service
testkit/  Cluster tests with a virtual clock and a simulated network
```

## Build and test

Install stable Rust and `protoc`, then run these commands from the repository root:

```bash
cargo test --locked --workspace
cargo build --locked --release -p server
```

`make test` and `make build` run the same commands.

## Run a single node

```bash
RAFT_NODE_ID=1 \
RAFT_MEMBERS='1=127.0.0.1:9000' \
RAFT_DATA_DIR=data/node-1 \
cargo run --locked -p server
```

- gRPC: `127.0.0.1:9000` ([service definition](proto/src/main/proto/coordinator.proto))
- Liveness: `http://127.0.0.1:9001/q/health/live`
- Readiness: `http://127.0.0.1:9001/q/health/ready`

## Run a three-node cluster

```bash
docker compose up --build
```

To add a node, start it with the cluster's original `RAFT_MEMBERS` list, leaving
its own ID out. Then call `MemberAdd` on the leader with the new node's ID and
address.

If you ran the Java version, use a fresh data directory or new Compose volumes.
The gRPC API is unchanged, but the on-disk formats differ. The old code is
available at the `archive/pre-rust-rewrite` tag.
