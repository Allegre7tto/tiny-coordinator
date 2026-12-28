fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = "src/main/proto";
    tonic_prost_build::configure().compile_protos(
        &[
            "src/main/proto/raft.proto",
            "src/main/proto/coordinator.proto",
        ],
        &[dir],
    )?;
    Ok(())
}
