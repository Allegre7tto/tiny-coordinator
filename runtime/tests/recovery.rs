use anyhow::Result;
use proto::raft::{
    InstallSnapshotRequest, VoterSet, raft_client::RaftClient, raft_server::RaftServer,
};
use raft::{Config, Entry, Id, Kind, Pos, Raft, Reply, Rpc, Snapshot};
use runtime::{GrpcTransport, Machine, PeerApi, Wal, start};
use std::collections::BTreeSet;
use std::io::Write;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

fn initial() -> Config {
    Config::stable(BTreeSet::from([1, 2]))
}

#[test]
fn wal_discards_a_torn_tail_and_recovers_replaced_entries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut wal, mut state) = Wal::open(dir.path(), initial())?;
    state.term = 1;
    state.vote = Some(1);
    state.log.push(Entry {
        pos: Pos { index: 1, term: 1 },
        kind: Kind::Noop,
    });
    wal.save(&state)?;
    state.term = 2;
    state.vote = Some(2);
    state.log[0].pos.term = 2;
    state.commit = 1;
    wal.save(&state)?;
    drop(wal);

    let path = dir.path().join("raft.wal");
    let good = std::fs::metadata(&path)?.len();
    let mut file = std::fs::OpenOptions::new().append(true).open(&path)?;
    file.write_all(&42u32.to_le_bytes())?;
    file.write_all(&[0; 5])?;
    drop(file);

    let (_, saved) = Wal::open(dir.path(), initial())?;
    assert_eq!(std::fs::metadata(path)?.len(), good);
    assert_eq!(saved.term, state.term);
    assert_eq!(saved.vote, state.vote);
    assert_eq!(saved.commit, state.commit);
    assert_eq!(saved.log, state.log);
    Ok(())
}

#[derive(Default)]
struct TestMachine {
    pos: Pos,
    data: Arc<Mutex<Vec<u8>>>,
}

impl Machine for TestMachine {
    type Output = ();

    fn apply(&mut self, entry: Entry) -> Result<Option<()>> {
        self.pos = entry.pos;
        if let Kind::Command(data) = entry.kind {
            self.data.lock().unwrap().extend_from_slice(&data);
            Ok(Some(()))
        } else {
            Ok(None)
        }
    }

    fn snapshot(&self) -> Result<(Pos, Vec<u8>)> {
        Ok((self.pos, self.data.lock().unwrap().clone()))
    }

    fn restore(&mut self, snap: &Snapshot) -> Result<()> {
        self.pos = snap.pos;
        *self.data.lock().unwrap() = snap.data.to_vec();
        Ok(())
    }
}

struct Offline;

impl runtime::Transport for Offline {
    async fn send(&self, _peer: Id, _rpc: Rpc) -> Option<Reply> {
        None
    }
}

#[tokio::test]
async fn snapshot_acknowledges_on_the_same_rpc_and_restores_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (wal, state) = Wal::open(dir.path(), initial())?;
    let node = start(
        Raft::new(2, 250, 50, state),
        wal,
        TestMachine::default(),
        Offline,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let service = RaftServer::new(PeerApi(node.clone()));
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let mut client = RaftClient::connect(format!("http://{addr}")).await?;
    let voters = Some(VoterSet {
        node_ids: vec![1, 2],
    });
    let snap = InstallSnapshotRequest {
        term: 3,
        leader_id: 1,
        last_included_index: 8,
        last_included_term: 2,
        old_voters: voters.clone(),
        new_voters: voters,
        learners: Vec::new(),
        state_machine: vec![42],
    };
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.install_snapshot(snap),
    )
    .await??
    .into_inner();
    assert!(response.installed);
    assert_eq!(response.last_included_index, 8);
    assert_eq!(node.status().applied, Pos { index: 8, term: 2 });
    server.abort();
    drop(node);

    let (wal, state) = Wal::open(dir.path(), initial())?;
    let machine = TestMachine::default();
    let data = machine.data.clone();
    let restarted = start(
        Raft::new(2, 250, 50, state),
        wal,
        machine,
        GrpcTransport::new(|_| None),
    )?;
    assert_eq!(restarted.status().applied.index, 8);
    assert_eq!(*data.lock().unwrap(), [42]);
    Ok(())
}
