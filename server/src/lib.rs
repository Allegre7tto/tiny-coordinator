mod api;
mod mvcc;
mod state;
mod watch;

use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
use pb::command::Operation;
use prost::Message;
use proto::{coordinator as pb, raft as wire};
use raft::{Config, Id, Raft, Role};
use runtime::{GrpcTransport, Handle, MAX_MESSAGE, PeerApi, Wal, normalize};
use state::{Applied, Output, State, View};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use watch::Hub;

pub struct Settings {
    pub id: Id,
    pub members: BTreeMap<Id, String>,
    pub dir: PathBuf,
    pub election: u64,
    pub heartbeat: u64,
}

impl Settings {
    pub fn from_env() -> Result<Self> {
        let members = std::env::var("RAFT_MEMBERS").unwrap_or_else(|_| "1=127.0.0.1:9000".into());
        let mut peers = BTreeMap::new();
        for item in members.split(',') {
            let (id, addr) = item
                .split_once('=')
                .context("expected RAFT_MEMBERS=id=host:port,...")?;
            let id = id.trim().parse()?;
            ensure!(
                peers.insert(id, addr.trim().to_owned()).is_none(),
                "duplicate member ID {id}"
            );
        }
        Ok(Self {
            id: env_num("RAFT_NODE_ID", 1)?,
            members: peers,
            dir: PathBuf::from(std::env::var("RAFT_DATA_DIR").unwrap_or_else(|_| "data".into())),
            election: env_num("RAFT_ELECTION_TIMEOUT_MS", 3000)?,
            heartbeat: env_num("RAFT_HEARTBEAT_INTERVAL_MS", 1000)?,
        })
    }
}

pub fn env_num<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    match std::env::var(name) {
        Ok(text) => text
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid {name}: {text}")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(err) => Err(err.into()),
    }
}

pub struct Node {
    raft: Handle<Output>,
    view: Arc<ArcSwap<View>>,
    watch: Arc<Mutex<Hub>>,
    membership: tokio::sync::Mutex<()>,
}

impl Node {
    pub fn open(cfg: Settings) -> Result<Arc<Self>> {
        ensure!(valid_id(cfg.id), "node ID must be positive");
        ensure!(
            cfg.election > cfg.heartbeat && cfg.heartbeat > 0,
            "election timeout must exceed heartbeat interval"
        );
        ensure!(
            !cfg.members.is_empty(),
            "RAFT_MEMBERS must contain the initial voters"
        );
        for (&id, addr) in &cfg.members {
            ensure!(
                valid_id(id) && normalize(addr).is_some(),
                "invalid member {id}={addr}"
            );
        }
        let (wal, saved) = Wal::open(
            cfg.dir,
            Config::stable(cfg.members.keys().copied().collect()),
        )?;
        let state = State::new(cfg.members, &saved.initial);
        let view = state.published.clone();
        let watch = state.watch.clone();
        let addresses = view.clone();
        let transport = GrpcTransport::new(move |id| addresses.load().members.get(&id).cloned());
        let raft = runtime::start(
            Raft::new(cfg.id, cfg.election, cfg.heartbeat, saved),
            wal,
            state,
            transport,
        )?;
        Ok(Arc::new(Self {
            raft,
            view,
            watch,
            membership: tokio::sync::Mutex::new(()),
        }))
    }

    pub fn live(&self) -> bool {
        self.raft.live()
    }

    pub fn ready(&self) -> bool {
        let status = self.raft.status();
        self.live() && status.applied.index == status.commit
    }

    pub async fn tick(&self, millis: u64) {
        self.raft.tick(millis).await;
    }

    pub async fn snapshot(&self, entries: u64) {
        self.raft.snapshot(entries).await;
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        let peers = wire::raft_server::RaftServer::new(PeerApi(self.raft.clone()))
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        let public = pb::coordinator_server::CoordinatorServer::new(api::Api(self))
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        Server::builder()
            .add_service(peers)
            .add_service(public)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await?;
        Ok(())
    }

    pub async fn run_ticks(&self, interval: Duration) {
        let since = Instant::now();
        let mut period = tokio::time::interval(interval);
        period.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while self.live() {
            period.tick().await;
            self.tick(since.elapsed().as_millis() as u64).await;
        }
    }

    pub async fn run_expiry(&self, interval: Duration) {
        let mut period = tokio::time::interval(interval);
        period.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while self.live() {
            period.tick().await;
            if self.raft.status().role != Role::Leader {
                continue;
            }
            let now = epoch();
            let mut req = pb::LeaseExpireCommand::default();
            for (&id, lease) in &self.view.load().leases {
                if lease.deadline <= now {
                    req.ids.push(id);
                    req.deadlines_epoch_millis.push(lease.deadline);
                    req.grant_indexes.push(lease.grant);
                }
            }
            if !req.ids.is_empty() {
                let _ = self.replicate(Operation::LeaseExpire(req)).await;
            }
        }
    }

    async fn replicate(&self, op: Operation) -> Result<Applied, tonic::Status> {
        let cmd = pb::Command {
            request_id: 0,
            operation: Some(op),
        };
        self.raft
            .propose(cmd.encode_to_vec())
            .await
            .map_err(api::raft_fault)?
            .map_err(api::fault)
    }
}

fn valid_id(id: Id) -> bool {
    id > 0 && id <= i64::MAX as u64
}

fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}
