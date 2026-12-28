mod grpc;
mod storage;

pub use grpc::{GrpcTransport, MAX_MESSAGE, PeerApi, normalize};
pub use storage::Wal;

use anyhow::{Result, ensure};
use arc_swap::ArcSwap;
use raft::{
    Effect, Entry, Event, Id, Index, Pos, Raft, Rejection, Reply, Req, Rpc, Snapshot, Status,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

pub trait Machine: Send + 'static {
    type Output: Send + 'static;

    fn apply(&mut self, entry: Entry) -> Result<Option<Self::Output>>;
    fn snapshot(&self) -> Result<(Pos, Vec<u8>)>;
    fn restore(&mut self, snap: &Snapshot) -> Result<()>;
}

pub trait Transport: Send + Sync + 'static {
    fn send(&self, peer: Id, rpc: Rpc) -> impl Future<Output = Option<Reply>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Rejected(#[from] Rejection),
    #[error("Raft runtime stopped")]
    Stopped,
    #[error("Raft request timed out")]
    Timeout,
}

type Answer<T> = std::result::Result<T, Error>;
type Pending<T> = oneshot::Sender<Answer<Outcome<T>>>;

enum Outcome<T> {
    Applied(T),
    Index(Index),
}

enum Request {
    Propose(Arc<[u8]>),
    Read,
    Change(Id, bool),
}

enum Msg<T> {
    Request(Req, Request, Pending<T>),
    Rpc(Rpc, oneshot::Sender<Reply>),
    Event(Event),
    Snapshot(Index),
}

pub struct Handle<T> {
    tx: mpsc::Sender<Msg<T>>,
    status: Arc<ArcSwap<Status>>,
    next: Arc<std::sync::atomic::AtomicU64>,
}

impl<T> Clone for Handle<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            status: self.status.clone(),
            next: self.next.clone(),
        }
    }
}

impl<T> Handle<T> {
    pub fn status(&self) -> Arc<Status> {
        self.status.load_full()
    }

    pub fn live(&self) -> bool {
        !self.tx.is_closed()
    }

    pub async fn tick(&self, now: u64) {
        let _ = self.tx.send(Msg::Event(Event::Tick(now))).await;
    }

    pub async fn snapshot(&self, interval: Index) {
        let _ = self.tx.send(Msg::Snapshot(interval)).await;
    }

    pub async fn propose(&self, bytes: Vec<u8>) -> Answer<T> {
        let Outcome::Applied(result) = self.request(Request::Propose(bytes.into())).await? else {
            unreachable!("proposal must apply a command")
        };
        Ok(result)
    }

    pub async fn read(&self) -> Answer<Index> {
        self.index(Request::Read).await
    }

    pub async fn change(&self, id: Id, add: bool) -> Answer<Index> {
        self.index(Request::Change(id, add)).await
    }

    async fn index(&self, req: Request) -> Answer<Index> {
        let Outcome::Index(index) = self.request(req).await? else {
            unreachable!("read and membership requests return an index")
        };
        Ok(index)
    }

    async fn request(&self, req: Request) -> Answer<Outcome<T>> {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (reply, rx) = oneshot::channel();
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            self.tx
                .send(Msg::Request(id, req, reply))
                .await
                .map_err(|_| Error::Stopped)?;
            rx.await.map_err(|_| Error::Stopped)?
        })
        .await;
        match result {
            Ok(answer) => answer,
            Err(_) => {
                let _ = self.tx.try_send(Msg::Event(Event::Cancel(id)));
                Err(Error::Timeout)
            }
        }
    }

    async fn rpc(&self, rpc: Rpc) -> Answer<Reply> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Msg::Rpc(rpc, reply))
            .await
            .map_err(|_| Error::Stopped)?;
        rx.await.map_err(|_| Error::Stopped)
    }
}

pub fn start<M: Machine>(
    mut raft: Raft,
    wal: Wal,
    mut machine: M,
    transport: impl Transport,
) -> Result<Handle<M::Output>> {
    if let Some(snap) = &raft.state().snapshot {
        machine.restore(snap)?;
    }
    for effect in raft.bootstrap() {
        let Effect::Apply(entry, None) = effect else {
            unreachable!("bootstrap only replays entries")
        };
        machine.apply(entry)?;
    }
    let status = Arc::new(ArcSwap::from_pointee(raft.status()));
    let (tx, rx) = mpsc::channel(256);
    let actor = Actor {
        raft,
        wal,
        machine,
        status: status.clone(),
        tx: tx.downgrade(),
        transport: Arc::new(transport),
        executor: tokio::runtime::Handle::current(),
        pending: BTreeMap::new(),
    };
    std::thread::Builder::new()
        .name("raft-mailbox".into())
        .spawn(move || {
            if let Err(err) = actor.run(rx) {
                eprintln!("Raft runtime stopped: {err:#}");
            }
        })?;
    Ok(Handle {
        tx,
        status,
        next: Arc::new(std::sync::atomic::AtomicU64::new(1)),
    })
}

struct Actor<M: Machine, T> {
    raft: Raft,
    wal: Wal,
    machine: M,
    status: Arc<ArcSwap<Status>>,
    tx: mpsc::WeakSender<Msg<M::Output>>,
    transport: Arc<T>,
    executor: tokio::runtime::Handle,
    pending: BTreeMap<Req, Pending<M::Output>>,
}

impl<M: Machine, T: Transport> Actor<M, T> {
    fn run(mut self, mut rx: mpsc::Receiver<Msg<M::Output>>) -> Result<()> {
        while let Some(msg) = rx.blocking_recv() {
            let mut reply = None;
            let event = match msg {
                Msg::Request(id, req, tx) => {
                    if tx.is_closed() {
                        continue;
                    }
                    self.pending.insert(id, tx);
                    match req {
                        Request::Propose(data) => Event::Propose(id, data),
                        Request::Read => Event::Read(id),
                        Request::Change(peer, add) => Event::Change {
                            req: id,
                            id: peer,
                            add,
                        },
                    }
                }
                Msg::Rpc(rpc, tx) => {
                    reply = Some(tx);
                    Event::Receive(rpc)
                }
                Msg::Event(Event::Tick(now)) => {
                    // Clients can disconnect while their request is still waiting for quorum.
                    let closed: Vec<_> = self
                        .pending
                        .iter()
                        .filter(|(_, tx)| tx.is_closed())
                        .map(|(&id, _)| id)
                        .collect();
                    for id in closed {
                        self.pending.remove(&id);
                        self.raft.handle(Event::Cancel(id));
                    }
                    Event::Tick(now)
                }
                Msg::Event(Event::Cancel(id)) => {
                    self.pending.remove(&id);
                    Event::Cancel(id)
                }
                Msg::Event(event) => event,
                Msg::Snapshot(interval) => {
                    let applied = self.raft.status().applied;
                    if applied.index - self.raft.state().base().index < interval {
                        continue;
                    }
                    let (pos, data) = self.machine.snapshot()?;
                    ensure!(
                        pos == applied,
                        "state machine snapshot is not at the Raft applied position"
                    );
                    Event::Snapshot {
                        pos,
                        data: data.into(),
                    }
                }
            };
            self.process(event, reply)?;
        }
        Ok(())
    }

    fn process(&mut self, event: Event, inbound: Option<oneshot::Sender<Reply>>) -> Result<()> {
        let mut effects = std::collections::VecDeque::from(self.raft.handle(event));
        let mut answers = Vec::new();
        let mut reply = None;
        while let Some(effect) = effects.pop_front() {
            match effect {
                Effect::Persist => self.wal.save(self.raft.state())?,
                Effect::Apply(entry, req) => {
                    let result = self.machine.apply(entry)?;
                    if let Some(req) = req {
                        answers.push((
                            req,
                            Ok(Outcome::Applied(
                                result.expect("proposal must apply a command"),
                            )),
                        ));
                    }
                }
                Effect::Done(req, result) => {
                    answers.push((req, result.map(Outcome::Index).map_err(Error::from)))
                }
                Effect::Reply(result) => reply = Some(result),
                Effect::Restore(snap) => {
                    let ok = self.machine.restore(&snap).is_ok();
                    // The restore and its Raft acknowledgement share one mailbox turn.
                    effects.extend(self.raft.handle(Event::Installed { snap, ok }));
                }
                Effect::Send { peer, token, rpc } => {
                    let transport = self.transport.clone();
                    let tx = self.tx.clone();
                    self.executor.spawn(async move {
                        let reply = transport.send(peer, rpc).await;
                        if let Some(tx) = tx.upgrade() {
                            let _ = tx
                                .send(Msg::Event(Event::Response { peer, token, reply }))
                                .await;
                        }
                    });
                }
            }
        }
        self.status.store(Arc::new(self.raft.status()));
        for (req, answer) in answers {
            if let Some(tx) = self.pending.remove(&req) {
                let _ = tx.send(answer);
            }
        }
        if let (Some(tx), Some(reply)) = (inbound, reply) {
            let _ = tx.send(reply);
        }
        Ok(())
    }
}
