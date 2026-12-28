mod core;

pub use core::Raft;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

pub type Id = u64;
pub type Index = u64;
pub type Term = u64;
pub type Req = u64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pos {
    pub index: Index,
    pub term: Term,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub old: BTreeSet<Id>,
    pub new: Option<BTreeSet<Id>>,
    pub learners: BTreeSet<Id>,
}

impl Config {
    pub fn stable(voters: BTreeSet<Id>) -> Self {
        Self {
            old: voters,
            new: None,
            learners: BTreeSet::new(),
        }
    }

    pub fn voter(&self, id: Id) -> bool {
        self.old.contains(&id) || self.new.as_ref().is_some_and(|set| set.contains(&id))
    }

    pub fn peers(&self) -> impl Iterator<Item = Id> + '_ {
        self.old
            .iter()
            .copied()
            .chain(
                self.new
                    .iter()
                    .flatten()
                    .copied()
                    .filter(|id| !self.old.contains(id)),
            )
            .chain(self.learners.iter().copied())
    }

    fn quorum(&self, has: impl Fn(Id) -> bool) -> bool {
        let majority =
            |set: &BTreeSet<Id>| set.iter().filter(|&&id| has(id)).count() > set.len() / 2;
        majority(&self.old) && self.new.as_ref().is_none_or(majority)
    }

    fn finish(&self) -> Self {
        Self {
            old: self.new.clone().unwrap(),
            new: None,
            learners: self.learners.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Command(Arc<[u8]>),
    Noop,
    Joint(Config),
    Stable(Config),
}

impl Kind {
    fn config(&self) -> Option<&Config> {
        match self {
            Self::Joint(cfg) | Self::Stable(cfg) => Some(cfg),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub pos: Pos,
    pub kind: Kind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub pos: Pos,
    pub config: Config,
    pub data: Arc<[u8]>,
}

#[derive(Clone, Debug)]
pub struct State {
    pub term: Term,
    pub vote: Option<Id>,
    pub commit: Index,
    pub initial: Config,
    pub snapshot: Option<Snapshot>,
    pub log: Vec<Entry>,
}

impl State {
    pub fn new(config: Config) -> Self {
        Self {
            term: 0,
            vote: None,
            commit: 0,
            initial: config,
            snapshot: None,
            log: Vec::new(),
        }
    }

    pub fn base(&self) -> Pos {
        self.snapshot
            .as_ref()
            .map_or(Pos::default(), |snap| snap.pos)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub id: Id,
    pub term: Term,
    pub role: Role,
    pub leader: Option<Id>,
    pub commit: Index,
    pub applied: Pos,
    pub config: Config,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rejection {
    #[error("not leader (known leader: {0:?})")]
    NotLeader(Option<Id>),
    #[error("membership change in progress")]
    Busy,
    #[error("invalid membership change")]
    InvalidConfig,
}

#[derive(Clone, Debug)]
pub enum Rpc {
    Vote {
        term: Term,
        candidate: Id,
        last: Pos,
    },
    Append {
        term: Term,
        leader: Id,
        prev: Pos,
        entries: Vec<Entry>,
        commit: Index,
        read: u64,
    },
    Install {
        term: Term,
        leader: Id,
        snap: Snapshot,
    },
}

impl Rpc {
    pub fn term(&self) -> Term {
        match self {
            Self::Vote { term, .. } | Self::Append { term, .. } | Self::Install { term, .. } => {
                *term
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Reply {
    pub term: Term,
    pub result: RpcResult,
}

#[derive(Clone, Debug)]
pub enum RpcResult {
    Vote(bool),
    Append {
        matched: Option<Index>,
        conflict: Pos,
        read: u64,
    },
    Install(Option<Index>),
}

pub enum Event {
    Tick(u64),
    Propose(Req, Arc<[u8]>),
    Read(Req),
    Change {
        req: Req,
        id: Id,
        add: bool,
    },
    Cancel(Req),
    Receive(Rpc),
    Response {
        peer: Id,
        token: u64,
        reply: Option<Reply>,
    },
    Installed {
        snap: Snapshot,
        ok: bool,
    },
    Snapshot {
        pos: Pos,
        data: Arc<[u8]>,
    },
}

#[derive(Debug)]
pub enum Effect {
    Persist,
    Apply(Entry, Option<Req>),
    Send { peer: Id, token: u64, rpc: Rpc },
    Reply(Reply),
    Restore(Snapshot),
    Done(Req, Result<Index, Rejection>),
}
