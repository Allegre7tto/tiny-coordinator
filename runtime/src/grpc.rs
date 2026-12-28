use crate::{Handle, Transport};
use pb::raft_client::RaftClient;
use pb::raft_server::Raft;
use proto::raft as pb;
use raft::{Config, Entry, Id, Kind, Pos, Reply, Rpc, RpcResult, Snapshot};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Request, Response, Status};

pub const MAX_MESSAGE: usize = 64 * 1024 * 1024;

pub fn normalize(target: &str) -> Option<String> {
    let target = if target.contains("://") {
        target.to_owned()
    } else {
        format!("http://{target}")
    };
    let uri: Uri = target.parse().ok()?;
    (uri.scheme_str() == Some("http")
        && uri.host().is_some()
        && uri.port_u16().is_some()
        && uri.path() == "/"
        && uri.query().is_none())
    .then_some(target)
}

pub struct GrpcTransport<F> {
    endpoint: F,
    channels: Mutex<BTreeMap<Id, (String, Channel)>>,
}

impl<F: Fn(Id) -> Option<String>> GrpcTransport<F> {
    pub fn new(endpoint: F) -> Self {
        Self {
            endpoint,
            channels: Mutex::new(BTreeMap::new()),
        }
    }

    fn client(&self, peer: Id) -> Option<RaftClient<Channel>> {
        let addr = normalize(&(self.endpoint)(peer)?)?;
        let mut channels = self.channels.lock().unwrap();
        if channels
            .get(&peer)
            .is_none_or(|(cached, _)| *cached != addr)
        {
            let channel = Endpoint::from_shared(addr.clone())
                .ok()?
                .connect_timeout(Duration::from_secs(2))
                .connect_lazy();
            channels.insert(peer, (addr, channel));
        }
        Some(
            RaftClient::new(channels[&peer].1.clone())
                .max_encoding_message_size(MAX_MESSAGE)
                .max_decoding_message_size(MAX_MESSAGE),
        )
    }
}

impl<F: Fn(Id) -> Option<String> + Send + Sync + 'static> Transport for GrpcTransport<F> {
    async fn send(&self, peer: Id, rpc: Rpc) -> Option<Reply> {
        let mut client = self.client(peer)?;
        tokio::time::timeout(Duration::from_secs(2), async {
            Some(match rpc {
                Rpc::Vote {
                    term,
                    candidate,
                    last,
                } => {
                    let msg = client
                        .request_vote(pb::RequestVoteRequest {
                            term,
                            candidate_id: candidate,
                            last_log_index: last.index,
                            last_log_term: last.term,
                        })
                        .await
                        .ok()?
                        .into_inner();
                    Reply {
                        term: msg.term,
                        result: RpcResult::Vote(msg.granted),
                    }
                }
                Rpc::Append {
                    term,
                    leader,
                    prev,
                    entries,
                    commit,
                    read,
                } => {
                    let msg = client
                        .append_entries(pb::AppendEntriesRequest {
                            term,
                            leader_id: leader,
                            previous_log_index: prev.index,
                            previous_log_term: prev.term,
                            entries: entries.into_iter().map(pack_entry).collect(),
                            leader_commit: commit,
                            read_context: read,
                        })
                        .await
                        .ok()?
                        .into_inner();
                    Reply {
                        term: msg.term,
                        result: RpcResult::Append {
                            matched: msg.success.then_some(msg.match_index),
                            conflict: Pos {
                                index: msg.conflict_index,
                                term: msg.conflict_term,
                            },
                            read: msg.read_context,
                        },
                    }
                }
                Rpc::Install { term, leader, snap } => {
                    let (old, new, learners) = pack_config(snap.config);
                    let msg = client
                        .install_snapshot(pb::InstallSnapshotRequest {
                            term,
                            leader_id: leader,
                            last_included_index: snap.pos.index,
                            last_included_term: snap.pos.term,
                            old_voters: old,
                            new_voters: new,
                            learners,
                            state_machine: snap.data.to_vec(),
                        })
                        .await
                        .ok()?
                        .into_inner();
                    Reply {
                        term: msg.term,
                        result: RpcResult::Install(
                            msg.installed.then_some(msg.last_included_index),
                        ),
                    }
                }
            })
        })
        .await
        .ok()
        .flatten()
    }
}

pub struct PeerApi<T>(pub Handle<T>);

#[tonic::async_trait]
impl<T: Send + 'static> Raft for PeerApi<T> {
    async fn request_vote(
        &self,
        msg: Request<pb::RequestVoteRequest>,
    ) -> Result<Response<pb::RequestVoteResponse>, Status> {
        let msg = msg.into_inner();
        let reply = self
            .call(Rpc::Vote {
                term: msg.term,
                candidate: msg.candidate_id,
                last: Pos {
                    index: msg.last_log_index,
                    term: msg.last_log_term,
                },
            })
            .await?;
        let RpcResult::Vote(granted) = reply.result else {
            unreachable!()
        };
        Ok(Response::new(pb::RequestVoteResponse {
            term: reply.term,
            granted,
        }))
    }

    async fn append_entries(
        &self,
        msg: Request<pb::AppendEntriesRequest>,
    ) -> Result<Response<pb::AppendEntriesResponse>, Status> {
        let msg = msg.into_inner();
        let mut entries = Vec::with_capacity(msg.entries.len());
        for (offset, entry) in msg.entries.into_iter().enumerate() {
            if msg.previous_log_index.checked_add(offset as u64 + 1) != Some(entry.index) {
                return Err(Status::invalid_argument("non-contiguous entries"));
            }
            entries.push(unpack_entry(entry)?);
        }
        let reply = self
            .call(Rpc::Append {
                term: msg.term,
                leader: msg.leader_id,
                prev: Pos {
                    index: msg.previous_log_index,
                    term: msg.previous_log_term,
                },
                entries,
                commit: msg.leader_commit,
                read: msg.read_context,
            })
            .await?;
        let RpcResult::Append {
            matched,
            conflict,
            read,
        } = reply.result
        else {
            unreachable!()
        };
        Ok(Response::new(pb::AppendEntriesResponse {
            term: reply.term,
            success: matched.is_some(),
            match_index: matched.unwrap_or(0),
            conflict_term: conflict.term,
            conflict_index: conflict.index,
            read_context: read,
        }))
    }

    async fn install_snapshot(
        &self,
        msg: Request<pb::InstallSnapshotRequest>,
    ) -> Result<Response<pb::InstallSnapshotResponse>, Status> {
        let msg = msg.into_inner();
        let config = unpack_config(msg.old_voters, msg.new_voters, msg.learners)?;
        let reply = self
            .call(Rpc::Install {
                term: msg.term,
                leader: msg.leader_id,
                snap: Snapshot {
                    pos: Pos {
                        index: msg.last_included_index,
                        term: msg.last_included_term,
                    },
                    config,
                    data: msg.state_machine.into(),
                },
            })
            .await?;
        let RpcResult::Install(index) = reply.result else {
            unreachable!()
        };
        Ok(Response::new(pb::InstallSnapshotResponse {
            term: reply.term,
            installed: index.is_some(),
            last_included_index: index.unwrap_or(0),
        }))
    }
}

impl<T> PeerApi<T> {
    async fn call(&self, rpc: Rpc) -> Result<Reply, Status> {
        self.0
            .rpc(rpc)
            .await
            .map_err(|err| Status::unavailable(err.to_string()))
    }
}

fn pack_config(cfg: Config) -> (Option<pb::VoterSet>, Option<pb::VoterSet>, Vec<Id>) {
    let voters = |set: BTreeSet<_>| {
        Some(pb::VoterSet {
            node_ids: set.into_iter().collect(),
        })
    };
    let new = voters(cfg.new.unwrap_or_else(|| cfg.old.clone()));
    (voters(cfg.old), new, cfg.learners.into_iter().collect())
}

fn unpack_config(
    old: Option<pb::VoterSet>,
    new: Option<pb::VoterSet>,
    learners: Vec<Id>,
) -> Result<Config, Status> {
    let ids = |set: Option<pb::VoterSet>| {
        set.unwrap_or_default()
            .node_ids
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    let old = ids(old);
    let new = ids(new);
    let new = (!new.is_empty() && new != old).then_some(new);
    let learners: BTreeSet<_> = learners.into_iter().collect();
    let cfg = Config { old, new, learners };
    if cfg.old.is_empty()
        || cfg.peers().any(|id| id == 0)
        || cfg.learners.iter().any(|&id| cfg.voter(id))
    {
        return Err(Status::invalid_argument("invalid Raft configuration"));
    }
    Ok(cfg)
}

fn pack_entry(entry: Entry) -> pb::LogEntry {
    let mut msg = pb::LogEntry {
        index: entry.pos.index,
        term: entry.pos.term,
        ..Default::default()
    };
    msg.kind = match entry.kind {
        Kind::Command(data) => {
            msg.data = data.to_vec();
            pb::EntryKind::Command
        }
        Kind::Noop => pb::EntryKind::Noop,
        Kind::Joint(ref cfg) | Kind::Stable(ref cfg) => {
            (msg.old_voters, msg.new_voters, msg.learners) = pack_config(cfg.clone());
            if cfg.new.is_some() {
                pb::EntryKind::JointConfig
            } else {
                pb::EntryKind::StableConfig
            }
        }
    } as i32;
    msg
}

fn unpack_entry(msg: pb::LogEntry) -> Result<Entry, Status> {
    let kind = match msg.kind() {
        pb::EntryKind::Command => Kind::Command(msg.data.into()),
        pb::EntryKind::Noop => Kind::Noop,
        pb::EntryKind::JointConfig | pb::EntryKind::StableConfig => {
            let cfg = unpack_config(msg.old_voters, msg.new_voters, msg.learners)?;
            match (msg.kind, cfg.new.is_some()) {
                (3, true) => Kind::Joint(cfg),
                (4, false) => Kind::Stable(cfg),
                _ => return Err(Status::invalid_argument("entry kind and voter sets differ")),
            }
        }
        pb::EntryKind::Unspecified => {
            return Err(Status::invalid_argument("unknown Raft entry kind"));
        }
    };
    Ok(Entry {
        pos: Pos {
            index: msg.index,
            term: msg.term,
        },
        kind,
    })
}
