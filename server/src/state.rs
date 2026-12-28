use crate::mvcc::{Mvcc, bounds};
use crate::watch::Hub;
use anyhow::{Result, ensure};
use arc_swap::ArcSwap;
use bincode::Options;
use im::{OrdMap, OrdSet};
use pb::command::Operation;
use pb::operation_response::Response;
use pb::request_op::Request;
use prost::Message;
use proto::coordinator as pb;
use raft::{Config, Entry, Id, Kind, Pos, Snapshot};
use runtime::Machine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const SNAP_MAGIC: &[u8; 8] = b"TCCS\0\0\0\x02";

#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error("{0}")]
    Invalid(String),
    #[error("revision has been compacted through {0}")]
    Compacted(i64),
    #[error("watch queue is full")]
    WatchOverflow,
    #[error("state machine restored")]
    Restored,
}

pub(crate) fn invalid(msg: &str) -> Fault {
    Fault::Invalid(msg.into())
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Lease {
    pub ttl: i64,
    pub deadline: i64,
    pub grant: u64,
    keys: OrdSet<Vec<u8>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct View {
    pos: Pos,
    pub kv: Mvcc,
    pub leases: OrdMap<i64, Lease>,
    pub members: OrdMap<Id, String>,
}

pub(crate) struct State {
    view: Arc<View>,
    peers: BTreeSet<Id>,
    pub published: Arc<ArcSwap<View>>,
    pub watch: Arc<Mutex<Hub>>,
}

pub(crate) enum Value {
    Kv(Response),
    Txn {
        succeeded: bool,
        responses: Vec<pb::OperationResponse>,
    },
    Compact {
        through: i64,
        removed: i64,
    },
    Lease {
        id: i64,
        ttl: i64,
    },
    Member,
}

pub(crate) struct Applied {
    pub rev: i64,
    pub value: Value,
}

pub(crate) type Output = std::result::Result<Applied, Fault>;

impl State {
    pub fn new(members: BTreeMap<Id, String>, config: &Config) -> Self {
        let view = Arc::new(View {
            pos: Pos::default(),
            kv: Mvcc::default(),
            leases: OrdMap::new(),
            members: members.into_iter().collect(),
        });
        Self {
            view: view.clone(),
            peers: config.peers().collect(),
            published: Arc::new(ArcSwap::from(view)),
            watch: Arc::default(),
        }
    }

    fn execute(&mut self, pos: Pos, data: &[u8]) -> Result<Output> {
        let command = pb::Command::decode(data)?;
        let mut draft = (*self.view).clone();
        draft.pos = pos;
        let mut events = Vec::new();
        match draft.execute(command, &mut events) {
            Ok(value) => {
                // Publish the whole transaction, including its revision, with one pointer swap.
                if !events.is_empty() {
                    draft.kv.rev += 1;
                }
                let rev = draft.kv.rev;
                let mut hub = self.watch.lock().unwrap();
                self.view = Arc::new(draft);
                self.published.store(self.view.clone());
                hub.publish(rev, self.view.kv.compacted, events);
                Ok(Ok(Applied { rev, value }))
            }
            Err(err) => {
                self.advance(pos, None);
                Ok(Err(err))
            }
        }
    }

    fn advance(&mut self, pos: Pos, config: Option<Config>) {
        let view = Arc::make_mut(&mut self.view);
        view.pos = pos;
        if let Some(config) = config {
            let peers: BTreeSet<_> = config.peers().collect();
            for id in self.peers.difference(&peers) {
                view.members.remove(id);
            }
            self.peers = peers;
        }
        self.published.store(self.view.clone());
    }
}

impl Machine for State {
    type Output = Output;

    fn apply(&mut self, entry: Entry) -> Result<Option<Output>> {
        match entry.kind {
            Kind::Command(data) => return self.execute(entry.pos, &data).map(Some),
            Kind::Noop => self.advance(entry.pos, None),
            Kind::Joint(config) | Kind::Stable(config) => self.advance(entry.pos, Some(config)),
        }
        Ok(None)
    }

    fn snapshot(&self) -> Result<(Pos, Vec<u8>)> {
        let mut data = SNAP_MAGIC.to_vec();
        bincode::serialize_into(&mut data, self.view.as_ref())?;
        Ok((self.view.pos, data))
    }

    fn restore(&mut self, snap: &Snapshot) -> Result<()> {
        let payload = snap
            .data
            .strip_prefix(SNAP_MAGIC)
            .ok_or_else(|| anyhow::anyhow!("unknown coordinator snapshot format"))?;
        let view: View = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(payload)?;
        ensure!(
            view.pos == snap.pos,
            "coordinator and Raft snapshot positions differ"
        );
        let mut hub = self.watch.lock().unwrap();
        self.view = Arc::new(view);
        self.peers = snap.config.peers().collect();
        self.published.store(self.view.clone());
        let kv = &self.view.kv;
        hub.reset(kv.rev, kv.compacted, kv.history());
        Ok(())
    }
}

impl View {
    fn execute(&mut self, cmd: pb::Command, events: &mut Vec<pb::Event>) -> Result<Value, Fault> {
        let rev = self.kv.rev + 1;
        match cmd.operation.ok_or_else(|| invalid("command is empty"))? {
            Operation::Put(req) => Ok(Value::Kv(self.put(req, rev, events)?)),
            Operation::Delete(req) => Ok(Value::Kv(self.delete(req, rev, events)?)),
            Operation::Txn(req) => self.txn(req, rev, events),
            Operation::Compact(req) => {
                let removed = self.kv.compact(req.revision)?;
                Ok(Value::Compact {
                    through: req.revision,
                    removed,
                })
            }
            Operation::LeaseGrant(req) => {
                if req.id <= 0
                    || req.ttl_secs <= 0
                    || req.deadline_epoch_millis <= 0
                    || self.leases.contains_key(&req.id)
                {
                    return Err(invalid("invalid or duplicate lease"));
                }
                self.leases.insert(
                    req.id,
                    Lease {
                        ttl: req.ttl_secs,
                        deadline: req.deadline_epoch_millis,
                        grant: self.pos.index,
                        keys: OrdSet::new(),
                    },
                );
                Ok(Value::Lease {
                    id: req.id,
                    ttl: req.ttl_secs,
                })
            }
            Operation::LeaseKeepAlive(req) => {
                let lease = self
                    .leases
                    .get_mut(&req.id)
                    .ok_or_else(|| invalid("unknown lease"))?;
                if req.deadline_epoch_millis <= lease.deadline {
                    return Err(invalid("lease deadline must move forward"));
                }
                lease.deadline = req.deadline_epoch_millis;
                Ok(Value::Lease {
                    id: req.id,
                    ttl: lease.ttl,
                })
            }
            Operation::LeaseRevoke(req) => {
                if !self.leases.contains_key(&req.id) {
                    return Err(invalid("unknown lease"));
                }
                self.revoke(req.id, rev, events);
                Ok(Value::Lease { id: req.id, ttl: 0 })
            }
            Operation::LeaseExpire(req) => {
                if req.ids.len() != req.deadlines_epoch_millis.len()
                    || req.ids.len() != req.grant_indexes.len()
                {
                    return Err(invalid("incomplete lease expiry observations"));
                }
                for ((id, deadline), grant) in req
                    .ids
                    .into_iter()
                    .zip(req.deadlines_epoch_millis)
                    .zip(req.grant_indexes)
                {
                    if self
                        .leases
                        .get(&id)
                        .is_some_and(|lease| lease.deadline == deadline && lease.grant == grant)
                    {
                        self.revoke(id, rev, events);
                    }
                }
                Ok(Value::Lease { id: 0, ttl: 0 })
            }
            Operation::MemberAdd(req) => {
                if req.id <= 0 || runtime::normalize(&req.endpoint).is_none() {
                    return Err(invalid("invalid member"));
                }
                let id = req.id as Id;
                if self
                    .members
                    .get(&id)
                    .is_some_and(|addr| *addr != req.endpoint)
                {
                    return Err(invalid("member ID already has a different endpoint"));
                }
                self.members.insert(id, req.endpoint);
                Ok(Value::Member)
            }
            Operation::MemberRemove(req) => {
                self.members.remove(&(req.id as Id));
                Ok(Value::Member)
            }
        }
    }

    fn put(
        &mut self,
        req: pb::PutRequest,
        rev: i64,
        events: &mut Vec<pb::Event>,
    ) -> Result<Response, Fault> {
        bounds(&req.key, &[])?;
        if req.lease != 0 && !self.leases.contains_key(&req.lease) {
            return Err(invalid("unknown lease"));
        }
        let event = self.kv.put(req.key, req.value, req.lease, rev);
        self.detach(&event);
        if let Some(lease) = self.leases.get_mut(&req.lease) {
            lease.keys.insert(event.kv.as_ref().unwrap().key.clone());
        }
        let prevkv = if req.prevkv {
            event.prevkv.clone()
        } else {
            None
        };
        events.push(event);
        Ok(Response::Put(pb::PutResponse {
            prevkv,
            header: None,
        }))
    }

    fn delete(
        &mut self,
        req: pb::DeleteRequest,
        rev: i64,
        events: &mut Vec<pb::Event>,
    ) -> Result<Response, Fault> {
        let mut prevkvs = Vec::new();
        let keys = self.kv.live(&req.key, &req.rangeend)?;
        let deleted = keys.len() as i64;
        for key in keys {
            let event = self.kv.delete(&key, rev).unwrap();
            self.detach(&event);
            if req.prevkv {
                prevkvs.extend(event.prevkv.clone());
            }
            events.push(event);
        }
        Ok(Response::Delete(pb::DeleteResponse {
            deleted,
            prevkvs,
            header: None,
        }))
    }

    fn txn(
        &mut self,
        req: pb::TxnRequest,
        write: i64,
        events: &mut Vec<pb::Event>,
    ) -> Result<Value, Fault> {
        let mut succeeded = true;
        for cmp in req.compare {
            if !self.compare(cmp)? {
                succeeded = false;
                break;
            }
        }
        let branch = if succeeded { req.success } else { req.failure };
        let mut rev = self.kv.rev;
        for op in &branch {
            match &op.request {
                Some(Request::Put(_)) => rev = write,
                Some(Request::Delete(req))
                    if !self.kv.live(&req.key, &req.rangeend)?.is_empty() =>
                {
                    rev = write
                }
                _ => {}
            }
        }
        let mut responses = Vec::with_capacity(branch.len());
        for op in branch {
            let response = match op
                .request
                .ok_or_else(|| invalid("transaction operation is empty"))?
            {
                Request::Put(mut req) => {
                    req.prevkv = true;
                    self.put(req, rev, events)?
                }
                Request::Delete(mut req) => {
                    req.prevkv = true;
                    self.delete(req, rev, events)?
                }
                Request::Range(req) => Response::Range(self.kv.range(&req, rev)?),
            };
            responses.push(pb::OperationResponse {
                response: Some(response),
                revision: rev,
            });
        }
        Ok(Value::Txn {
            succeeded,
            responses,
        })
    }

    fn compare(&self, cmp: pb::Compare) -> Result<bool, Fault> {
        use pb::compare::{CompareResult as Test, CompareTarget as Target};
        use std::cmp::Ordering;
        bounds(&cmp.key, &[])?;
        let actual = self.kv.current(&cmp.key).unwrap_or_default();
        let number = || {
            cmp.value
                .as_slice()
                .try_into()
                .map(i64::from_le_bytes)
                .map_err(|_| invalid("numeric compare value must contain 8 LE bytes"))
        };
        let order =
            match Target::try_from(cmp.target).map_err(|_| invalid("unknown compare target"))? {
                Target::Key => cmp.key.cmp(&cmp.value),
                Target::Value => actual.value.cmp(&cmp.value),
                Target::CreateRevision => actual.createrev.cmp(&number()?),
                Target::ModRevision => actual.modrev.cmp(&number()?),
                Target::Version => actual.version.cmp(&number()?),
            };
        Ok(
            match Test::try_from(cmp.result).map_err(|_| invalid("unknown compare result"))? {
                Test::Equal => order == Ordering::Equal,
                Test::Greater => order == Ordering::Greater,
                Test::Less => order == Ordering::Less,
            },
        )
    }

    fn detach(&mut self, event: &pb::Event) {
        if let Some(prev) = &event.prevkv
            && let Some(lease) = self.leases.get_mut(&prev.lease)
        {
            lease.keys.remove(&prev.key);
        }
    }

    fn revoke(&mut self, id: i64, rev: i64, events: &mut Vec<pb::Event>) {
        let lease = self.leases.remove(&id).unwrap();
        for key in &lease.keys {
            events.extend(self.kv.delete(key, rev));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pb::{
        DeleteRequest, LeaseExpireCommand, LeaseGrantCommand, LeaseKeepAliveCommand,
        LeaseRevokeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest, WatchCreateRequest,
    };

    fn apply(state: &mut State, op: Operation) -> Output {
        let pos = Pos {
            index: state.view.pos.index + 1,
            term: 1,
        };
        let cmd = pb::Command {
            request_id: 0,
            operation: Some(op),
        };
        state
            .apply(Entry {
                pos,
                kind: Kind::Command(cmd.encode_to_vec().into()),
            })
            .unwrap()
            .unwrap()
    }

    fn put(key: u8, value: u8, lease: i64) -> PutRequest {
        PutRequest {
            key: vec![key],
            value: vec![value],
            lease,
            prevkv: false,
        }
    }

    #[test]
    fn txn_uses_one_revision_and_an_invalid_branch_does_not_publish_partial_writes() {
        let mut state = State::new(BTreeMap::new(), &Config::stable([1].into()));
        apply(&mut state, Operation::Put(put(b'a', 1, 0))).unwrap();
        let old = state.published.load_full();
        let range = RangeRequest {
            key: b"a".to_vec(),
            rangeend: b"z".to_vec(),
            ..Default::default()
        };
        let branch = vec![
            RequestOp {
                request: Some(Request::Put(put(b'a', 2, 0))),
            },
            RequestOp {
                request: Some(Request::Put(put(b'b', 3, 0))),
            },
            RequestOp {
                request: Some(Request::Range(range.clone())),
            },
        ];
        let result = apply(
            &mut state,
            Operation::Txn(TxnRequest {
                success: branch.clone(),
                ..Default::default()
            }),
        )
        .unwrap();
        let Value::Txn { responses, .. } = result.value else {
            panic!("expected transaction")
        };
        let Some(Response::Range(seen)) = &responses[2].response else {
            panic!("expected range")
        };
        assert_eq!(
            seen.kvs.iter().map(|kv| kv.value[0]).collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(seen.header.as_ref().unwrap().revision, 2);
        assert_eq!(old.kv.range(&range, old.kv.rev).unwrap().kvs.len(), 1);

        let mut broken = branch;
        broken.push(RequestOp {
            request: Some(Request::Range(RangeRequest {
                revision: 20,
                ..range.clone()
            })),
        });
        assert!(
            apply(
                &mut state,
                Operation::Txn(TxnRequest {
                    success: broken,
                    ..Default::default()
                })
            )
            .is_err()
        );
        let view = state.published.load_full();
        assert_eq!(view.kv.rev, 2);
        assert_eq!(view.kv.range(&range, 2).unwrap().kvs, seen.kvs);
    }

    #[test]
    fn restored_watch_replays_once_then_filters_live_revisions() {
        let mut state = State::new(BTreeMap::new(), &Config::stable([1].into()));
        apply(&mut state, Operation::Put(put(b'a', 1, 0))).unwrap();
        apply(
            &mut state,
            Operation::Delete(DeleteRequest {
                key: b"a".to_vec(),
                ..Default::default()
            }),
        )
        .unwrap();
        apply(&mut state, Operation::Put(put(b'a', 3, 0))).unwrap();
        let (pos, data) = state.snapshot().unwrap();
        let mut restored = State::new(BTreeMap::new(), &Config::stable([1].into()));
        restored
            .restore(&Snapshot {
                pos,
                config: Config::stable([1].into()),
                data: data.into(),
            })
            .unwrap();

        let req = WatchCreateRequest {
            key: b"a".to_vec(),
            startrev: 2,
            prevkv: true,
            ..Default::default()
        };
        let mut watch = Hub::subscribe(&restored.watch, req.clone()).unwrap();
        assert_eq!(
            watch.replay.iter().map(|batch| batch.0).collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(watch.replay[0].1[0].prevkv.as_ref().unwrap().value, [1]);
        assert!(watch.replay[1].1[0].prevkv.is_none());
        let mut future =
            Hub::subscribe(&restored.watch, WatchCreateRequest { startrev: 5, ..req }).unwrap();
        assert!(future.replay.is_empty());
        apply(&mut restored, Operation::Put(put(b'a', 4, 0))).unwrap();
        assert_eq!(watch.live.try_recv().unwrap().0, 4);
        assert!(watch.live.try_recv().is_err());
        assert!(future.live.try_recv().is_err());
        apply(&mut restored, Operation::Put(put(b'a', 5, 0))).unwrap();
        assert_eq!(future.live.try_recv().unwrap().0, 5);
    }

    #[test]
    fn stale_expiry_cannot_revoke_a_renewed_or_recreated_lease() {
        let mut state = State::new(BTreeMap::new(), &Config::stable([1].into()));
        let grant = LeaseGrantCommand {
            id: 7,
            ttl_secs: 1,
            deadline_epoch_millis: 1000,
        };
        apply(&mut state, Operation::LeaseGrant(grant)).unwrap();
        apply(&mut state, Operation::Put(put(b'a', 1, 7))).unwrap();
        let expire = LeaseExpireCommand {
            ids: vec![7],
            deadlines_epoch_millis: vec![1000],
            grant_indexes: vec![1],
        };
        apply(
            &mut state,
            Operation::LeaseKeepAlive(LeaseKeepAliveCommand {
                id: 7,
                deadline_epoch_millis: 1001,
            }),
        )
        .unwrap();
        apply(&mut state, Operation::LeaseExpire(expire.clone())).unwrap();
        assert!(state.view.kv.current(b"a").is_some());
        apply(
            &mut state,
            Operation::LeaseRevoke(LeaseRevokeRequest { id: 7 }),
        )
        .unwrap();
        apply(&mut state, Operation::LeaseGrant(grant)).unwrap();
        let grant = state.view.leases[&7].grant;
        apply(&mut state, Operation::Put(put(b'a', 2, 7))).unwrap();
        apply(&mut state, Operation::LeaseExpire(expire.clone())).unwrap();
        assert_eq!(state.view.kv.current(b"a").unwrap().value, [2]);
        let expire = LeaseExpireCommand {
            grant_indexes: vec![grant],
            ..expire
        };
        apply(&mut state, Operation::LeaseExpire(expire.clone())).unwrap();
        let rev = state.view.kv.rev;
        apply(&mut state, Operation::LeaseExpire(expire)).unwrap();
        assert!(state.view.kv.current(b"a").is_none());
        assert_eq!(state.view.kv.rev, rev);
    }
}
