use super::{Node, epoch, valid_id};
use crate::state::{Fault, Value};
use crate::watch::Hub;
use coordinator_server::Coordinator;
use operation_response::Response as OpResponse;
use proto::coordinator::*;
use raft::Rejection;
use runtime::{Error as RaftError, normalize};
use std::pin::Pin;
use std::sync::Arc;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};
use watch_request::Requnion;

type Rpc<T> = Result<Response<T>, Status>;
type Feed<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

pub(crate) struct Api(pub Arc<Node>);

#[tonic::async_trait]
impl Coordinator for Api {
    async fn put(&self, req: Request<PutRequest>) -> Rpc<PutResponse> {
        let applied = self
            .0
            .replicate(command::Operation::Put(req.into_inner()))
            .await?;
        let Value::Kv(OpResponse::Put(mut out)) = applied.value else {
            unreachable!()
        };
        out.header = Some(self.header(applied.rev));
        Ok(Response::new(out))
    }

    async fn delete(&self, req: Request<DeleteRequest>) -> Rpc<DeleteResponse> {
        let applied = self
            .0
            .replicate(command::Operation::Delete(req.into_inner()))
            .await?;
        let Value::Kv(OpResponse::Delete(mut out)) = applied.value else {
            unreachable!()
        };
        out.header = Some(self.header(applied.rev));
        Ok(Response::new(out))
    }

    async fn range(&self, req: Request<RangeRequest>) -> Rpc<RangeResponse> {
        self.0.raft.read().await.map_err(raft_fault)?;
        let view = self.0.view.load();
        let mut out = view.kv.range(req.get_ref(), view.kv.rev).map_err(fault)?;
        self.range_header(&mut out);
        Ok(Response::new(out))
    }

    async fn txn(&self, req: Request<TxnRequest>) -> Rpc<TxnResponse> {
        let applied = self
            .0
            .replicate(command::Operation::Txn(req.into_inner()))
            .await?;
        let Value::Txn {
            succeeded,
            mut responses,
        } = applied.value
        else {
            unreachable!()
        };
        for op in &mut responses {
            match op.response.as_mut().unwrap() {
                OpResponse::Put(out) => out.header = Some(self.header(op.revision)),
                OpResponse::Delete(out) => out.header = Some(self.header(op.revision)),
                OpResponse::Range(out) => self.range_header(out),
            }
        }
        Ok(Response::new(TxnResponse {
            header: Some(self.header(applied.rev)),
            succeeded,
            responses,
        }))
    }

    async fn compact(&self, req: Request<CompactRequest>) -> Rpc<CompactResponse> {
        let applied = self
            .0
            .replicate(command::Operation::Compact(req.into_inner()))
            .await?;
        let Value::Compact { through, removed } = applied.value else {
            unreachable!()
        };
        Ok(Response::new(CompactResponse {
            header: Some(self.header(applied.rev)),
            revision: through,
            removed,
        }))
    }

    type WatchStream = Feed<WatchResponse>;

    async fn watch(&self, req: Request<Streaming<WatchRequest>>) -> Rpc<Self::WatchStream> {
        let mut input = req.into_inner();
        let api = Self(self.0.clone());
        let stream = async_stream::try_stream! {
            let Some(first) = input.message().await? else { return };
            let Some(Requnion::Createreq(create)) = first.requnion else {
                Err(Status::invalid_argument("expected a watch create request"))?;
                return;
            };
            let mut watch = Hub::subscribe(&api.0.watch, create).map_err(fault)?;
            let id = watch.id;
            yield WatchResponse {
                header: Some(api.header(watch.rev)), watchid: id, created: true, ..Default::default()
            };
            for (rev, events) in std::mem::take(&mut watch.replay) {
                if let Ok(err) = watch.stop.try_recv() {
                    Err(fault(err))?;
                }
                yield api.watch_batch(id, rev, events);
            }
            loop {
                enum Next { Input(Result<Option<WatchRequest>, Status>), Batch(Option<(i64, Vec<Event>)>), End(Fault) }
                let next = tokio::select! {
                    biased;
                    Ok(err) = &mut watch.stop => Next::End(err),
                    msg = input.message() => Next::Input(msg),
                    batch = watch.live.recv() => Next::Batch(batch),
                };
                match next {
                    Next::End(err) => Err(fault(err))?,
                    Next::Batch(Some((rev, events))) => yield api.watch_batch(id, rev, events),
                    Next::Input(Ok(None)) | Next::Batch(None) => break,
                    Next::Input(Err(err)) => Err(err)?,
                    Next::Input(Ok(Some(msg))) => match msg.requnion {
                        Some(Requnion::Cancelreq(cancel)) if cancel.watchid == id => {
                            drop(watch);
                            yield WatchResponse { watchid: id, canceled: true, ..Default::default() };
                            break;
                        }
                        Some(Requnion::Cancelreq(_)) => {},
                        Some(Requnion::Createreq(_)) => Err(Status::failed_precondition("watch already created"))?,
                        None => Err(Status::invalid_argument("watch request is empty"))?,
                    },
                }
            }
        };
        Ok(Response::new(Box::pin(stream)))
    }

    async fn lease_grant(&self, req: Request<LeaseGrantRequest>) -> Rpc<LeaseGrantResponse> {
        let req = req.into_inner();
        let id = if req.id == 0 {
            rand::random_range(1..=i64::MAX)
        } else {
            req.id
        };
        let command = LeaseGrantCommand {
            id,
            ttl_secs: req.ttl,
            deadline_epoch_millis: deadline(req.ttl)?,
        };
        let applied = self
            .0
            .replicate(command::Operation::LeaseGrant(command))
            .await?;
        Ok(Response::new(LeaseGrantResponse {
            header: Some(self.header(applied.rev)),
            id,
            ttl: req.ttl,
            error: String::new(),
        }))
    }

    async fn lease_revoke(&self, req: Request<LeaseRevokeRequest>) -> Rpc<LeaseRevokeResponse> {
        let applied = self
            .0
            .replicate(command::Operation::LeaseRevoke(req.into_inner()))
            .await?;
        Ok(Response::new(LeaseRevokeResponse {
            header: Some(self.header(applied.rev)),
        }))
    }

    type LeaseKeepAliveStream = Feed<LeaseKeepAliveResponse>;

    async fn lease_keep_alive(
        &self,
        req: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Rpc<Self::LeaseKeepAliveStream> {
        let mut input = req.into_inner();
        let api = Self(self.0.clone());
        let stream = async_stream::try_stream! {
            while let Some(req) = input.message().await? {
                let lease = api.0.view.load().leases.get(&req.id).cloned()
                    .ok_or_else(|| Status::invalid_argument("unknown lease"))?;
                let next = lease.deadline.checked_add(1).ok_or_else(|| Status::invalid_argument("lease deadline overflow"))?;
                let command = LeaseKeepAliveCommand { id: req.id, deadline_epoch_millis: deadline(lease.ttl)?.max(next) };
                let applied = api.0.replicate(command::Operation::LeaseKeepAlive(command)).await?;
                let Value::Lease { id, ttl } = applied.value else { unreachable!() };
                yield LeaseKeepAliveResponse { header: Some(api.header(applied.rev)), id, ttl };
            }
        };
        Ok(Response::new(Box::pin(stream)))
    }

    async fn member_list(&self, _req: Request<MemberListRequest>) -> Rpc<MemberListResponse> {
        self.0.raft.read().await.map_err(raft_fault)?;
        let out = self.members();
        Ok(Response::new(MemberListResponse {
            header: out.header,
            members: out.members,
        }))
    }

    async fn member_add(&self, req: Request<MemberAddRequest>) -> Rpc<MemberChangeResponse> {
        let member = req
            .into_inner()
            .member
            .ok_or_else(|| Status::invalid_argument("missing member"))?;
        let [endpoint] = member.peerurls.as_slice() else {
            return Err(Status::invalid_argument(
                "member must contain exactly one peer URL",
            ));
        };
        if !valid_id(member.id)
            || member.id == self.0.raft.status().id
            || normalize(endpoint).is_none()
        {
            return Err(Status::invalid_argument("invalid member ID or endpoint"));
        }
        let _change = self
            .0
            .membership
            .try_lock()
            .map_err(|_| Status::aborted("membership change in progress"))?;
        self.0.raft.read().await.map_err(raft_fault)?;
        self.0
            .replicate(command::Operation::MemberAdd(MemberAddCommand {
                id: member.id as i64,
                endpoint: endpoint.clone(),
            }))
            .await?;
        self.0
            .raft
            .change(member.id, true)
            .await
            .map_err(raft_fault)?;
        Ok(Response::new(self.members()))
    }

    async fn member_remove(&self, req: Request<MemberRemoveRequest>) -> Rpc<MemberChangeResponse> {
        let id = req.into_inner().id;
        let _change = self
            .0
            .membership
            .try_lock()
            .map_err(|_| Status::aborted("membership change in progress"))?;
        self.0.raft.read().await.map_err(raft_fault)?;
        if !valid_id(id) || !self.0.view.load().members.contains_key(&id) {
            return Err(Status::invalid_argument("unknown member"));
        }
        self.0.raft.change(id, false).await.map_err(raft_fault)?;
        if self.0.view.load().members.contains_key(&id) {
            // A failed add can leave a registered endpoint that never became a learner.
            self.0
                .replicate(command::Operation::MemberRemove(MemberRemoveCommand {
                    id: id as i64,
                }))
                .await?;
        }
        Ok(Response::new(self.members()))
    }
}

impl Api {
    fn header(&self, rev: i64) -> ResponseHeader {
        let status = self.0.raft.status();
        ResponseHeader {
            memberid: status.id,
            raftterm: status.term,
            revision: rev,
            clusterid: 0,
        }
    }

    fn range_header(&self, out: &mut RangeResponse) {
        out.header = Some(self.header(out.header.as_ref().unwrap().revision));
    }

    fn watch_batch(&self, id: i64, rev: i64, events: Vec<Event>) -> WatchResponse {
        WatchResponse {
            header: Some(self.header(rev)),
            watchid: id,
            events,
            ..Default::default()
        }
    }

    fn members(&self) -> MemberChangeResponse {
        let view = self.0.view.load();
        MemberChangeResponse {
            header: Some(self.header(view.kv.rev)),
            members: view
                .members
                .iter()
                .map(|(&id, endpoint)| Member {
                    id,
                    name: format!("node-{id}"),
                    peerurls: vec![endpoint.clone()],
                })
                .collect(),
        }
    }
}

fn deadline(ttl: i64) -> Result<i64, Status> {
    ttl.checked_mul(1_000)
        .and_then(|millis| epoch().checked_add(millis))
        .filter(|_| ttl > 0)
        .ok_or_else(|| Status::invalid_argument("invalid lease TTL"))
}

pub(crate) fn fault(err: Fault) -> Status {
    let msg = err.to_string();
    match err {
        Fault::Invalid(_) => Status::invalid_argument(msg),
        Fault::Compacted(_) => Status::out_of_range(msg),
        Fault::WatchOverflow | Fault::Restored => Status::unavailable(msg),
    }
}

pub(crate) fn raft_fault(err: RaftError) -> Status {
    use RaftError::{Rejected, Stopped, Timeout};
    let msg = err.to_string();
    match err {
        Rejected(Rejection::NotLeader(_)) => Status::failed_precondition(msg),
        Rejected(Rejection::Busy) => Status::aborted(msg),
        Rejected(Rejection::InvalidConfig) => Status::invalid_argument(msg),
        Stopped => Status::unavailable(msg),
        Timeout => Status::deadline_exceeded(msg),
    }
}
