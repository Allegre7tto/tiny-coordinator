use super::*;
use std::collections::BTreeMap;

struct Read {
    req: Req,
    acks: BTreeSet<Id>,
}

struct Change {
    req: Req,
    target: Config,
}

#[derive(Clone, Copy)]
struct Flight {
    token: u64,
    commit: Index,
}

struct Progress {
    next: Index,
    matched: Index,
    flight: Option<Flight>,
}

pub struct Raft {
    id: Id,
    election: u64,
    heartbeat: u64,
    now: u64,
    deadline: u64,
    beat: u64,
    state: State,
    role: Role,
    leader: Option<Id>,
    applied: Pos,
    config: Config,
    votes: BTreeSet<Id>,
    peers: BTreeMap<Id, Progress>,
    proposals: BTreeMap<Index, Req>,
    reads: BTreeMap<u64, Read>,
    change: Option<Change>,
    seq: u64,
    dirty: bool,
}

impl Raft {
    pub fn new(id: Id, election: u64, heartbeat: u64, state: State) -> Self {
        assert!(id != 0 && election > heartbeat && heartbeat > 0);
        let base = state.base();
        let config = state
            .snapshot
            .as_ref()
            .map_or_else(|| state.initial.clone(), |snap| snap.config.clone());
        let mut raft = Self {
            id,
            election,
            heartbeat,
            state,
            config,
            now: 0,
            deadline: 0,
            beat: 0,
            applied: base,
            role: Role::Follower,
            leader: None,
            votes: BTreeSet::new(),
            peers: BTreeMap::new(),
            proposals: BTreeMap::new(),
            reads: BTreeMap::new(),
            change: None,
            seq: 0,
            dirty: false,
        };
        raft.reset();
        raft
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn status(&self) -> Status {
        Status {
            id: self.id,
            term: self.state.term,
            role: self.role,
            leader: self.leader,
            commit: self.state.commit,
            applied: self.applied,
            config: self.config.clone(),
        }
    }

    pub fn bootstrap(&mut self) -> Vec<Effect> {
        let mut out = Vec::new();
        self.apply(&mut out);
        out
    }

    pub fn handle(&mut self, event: Event) -> Vec<Effect> {
        let mut out = Vec::new();
        match event {
            Event::Tick(now) => self.tick(now, &mut out),
            Event::Propose(req, data) => {
                if self.require_leader(req, &mut out) {
                    let pos = self.append(Kind::Command(data));
                    self.proposals.insert(pos.index, req);
                    self.drive(&mut out);
                    self.pump(false, &mut out);
                }
            }
            Event::Read(req) => {
                if self.require_leader(req, &mut out) {
                    let ctx = self.next_seq();
                    self.reads.insert(
                        ctx,
                        Read {
                            req,
                            acks: BTreeSet::from([self.id]),
                        },
                    );
                    self.complete_reads(&mut out);
                    self.pump(false, &mut out);
                }
            }
            Event::Change { req, id, add } => self.change(req, id, add, &mut out),
            Event::Cancel(req) => {
                self.reads.retain(|_, read| read.req != req);
                self.proposals.retain(|_, pending| *pending != req);
            }
            Event::Receive(rpc) => self.receive(rpc, &mut out),
            Event::Response { peer, token, reply } => self.response(peer, token, reply, &mut out),
            Event::Installed { snap, ok } => {
                let mut index = None;
                if ok {
                    self.applied = snap.pos;
                    self.config = snap.config.clone();
                    self.state.commit = snap.pos.index;
                    self.log_to(&snap);
                    index = Some(snap.pos.index);
                    self.state.snapshot = Some(snap);
                    self.dirty = true;
                }
                self.reply(RpcResult::Install(index), &mut out);
            }
            Event::Snapshot { pos, data } => {
                assert_eq!(pos, self.applied);
                if pos.index > self.state.base().index {
                    let snap = Snapshot {
                        pos,
                        config: self.config.clone(),
                        data,
                    };
                    self.log_to(&snap);
                    self.state.snapshot = Some(snap);
                    self.dirty = true;
                }
            }
        }
        if std::mem::take(&mut self.dirty) {
            out.insert(0, Effect::Persist);
        }
        out
    }

    fn tick(&mut self, now: u64, out: &mut Vec<Effect>) {
        self.now = now;
        if self.role == Role::Leader {
            if now >= self.beat {
                self.beat = now + self.heartbeat;
                self.pump(true, out);
            }
        } else if now >= self.deadline && self.active().voter(self.id) {
            self.elect(out);
        }
    }

    fn elect(&mut self, out: &mut Vec<Effect>) {
        self.state.term += 1;
        self.state.vote = Some(self.id);
        self.dirty = true;
        self.role = Role::Candidate;
        self.leader = None;
        self.votes = BTreeSet::from([self.id]);
        self.reset();
        if self.active().quorum(|id| self.votes.contains(&id)) {
            self.lead(out);
            return;
        }
        for peer in self
            .active()
            .peers()
            .filter(|&id| id != self.id && self.active().voter(id))
        {
            let rpc = Rpc::Vote {
                term: self.state.term,
                candidate: self.id,
                last: self.last(),
            };
            out.push(Effect::Send {
                peer,
                token: 0,
                rpc,
            });
        }
    }

    fn lead(&mut self, out: &mut Vec<Effect>) {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.peers.clear();
        self.sync_peers();
        self.append(Kind::Noop);
        self.beat = self.now + self.heartbeat;
        self.drive(out);
        self.pump(true, out);
    }

    fn follow(&mut self, term: Term, leader: Option<Id>, out: &mut Vec<Effect>) {
        if term > self.state.term {
            self.state.term = term;
            self.state.vote = None;
            self.dirty = true;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.reset();
        let rejected = Err(Rejection::NotLeader(leader));
        for (_, req) in std::mem::take(&mut self.proposals) {
            out.push(Effect::Done(req, rejected));
        }
        for (_, read) in std::mem::take(&mut self.reads) {
            out.push(Effect::Done(read.req, rejected));
        }
        if let Some(change) = self.change.take() {
            out.push(Effect::Done(change.req, rejected));
        }
    }

    fn reset(&mut self) {
        let seed = self
            .id
            .wrapping_add(self.state.term.wrapping_mul(0x9e3779b97f4a7c15));
        let mixed = (seed ^ (seed >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        let jitter = (mixed ^ (mixed >> 27)) % self.election.div_ceil(2);
        self.deadline = self.now + self.election + jitter;
    }

    fn receive(&mut self, rpc: Rpc, out: &mut Vec<Effect>) {
        if let Rpc::Vote { candidate, .. } = &rpc
            && (!self.active().voter(self.id) || !self.active().voter(*candidate))
        {
            self.reply(RpcResult::Vote(false), out);
            return;
        }
        let term = rpc.term();
        if term > self.state.term {
            self.follow(term, None, out);
        }
        match rpc {
            Rpc::Vote {
                candidate, last, ..
            } => {
                let ours = self.last();
                let grant = term == self.state.term
                    && self.state.vote.is_none_or(|id| id == candidate)
                    && (last.term, last.index) >= (ours.term, ours.index);
                if grant {
                    self.state.vote = Some(candidate);
                    self.dirty = true;
                    self.reset();
                }
                self.reply(RpcResult::Vote(grant), out);
            }
            Rpc::Append {
                leader,
                prev,
                entries,
                commit,
                read,
                ..
            } => {
                let result = if term < self.state.term {
                    RpcResult::Append {
                        matched: None,
                        conflict: Pos::default(),
                        read,
                    }
                } else {
                    self.follow(term, Some(leader), out);
                    self.receive_log(prev, entries, commit, read, out)
                };
                self.reply(result, out);
            }
            Rpc::Install { leader, snap, .. } => {
                if term < self.state.term {
                    self.reply(RpcResult::Install(None), out);
                } else {
                    self.follow(term, Some(leader), out);
                    if snap.pos.index <= self.applied.index {
                        self.reply(RpcResult::Install(Some(snap.pos.index)), out);
                    } else {
                        out.push(Effect::Restore(snap));
                    }
                }
            }
        }
    }

    fn receive_log(
        &mut self,
        prev: Pos,
        entries: Vec<Entry>,
        commit: Index,
        read: u64,
        out: &mut Vec<Effect>,
    ) -> RpcResult {
        let base = self.state.base().index;
        let reject = |index, term| RpcResult::Append {
            matched: None,
            conflict: Pos { index, term },
            read,
        };
        if prev.index < base {
            return reject(base + 1, 0);
        }
        let Some(local) = self.pos(prev.index) else {
            return reject(self.last().index + 1, 0);
        };
        if local.term != prev.term {
            let mut first = local.index;
            while first > base && self.pos(first - 1).unwrap().term == local.term {
                first -= 1;
            }
            return reject(first, local.term);
        }
        let end = prev.index + entries.len() as u64;
        for (idx, entry) in (prev.index + 1..).zip(entries) {
            assert_eq!(idx, entry.pos.index);
            if self.pos(idx) != Some(entry.pos) {
                assert!(idx > self.state.commit);
                self.state.log.truncate((idx - base - 1) as usize);
                self.state.log.push(entry);
                self.dirty = true;
            }
        }
        let commit = commit.min(end);
        if commit > self.state.commit {
            self.state.commit = commit;
            self.dirty = true;
            self.apply(out);
        }
        RpcResult::Append {
            matched: Some(end),
            conflict: Pos::default(),
            read,
        }
    }

    fn response(&mut self, peer: Id, token: u64, reply: Option<Reply>, out: &mut Vec<Effect>) {
        if !self.active().voter(peer) && !self.active().learners.contains(&peer) {
            return;
        }
        if let Some(reply) = &reply
            && reply.term > self.state.term
        {
            self.follow(reply.term, None, out);
            return;
        }
        if self.role == Role::Candidate {
            if matches!(reply, Some(Reply { term, result: RpcResult::Vote(true) }) if term == self.state.term)
            {
                self.votes.insert(peer);
                if self.active().quorum(|id| self.votes.contains(&id)) {
                    self.lead(out);
                }
            }
            return;
        }
        if self.role != Role::Leader {
            return;
        }
        let Some(progress) = self.peers.get_mut(&peer) else {
            return;
        };
        let Some(flight) = progress.flight.filter(|flight| flight.token == token) else {
            return;
        };
        progress.flight = None;
        let Some(reply) = reply.filter(|reply| reply.term == self.state.term) else {
            return;
        };
        match reply.result {
            RpcResult::Append {
                matched: Some(index),
                read,
                ..
            } => {
                self.ack(peer, index);
                if read != 0 {
                    for (_, round) in self.reads.range_mut(..=read) {
                        round.acks.insert(peer);
                    }
                }
            }
            RpcResult::Append {
                matched: None,
                conflict,
                ..
            } => {
                let next = if conflict.term == 0 {
                    conflict.index
                } else {
                    self.state
                        .log
                        .iter()
                        .rfind(|entry| entry.pos.term == conflict.term)
                        .map_or(conflict.index, |entry| entry.pos.index + 1)
                };
                let last = self.last().index;
                let progress = self.peers.get_mut(&peer).unwrap();
                progress.next = next.clamp(progress.matched + 1, last + 1);
            }
            RpcResult::Install(Some(index)) => self.ack(peer, index),
            RpcResult::Install(None) | RpcResult::Vote(_) => return,
        }
        let before = self.state.commit;
        self.drive(out);
        self.pump(self.state.commit != before, out);
        self.send(peer, flight.commit < self.state.commit, out);
    }

    fn ack(&mut self, peer: Id, index: Index) {
        let progress = self.peers.get_mut(&peer).unwrap();
        progress.matched = progress.matched.max(index);
        progress.next = progress.matched + 1;
    }

    fn change(&mut self, req: Req, id: Id, add: bool, out: &mut Vec<Effect>) {
        if !self.require_leader(req, out) {
            return;
        }
        if self.change.is_some() || self.config.new.is_some() || self.unapplied_config() {
            out.push(Effect::Done(req, Err(Rejection::Busy)));
            return;
        }
        let mut target = self.config.clone();
        if add {
            target.old.insert(id);
        } else {
            target.old.remove(&id);
        }
        target.learners.remove(&id);
        if id == 0 || target.old.is_empty() {
            out.push(Effect::Done(req, Err(Rejection::InvalidConfig)));
        } else if target == self.config {
            out.push(Effect::Done(req, Ok(self.applied.index)));
        } else {
            self.change = Some(Change { req, target });
            self.drive(out);
            self.pump(true, out);
        }
    }

    fn drive(&mut self, out: &mut Vec<Effect>) {
        while self.role == Role::Leader {
            self.sync_peers();
            let target = self.state.log.iter().rev().find(|entry| {
                entry.pos.index > self.state.commit
                    && entry.pos.term == self.state.term
                    && self
                        .active()
                        .quorum(|id| self.matched(id) >= entry.pos.index)
            });
            if let Some(entry) = target {
                self.state.commit = entry.pos.index;
                self.dirty = true;
                self.apply(out);
                self.sync_peers();
                if self.config.new.is_none() && !self.config.voter(self.id) {
                    self.pump(true, out);
                    self.follow(self.state.term, None, out);
                    break;
                }
            }
            if !self.configure() {
                break;
            }
        }
        self.complete_reads(out);
    }

    fn configure(&mut self) -> bool {
        if self.unapplied_config() {
            return false;
        }
        if self.config.new.is_some() {
            self.append(Kind::Stable(self.config.finish()));
            return true;
        }
        let Some(change) = &self.change else {
            return false;
        };
        if change.target.old == self.config.old {
            self.append(Kind::Stable(change.target.clone()));
            return true;
        }
        let additions: BTreeSet<_> = change
            .target
            .old
            .difference(&self.config.old)
            .copied()
            .collect();
        let mut cfg = self.config.clone();
        if !additions.is_subset(&cfg.learners) {
            cfg.learners.extend(additions);
            self.append(Kind::Stable(cfg));
            return true;
        }
        if additions
            .iter()
            .any(|&id| self.matched(id) < self.state.commit)
        {
            return false;
        }
        cfg.new = Some(change.target.old.clone());
        cfg.learners = change.target.learners.clone();
        self.append(Kind::Joint(cfg));
        true
    }

    fn apply(&mut self, out: &mut Vec<Effect>) {
        while self.applied.index < self.state.commit {
            let index = self.applied.index + 1;
            let entry = self.state.log[(index - self.state.base().index - 1) as usize].clone();
            self.applied = entry.pos;
            if let Some(cfg) = entry.kind.config() {
                self.config = cfg.clone();
            }
            let stable = matches!(entry.kind, Kind::Stable(_));
            out.push(Effect::Apply(entry, self.proposals.remove(&index)));
            if stable
                && self
                    .change
                    .as_ref()
                    .is_some_and(|change| change.target == self.config)
            {
                out.push(Effect::Done(self.change.take().unwrap().req, Ok(index)));
            }
        }
    }

    fn active(&self) -> &Config {
        // The latest configuration in the log votes and replicates. Stable is only
        // appended after joint commits, so it cannot bypass either joint majority.
        self.state
            .log
            .iter()
            .rev()
            .take_while(|e| e.pos.index > self.applied.index)
            .find_map(|e| e.kind.config())
            .unwrap_or(&self.config)
    }

    fn unapplied_config(&self) -> bool {
        self.state
            .log
            .iter()
            .rev()
            .take_while(|e| e.pos.index > self.applied.index)
            .any(|e| e.kind.config().is_some())
    }

    fn matched(&self, id: Id) -> Index {
        if id == self.id {
            self.last().index
        } else {
            self.peers.get(&id).map_or(0, |p| p.matched)
        }
    }

    fn sync_peers(&mut self) {
        let ids: BTreeSet<_> = self.active().peers().filter(|&id| id != self.id).collect();
        let next = self.last().index + 1;
        self.peers.retain(|id, _| ids.contains(id));
        for id in ids {
            self.peers.entry(id).or_insert(Progress {
                next,
                matched: 0,
                flight: None,
            });
        }
    }

    fn complete_reads(&mut self, out: &mut Vec<Effect>) {
        if self.role != Role::Leader || self.pos(self.state.commit).unwrap().term != self.state.term
        {
            return;
        }
        let cfg = self.active().clone();
        self.reads.retain(|_, read| {
            if cfg.quorum(|id| read.acks.contains(&id)) {
                out.push(Effect::Done(read.req, Ok(self.applied.index)));
                false
            } else {
                true
            }
        });
    }

    fn pump(&mut self, force: bool, out: &mut Vec<Effect>) {
        if self.role == Role::Leader {
            let ids: Vec<_> = self.peers.keys().copied().collect();
            for id in ids {
                self.send(id, force, out);
            }
        }
    }

    fn send(&mut self, peer: Id, force: bool, out: &mut Vec<Effect>) {
        if self.role != Role::Leader {
            return;
        }
        let Some(progress) = self.peers.get(&peer) else {
            return;
        };
        if progress.flight.is_some() {
            return;
        }
        let read = self
            .reads
            .iter()
            .rev()
            .find(|(_, read)| self.active().voter(peer) && !read.acks.contains(&peer))
            .map_or(0, |(&ctx, _)| ctx);
        let next = progress.next;
        if !force && next > self.last().index && read == 0 {
            return;
        }
        let term = self.state.term;
        let leader = self.id;
        let base = self.state.base().index;
        let rpc = if next <= base {
            Rpc::Install {
                term,
                leader,
                snap: self.state.snapshot.clone().unwrap(),
            }
        } else {
            let offset = (next - base - 1) as usize;
            let log = &self.state.log;
            Rpc::Append {
                term,
                leader,
                prev: self.pos(next - 1).unwrap(),
                entries: log[offset..log.len().min(offset + 128)].to_vec(),
                commit: self.state.commit,
                read,
            }
        };
        let token = self.next_seq();
        self.peers.get_mut(&peer).unwrap().flight = Some(Flight {
            token,
            commit: self.state.commit,
        });
        out.push(Effect::Send { peer, token, rpc });
    }

    fn append(&mut self, kind: Kind) -> Pos {
        let pos = Pos {
            index: self.last().index + 1,
            term: self.state.term,
        };
        self.state.log.push(Entry { pos, kind });
        self.dirty = true;
        pos
    }

    fn last(&self) -> Pos {
        self.state
            .log
            .last()
            .map_or_else(|| self.state.base(), |entry| entry.pos)
    }

    fn pos(&self, index: Index) -> Option<Pos> {
        let base = self.state.base();
        if index == base.index {
            Some(base)
        } else {
            let offset = index.checked_sub(base.index + 1)?;
            self.state.log.get(offset as usize).map(|entry| entry.pos)
        }
    }

    fn log_to(&mut self, snap: &Snapshot) {
        if self.pos(snap.pos.index) == Some(snap.pos) {
            let count = snap.pos.index - self.state.base().index;
            self.state.log.drain(..count as usize);
        } else {
            self.state.log.clear();
        }
    }

    fn reply(&self, result: RpcResult, out: &mut Vec<Effect>) {
        out.push(Effect::Reply(Reply {
            term: self.state.term,
            result,
        }));
    }

    fn require_leader(&self, req: Req, out: &mut Vec<Effect>) -> bool {
        if self.role == Role::Leader {
            return true;
        }
        out.push(Effect::Done(req, Err(Rejection::NotLeader(self.leader))));
        false
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }
}
