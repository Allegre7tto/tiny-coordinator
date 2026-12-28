use raft::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

enum Packet {
    Request(Id, Id, u64, Rpc),
    Response(Id, Id, u64, Option<Reply>),
}

struct Node {
    raft: Raft,
    disk: State,
    data: Vec<u8>,
    pos: Pos,
    done: BTreeMap<Req, Result<Index, Rejection>>,
}

struct Cluster {
    nodes: BTreeMap<Id, Node>,
    net: VecDeque<Packet>,
    isolated: BTreeSet<Id>,
    time: u64,
}

impl Cluster {
    fn new(ids: &[Id], voters: &[Id]) -> Self {
        let nodes = ids
            .iter()
            .map(|&id| {
                let disk = State::new(Config::stable(voters.iter().copied().collect()));
                let raft = Raft::new(id, 250, 50, disk.clone());
                (
                    id,
                    Node {
                        raft,
                        disk,
                        data: Vec::new(),
                        pos: Pos::default(),
                        done: BTreeMap::new(),
                    },
                )
            })
            .collect();
        Self {
            nodes,
            net: VecDeque::new(),
            isolated: BTreeSet::new(),
            time: 0,
        }
    }

    fn event(&mut self, id: Id, event: Event) {
        self.apply(id, event, None);
        self.drain();
    }

    fn apply(&mut self, id: Id, event: Event, call: Option<(Id, u64)>) {
        let node = self.nodes.get_mut(&id).unwrap();
        let effects = node.raft.handle(event);
        self.effects(id, effects, call);
    }

    fn effects(&mut self, id: Id, effects: Vec<Effect>, call: Option<(Id, u64)>) {
        for effect in effects {
            let node = self.nodes.get_mut(&id).unwrap();
            match effect {
                Effect::Persist => node.disk = node.raft.state().clone(),
                Effect::Apply(entry, req) => {
                    assert_eq!(entry.pos.index, node.pos.index + 1);
                    node.pos = entry.pos;
                    if let Kind::Command(data) = entry.kind {
                        node.data.extend_from_slice(&data);
                    }
                    if let Some(req) = req {
                        node.done.insert(req, Ok(entry.pos.index));
                    }
                }
                Effect::Send { peer, token, rpc } => {
                    self.net.push_back(Packet::Request(id, peer, token, rpc))
                }
                Effect::Reply(reply) => {
                    let (peer, token) = call.unwrap();
                    self.net
                        .push_back(Packet::Response(id, peer, token, Some(reply)));
                }
                Effect::Restore(snap) => {
                    assert!(snap.pos.index > node.pos.index);
                    node.data = snap.data.to_vec();
                    node.pos = snap.pos;
                    self.apply(id, Event::Installed { snap, ok: true }, call);
                }
                Effect::Done(req, result) => {
                    assert!(node.done.insert(req, result).is_none());
                }
            }
        }
    }

    fn drain(&mut self) {
        for _ in 0..1_000 {
            let Some(packet) = self.net.pop_front() else {
                return;
            };
            match packet {
                Packet::Request(from, to, token, rpc) => {
                    if self.isolated.contains(&from) || self.isolated.contains(&to) {
                        self.apply(
                            from,
                            Event::Response {
                                peer: to,
                                token,
                                reply: None,
                            },
                            None,
                        );
                    } else {
                        self.apply(to, Event::Receive(rpc), Some((from, token)));
                    }
                }
                Packet::Response(from, to, token, reply) => {
                    let reply = if self.isolated.contains(&from) || self.isolated.contains(&to) {
                        None
                    } else {
                        reply
                    };
                    self.apply(
                        to,
                        Event::Response {
                            peer: from,
                            token,
                            reply,
                        },
                        None,
                    );
                }
            }
        }
        panic!("network failed to settle");
    }

    fn advance(&mut self, duration: u64) {
        for _ in 0..duration / 10 {
            self.time += 10;
            for id in self.nodes.keys().copied().collect::<Vec<_>>() {
                self.apply(id, Event::Tick(self.time), None);
            }
            self.drain();
            let mut terms = BTreeSet::new();
            for node in self.nodes.values() {
                let status = node.raft.status();
                if status.role == Role::Leader {
                    assert!(
                        terms.insert(status.term),
                        "more than one leader in term {}",
                        status.term
                    );
                }
            }
        }
    }

    fn leader(&self) -> Id {
        self.nodes
            .iter()
            .find_map(|(&id, node)| {
                (node.raft.status().role == Role::Leader && !self.isolated.contains(&id))
                    .then_some(id)
            })
            .expect("no connected leader")
    }

    fn write(&mut self, id: Id, req: Req, byte: u8) {
        self.event(id, Event::Propose(req, [byte].as_slice().into()));
    }

    fn snapshot(&mut self, id: Id) {
        let node = &self.nodes[&id];
        self.event(
            id,
            Event::Snapshot {
                pos: node.pos,
                data: node.data.clone().into(),
            },
        );
    }

    fn restart(&mut self, id: Id) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.raft = Raft::new(id, 250, 50, node.disk.clone());
        node.pos = node.disk.base();
        node.data = node
            .disk
            .snapshot
            .as_ref()
            .map_or_else(Vec::new, |snap| snap.data.to_vec());
        let effects = node.raft.bootstrap();
        self.effects(id, effects, None);
    }
}

#[test]
fn partition_replaces_the_uncommitted_suffix_and_blocks_reads_on_the_old_leader() {
    let mut cluster = Cluster::new(&[1, 2, 3], &[1, 2, 3]);
    cluster.advance(500);
    let first = cluster.leader();
    cluster.write(first, 1, 1);
    cluster.isolated.insert(first);
    cluster.write(first, 2, 2);
    cluster.event(first, Event::Read(3));
    assert!(!cluster.nodes[&first].done.contains_key(&3));
    cluster.advance(750);
    let second = cluster.leader();
    assert_ne!(first, second);
    cluster.write(second, 4, 4);
    cluster.isolated.clear();
    cluster.advance(500);
    for node in cluster.nodes.values() {
        assert_eq!(node.data, [1, 4]);
    }
    assert!(matches!(
        cluster.nodes[&first].done[&3],
        Err(Rejection::NotLeader(_))
    ));
}

#[test]
fn snapshot_catches_up_a_new_learner_and_stable_config_survives_restart() {
    let mut cluster = Cluster::new(&[1, 2], &[1]);
    cluster.advance(500);
    let leader = cluster.leader();
    cluster.write(leader, 1, 1);
    cluster.snapshot(leader);
    cluster.write(leader, 2, 2);
    cluster.event(
        leader,
        Event::Change {
            req: 3,
            id: 2,
            add: true,
        },
    );
    cluster.advance(500);
    assert!(cluster.nodes[&leader].done[&3].is_ok());
    assert!(cluster.nodes[&2].disk.snapshot.is_some());
    assert_eq!(cluster.nodes[&2].data, [1, 2]);
    cluster.snapshot(2);
    cluster.restart(2);
    assert_eq!(
        cluster.nodes[&2].raft.status().config,
        Config::stable(BTreeSet::from([1, 2]))
    );
    assert_eq!(cluster.nodes[&2].data, [1, 2]);
    cluster.event(
        leader,
        Event::Change {
            req: 4,
            id: 2,
            add: false,
        },
    );
    cluster.advance(2_000);
    assert!(cluster.nodes[&leader].done[&4].is_ok());
    assert_eq!(cluster.leader(), leader);
    cluster.write(leader, 5, 5);
    assert_eq!(cluster.nodes[&leader].data, [1, 2, 5]);
}
