use raft::*;
use std::sync::Arc;

fn core(id: Id, voters: &[Id]) -> Raft {
    Raft::new(
        id,
        250,
        50,
        State::new(Config::stable(voters.iter().copied().collect())),
    )
}

#[test]
fn follower_applies_commands_without_local_proposals_and_only_commits_matched_prefix() {
    let mut raft = core(2, &[1, 2, 3]);
    let entry = |index, term, value| Entry {
        pos: Pos { index, term },
        kind: Kind::Command([value].as_slice().into()),
    };
    let append = |term, prev, entries, commit| {
        Event::Receive(Rpc::Append {
            term,
            leader: 1,
            prev,
            entries,
            commit,
            read: 0,
        })
    };
    raft.handle(append(
        1,
        Pos::default(),
        vec![entry(1, 1, 1), entry(2, 1, 2)],
        0,
    ));
    let out = raft.handle(append(2, Pos { index: 1, term: 1 }, Vec::new(), 2));
    assert!(matches!(&out[0], Effect::Persist));
    assert!(matches!(&out[1], Effect::Apply(entry, None) if entry.pos.index == 1));
    assert_eq!(raft.status().commit, 1);
    let out = raft.handle(append(
        2,
        Pos { index: 1, term: 1 },
        vec![entry(2, 2, 3)],
        2,
    ));
    assert!(
        matches!(&out[1], Effect::Apply(Entry { kind: Kind::Command(data), .. }, None) if **data == [3])
    );
}

#[test]
fn read_waits_for_current_term_commit_and_quorum() {
    let mut raft = core(1, &[1, 2, 3]);
    raft.handle(Event::Tick(400));
    let elected = raft.handle(Event::Response {
        peer: 2,
        token: 0,
        reply: Some(Reply {
            term: 1,
            result: RpcResult::Vote(true),
        }),
    });
    let initial = elected
        .iter()
        .find_map(|effect| match effect {
            Effect::Send {
                peer: 2,
                token,
                rpc: Rpc::Append { .. },
            } => Some(*token),
            _ => None,
        })
        .unwrap();
    assert!(
        !raft
            .handle(Event::Read(10))
            .iter()
            .any(|effect| matches!(effect, Effect::Done(..)))
    );
    let out = raft.handle(Event::Response {
        peer: 2,
        token: initial,
        reply: Some(Reply {
            term: 1,
            result: RpcResult::Append {
                matched: Some(1),
                conflict: Pos::default(),
                read: 0,
            },
        }),
    });
    assert!(!out.iter().any(|effect| matches!(effect, Effect::Done(..))));
    let (token, read) = out
        .iter()
        .find_map(|effect| match effect {
            Effect::Send {
                peer: 2,
                token,
                rpc: Rpc::Append { read, .. },
            } => Some((*token, *read)),
            _ => None,
        })
        .unwrap();
    assert_ne!(read, 0);
    let out = raft.handle(Event::Response {
        peer: 2,
        token,
        reply: Some(Reply {
            term: 1,
            result: RpcResult::Append {
                matched: Some(1),
                conflict: Pos::default(),
                read,
            },
        }),
    });
    assert!(
        out.iter()
            .any(|effect| matches!(effect, Effect::Done(10, Ok(1))))
    );
}

#[test]
fn snapshot_uses_applied_configuration_with_uncommitted_joint_entry() {
    let mut raft = core(1, &[1]);
    raft.handle(Event::Tick(400));
    let stage = raft.handle(Event::Change {
        req: 9,
        id: 2,
        add: true,
    });
    let (token, index) = stage
        .iter()
        .find_map(|effect| match effect {
            Effect::Send {
                peer: 2,
                token,
                rpc: Rpc::Append { prev, entries, .. },
            } => Some((*token, prev.index + entries.len() as u64)),
            _ => None,
        })
        .unwrap();
    let out = raft.handle(Event::Response {
        peer: 2,
        token,
        reply: Some(Reply {
            term: 1,
            result: RpcResult::Append {
                matched: Some(index),
                conflict: Pos::default(),
                read: 0,
            },
        }),
    });
    assert!(
        !out.iter()
            .any(|effect| matches!(effect, Effect::Done(9, _)))
    );
    assert!(matches!(
        raft.state().log.last().unwrap().kind,
        Kind::Joint(_)
    ));
    let pos = raft.status().applied;
    assert_eq!(pos.index, index);
    raft.handle(Event::Snapshot {
        pos,
        data: Arc::from([]),
    });
    let snap = raft.state().snapshot.as_ref().unwrap();
    assert_eq!(snap.pos, pos);
    assert!(snap.config.new.is_none());
    assert!(snap.config.learners.contains(&2));
    assert_eq!(raft.state().log.len(), 1);
}

#[test]
fn removed_voter_cannot_disrupt_the_current_configuration() {
    let mut raft = core(1, &[1]);
    raft.handle(Event::Tick(400));
    raft.handle(Event::Receive(Rpc::Vote {
        term: 7,
        candidate: 2,
        last: Pos::default(),
    }));
    assert_eq!(raft.status().term, 1);
    assert_eq!(raft.status().role, Role::Leader);
}

#[test]
fn joint_election_requires_a_majority_in_each_configuration() {
    let mut state = State::new(Config::stable([1, 2, 3, 4].into()));
    state.term = 1;
    let joint = Config {
        old: [1, 2, 3, 4].into(),
        new: Some([1, 2, 3].into()),
        learners: Default::default(),
    };
    state.log.push(Entry {
        pos: Pos { term: 1, index: 1 },
        kind: Kind::Joint(joint),
    });
    let mut raft = Raft::new(1, 250, 50, state);
    raft.handle(Event::Tick(400));
    let vote = |peer| Event::Response {
        peer,
        token: 0,
        reply: Some(Reply {
            term: 2,
            result: RpcResult::Vote(true),
        }),
    };
    raft.handle(vote(2));
    assert_eq!(raft.status().role, Role::Candidate);
    raft.handle(vote(3));
    assert_eq!(raft.status().role, Role::Leader);
}
