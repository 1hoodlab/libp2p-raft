//! Liveness: leader timer, randomized election timeouts, single-voter clusters.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use libp2p_raft::config::RaftConfig;
use libp2p_raft::protocol::RaftMessage;
use libp2p_raft::raft::engine::{Action, RaftEngine};
use libp2p_raft::raft::types::Role;
use libp2p_raft::storage::MemoryStorage;

fn cfg(id: u64, voters: &[u64], jitter_ms: u64) -> RaftConfig {
    RaftConfig {
        node_id: id,
        voters: voters.to_vec(),
        election_timeout: Duration::from_millis(150),
        election_jitter: Duration::from_millis(jitter_ms),
        heartbeat_interval: Duration::from_millis(50),
        rpc_timeout: Duration::from_millis(100),
        rpc_max_retries: 0,
        snapshot_threshold: 10_000,
        seed_peers: vec![],
    }
}

#[test]
fn leader_next_deadline_stays_in_the_future() {
    let mut eng = RaftEngine::new(cfg(1, &[1, 2, 3], 0), MemoryStorage::new());
    let mut now = Instant::now() + Duration::from_millis(200);
    eng.tick(now);
    eng.handle_rpc(
        2,
        RaftMessage::RequestVoteResp {
            term: 1,
            vote_granted: true,
        },
        now,
    );
    assert_eq!(eng.role(), Role::Leader);

    // One second as leader, well past the 150ms election timeout.
    for step in 1..=100 {
        now += Duration::from_millis(10);
        let out = eng.tick(now);
        assert!(
            out.next_deadline > now,
            "after {}ms as leader the engine asks to be woken in the past",
            step * 10
        );
    }
}

#[test]
fn election_timeout_is_randomized_within_jitter() {
    // 150ms base + up to 100ms jitter. Nobody answers, so the node keeps re-electing.
    let mut eng = RaftEngine::new(cfg(1, &[1, 2, 3], 100), MemoryStorage::new());
    let start = Instant::now();
    let mut now = start;
    let mut last_term = 0;
    let mut last_change = start;
    let mut intervals = BTreeSet::new();
    for _ in 0..10_000 {
        now += Duration::from_millis(1);
        eng.tick(now);
        if eng.current_term() != last_term {
            if last_term != 0 {
                intervals.insert((now - last_change).as_millis());
            }
            last_term = eng.current_term();
            last_change = now;
        }
    }

    assert!(
        intervals.len() > 1,
        "every election fired after the same interval: {intervals:?}"
    );
    assert!(
        intervals.iter().all(|ms| (150..=250).contains(ms)),
        "interval outside [timeout, timeout + jitter]: {intervals:?}"
    );
}

/// Forward a node's outgoing messages as `(from, to, msg)`.
fn route(from: u64, ids: &[u64], actions: Vec<Action>, out: &mut Vec<(u64, u64, RaftMessage)>) {
    for action in actions {
        match action {
            Action::Send { to, msg } => out.push((from, to, msg)),
            Action::Broadcast { msg } => {
                for &to in ids.iter().filter(|&&id| id != from) {
                    out.push((from, to, msg.clone()));
                }
            }
            _ => {}
        }
    }
}

#[test]
fn nodes_with_identical_timeouts_still_elect_a_leader() {
    let ids = [1u64, 2, 3];
    let mut nodes: Vec<RaftEngine<MemoryStorage>> = ids
        .iter()
        .map(|&id| RaftEngine::new(cfg(id, &ids, 150), MemoryStorage::new()))
        .collect();
    let start = Instant::now();

    // Messages take one millisecond to arrive, so simultaneous candidates split the vote.
    let mut in_flight: Vec<(u64, u64, RaftMessage)> = Vec::new();
    for ms in 1..=5_000u64 {
        let now = start + Duration::from_millis(ms);
        let mut sent = Vec::new();
        for (from, to, msg) in in_flight.drain(..) {
            let actions = nodes[(to - 1) as usize].handle_rpc(from, msg, now);
            route(to, &ids, actions, &mut sent);
        }
        for (i, node) in nodes.iter_mut().enumerate() {
            let actions = node.tick(now).actions;
            route(ids[i], &ids, actions, &mut sent);
        }
        in_flight = sent;
    }

    let roles: Vec<(Role, u64)> = nodes.iter().map(|n| (n.role(), n.current_term())).collect();
    let leaders = roles.iter().filter(|(r, _)| *r == Role::Leader).count();
    assert_eq!(leaders, 1, "after 5s: {roles:?}");
    assert!(
        roles.iter().all(|(_, term)| *term == roles[0].1),
        "nodes disagree on the term: {roles:?}"
    );
}

#[test]
fn single_voter_elects_itself_on_timeout() {
    let mut eng = RaftEngine::new(cfg(1, &[1], 0), MemoryStorage::new());
    let out = eng.tick(Instant::now() + Duration::from_millis(200));

    assert_eq!(eng.role(), Role::Leader);
    assert!(out
        .actions
        .iter()
        .any(|a| matches!(a, Action::BecomeLeader { term: 1 })));
}

#[test]
fn single_voter_commits_its_own_proposal() {
    let mut eng = RaftEngine::new(cfg(1, &[1], 0), MemoryStorage::new());
    eng.tick(Instant::now() + Duration::from_millis(200));

    let (index, actions) = eng
        .propose(b"x".to_vec())
        .expect("sole voter is the leader");

    assert_eq!(index, 1);
    assert_eq!(eng.commit_index(), 1);
    assert!(actions.iter().any(
        |a| matches!(a, Action::Apply { entries } if entries.len() == 1 && entries[0].index == 1)
    ));
}
