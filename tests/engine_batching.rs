//! AppendEntries must stay well under the wire frame limit however far a follower lags.

use std::time::{Duration, Instant};

use libp2p_raft::config::RaftConfig;
use libp2p_raft::error::RaftError;
use libp2p_raft::protocol::codec::{encode_envelope, MAX_FRAME_BYTES};
use libp2p_raft::protocol::{RaftMessage, WireEnvelope};
use libp2p_raft::raft::engine::{Action, RaftEngine, RpcKind, MAX_PROPOSAL_BYTES};
use libp2p_raft::raft::types::{EntryType, LogEntry, Role};
use libp2p_raft::storage::MemoryStorage;

const MIB: usize = 1024 * 1024;

fn cfg(id: u64) -> RaftConfig {
    RaftConfig {
        node_id: id,
        voters: vec![1, 2, 3],
        election_timeout: Duration::from_millis(150),
        election_jitter: Duration::ZERO,
        heartbeat_interval: Duration::from_millis(50),
        rpc_timeout: Duration::from_millis(100),
        rpc_max_retries: 0,
        snapshot_threshold: 0,
        seed_peers: vec![],
    }
}

/// Leader of term 1 at the returned instant.
fn leader() -> (RaftEngine<MemoryStorage>, Instant) {
    let mut eng = RaftEngine::new(cfg(1), MemoryStorage::new());
    let t = Instant::now() + Duration::from_millis(200);
    eng.tick(t);
    eng.handle_rpc(
        2,
        RaftMessage::RequestVoteResp {
            term: 1,
            vote_granted: true,
        },
        t,
    );
    assert_eq!(eng.role(), Role::Leader);
    (eng, t)
}

/// `(prev_log_index, entries)` of the AppendEntries addressed to `peer`.
fn append_entries_to(actions: &[Action], peer: u64) -> Option<(u64, &[LogEntry])> {
    actions.iter().find_map(|a| match a {
        Action::Send {
            to,
            msg:
                RaftMessage::AppendEntries {
                    prev_log_index,
                    entries,
                    ..
                },
        } if *to == peer => Some((*prev_log_index, entries.as_slice())),
        _ => None,
    })
}

fn payload_bytes(entries: &[LogEntry]) -> usize {
    entries
        .iter()
        .map(|e| match &e.entry_type {
            EntryType::Command(data) => data.len(),
        })
        .sum()
}

/// Peer 2's first AppendEntries is lost, so the next heartbeat has the whole log to send.
fn heartbeat_after_lost_append(eng: &mut RaftEngine<MemoryStorage>, t: Instant) -> Vec<Action> {
    eng.handle_rpc_failure(2, RpcKind::AppendEntries);
    eng.tick(t + Duration::from_millis(60)).actions
}

#[test]
fn lagging_follower_catches_up_in_batches_within_the_byte_budget() {
    let (mut eng, t) = leader();
    for _ in 0..6 {
        eng.propose(vec![7u8; 400 * 1024]).unwrap(); // 2.4 MiB of log in total
    }

    let mut actions = heartbeat_after_lost_append(&mut eng, t);
    let mut received: Vec<u64> = Vec::new();
    while received.len() < 6 {
        let (prev, entries) = append_entries_to(&actions, 2).expect("more entries for peer 2");
        assert_eq!(prev, received.len() as u64);
        assert!(!entries.is_empty());
        assert!(
            payload_bytes(entries) <= MIB,
            "one AppendEntries carries {} bytes",
            payload_bytes(entries)
        );
        received.extend(entries.iter().map(|e| e.index));
        actions = eng.handle_rpc(
            2,
            RaftMessage::AppendEntriesResp {
                term: 1,
                success: true,
                match_index: received.len() as u64,
            },
            t + Duration::from_millis(61),
        );
    }

    assert_eq!(received, vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(eng.commit_index(), 6);
}

#[test]
fn entry_larger_than_the_budget_is_sent_alone() {
    let (mut eng, t) = leader();
    eng.propose(vec![1u8; MIB + MIB / 2]).unwrap();
    eng.propose(b"small".to_vec()).unwrap();

    let actions = heartbeat_after_lost_append(&mut eng, t);
    let (prev, entries) = append_entries_to(&actions, 2).expect("AppendEntries for peer 2");

    assert_eq!(prev, 0);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].index, 1);
}

#[test]
fn propose_rejects_a_command_too_large_for_a_wire_frame() {
    let (mut eng, _) = leader();

    let result = eng.propose(vec![0u8; MAX_PROPOSAL_BYTES + 1]);

    assert!(matches!(result, Err(RaftError::ProposalTooLarge { .. })));
    assert_eq!(eng.last_index(), 0);
}

#[test]
fn largest_accepted_command_fits_in_a_wire_frame() {
    let (mut eng, _) = leader();

    let (_, actions) = eng.propose(vec![0u8; MAX_PROPOSAL_BYTES]).unwrap();
    let frame = actions
        .into_iter()
        .find_map(|a| match a {
            Action::Send { to: 2, msg } => Some(
                encode_envelope(&WireEnvelope {
                    correlation_id: u64::MAX,
                    msg,
                })
                .unwrap(),
            ),
            _ => None,
        })
        .expect("AppendEntries for peer 2");

    // The handler refuses a payload above MAX_FRAME_BYTES; the frame adds a 4-byte length.
    assert!(frame.len() <= MAX_FRAME_BYTES as usize + 4);
}
