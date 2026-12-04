//! FileStorage: hard state, log and snapshot all survive a restart.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::ops::RangeInclusive;
use std::time::{Duration, Instant};

use libp2p_raft::config::RaftConfig;
use libp2p_raft::protocol::RaftMessage;
use libp2p_raft::raft::engine::{Action, RaftEngine};
use libp2p_raft::raft::types::{EntryType, HardState, LogEntry, Snapshot};
use libp2p_raft::storage::{FileSnapshotStorage, FileStorage, Storage};
use tempfile::TempDir;

fn entries(range: RangeInclusive<u64>, term: u64) -> Vec<LogEntry> {
    range
        .map(|index| LogEntry {
            index,
            term,
            entry_type: EntryType::Command(vec![index as u8; 3]),
        })
        .collect()
}

fn snap(index: u64, term: u64) -> Snapshot {
    Snapshot {
        last_included_index: index,
        last_included_term: term,
        conf: vec![1, 2, 3],
        state_blob: vec![0xAA, 0xBB, 0xCC],
    }
}

/// A store holding `entries(range, term)`, already closed again.
fn seed(dir: &TempDir, range: RangeInclusive<u64>, term: u64) {
    let mut store = FileStorage::new(dir.path()).unwrap();
    store.persist(None, &entries(range, term)).unwrap();
}

fn reopen(dir: &TempDir) -> FileStorage {
    FileStorage::new(dir.path()).unwrap()
}

#[test]
fn fresh_dir_is_empty() {
    let dir = TempDir::new().unwrap();
    let store = reopen(&dir);

    assert_eq!(store.hard_state(), HardState::default());
    assert_eq!(store.first_index(), 1);
    assert_eq!(store.last_index_term(), (0, 0));
    assert_eq!(store.snapshot(), None);
}

#[test]
fn hard_state_survives_restart() {
    let dir = TempDir::new().unwrap();
    let hs = HardState {
        current_term: 7,
        voted_for: Some(3),
    };
    reopen(&dir).persist(Some(hs.clone()), &[]).unwrap();

    assert_eq!(reopen(&dir).hard_state(), hs);
}

#[test]
fn log_entries_survive_restart() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=5, 2);

    let store = reopen(&dir);
    assert_eq!(store.last_index_term(), (5, 2));
    for expected in entries(1..=5, 2) {
        assert_eq!(store.entry(expected.index), Some(expected));
    }
}

#[test]
fn appends_after_restart_continue_the_log() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=3, 1);
    reopen(&dir).persist(None, &entries(4..=5, 1)).unwrap();

    let store = reopen(&dir);
    for expected in entries(1..=5, 1) {
        assert_eq!(store.entry(expected.index), Some(expected));
    }
}

#[test]
fn truncated_suffix_stays_gone_after_restart() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=5, 1);
    reopen(&dir).truncate_from(3);

    let store = reopen(&dir);
    assert_eq!(store.last_index_term(), (2, 1));
    assert_eq!(store.entry(3), None);
}

#[test]
fn overwriting_an_index_replaces_the_suffix_on_disk() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=5, 1);
    reopen(&dir).persist(None, &entries(3..=3, 2)).unwrap();

    let store = reopen(&dir);
    assert_eq!(store.last_index_term(), (3, 2));
    assert_eq!(store.entry(2).map(|e| e.term), Some(1));
    assert_eq!(store.entry(4), None);
}

#[test]
fn rejected_append_changes_nothing() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=2, 1);

    let mut store = reopen(&dir);
    assert!(store.persist(None, &entries(5..=5, 1)).is_err());
    assert_eq!(store.last_index_term(), (2, 1));
    drop(store);

    assert_eq!(reopen(&dir).last_index_term(), (2, 1));
}

#[test]
fn snapshot_compacts_the_log_and_survives_restart() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=7, 1);
    reopen(&dir).install_snapshot(snap(5, 1));

    let mut store = reopen(&dir);
    assert_eq!(store.snapshot(), Some(snap(5, 1)));
    assert_eq!(store.first_index(), 6);
    assert_eq!(store.entry(5), None);
    assert_eq!(store.last_index_term(), (7, 1));

    // The compacted log keeps accepting appends.
    store.persist(None, &entries(8..=8, 1)).unwrap();
    drop(store);
    assert_eq!(reopen(&dir).last_index_term(), (8, 1));
}

#[test]
fn snapshot_beyond_the_log_discards_it_durably() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=3, 1);
    reopen(&dir).install_snapshot(snap(10, 2));

    let store = reopen(&dir);
    assert_eq!(store.first_index(), 11);
    assert_eq!(store.last_index_term(), (10, 2));
    assert_eq!(store.entry(3), None);
}

#[test]
fn torn_tail_record_is_dropped_on_open() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=3, 1);
    // A crash mid-append: the length prefix promises 50 bytes, only 3 reached the disk.
    OpenOptions::new()
        .append(true)
        .open(dir.path().join("log.bin"))
        .unwrap()
        .write_all(&[0, 0, 0, 50, 1, 2, 3])
        .unwrap();

    let mut store = reopen(&dir);
    assert_eq!(store.last_index_term(), (3, 1));

    store.persist(None, &entries(4..=4, 1)).unwrap();
    drop(store);
    assert_eq!(reopen(&dir).last_index_term(), (4, 1));
}

#[test]
fn stale_prefix_left_by_a_crash_before_compaction_is_ignored() {
    let dir = TempDir::new().unwrap();
    seed(&dir, 1..=7, 1);
    // A crash after snapshot.bin was replaced but before the log was rewritten:
    // FileSnapshotStorage writes the same snapshot.bin and leaves log.bin alone.
    FileSnapshotStorage::new(dir.path())
        .unwrap()
        .install_snapshot(snap(5, 1));

    let store = reopen(&dir);
    assert_eq!(store.first_index(), 6);
    assert_eq!(store.entry(5), None);
    assert_eq!(store.entry(6).map(|e| e.index), Some(6));
    assert_eq!(store.last_index_term(), (7, 1));
}

#[test]
fn corrupt_hard_state_is_an_error() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("hard_state.bin"), b"x").unwrap();

    assert!(FileStorage::new(dir.path()).is_err());
}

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

fn vote_request(term: u64, candidate_id: u64, last_log_index: u64) -> RaftMessage {
    RaftMessage::RequestVote {
        term,
        candidate_id,
        last_log_index,
        last_log_term: if last_log_index == 0 { 0 } else { 1 },
    }
}

fn vote_granted(actions: &[Action]) -> Option<bool> {
    actions.iter().find_map(|a| match a {
        Action::Send {
            msg: RaftMessage::RequestVoteResp { vote_granted, .. },
            ..
        } => Some(*vote_granted),
        _ => None,
    })
}

#[test]
fn restarted_node_does_not_vote_twice_in_the_same_term() {
    let dir = TempDir::new().unwrap();
    let now = Instant::now();
    {
        let mut eng = RaftEngine::new(cfg(2), reopen(&dir));
        let actions = eng.handle_rpc(1, vote_request(7, 1, 0), now);
        assert_eq!(vote_granted(&actions), Some(true));
    }

    let mut eng = RaftEngine::new(cfg(2), reopen(&dir));
    assert_eq!(eng.current_term(), 7);
    let actions = eng.handle_rpc(3, vote_request(7, 3, 0), now);
    assert_eq!(vote_granted(&actions), Some(false));
}

#[test]
fn restarted_node_still_refuses_a_candidate_with_a_shorter_log() {
    let dir = TempDir::new().unwrap();
    let now = Instant::now();
    {
        let mut eng = RaftEngine::new(cfg(2), reopen(&dir));
        eng.handle_rpc(
            1,
            RaftMessage::AppendEntries {
                term: 1,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: entries(1..=3, 1),
                leader_commit: 3,
            },
            now,
        );
        assert_eq!(eng.last_index(), 3);
    }

    // Node 3 never received the three entries; a node that forgot them would elect it.
    let mut eng = RaftEngine::new(cfg(2), reopen(&dir));
    let actions = eng.handle_rpc(3, vote_request(2, 3, 0), now);
    assert_eq!(vote_granted(&actions), Some(false));
}
