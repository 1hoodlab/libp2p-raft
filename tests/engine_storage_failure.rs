//! A node must never acknowledge what its storage failed to make durable.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use libp2p_raft::config::RaftConfig;
use libp2p_raft::error::StorageError;
use libp2p_raft::protocol::RaftMessage;
use libp2p_raft::raft::engine::{Action, RaftEngine};
use libp2p_raft::raft::types::{EntryType, HardState, LogEntry, Role, Snapshot};
use libp2p_raft::storage::{MemoryStorage, Storage};

/// `MemoryStorage` whose writes fail while `broken` is set — a stand-in for a failing disk.
struct FlakyStorage {
    inner: MemoryStorage,
    broken: Rc<Cell<bool>>,
}

impl Storage for FlakyStorage {
    fn hard_state(&self) -> HardState {
        self.inner.hard_state()
    }

    fn first_index(&self) -> u64 {
        self.inner.first_index()
    }

    fn entry(&self, index: u64) -> Option<LogEntry> {
        self.inner.entry(index)
    }

    fn last_index_term(&self) -> (u64, u64) {
        self.inner.last_index_term()
    }

    fn truncate_from(&mut self, index: u64) {
        if !self.broken.get() {
            self.inner.truncate_from(index);
        }
    }

    fn snapshot(&self) -> Option<Snapshot> {
        self.inner.snapshot()
    }

    fn install_snapshot(&mut self, snap: Snapshot) {
        if !self.broken.get() {
            self.inner.install_snapshot(snap);
        }
    }

    fn persist(
        &mut self,
        hard_state: Option<HardState>,
        entries: &[LogEntry],
    ) -> Result<(), StorageError> {
        if self.broken.get() {
            return Err(StorageError::Msg("disk failure".into()));
        }
        self.inner.persist(hard_state, entries)
    }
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

/// Engine for node 1 plus the switch that breaks its storage.
fn engine() -> (RaftEngine<FlakyStorage>, Rc<Cell<bool>>) {
    let broken = Rc::new(Cell::new(false));
    let storage = FlakyStorage {
        inner: MemoryStorage::new(),
        broken: broken.clone(),
    };
    (RaftEngine::new(cfg(1), storage), broken)
}

fn entry(index: u64) -> LogEntry {
    LogEntry {
        index,
        term: 1,
        entry_type: EntryType::Command(vec![index as u8]),
    }
}

fn append(entries: Vec<LogEntry>, leader_commit: u64) -> RaftMessage {
    RaftMessage::AppendEntries {
        term: 1,
        leader_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries,
        leader_commit,
    }
}

#[test]
fn vote_is_not_granted_when_it_cannot_be_persisted() {
    let (mut eng, broken) = engine();
    broken.set(true);

    let actions = eng.handle_rpc(
        2,
        RaftMessage::RequestVote {
            term: 1,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        Instant::now(),
    );

    assert!(actions.iter().any(|a| matches!(
        a,
        Action::Send {
            to: 2,
            msg: RaftMessage::RequestVoteResp {
                vote_granted: false,
                ..
            },
        }
    )));
}

#[test]
fn append_is_not_acknowledged_when_entries_cannot_be_persisted() {
    let (mut eng, broken) = engine();
    broken.set(true);

    let actions = eng.handle_rpc(2, append(vec![entry(1)], 1), Instant::now());

    assert!(actions.iter().any(|a| matches!(
        a,
        Action::Send {
            to: 2,
            msg: RaftMessage::AppendEntriesResp { success: false, .. },
        }
    )));
    assert_eq!(eng.commit_index(), 0);
}

#[test]
fn propose_fails_when_the_entry_cannot_be_persisted() {
    let (mut eng, broken) = engine();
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
    broken.set(true);

    assert!(eng.propose(b"x".to_vec()).is_err());
    assert_eq!(eng.last_index(), 0);
}

#[test]
fn node_does_not_campaign_when_its_vote_cannot_be_persisted() {
    let (mut eng, broken) = engine();
    broken.set(true);

    let out = eng.tick(Instant::now() + Duration::from_millis(200));

    assert_eq!(eng.role(), Role::Follower);
    assert!(out.actions.is_empty(), "sent {:?}", out.actions);
}

#[test]
fn failed_snapshot_install_is_not_reported_as_installed() {
    let (mut eng, broken) = engine();
    broken.set(true);

    let actions = eng.handle_rpc(
        2,
        RaftMessage::InstallSnapshot {
            term: 1,
            leader_id: 2,
            last_included_index: 5,
            last_included_term: 1,
            offset: 0,
            data: vec![0xAA; 8],
            done: true,
        },
        Instant::now(),
    );

    assert!(!actions
        .iter()
        .any(|a| matches!(a, Action::SnapshotInstallComplete { .. })));
    assert_eq!(eng.commit_index(), 0);
    assert_eq!(eng.last_applied(), 0);
}

#[test]
fn compact_fails_when_the_snapshot_cannot_be_stored() {
    let (mut eng, broken) = engine();
    eng.handle_rpc(
        2,
        append(vec![entry(1), entry(2), entry(3)], 3),
        Instant::now(),
    );
    assert_eq!(eng.last_applied(), 3);
    broken.set(true);

    assert!(eng.compact(3, vec![0xAA; 8]).is_err());
    assert_eq!(eng.first_index(), 1);
}
