use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;

use crate::error::StorageError;
use crate::raft::types::{HardState, Index, LogEntry, Snapshot, Term};
use crate::storage::{MemoryStorage, Storage};

const HARD_STATE_FILE: &str = "hard_state.bin";
const LOG_FILE: &str = "log.bin";
const SNAPSHOT_FILE: &str = "snapshot.bin";

/// Storage that survives a restart: hard state, log and snapshot all live on disk.
///
/// Files in the data directory:
/// - `hard_state.bin` — term and vote, replaced atomically (tmp file + fsync + rename);
/// - `log.bin` — append-only records, each a `u32` big-endian length followed by a
///   bincode `LogEntry`, fsynced before `persist` returns;
/// - `snapshot.bin` — the same file [`FileSnapshotStorage`](super::FileSnapshotStorage)
///   writes.
///
/// Reads are served from an in-memory mirror that only ever holds what is already on
/// disk. Once an I/O error leaves the two possibly out of step, every further write is
/// refused, so the node stops acknowledging instead of promising what it may have lost.
#[derive(Debug)]
pub struct FileStorage {
    mem: MemoryStorage,
    dir: PathBuf,
    log: File,
    /// Byte offset in `log.bin` of each entry held in `mem`, in log order.
    offsets: Vec<u64>,
    /// Length of `log.bin`; the next record goes here.
    log_len: u64,
    /// Set once disk and memory may disagree.
    failed: Option<String>,
}

impl FileStorage {
    /// Open (or create) `dir` and recover whatever a previous run left there.
    /// A file that exists but does not decode is an error, never a silent reset.
    pub fn new(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| io_error("create data dir", e))?;

        let snapshot: Option<Snapshot> = read_file(&dir, SNAPSHOT_FILE)?;
        let hard_state: Option<HardState> = read_file(&dir, HARD_STATE_FILE)?;

        let bytes = match fs::read(dir.join(LOG_FILE)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(io_error("read log", e)),
        };
        let (mut entries, mut offsets, mut log_len) = decode_log(&bytes)?;

        let covered = covered_by_snapshot(&entries, snapshot.as_ref())?;
        if covered > 0 {
            // A crash between writing the snapshot and compacting the log.
            entries.drain(..covered);
            (offsets, log_len) = rewrite_log(&dir, &entries)?;
        }
        let log = open_log(&dir).map_err(|e| io_error("open log", e))?;
        if log_len < bytes.len() as u64 && covered == 0 {
            // A crash mid-append left an incomplete record at the end.
            log.set_len(log_len)
                .and_then(|()| log.sync_data())
                .map_err(|e| io_error("drop torn log tail", e))?;
        }

        let mut mem = MemoryStorage::new();
        if let Some(snapshot) = snapshot {
            mem.install_snapshot(snapshot);
        }
        mem.persist(hard_state, &entries)?;

        Ok(Self {
            mem,
            dir,
            log,
            offsets,
            log_len,
            failed: None,
        })
    }

    /// Cut `log.bin` at `start`, write `bytes` there and fsync.
    fn write_log(&mut self, start: u64, bytes: &[u8]) -> io::Result<()> {
        if start < self.log_len {
            self.log.set_len(start)?;
        }
        self.log.seek(SeekFrom::Start(start))?;
        self.log.write_all(bytes)?;
        self.log.sync_data()
    }

    /// Record a failure that may have left disk and memory out of step.
    fn fail(&mut self, error: StorageError) -> StorageError {
        tracing::error!(
            "storage in {} refuses further writes: {error}",
            self.dir.display()
        );
        self.failed = Some(error.to_string());
        error
    }
}

impl Storage for FileStorage {
    fn hard_state(&self) -> HardState {
        self.mem.hard_state()
    }

    fn first_index(&self) -> Index {
        self.mem.first_index()
    }

    fn entry(&self, index: Index) -> Option<LogEntry> {
        self.mem.entry(index)
    }

    fn last_index_term(&self) -> (Index, Term) {
        self.mem.last_index_term()
    }

    fn truncate_from(&mut self, index: Index) {
        if self.failed.is_some() {
            return;
        }
        let keep = index.saturating_sub(self.mem.first_index()) as usize;
        let Some(&start) = self.offsets.get(keep) else {
            return; // nothing stored at or after `index`
        };
        if let Err(e) = self.write_log(start, &[]) {
            self.fail(io_error("truncate log", e));
            return;
        }
        self.mem.truncate_from(index);
        self.offsets.truncate(keep);
        self.log_len = start;
    }

    fn snapshot(&self) -> Option<Snapshot> {
        self.mem.snapshot()
    }

    fn install_snapshot(&mut self, snap: Snapshot) {
        if self.failed.is_some() || snap.last_included_index < self.mem.first_index() {
            return; // unusable, or stale
        }

        // Snapshot first: once it is durable the log prefix it covers is disposable,
        // and a crash before the log is rewritten is repaired on the next open.
        let written = bincode::serialize(&snap)
            .map_err(|e| StorageError::Msg(e.to_string()))
            .and_then(|bytes| {
                write_atomic(&self.dir, SNAPSHOT_FILE, &bytes)
                    .map_err(|e| io_error("write snapshot", e))
            });
        if let Err(e) = written {
            // The replace is atomic, so the previous snapshot and the log are intact.
            tracing::error!("failed to persist snapshot: {e}");
            return;
        }

        self.mem.install_snapshot(snap);
        let (last, _) = self.mem.last_index_term();
        let retained: Vec<LogEntry> = (self.mem.first_index()..=last)
            .filter_map(|index| self.mem.entry(index))
            .collect();
        let rewritten = rewrite_log(&self.dir, &retained).and_then(|(offsets, log_len)| {
            let log = open_log(&self.dir).map_err(|e| io_error("reopen log", e))?;
            Ok((log, offsets, log_len))
        });
        match rewritten {
            Ok((log, offsets, log_len)) => {
                self.log = log;
                self.offsets = offsets;
                self.log_len = log_len;
            }
            Err(e) => {
                self.fail(e);
            }
        }
    }

    fn persist(
        &mut self,
        hard_state: Option<HardState>,
        entries: &[LogEntry],
    ) -> Result<(), StorageError> {
        if let Some(reason) = &self.failed {
            return Err(StorageError::Msg(format!(
                "storage failed earlier: {reason}"
            )));
        }

        // Check the append against the log before anything reaches the disk.
        let first = self.mem.first_index();
        let (last, _) = self.mem.last_index_term();
        if let Some(head) = entries.first() {
            if head.index < first || head.index > last + 1 {
                return Err(StorageError::Msg(format!(
                    "append at index {} does not continue log {first}..={last}",
                    head.index
                )));
            }
            if entries.windows(2).any(|w| w[1].index != w[0].index + 1) {
                return Err(StorageError::Msg("non-contiguous append".into()));
            }
        }

        if let Some(hard_state) = hard_state {
            let bytes =
                bincode::serialize(&hard_state).map_err(|e| StorageError::Msg(e.to_string()))?;
            write_atomic(&self.dir, HARD_STATE_FILE, &bytes)
                .map_err(|e| io_error("write hard state", e))?;
            self.mem.persist(Some(hard_state), &[])?;
        }

        if let Some(head) = entries.first() {
            // An append at an existing index replaces that entry and everything after it.
            let keep = (head.index - first) as usize;
            let start = self.offsets.get(keep).copied().unwrap_or(self.log_len);
            let mut buf = Vec::new();
            let mut new_offsets = Vec::with_capacity(entries.len());
            for entry in entries {
                new_offsets.push(start + buf.len() as u64);
                encode_record(entry, &mut buf)?;
            }
            if let Err(e) = self.write_log(start, &buf) {
                return Err(self.fail(io_error("append to log", e)));
            }
            self.mem.persist(None, entries)?;
            self.offsets.truncate(keep);
            self.offsets.extend(new_offsets);
            self.log_len = start + buf.len() as u64;
        }

        Ok(())
    }
}

fn io_error(context: &str, e: io::Error) -> StorageError {
    StorageError::Msg(format!("{context}: {e}"))
}

/// Load `dir/name` if it exists.
fn read_file<T: DeserializeOwned>(dir: &Path, name: &str) -> Result<Option<T>, StorageError> {
    let bytes = match fs::read(dir.join(name)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_error(&format!("read {name}"), e)),
    };
    bincode::deserialize(&bytes)
        .map(Some)
        .map_err(|e| StorageError::Msg(format!("corrupt {name}: {e}")))
}

/// Replace `dir/name` atomically: a crash leaves either the old content or the new.
fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    // The rename itself is durable only once the directory is synced. Windows cannot
    // open a directory for that, and does not need to.
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn open_log(dir: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(LOG_FILE))
}

fn encode_record(entry: &LogEntry, out: &mut Vec<u8>) -> Result<(), StorageError> {
    let payload = bincode::serialize(entry).map_err(|e| StorageError::Msg(e.to_string()))?;
    let len = u32::try_from(payload.len())
        .map_err(|_| StorageError::Msg("log entry too large".into()))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(())
}

/// Decode the complete records in `bytes`: the entries, the offset of each, and the
/// length of the valid prefix. An incomplete record at the end is left out.
fn decode_log(bytes: &[u8]) -> Result<(Vec<LogEntry>, Vec<u64>, u64), StorageError> {
    let mut entries: Vec<LogEntry> = Vec::new();
    let mut offsets = Vec::new();
    let mut pos = 0;
    while bytes.len() - pos >= 4 {
        let mut len = [0u8; 4];
        len.copy_from_slice(&bytes[pos..pos + 4]);
        let len = u32::from_be_bytes(len) as usize;
        let rest = &bytes[pos + 4..];
        if rest.len() < len {
            break;
        }
        let entry: LogEntry = bincode::deserialize(&rest[..len])
            .map_err(|e| StorageError::Msg(format!("corrupt {LOG_FILE} at byte {pos}: {e}")))?;
        if entries
            .last()
            .is_some_and(|prev| entry.index != prev.index + 1)
        {
            return Err(StorageError::Msg(format!(
                "corrupt {LOG_FILE}: index {} does not follow its predecessor",
                entry.index
            )));
        }
        entries.push(entry);
        offsets.push(pos as u64);
        pos += 4 + len;
    }
    Ok((entries, offsets, pos as u64))
}

/// How many leading entries the snapshot makes obsolete: the ones it covers, or the whole
/// log when the log does not agree with it (Raft §7).
fn covered_by_snapshot(
    entries: &[LogEntry],
    snapshot: Option<&Snapshot>,
) -> Result<usize, StorageError> {
    let Some(first) = entries.first().map(|e| e.index) else {
        return Ok(0);
    };
    let (snap_index, snap_term) = snapshot
        .map(|s| (s.last_included_index, s.last_included_term))
        .unwrap_or((0, 0));
    if first > snap_index + 1 {
        return Err(StorageError::Msg(format!(
            "corrupt {LOG_FILE}: starts at index {first}, expected {}",
            snap_index + 1
        )));
    }
    if first == snap_index + 1 {
        return Ok(0);
    }
    let at_snapshot = (snap_index - first) as usize;
    match entries.get(at_snapshot) {
        Some(entry) if entry.term == snap_term => Ok(at_snapshot + 1),
        _ => Ok(entries.len()),
    }
}

/// Replace `log.bin` with exactly `entries`; returns their offsets and the file length.
fn rewrite_log(dir: &Path, entries: &[LogEntry]) -> Result<(Vec<u64>, u64), StorageError> {
    let mut buf = Vec::new();
    let mut offsets = Vec::with_capacity(entries.len());
    for entry in entries {
        offsets.push(buf.len() as u64);
        encode_record(entry, &mut buf)?;
    }
    write_atomic(dir, LOG_FILE, &buf).map_err(|e| io_error("rewrite log", e))?;
    Ok((offsets, buf.len() as u64))
}
