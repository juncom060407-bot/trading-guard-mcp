//! Append-only audit ledger persisted as one JSON document.
//!
//! Every save serializes the full event list through a BufWriter into a
//! temporary file, fsyncs it, renames it over the ledger atomically and fsyncs
//! the directory. Files are created with mode 0600 and directories with 0700.
//! Disk I/O runs on the blocking thread pool via spawn_blocking.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const LEDGER_VERSION: u32 = 1;
pub const LOCK_FILE: &str = ".ledger.lock";

/// Kind of audited action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditKind {
    ValidationEvaluated,
    OrderRejected,
    // Older submitted snapshots did not confirm broker acceptance.
    #[serde(alias = "order_submitted")]
    OrderIntent,
    OrderWorking,
    OrderFilled,
    OrderCancelled,
    CancelRejected,
    IdempotentReplay,
    IdempotencyConflict,
    KillSwitchChanged,
}

/// Immutable audit event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub kind: AuditKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// SHA-256 of the canonical request payload.
    pub request_hash: String,
    pub decision: String,
    #[serde(default)]
    pub reasons: Vec<String>,
    /// Full order snapshot after the action, used to rebuild state on restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LedgerFile {
    version: u32,
    events: Vec<AuditEvent>,
}

#[derive(Serialize)]
struct LedgerFileRef<'a> {
    version: u32,
    events: &'a [AuditEvent],
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ledger renamed but directory sync failed, durability uncertain: {0}")]
    DurabilityUncertain(#[source] std::io::Error),
    #[error("invalid ledger sequence")]
    InvalidSequence,
    #[error("ledger JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported ledger version {0}")]
    Version(u32),
    #[error("ledger task failed: {0}")]
    Join(String),
    #[error("ledger directory is locked by another process: {0}")]
    Locked(String),
}

/// Handle to the on-disk ledger.
#[derive(Debug, Clone)]
pub struct Ledger {
    dir: PathBuf,
    path: PathBuf,
    #[cfg(test)]
    pub(crate) faults: std::sync::Arc<TestFaults>,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestFaults {
    pub fail_before_rename: std::sync::atomic::AtomicU64,
    pub fail_sync: std::sync::atomic::AtomicU64,
    pub barriers: std::sync::Mutex<
        Option<(
            std::sync::Arc<std::sync::Barrier>,
            std::sync::Arc<std::sync::Barrier>,
        )>,
    >,
}

impl Ledger {
    pub fn new(dir: impl Into<PathBuf>, file_name: &str) -> Self {
        let dir = dir.into();
        let path = dir.join(file_name);
        Self {
            dir,
            path,
            #[cfg(test)]
            faults: Default::default(),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Create the data directory (0700) and verify it is writable.
    pub fn prepare_dir(&self) -> Result<(), LedgerError> {
        ensure_private_dir(&self.dir)?;
        let probe = self
            .dir
            .join(format!(".write-probe-{}", uuid::Uuid::new_v4().simple()));
        let res = (|| -> Result<(), LedgerError> {
            let mut f = open_private(&probe, true)?;
            f.write_all(b"ok")?;
            f.sync_all()?;
            Ok(())
        })();
        let _ = fs::remove_file(&probe);
        res
    }

    /// Acquire a non-blocking exclusive process lock on the data directory.
    pub fn acquire_lock(&self) -> Result<File, LedgerError> {
        ensure_private_dir(&self.dir)?;
        let lock_path = self.dir.join(LOCK_FILE);
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&lock_path)?;
        set_private_file(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err(LedgerError::Locked(lock_path.display().to_string()))
            }
            Err(std::fs::TryLockError::Error(e)) => Err(LedgerError::Io(e)),
        }
    }

    /// Load events. A missing ledger yields an empty list.
    pub fn load(&self) -> Result<Vec<AuditEvent>, LedgerError> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut file: LedgerFile = serde_json::from_slice(&bytes)?;
        if file.version != LEDGER_VERSION {
            return Err(LedgerError::Version(file.version));
        }
        file.events.sort_by_key(|event| event.seq);
        if file
            .events
            .iter()
            .enumerate()
            .any(|(i, event)| event.seq != i as u64 + 1)
        {
            return Err(LedgerError::InvalidSequence);
        }
        Ok(file.events)
    }

    /// Persist the full event list atomically and durably.
    pub fn save_blocking(&self, events: &[AuditEvent]) -> Result<(), LedgerError> {
        ensure_private_dir(&self.dir)?;
        let tmp = self.dir.join(format!(
            ".{}.{}.tmp",
            self.path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("ledger"),
            uuid::Uuid::new_v4().simple()
        ));
        let result = (|| -> Result<(), LedgerError> {
            {
                let file = open_private(&tmp, true)?;
                let mut writer = BufWriter::new(file);
                let doc = LedgerFileRef {
                    version: LEDGER_VERSION,
                    events,
                };
                serde_json::to_writer(&mut writer, &doc)?;
                writer.write_all(b"\n")?;
                writer.flush()?;
                writer.get_ref().sync_all().map_err(LedgerError::Io)?;
            }
            set_private_file(&tmp)?;
            #[cfg(test)]
            {
                if let Some((entered, release)) = self.faults.barriers.lock().unwrap().take() {
                    entered.wait();
                    release.wait();
                }
                let fail = self
                    .faults
                    .fail_before_rename
                    .load(std::sync::atomic::Ordering::SeqCst);
                if fail != 0 && fail == events.len() as u64 {
                    return Err(std::io::Error::other("injected rename failure").into());
                }
            }
            fs::rename(&tmp, &self.path)?;
            #[cfg(test)]
            if !events.is_empty()
                && self
                    .faults
                    .fail_sync
                    .load(std::sync::atomic::Ordering::SeqCst)
                    == events.len() as u64
            {
                return Err(LedgerError::DurabilityUncertain(std::io::Error::other(
                    "injected sync failure",
                )));
            }
            fsync_dir(&self.dir).map_err(LedgerError::DurabilityUncertain)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    /// Persist on the blocking thread pool.
    pub async fn save(&self, events: Vec<AuditEvent>) -> Result<(), LedgerError> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.save_blocking(&events))
            .await
            .map_err(|e| LedgerError::Join(e.to_string()))?
    }

    pub async fn load_async(&self) -> Result<Vec<AuditEvent>, LedgerError> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.load())
            .await
            .map_err(|e| LedgerError::Join(e.to_string()))?
    }
}

#[cfg(unix)]
fn ensure_private_dir(dir: &Path) -> Result<(), LedgerError> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    if !dir.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(not(unix))]
fn ensure_private_dir(dir: &Path) -> Result<(), LedgerError> {
    fs::create_dir_all(dir)?;
    Ok(())
}

fn open_private(path: &Path, truncate: bool) -> Result<File, LedgerError> {
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(truncate);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    Ok(opts.open(path)?)
}

#[cfg(unix)]
fn set_private_file(path: &Path) -> Result<(), LedgerError> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn set_private_file(_path: &Path) -> Result<(), LedgerError> {
    Ok(())
}

#[cfg(unix)]
fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn fsync_dir(_dir: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(seq: u64) -> AuditEvent {
        AuditEvent {
            seq,
            at: Utc::now(),
            kind: AuditKind::OrderFilled,
            order_id: Some(format!("o{seq}")),
            idempotency_key: Some(format!("k{seq}")),
            request_hash: "00".into(),
            decision: "filled".into(),
            reasons: vec![],
            order: None,
            detail: None,
        }
    }

    #[test]
    fn roundtrip_and_atomic_replace_leave_no_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let ledger = Ledger::new(&data, "audit-ledger.json");
        ledger.prepare_dir().unwrap();
        assert!(ledger.load().unwrap().is_empty());
        ledger.save_blocking(&[event(1)]).unwrap();
        ledger.save_blocking(&[event(1), event(2)]).unwrap();
        let loaded = ledger.load().unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].seq, 2);
        let names: Vec<String> = fs::read_dir(&data)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(names, vec!["audit-ledger.json"]);
    }

    #[cfg(unix)]
    #[test]
    fn ledger_file_is_0600_and_directory_is_0700() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let ledger = Ledger::new(&data, "audit-ledger.json");
        ledger.prepare_dir().unwrap();
        ledger.save_blocking(&[event(1)]).unwrap();
        let fmode = fs::metadata(ledger.path()).unwrap().permissions().mode() & 0o777;
        let dmode = fs::metadata(&data).unwrap().permissions().mode() & 0o777;
        assert_eq!(fmode, 0o600);
        assert_eq!(dmode, 0o700);
    }

    #[test]
    fn empty_and_whitespace_ledgers_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        for contents in ["", "  \n\t"] {
            fs::write(ledger.path(), contents).unwrap();
            assert!(matches!(ledger.load(), Err(LedgerError::Json(_))));
        }
    }

    #[test]
    fn corrupt_ledger_is_an_error_not_silently_empty() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        fs::write(ledger.path(), b"{not json").unwrap();
        assert!(ledger.load().is_err());
    }
}
