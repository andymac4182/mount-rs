//! The status directory is local to one gateway. The writer owns its lock
//! for the serving and drain lifetime. Readers see complete generations.
use super::{CliError, ServiceConfig, read, relative, version};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{BufWriter, Write},
    num::NonZeroU16,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const FILE: &str = "branch-worker-status.json";
const LOCK: &str = "branch-worker-status.lock";

#[derive(Serialize, Deserialize)]
struct Snapshot<T> {
    version: u32,
    listener: String,
    pid: u32,
    started_at_ms: u64,
    updated_at_ms: u64,
    interval_seconds: NonZeroU16,
    stopped: bool,
    workers: T,
}

pub(super) struct StatusFile {
    directory: PathBuf,
    listener: String,
    started_at_ms: u64,
    interval: NonZeroU16,
    _lock: File,
}

fn now_ms() -> Result<u64, CliError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| CliError::runtime("invalid clock for branch worker status"))
}

impl StatusFile {
    pub(super) fn open(
        directory: &Path,
        interval: NonZeroU16,
        listener: &str,
        config: &Path,
    ) -> Result<Self, CliError> {
        let directory = directory
            .canonicalize()
            .map_err(|err| CliError::runtime(format!("cannot open status directory: {err}")))?;
        let config = config
            .canonicalize()
            .map_err(|err| CliError::runtime(format!("cannot resolve service config: {err}")))?;
        if [directory.join(FILE), directory.join(LOCK)].contains(&config) {
            return Err(CliError::usage(
                "worker status directory overlaps service config",
            ));
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join(LOCK))
            .map_err(|err| CliError::runtime(format!("cannot open worker status lock: {err}")))?;
        lock.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => {
                CliError::runtime("branch worker status directory is already in use")
            }
            TryLockError::Error(err) => {
                CliError::runtime(format!("cannot lock worker status directory: {err}"))
            }
        })?;
        Ok(Self {
            directory,
            listener: listener.to_owned(),
            started_at_ms: now_ms()?,
            interval,
            _lock: lock,
        })
    }

    pub(super) fn publish(&self, stopped: bool, workers: &[Value]) -> Result<(), CliError> {
        let snapshot = Snapshot {
            version: 1,
            listener: self.listener.clone(),
            pid: std::process::id(),
            started_at_ms: self.started_at_ms,
            updated_at_ms: now_ms()?,
            interval_seconds: self.interval,
            stopped,
            workers,
        };
        let publish = || -> std::io::Result<()> {
            let mut file = tempfile::NamedTempFile::new_in(&self.directory)?;
            let mut writer = BufWriter::new(file.as_file_mut());
            serde_json::to_writer(&mut writer, &snapshot)?;
            writer.flush()?;
            drop(writer);
            file.persist(self.directory.join(FILE))?;
            Ok(())
        };
        publish().map_err(|err| CliError::runtime(format!("cannot publish worker status: {err}")))
    }
}

fn load(directory: &Path) -> Result<Snapshot<Vec<Value>>, CliError> {
    let snapshot: Snapshot<Vec<Value>> = read(&directory.join(FILE))?;
    version(snapshot.version)?;
    if !snapshot.stopped {
        let lock = File::open(directory.join(LOCK))
            .map_err(|err| CliError::runtime(format!("cannot open worker status lock: {err}")))?;
        match lock.try_lock_shared() {
            Ok(()) => return Err(CliError::runtime("branch worker status owner has stopped")),
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(err)) => {
                return Err(CliError::runtime(format!(
                    "cannot check worker status owner: {err}"
                )));
            }
        }
        let age = now_ms()?.checked_sub(snapshot.updated_at_ms);
        if age.is_none_or(|age| age > u64::from(snapshot.interval_seconds.get()) * 3_000) {
            return Err(CliError::runtime("branch worker status sample is stale"));
        }
    }
    Ok(snapshot)
}

pub(crate) fn show(config_path: &Path) -> Result<(), CliError> {
    let config: ServiceConfig = read(config_path)?;
    version(config.version)?;
    let directory = config
        .branch_worker_status_directory
        .ok_or_else(|| CliError::usage("set branch_worker_status_directory in service config"))?;
    let snapshot = load(&relative(config_path, &directory))?;
    let output = serde_json::to_string(&snapshot)
        .map_err(|err| CliError::runtime(format!("cannot encode worker status: {err}")))?;
    println!("{output}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_status_requires_lock_and_fresh_sample_but_final_receipt_remains_readable() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.json");
        std::fs::write(&config, "{}").unwrap();
        let interval = NonZeroU16::new(1).unwrap();
        let open = || StatusFile::open(dir.path(), interval, "127.0.0.1:1234", &config);
        let writer = open().unwrap();
        assert!(open().is_err());
        writer.publish(false, &[]).unwrap();
        assert!(!load(dir.path()).unwrap().stopped);
        let mut stale = load(dir.path()).unwrap();
        stale.updated_at_ms = 1;
        std::fs::write(dir.path().join(FILE), serde_json::to_vec(&stale).unwrap()).unwrap();
        assert!(load(dir.path()).is_err());
        writer.publish(false, &[]).unwrap();
        drop(writer);
        assert!(load(dir.path()).is_err());
        let writer = open().unwrap();
        let receipt = serde_json::json!({"receipt": {"revision": 42}});
        writer
            .publish(true, std::slice::from_ref(&receipt))
            .unwrap();
        drop(writer);
        let final_status = load(dir.path()).unwrap();
        assert!(final_status.stopped);
        assert_eq!(final_status.workers, [receipt]);
    }
}
