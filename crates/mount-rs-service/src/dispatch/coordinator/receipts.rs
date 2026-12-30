//! Keep the most recent upload receipts on hand. A long-lived worker may
//! still have an open file whose old blocks have left the branch head. Move
//! older receipts to a private temporary index. Never accept a digest just
//! because the backing contains it, or discard permission on a live handle.
use super::{BTreeMap, BlockId, Wire, error};
use mount_rs_core::park_cell::ParkCell;
use rusqlite::{Connection, params};
use std::sync::Arc;

const WINDOW: usize = 32 * 1024;

#[derive(Default)]
pub(super) struct Receipts {
    recent: BTreeMap<BlockId, u64>,
    older: Option<Arc<ParkCell<Connection>>>,
}

fn unavailable(_: impl std::fmt::Debug) -> mount_rs_remote_protocol::WireError {
    error("EIO")
}

impl Receipts {
    pub(super) fn insert(&mut self, id: BlockId, end: u64) {
        let prior = self.recent.entry(id).or_default();
        *prior = (*prior).max(end);
    }

    pub(super) async fn trim(&mut self) -> Wire<()> {
        if self.recent.len() < WINDOW {
            return Ok(());
        }
        self.spill().await
    }

    async fn spill(&mut self) -> Wire<()> {
        let older = self.older.clone();
        // Keep the in-memory copy until the commit is acknowledged. An
        // interrupted spill can be replayed without dropping an old handle.
        let batch = self.recent.clone();
        let index = tokio::task::spawn_blocking(move || -> rusqlite::Result<_> {
            let index = match older {
                Some(index) => index,
                None => {
                    // An empty SQLite filename creates an automatically
                    // deleted temporary database, private to this session.
                    let db = Connection::open("")?;
                    db.execute_batch(
                        "PRAGMA cache_size=-2048;
                         CREATE TABLE receipts(
                             id TEXT PRIMARY KEY,
                             size INTEGER NOT NULL
                         ) WITHOUT ROWID;",
                    )?;
                    Arc::new(ParkCell::new(db))
                }
            };
            {
                let mut db = index.lock().map_err(|_| rusqlite::Error::InvalidQuery)?;
                let tx = db.transaction()?;
                {
                    let mut add = tx.prepare_cached(
                        "INSERT INTO receipts VALUES(?1,?2)
                         ON CONFLICT(id) DO UPDATE SET size=max(receipts.size,excluded.size)",
                    )?;
                    for (id, size) in batch {
                        add.execute(params![id.0, size])?;
                    }
                }
                tx.commit()?;
            }
            Ok(index)
        })
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
        self.older = Some(index);
        self.recent.clear();
        Ok(())
    }

    pub(super) fn covers(&self, id: &BlockId, end: u64) -> bool {
        self.recent.get(id).is_some_and(|size| *size >= end)
    }

    pub(super) async fn check_older(&self, missing: BTreeMap<BlockId, u64>) -> Wire<()> {
        if missing.is_empty() {
            return Ok(());
        }
        let index = self.older.clone().ok_or_else(|| error("EACCES"))?;
        let found = tokio::task::spawn_blocking(move || -> rusqlite::Result<bool> {
            let db = index.lock().map_err(|_| rusqlite::Error::InvalidQuery)?;
            let mut exists =
                db.prepare_cached("SELECT 1 FROM receipts WHERE id=?1 AND size>=?2")?;
            for (id, end) in missing {
                if !exists.exists(params![id.0, end])? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
        if !found {
            return Err(error("EACCES"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spill_preserves_only_session_receipts_and_maximum_extent() {
        let mut index = Receipts::default();
        let id = BlockId("previous".into());
        index.insert(id.clone(), 42);
        index.spill().await.unwrap();
        index.insert(id.clone(), 3);
        index.spill().await.unwrap();
        assert!(!index.covers(&id, 42));
        index.check_older([(id.clone(), 42)].into()).await.unwrap();
        for (key, end) in [(id.clone(), 43), (BlockId("unknown".into()), 1)] {
            assert_eq!(
                index
                    .check_older([(key, end)].into())
                    .await
                    .unwrap_err()
                    .code,
                "EACCES"
            );
        }
        assert!(
            Receipts::default()
                .check_older([(id, 1)].into())
                .await
                .is_err()
        );
    }
}
