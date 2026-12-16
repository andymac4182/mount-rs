//! Copy a stopped, single-writer SQLite split drive into a new database
//! pair or a local journal. Also compact a stopped local journal. This
//! example never edits a source database or performs a cutover.
//! See docs/serve-http-runbook.md for the cold-copy requirement.

#[cfg(not(unix))]
fn main() -> Result<(), &'static str> {
    Err("sqlite_compact_copy needs a local Unix filesystem")
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let report = match args.as_slice() {
        [mode, source] if mode == "--journal-id" => {
            let id = mount_rs_journal::offline::volume_id(source.as_ref())?;
            serde_json::json!({"volume_id":format!("{:032x}", u128::from_be_bytes(id))})
        }
        [mode, source, output] if mode == "--compact-journal" => {
            unix::compact_journal(source.as_ref(), output.as_ref())?
        }
        [mode, metadata, blocks, output] if mode == "--to-journal" => {
            unix::to_journal(metadata.as_ref(), blocks.as_ref(), output.as_ref()).await?
        }
        [metadata, blocks, output] if metadata != "--to-journal" && metadata != "--journal-id" => {
            unix::copy_drive(metadata.as_ref(), blocks.as_ref(), output.as_ref()).await?
        }
        _ => return Err("usage: sqlite_compact_copy [--to-journal] META_DB BLOCKS_DB NEW_DIRECTORY or sqlite_compact_copy --compact-journal VOLUME NEW_DIRECTORY or sqlite_compact_copy --journal-id VOLUME".into()),
    };
    println!("{report}");
    Ok(())
}

#[cfg(unix)]
mod unix {
    use mount_rs_core::{
        ErrorCode, FsError,
        storage::{BlockId, LoadedMetadata, MetadataStore, NodeData},
    };
    use mount_rs_journal::offline;
    use mount_rs_sqlite::{SqliteBlockStore, SqliteMetadataStore};
    use rusqlite::{Connection, OpenFlags, params};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::fs::{self, File};
    use std::io::{self, Read};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
    use std::path::{Path, PathBuf};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    // This is an interference check, not a substitute for taking a cold copy.
    // Reject aliases that could put a journal under a different filename.
    #[derive(PartialEq)]
    struct Source {
        path: PathBuf,
        dev: u64,
        ino: u64,
        size: u64,
        changed: (i64, i64),
    }

    impl Source {
        fn check_destination(&self, output: &Path) -> Result<()> {
            let parent = output.parent().ok_or("missing output parent")?;
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            if self.path.parent() == Some(parent.canonicalize()?.as_path()) {
                // Don't occupy SQLite's sidecar names, including on a
                // filesystem that folds the case of ASCII filenames.
                let filename = output
                    .file_name()
                    .ok_or("missing output filename")?
                    .as_bytes();
                let source = self
                    .path
                    .file_name()
                    .ok_or("missing database filename")?
                    .as_bytes();
                for suffix in ["-wal", "-shm", "-journal"] {
                    if filename.eq_ignore_ascii_case(&[source, suffix.as_bytes()].concat()) {
                        return Err("output conflicts with a SQLite sidecar".into());
                    }
                }
            }
            Ok(())
        }

        fn inspect(path: &Path) -> Result<Self> {
            let stat = path.symlink_metadata()?;
            if !stat.is_file() || stat.nlink() != 1 || stat.len() == 0 {
                return Err("expected a nonempty regular database without links".into());
            }
            let path = path.canonicalize()?;
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut name = path.as_os_str().to_owned();
                name.push(suffix);
                match fs::symlink_metadata(name) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    // A pooled rollback connection can leave an empty journal.
                    Ok(m) if suffix == "-journal" && m.is_file() && m.len() == 0 => {}
                    Err(e) => return Err(e.into()),
                    Ok(_) => {
                        return Err(format!(
                            "{} has a {suffix} sidecar, need a clean cold copy",
                            path.display()
                        )
                        .into());
                    }
                }
            }
            Ok(Self {
                path,
                dev: stat.dev(),
                ino: stat.ino(),
                size: stat.len(),
                changed: (stat.ctime(), stat.ctime_nsec()),
            })
        }

        // Even a read-only SQLite connection can create WAL sidecars. Never
        // create them next to the input. Only valid for quiescent local files.
        fn immutable(&self) -> Result<Connection> {
            let mut uri = String::from("file:");
            for &b in self.path.as_os_str().as_bytes() {
                if b.is_ascii_alphanumeric() || b"/-._".contains(&b) {
                    uri.push(char::from(b));
                } else {
                    use std::fmt::Write;
                    write!(uri, "%{b:02X}")?;
                }
            }
            uri.push_str("?mode=ro&immutable=1");
            let db = Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
            )?;
            db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")?;
            Ok(db)
        }

        fn open_blocks(&self) -> Result<Connection> {
            let db = self.immutable()?;
            let plain: bool = db.query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM mount_rs_block_authority)
                    AND NOT EXISTS (SELECT 1 FROM sqlite_schema
                        WHERE name NOT GLOB 'sqlite_*'
                        AND NOT (type='table' AND name IN ('mount_rs_blocks','mount_rs_block_authority')))",
                [],
                |r| r.get(0),
            )?;
            if !plain {
                return Err(
                    "expected a dedicated block database without a concurrent authority".into(),
                );
            }
            Ok(db)
        }

        fn uses_wal(&self) -> Result<bool> {
            // Immutable readers report rollback mode even for a WAL file.
            // SQLite stores the write/read format versions at offsets 18/19.
            let mut versions = [0; 2];
            File::open(&self.path)?.read_exact_at(&mut versions, 18)?;
            match versions {
                [1, 1] => Ok(false),
                [2, 2] => Ok(true),
                _ => Err("unrecognized SQLite file format versions".into()),
            }
        }

        fn verify_metadata(&self, copy: &Self) -> Result<()> {
            // Opening a historical database can run a migration. Only
            // publish a metadata file identical to the cold source.
            if self.size != copy.size {
                return Err("metadata length changed during copy".into());
            }
            let mut source = File::open(&self.path)?;
            let mut output = File::open(&copy.path)?;
            let mut original = [0u8; 16384];
            let mut copied = [0u8; 16384];
            loop {
                let n = source.read(&mut original)?;
                if n == 0 {
                    return Ok(());
                }
                output.read_exact(&mut copied[..n])?;
                if original[..n] != copied[..n] {
                    return Err("metadata changed during copy or provider open".into());
                }
            }
        }
    }

    fn check_database(db: &Connection) -> Result<()> {
        let check: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        if check != "ok" {
            return Err(format!("SQLite quick_check failed: {check}").into());
        }
        Ok(())
    }

    // Preserve the complete metadata, including the volume ID, fence,
    // physical stamps, inode numbers, hard links and sparse layouts. A
    // moved database is never silently enrolled for concurrent writers.
    async fn copy_metadata(source: &Source, dst: &Path) -> Result<(LoadedMetadata, u64)> {
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dst)?;
        let count = io::copy(&mut File::open(&source.path)?, &mut file)?;
        if count != source.size {
            return Err("metadata changed while reading".into());
        }
        file.sync_all()?;
        drop(file);
        let fence = {
            let db = Source::inspect(dst)?.immutable()?;
            check_database(&db)?;
            let clean: bool = db.query_row(
                "SELECT (SELECT count(*) FROM mount_rs_metadata)=1
                    AND EXISTS (SELECT 1 FROM mount_rs_metadata WHERE id=1
                        AND owner IS NULL AND expires=0 AND write_mode IS NULL
                        AND backing_id IS NULL AND delegation_state IS NULL)
                    AND NOT EXISTS (SELECT 1 FROM mount_rs_versions)
                    AND NOT EXISTS (SELECT 1 FROM mount_rs_version_pins)
                    AND NOT EXISTS (SELECT 1 FROM mount_rs_inode_guards)
                    AND (SELECT count(*) FROM mount_rs_version_state)=1
                    AND EXISTS (SELECT 1 FROM mount_rs_version_state WHERE id=1
                        AND volume_id=(SELECT volume_id FROM mount_rs_metadata WHERE id=1)
                        AND head_id IS NULL AND next_sequence=1 AND next_read_fence=0)
                    AND NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'
                        AND NOT (type='table' AND name IN ('mount_rs_metadata','mount_rs_namespace_changes',
                            'mount_rs_schema_versions','mount_rs_inode_guards','mount_rs_version_state',
                            'mount_rs_versions','mount_rs_version_pins'))
                        AND NOT (type='index' AND name='mount_rs_inode_authority')
                        AND NOT (type='trigger' AND name IN ('mount_rs_namespace_change_recorded',
                            'mount_rs_namespace_changes_unfolded')))",
                [], |r| r.get(0),
            )?;
            if !clean {
                return Err(
                    "need dedicated, unversioned metadata with no owner or concurrent mode".into(),
                );
            }
            db.query_one("SELECT fence FROM mount_rs_metadata WHERE id=1", [], |r| {
                r.get::<_, u64>(0)
            })?
        };
        // Use the provider's decoder so later namespace change rows are
        // included even if the main JSON document still names older blocks.
        let meta = SqliteMetadataStore::open(dst)?;
        let loaded = meta.load().await?;
        loaded.validate()?;
        loaded.namespace.as_ref().ok_or("uninitialized namespace")?;
        drop(meta);
        let decoded = Source::inspect(dst)?;
        source.verify_metadata(&decoded)?;
        Ok((loaded, fence))
    }

    fn referenced(loaded: &LoadedMetadata) -> Result<BTreeMap<BlockId, u64>> {
        let namespace = loaded.namespace.as_ref().ok_or("uninitialized namespace")?;
        let mut live = BTreeMap::new();
        for node in namespace.nodes.values() {
            if let NodeData::File(layout) = &node.data {
                for extent in &layout.extents {
                    let end = extent
                        .block_offset
                        .checked_add(extent.length)
                        .ok_or("bad extent")?;
                    let needed = live.entry(extent.block.clone()).or_insert(0);
                    *needed = end.max(*needed);
                }
            }
        }
        Ok(live)
    }

    fn copy_blocks(source: &Source, dst: &Path, live: &BTreeMap<BlockId, u64>) -> Result<u64> {
        let input = source.open_blocks()?;
        let page_bytes =
            |db: &Connection| db.query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0));
        let expected = page_bytes(&input)?;
        let mut fetch = input.prepare("SELECT bytes FROM mount_rs_blocks WHERE id=?1")?;
        // The provider creates the current schema. Retain the exact block
        // identifiers because they are referenced by the original namespace.
        drop(
            File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dst)?,
        );
        drop(SqliteBlockStore::open(dst)?);
        let mut output = Connection::open(dst)?;
        // A configured block layout is checked on every server start.
        // Rebuild only the empty staging database, before enabling WAL,
        // which would prevent the page size from changing.
        if page_bytes(&output)? != expected {
            output.pragma_update(None, "page_size", expected)?;
            output.execute_batch("VACUUM;")?;
        }
        if source.uses_wal()? {
            let mode: String = output.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
            if mode != "wal" {
                return Err("cannot preserve WAL mode".into());
            }
        }
        output.execute_batch("PRAGMA synchronous=FULL;")?;
        let tx = output.transaction()?;
        let mut total = 0_u64;
        {
            let mut insert = tx.prepare("INSERT INTO mount_rs_blocks(id,bytes) VALUES(?1,?2)")?;
            for (id, &required) in live {
                let bytes: Vec<u8> = fetch.query_one([&id.0], |r| r.get(0))?;
                if (bytes.len() as u64) < required {
                    return Err("referenced block is shorter than its file extent".into());
                }
                insert.execute(params![id.0, bytes])?;
                total = total
                    .checked_add(bytes.len() as u64)
                    .ok_or("byte count overflow")?;
            }
        }
        tx.commit()?;
        drop(output);

        let check = Source::inspect(dst)?.open_blocks()?;
        check_database(&check)?;
        if page_bytes(&check)? != expected {
            return Err("block database page size changed".into());
        }
        let mut read = check.prepare("SELECT bytes FROM mount_rs_blocks WHERE id=?1")?;
        for id in live.keys() {
            let original: Vec<u8> = fetch.query_one([&id.0], |r| r.get(0))?;
            let copied: Vec<u8> = read.query_one([&id.0], |r| r.get(0))?;
            if copied != original {
                return Err("copied block failed readback".into());
            }
        }
        Ok(total)
    }

    fn sources(metadata: &Path, blocks: &Path, output: &Path) -> Result<(Source, Source)> {
        let meta = Source::inspect(metadata)?;
        let data = Source::inspect(blocks)?;
        if meta.path == data.path {
            return Err("expected two distinct input files".into());
        }
        meta.check_destination(output)?;
        data.check_destination(output)?;
        Ok((meta, data))
    }

    fn staging(output: &Path) -> Result<(PathBuf, tempfile::TempDir)> {
        // Exclusive creation. Never replace an existing export or attempt
        // to swap files under a running service.
        fs::DirBuilder::new().mode(0o700).create(output)?;
        let output = output.canonicalize()?;
        let stage = tempfile::Builder::new()
            .prefix(".pending-")
            .tempdir_in(&output)?;
        Ok((output, stage))
    }

    fn publish(staged_drive: &Path, output: &Path) -> Result<()> {
        let parent = staged_drive.parent().ok_or("missing staging parent")?;
        fs::rename(staged_drive, output.join("drive"))?;
        if parent != output {
            File::open(parent)?.sync_all()?;
        }
        File::open(output)?.sync_all()?;
        File::open(output.parent().ok_or("missing output parent")?)?.sync_all()?;
        Ok(())
    }

    pub(super) async fn to_journal(metadata: &Path, blocks: &Path, output: &Path) -> Result<Value> {
        let (meta, data) = sources(metadata, blocks, output)?;
        let (output, stage) = staging(output)?;
        let (loaded, fence) = copy_metadata(&meta, &stage.path().join("meta.db")).await?;
        let drive = stage.path().join("volume");
        let report = {
            let db = data.open_blocks()?;
            check_database(&db)?;
            let mut fetch =
                db.prepare("SELECT bytes FROM mount_rs_blocks WHERE id=?1 AND length(bytes)<=?2")?;
            offline::import(&drive, loaded, fence, |id| {
                fetch
                    .query_one(params![id.0, mount_rs_journal::MAX_BLOCK_BYTES], |r| {
                        r.get(0)
                    })
                    .map_err(|_| {
                        FsError::new(ErrorCode::Eio)
                            .with_message("missing, oversized or invalid source block")
                    })
            })?
        };
        if Source::inspect(&meta.path)? != meta || Source::inspect(&data.path)? != data {
            return Err("input changed during journal import".into());
        }
        publish(&drive, &output)?;
        Ok(serde_json::to_value(report)?)
    }

    pub(super) fn compact_journal(source: &Path, output: &Path) -> Result<Value> {
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if parent.canonicalize()?.starts_with(source.canonicalize()?) {
            return Err("choose an output directory outside the source".into());
        }
        let (output, stage) = staging(output)?;
        let drive = stage.path().join("volume");
        let report = offline::compact(source, &drive)?;
        publish(&drive, &output)?;
        Ok(serde_json::to_value(report)?)
    }

    pub(super) async fn copy_drive(metadata: &Path, blocks: &Path, output: &Path) -> Result<Value> {
        let (meta, data) = sources(metadata, blocks, output)?;
        let (output, stage) = staging(output)?;
        let new_meta = stage.path().join("meta.db");
        let new_blocks = stage.path().join("blocks.db");
        let (loaded, _) = copy_metadata(&meta, &new_meta).await?;
        let live = referenced(&loaded)?;
        let payload = copy_blocks(&data, &new_blocks, &live)?;
        if Source::inspect(&meta.path)? != meta || Source::inspect(&data.path)? != data {
            return Err("input changed during the copy".into());
        }
        let new = Source::inspect(&new_blocks)?;
        let copied_meta = Source::inspect(&new_meta)?;
        if data.uses_wal()? != new.uses_wal()? || meta.uses_wal()? != copied_meta.uses_wal()? {
            return Err("database journal mode changed".into());
        }
        for path in [&new_meta, &new_blocks, stage.path()] {
            File::open(path)?.sync_all()?;
        }
        publish(stage.path(), &output)?;
        Ok(json!({
            "blocks":live.len(), "payload_bytes":payload,
            "source_bytes":meta.size+data.size, "copy_bytes":copied_meta.size+new.size
        }))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
        use mount_rs_core::FsDriver;

        async fn open(
            meta: &Path,
            data: &Path,
        ) -> Result<ChunkedFs<SqliteMetadataStore, SqliteBlockStore>> {
            Ok(ChunkedFs::open(
                SqliteMetadataStore::open(meta)?,
                SqliteBlockStore::open(data)?,
                ChunkedOptions::fixed("test", 4096)?,
            )
            .await?)
        }

        #[tokio::test]
        async fn reopens_only_live_blocks_and_preserves_sparse_files_and_links() -> Result<()> {
            for wal in [false, true] {
                let tmp = tempfile::tempdir()?;
                let meta = tmp.path().join("source.db");
                let data = tmp.path().join("source %?#.db");
                if wal {
                    for p in [&meta, &data] {
                        Connection::open(p)?.execute_batch("PRAGMA journal_mode=WAL;")?;
                    }
                }
                let fs = open(&meta, &data).await?;
                fs.write_file("/remove", &[1; 4096]).await?;
                fs.unlink("/remove").await?;
                fs.write_file("/empty", b"").await?;
                fs.write_file("/file", &[2; 16384]).await?;
                fs.write_file("/file", b"latest").await?;
                let handle = fs.open("/file", "r+", 0).await?;
                handle.write(b"OK", Some(1)).await?;
                handle.write(b"tail", Some(12288)).await?;
                handle.close().await?;
                drop(handle);
                fs.link("/file", "/alias").await?;
                fs.symlink("alias", "/sym").await?;
                let inode = fs.stat("/file").await?.ino;
                let mut expected = b"lOKest".to_vec();
                expected.resize(12288, 0);
                expected.extend_from_slice(b"tail");
                assert_eq!(fs.read_file("/alias").await?, expected);
                assert!(
                    copy_drive(&meta, &data, &tmp.path().join("active"))
                        .await
                        .is_err()
                );
                fs.shutdown().await?;
                drop(fs);

                let old = (fs::read(&meta)?, fs::read(&data)?);
                let output = tmp.path().join("new");
                let report = copy_drive(&meta, &data, &output).await?;
                assert!(report["copy_bytes"].as_u64() < report["source_bytes"].as_u64());
                assert_eq!((fs::read(&meta)?, fs::read(&data)?), old);
                assert!(copy_drive(&meta, &data, &output).await.is_err());

                let md = output.join("drive/meta.db");
                let bd = output.join("drive/blocks.db");
                assert_eq!(fs::read(&md)?, old.0);
                assert_eq!(Source::inspect(&bd)?.uses_wal()?, wal);
                assert_eq!(Source::inspect(&md)?.uses_wal()?, wal);
                let fs = open(&md, &bd).await?;
                assert_eq!(fs.stat("/alias").await?.ino, inode);
                assert_eq!(fs.read_file("/sym").await?, expected);
                assert!(fs.read_file("/empty").await?.is_empty());
                assert!(fs.stat("/remove").await.is_err());
                fs.write_file("/more", b"after export").await?;
                fs.shutdown().await?;
                drop(fs);
                let fs = open(&md, &bd).await?;
                assert_eq!(fs.read_file("/more").await?, b"after export");
                fs.shutdown().await?;
            }
            Ok(())
        }

        #[tokio::test]
        async fn sqlite_to_journal_preserves_layout_then_reclaims_deleted_data() -> Result<()> {
            for wal in [false, true] {
                let tmp = tempfile::tempdir()?;
                let meta = tmp.path().join("meta.db");
                let data = tmp.path().join("data.db");
                let target = tmp.path().join("first");
                if wal {
                    for path in [&meta, &data] {
                        Connection::open(path)?.execute_batch("PRAGMA journal_mode=WAL;")?;
                    }
                }
                let fs = open(&meta, &data).await?;
                fs.write_file("/remove", &[8; 8192]).await?;
                fs.unlink("/remove").await?;
                fs.write_file("/item", b"initial").await?;
                fs.write_file("/item", b"now").await?;
                fs.link("/item", "/alias").await?;
                fs.symlink("alias", "/link").await?;
                let inode = fs.stat("/alias").await?.ino;
                let handle = fs.open("/item", "r+", 0).await?;
                handle.write(b"end", Some(12_288)).await?;
                handle.close().await?;
                drop(handle);
                let expected = fs.read_file("/item").await?;
                let busy = tmp.path().join("busy");
                assert!(to_journal(&meta, &data, &busy).await.is_err());
                assert!(!busy.join("drive").exists());
                fs.shutdown().await?;
                drop(fs);

                let original = (fs::read(&meta)?, fs::read(&data)?);
                let copied = to_journal(&meta, &data, &target).await?;
                assert_eq!(copied["blocks"], 2);
                assert_eq!((fs::read(&meta)?, fs::read(&data)?), original);
                assert!(to_journal(&meta, &data, &target).await.is_err());
                let first = target.join("drive");
                let (m, b) = mount_rs_journal::open(&first, None).await?;
                assert_eq!(
                    m.load().await?.revision,
                    copied["revision"].as_u64().unwrap()
                );
                let fs = ChunkedFs::open(m, b, ChunkedOptions::fixed("new", 4096)?).await?;
                assert_eq!(fs.stat("/item").await?.ino, inode);
                assert_eq!(fs.read_file("/link").await?, expected);
                assert!(fs.stat("/remove").await.is_err());
                fs.write_file("/gone", &[7; 65536]).await?;
                fs.unlink("/gone").await?;
                fs.write_file("/fresh", b"fresh").await?;
                let busy = tmp.path().join("mounted");
                assert!(compact_journal(&first, &busy).is_err());
                assert!(!busy.join("drive").exists());
                fs.shutdown().await?;
                drop(fs);

                let new = tmp.path().join("second");
                let old = fs::read(first.join("blocks.pack"))?;
                let report = compact_journal(&first, &new)?;
                assert!(report["revision"].as_u64() > copied["revision"].as_u64());
                assert!(report["fence"].as_u64() > copied["fence"].as_u64());
                assert_eq!(fs::read(first.join("blocks.pack"))?, old);
                assert!(fs::metadata(new.join("drive/blocks.pack"))?.len() < old.len() as u64);
                let (m, b) = mount_rs_journal::open(new.join("drive"), None).await?;
                let fs = ChunkedFs::open(m, b, ChunkedOptions::fixed("new", 4096)?).await?;
                assert_eq!(fs.stat("/alias").await?.ino, inode);
                assert_eq!(fs.read_file("/link").await?, expected);
                assert_eq!(fs.read_file("/fresh").await?, b"fresh");
                assert!(fs.stat("/gone").await.is_err());
                fs.shutdown().await?;
            }
            Ok(())
        }

        #[tokio::test]
        async fn compact_copy_preserves_block_page_size_and_journal_mode() -> Result<()> {
            for (page, wal) in [(16384, true), (65536, true), (8192, false), (512, false)] {
                let tmp = tempfile::tempdir()?;
                let meta = tmp.path().join("meta.db");
                let data = tmp.path().join("blocks.db");
                {
                    let db = Connection::open(&data)?;
                    db.pragma_update(None, "page_size", page)?;
                    db.execute_batch("VACUUM;")?;
                    if wal {
                        db.execute_batch("PRAGMA journal_mode=WAL;")?;
                    }
                }
                let fs = open(&meta, &data).await?;
                fs.write_file("/file", &[7; 32768]).await?;
                fs.write_file("/file", b"only this version").await?;
                fs.shutdown().await?;
                drop(fs);
                let original = fs::read(&data)?;
                let output = tmp.path().join("copy");
                copy_drive(&meta, &data, &output).await?;
                let copy = output.join("drive/blocks.db");
                let size = |path: &Path| -> Result<i64> {
                    Ok(Source::inspect(path)?.open_blocks()?.query_row(
                        "PRAGMA page_size",
                        [],
                        |r| r.get(0),
                    )?)
                };
                assert_eq!(size(&data)?, page);
                assert_eq!(size(&copy)?, page);
                assert_eq!(Source::inspect(&copy)?.uses_wal()?, wal);
                assert_eq!(fs::read(&data)?, original);
                if wal {
                    // A server with an explicit layout checks it again on restart.
                    let pool = mount_rs_sqlite::SqliteWorkerPool::for_databases(1, 1, true)?
                        .with_block_page_bytes(page as usize)?;
                    drop(SqliteBlockStore::open_with_pool(&copy, &pool)?);
                }
                let fs = open(&output.join("drive/meta.db"), &copy).await?;
                assert_eq!(fs.read_file("/file").await?, b"only this version");
                fs.shutdown().await?;
            }
            Ok(())
        }

        #[tokio::test]
        async fn takes_references_from_the_current_namespace_including_change_rows() -> Result<()> {
            let tmp = tempfile::tempdir()?;
            let meta = tmp.path().join("meta");
            let data = tmp.path().join("data");
            let fs = open(&meta, &data).await?;
            // Make the namespace large enough for a one-inode publication
            // to use a change row. The second writer starts a new base.
            for i in 0..32 {
                fs.write_file(&format!("/empty-{i}"), b"").await?;
            }
            fs.write_file("/file", b"old").await?;
            fs.shutdown().await?;
            drop(fs);
            let fs = open(&meta, &data).await?;
            let h = fs.open("/file", "r+", 0).await?;
            h.write(b"new", Some(0)).await?;
            h.close().await?;
            drop(h);
            fs.shutdown().await?;
            drop(fs);
            let rows: usize = Source::inspect(&meta)?.immutable()?.query_row(
                "SELECT count(*) FROM mount_rs_namespace_changes",
                [],
                |r| r.get(0),
            )?;
            assert!(rows > 0);
            let out = tmp.path().join("copy");
            let report = copy_drive(&meta, &data, &out).await?;
            assert_eq!(report["blocks"], 1);
            let fs = open(&out.join("drive/meta.db"), &out.join("drive/blocks.db")).await?;
            assert_eq!(fs.read_file("/file").await?, b"new");
            fs.shutdown().await?;
            Ok(())
        }

        #[tokio::test]
        async fn rejects_another_drives_blocks() -> Result<()> {
            check_distinct_drives(2).await
        }

        #[tokio::test]
        #[ignore = "offline copy of 1,000 distinct rollback-journal drives, one pair at a time"]
        async fn rollback_copies_at_scale() -> Result<()> {
            check_distinct_drives(1000).await
        }

        async fn check_distinct_drives(drives: u32) -> Result<()> {
            // Keep at most two drives around. Check the copy against a
            // drive with identical filenames and different block IDs.
            let mut previous: Option<tempfile::TempDir> = None;
            // An all-zero file can be represented entirely as a hole.
            for i in 1..=drives {
                let dir = tempfile::tempdir()?;
                let meta = dir.path().join("meta.db");
                let blocks = dir.path().join("blocks.db");
                let expected = i.to_le_bytes().repeat(1024);
                let fs = open(&meta, &blocks).await?;
                fs.write_file("/deleted", b"gone").await?;
                fs.write_file("/marker", b"old").await?;
                fs.unlink("/deleted").await?;
                fs.write_file("/marker", &expected).await?;
                fs.shutdown().await?;
                drop(fs);
                if let Some(other) = previous.take() {
                    let bad = dir.path().join("wrong-journal");
                    assert!(
                        to_journal(&meta, &other.path().join("blocks.db"), &bad)
                            .await
                            .is_err()
                    );
                    assert!(!bad.join("drive").exists());
                    let wrong = dir.path().join("wrong");
                    assert!(
                        copy_drive(&meta, &other.path().join("blocks.db"), &wrong)
                            .await
                            .is_err()
                    );
                    assert!(!wrong.join("drive").exists());
                }
                let dest = dir.path().join("right");
                let before = (fs::read(&meta)?, fs::read(&blocks)?);
                let report = copy_drive(&meta, &blocks, &dest).await?;
                assert_eq!(report["blocks"], 1);
                let fs = open(&dest.join("drive/meta.db"), &dest.join("drive/blocks.db")).await?;
                assert_eq!(fs.read_file("/marker").await?, expected);
                assert!(fs.stat("/deleted").await.is_err());
                fs.shutdown().await?;
                drop(fs);
                let journal = dir.path().join("import");
                let report = to_journal(&meta, &blocks, &journal).await?;
                assert_eq!(report["blocks"], 1);
                let smaller = dir.path().join("compact");
                let after = compact_journal(&journal.join("drive"), &smaller)?;
                for key in ["blocks", "payload_bytes", "revision", "fence"] {
                    assert_eq!(after[key], report[key]);
                }
                assert_ne!(after["volume_id"], report["volume_id"]);
                let id = offline::volume_id(&smaller.join("drive"))?;
                assert_eq!(
                    after["volume_id"],
                    format!("{:032x}", u128::from_be_bytes(id))
                );
                let (m, b) =
                    mount_rs_journal::open_existing(smaller.join("drive"), None, id).await?;
                let fs = ChunkedFs::open(m, b, ChunkedOptions::fixed("read", 4096)?).await?;
                assert_eq!(fs.read_file("/marker").await?, expected);
                assert!(fs.stat("/deleted").await.is_err());
                fs.shutdown().await?;
                drop(fs);
                assert_eq!((fs::read(&meta)?, fs::read(&blocks)?), before);
                previous = Some(dir);
            }
            Ok(())
        }

        #[tokio::test]
        async fn refuses_unsafe_sources_and_does_not_publish_broken_files() -> Result<()> {
            let tmp = tempfile::tempdir()?;
            let meta = tmp.path().join("meta");
            let blocks = tmp.path().join("blocks");
            let fs = open(&meta, &blocks).await?;
            fs.write_file("/file", b"referenced").await?;
            fs.shutdown().await?;
            drop(fs);
            let run = |suffix: &str| tmp.path().join(suffix);
            assert!(copy_drive(&meta, &meta, &run("same")).await.is_err());
            assert!(copy_drive(&meta, &blocks, &run("meta-wal")).await.is_err());
            assert!(!run("meta-wal").exists());
            std::os::unix::fs::symlink(&meta, run("link"))?;
            assert!(
                copy_drive(&run("link"), &blocks, &run("symlink"))
                    .await
                    .is_err()
            );
            fs::hard_link(&meta, run("alias"))?;
            assert!(copy_drive(&meta, &blocks, &run("hardlink")).await.is_err());
            fs::remove_file(run("alias"))?;
            for sidecar in ["meta-journal", "blocks-shm", "blocks-wal"] {
                fs::write(run(sidecar), b"busy")?;
                assert!(copy_drive(&meta, &blocks, &run("unsafe")).await.is_err());
                fs::remove_file(run(sidecar))?;
            }
            for (dir, db, sql) in [
                (
                    "history",
                    &meta,
                    "UPDATE mount_rs_version_state SET next_sequence=2",
                ),
                (
                    "authority",
                    &blocks,
                    "INSERT INTO mount_rs_block_authority(id,backing_id) VALUES(1,lower(hex(randomblob(16))))",
                ),
                (
                    "extra",
                    &blocks,
                    "CREATE TABLE other(id INTEGER PRIMARY KEY)",
                ),
                (
                    "bound",
                    &meta,
                    "UPDATE mount_rs_metadata SET write_mode='MRC2'",
                ),
                ("short", &blocks, "UPDATE mount_rs_blocks SET bytes=x'01'"),
                ("missing", &blocks, "DELETE FROM mount_rs_blocks"),
                ("ambiguous", &blocks, "ALTER TABLE mount_rs_blocks RENAME TO original;
                    CREATE TABLE mount_rs_blocks AS SELECT * FROM original UNION ALL SELECT * FROM original;
                    DROP TABLE original"),
                ("extra_view", &meta, "CREATE VIEW spare AS SELECT * FROM mount_rs_metadata"),
                ("modified", &meta, "DROP INDEX mount_rs_inode_authority"),
            ] {
                let original = fs::read(db)?;
                Connection::open(db)?.execute_batch(sql)?;
                let out = run(dir);
                assert!(copy_drive(&meta, &blocks, &out).await.is_err(), "{dir}");
                assert!(!out.join("drive").exists());
                fs::write(db, original)?;
            }
            Ok(())
        }
    }
}
