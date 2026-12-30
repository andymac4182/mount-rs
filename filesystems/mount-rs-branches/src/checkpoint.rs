//! Administrative checkpoints of an external repository. Only a typed stream
//! of versioned records crosses the storage boundary. SQL, schema, grants and
//! writer leases always come from the fresh local repository.
use super::*;
use mount_rs_core::storage::{BlockId, NodeData};
use mount_rs_writeback::content_id;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufReader, BufWriter, Read, Seek, Write};

const FORMAT: u32 = 1;
const CHUNK: usize = 1024 * 1024;
const MAX_CHUNKS: u64 = 512 * 1024;

/// A trusted receipt for one durable checkpoint. Preserve it off-host with
/// the block authority's configuration. It authenticates the exact manifest
/// by content ID and the unchunked catalog by SHA-256.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub format: u32,
    pub repository_id: String,
    pub authority: ConcurrentBackingId,
    pub id: BlockId,
    pub digest: String,
    pub bytes: u64,
    pub chunks: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    repository_id: String,
    authority: ConcurrentBackingId,
    digest: String,
    bytes: u64,
    chunks: Vec<BlockId>,
}

impl Manifest {
    fn receipt(&self, id: BlockId) -> Checkpoint {
        Checkpoint {
            format: self.format,
            repository_id: self.repository_id.clone(),
            authority: self.authority,
            id,
            digest: self.digest.clone(),
            bytes: self.bytes,
            chunks: self.chunks.len() as u64,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
enum Record {
    Catalog {
        format: u32,
        repository_id: String,
        authority: String,
        next_range: u64,
        revision_high: u64,
        head_high: u64,
    },
    Revision {
        id: u64,
        root: String,
        parent: Option<u64>,
        second: Option<u64>,
        message: String,
        created_ms: u64,
        origin: Option<u64>,
        lineage: Option<u64>,
    },
    Head {
        id: u64,
        name: String,
        revision: u64,
        snapshot: bool,
        floor: u64,
        ceiling: u64,
        fence: u64,
    },
    Page {
        id: String,
        data: String,
    },
}

// Largest referenced end offset of each immutable block across all revisions.
type Payloads = BTreeMap<BlockId, u64>;

fn invalid() -> FsError {
    backend_error("invalid branch checkpoint or missing catalog data")
}

fn check_provider(blocks: &impl BlockStore) -> Result<()> {
    require_unwrapped(blocks)?;
    if !blocks.durable() || !blocks.uses_sha256_block_ids() {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_message("checkpoints require durable external SHA-256 block storage"));
    }
    Ok(())
}

fn is_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_id(id: &BlockId) -> bool {
    id.0.strip_prefix('b').is_some_and(|s| is_hex(s, 64))
}

fn validate_receipt(receipt: &Checkpoint) -> Result<()> {
    if receipt.format != FORMAT {
        return Err(FsError::new(ErrorCode::Enotsup));
    }
    ConcurrentBackingId::from_bytes(receipt.authority.as_bytes())?;
    if !is_hex(&receipt.repository_id, 32)
        || !valid_id(&receipt.id)
        || !is_hex(&receipt.digest, 64)
        || receipt.bytes == 0
        || receipt.bytes.div_ceil(CHUNK as u64) != receipt.chunks
        || receipt.chunks > MAX_CHUNKS
    {
        return Err(invalid());
    }
    Ok(())
}

async fn fetch(blocks: &impl BlockStore, id: &BlockId) -> Result<Vec<u8>> {
    if !valid_id(id) {
        return Err(invalid());
    }
    let data = blocks.get_for_migration(id).await?;
    if content_id(&data) != *id {
        return Err(invalid());
    }
    Ok(data)
}

async fn verify_payloads(blocks: &impl BlockStore, payloads: Payloads) -> Result<()> {
    for (id, end) in payloads {
        if (fetch(blocks, &id).await?.len() as u64) < end {
            return Err(invalid());
        }
    }
    Ok(())
}

async fn put(blocks: &impl BlockStore, bytes: &[u8]) -> Result<BlockId> {
    let id = blocks.put(bytes).await?;
    if content_id(bytes) != id {
        return Err(invalid());
    }
    Ok(id)
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Export the clean catalog as of one SQLite transaction. Later changes
    /// require another checkpoint. Keep the receipt and the complete external
    /// backing, including blocks no longer reachable from current heads.
    pub async fn checkpoint(&self) -> Result<Checkpoint> {
        self.export_checkpoint(false).await
    }

    /// Export the published catalog while writers are mounted. Unpublished
    /// edits and local journals are outside the recovery point. The read
    /// transaction keeps a stable view without taking SQLite's writer lock.
    pub async fn checkpoint_published(&self) -> Result<Checkpoint> {
        self.export_checkpoint(true).await
    }

    async fn export_checkpoint(&self, live: bool) -> Result<Checkpoint> {
        if self.catalog.local {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_message("a local-only repository cannot produce a remote checkpoint"));
        }
        check_provider(&self.blocks)?;
        let pin = self.pin(false)?;
        let authority = self.authority;
        let repository_id = self.catalog.id.clone();
        self.blocks.verify_concurrent_backing(authority).await?;
        let ((mut file, payloads, bytes), _pin) = if live {
            let path = self.catalog.dir.join(CATALOG);
            blocking(move || {
                let mut db = connect(&path)?;
                let tx = db.transaction().map_err(backend_error)?;
                let result = capture(&tx, &repository_id, authority)?;
                tx.commit().map_err(backend_error)?;
                Ok((result, pin))
            })
            .await?
        } else {
            self.transaction(move |db| {
                maintenance_idle(db)?;
                Ok((capture(db, &repository_id, authority)?, pin))
            })
            .await?
        };
        self.blocks.flush().await?;
        verify_payloads(&self.blocks, payloads).await?;
        let mut chunks = Vec::new();
        let mut hash = Sha256::new();
        let mut remaining = bytes;
        while remaining > 0 {
            let size = remaining.min(CHUNK as u64) as usize;
            let (next, data) = blocking(move || {
                let mut data = vec![0; size];
                file.read_exact(&mut data).map_err(backend_error)?;
                Ok((file, data))
            })
            .await?;
            file = next;
            hash.update(&data);
            chunks.push(put(&self.blocks, &data).await?);
            remaining -= size as u64;
        }
        self.blocks.flush().await?;
        self.blocks.verify_concurrent_backing(authority).await?;
        for id in &chunks {
            fetch(&self.blocks, id).await?;
        }
        let manifest = Manifest {
            format: FORMAT,
            repository_id: self.catalog.id.clone(),
            authority,
            bytes,
            digest: format!("{:x}", hash.finalize()),
            chunks,
        };
        let data = serde_json::to_vec(&manifest).map_err(backend_error)?;
        let id = put(&self.blocks, &data).await?;
        self.blocks.flush().await?;
        fetch(&self.blocks, &id).await?;
        self.blocks.verify_concurrent_backing(authority).await?;
        Ok(manifest.receipt(id))
    }

    /// Recover from a trusted receipt into a nonexistent directory. The parent
    /// must exist. Recovery never provisions an authority, uploads blocks,
    /// replaces an existing repository, or reinstates its writer leases.
    pub async fn recover_checkpoint(
        path: impl AsRef<Path>,
        blocks: B,
        receipt: &Checkpoint,
    ) -> Result<Self> {
        check_provider(&blocks)?;
        if blocks.repository_id().is_some() {
            return Err(FsError::new(ErrorCode::Exdev)
                .with_message("bind the cache after recovering the new repository"));
        }
        validate_receipt(receipt)?;
        let path = path.as_ref().to_owned();
        let (target, stage) = blocking(move || stage_at(&path)).await?;
        blocks.verify_concurrent_backing(receipt.authority).await?;
        let data = fetch(&blocks, &receipt.id).await?;
        let manifest: Manifest = serde_json::from_slice(&data).map_err(backend_error)?;
        if manifest.receipt(receipt.id.clone()) != *receipt {
            return Err(invalid());
        }
        let mut hash = Sha256::new();
        let mut remaining = receipt.bytes;
        let mut file = blocking(|| tempfile::tempfile().map_err(backend_error)).await?;
        for id in manifest.chunks {
            let data = fetch(&blocks, &id).await?;
            if data.len() as u64 != remaining.min(CHUNK as u64) {
                return Err(invalid());
            }
            remaining -= data.len() as u64;
            hash.update(&data);
            file = blocking(move || {
                file.write_all(&data).map_err(backend_error)?;
                Ok(file)
            })
            .await?;
        }
        if remaining != 0 || format!("{:x}", hash.finalize()) != receipt.digest {
            return Err(invalid());
        }
        let expected = receipt.clone();
        let (stage, payloads) = blocking(move || {
            file.rewind().map_err(backend_error)?;
            let payloads = hydrate(stage.path(), file, &expected)?;
            Ok((stage, payloads))
        })
        .await?;
        verify_payloads(&blocks, payloads).await?;
        blocks.verify_concurrent_backing(receipt.authority).await?;
        let dir = blocking(move || publish(&target, stage)).await?;
        Self::open_with(dir, blocks).await
    }
}

fn capture(
    db: &Connection,
    id: &str,
    binding: ConcurrentBackingId,
) -> Result<(File, Payloads, u64)> {
    let header = db.query_row(
        "SELECT format,repository,authority,next_range,
         (SELECT seq FROM sqlite_sequence WHERE name='revisions'),
         (SELECT seq FROM sqlite_sequence WHERE name='heads')
         FROM repository WHERE singleton=1 AND local=0 AND repository=?1 AND authority=?2 AND format=?3",
        params![id, binding.to_hex(), FORMAT],
        |r| Ok(Record::Catalog {
            format: r.get(0)?, repository_id: r.get(1)?, authority: r.get(2)?,
            next_range: r.get(3)?, revision_high: r.get(4)?, head_high: r.get(5)?,
        })
    ).map_err(backend_error)?;
    if !is_hex(id, 32) {
        return Err(invalid());
    }
    let payloads = validate_graph(db)?;
    let mut out = BufWriter::new(tempfile::tempfile().map_err(backend_error)?);
    write_record(&mut out, header)?;
    export(
        db,
        &mut out,
        "SELECT id,root,parent,second,message,created_ms,origin,lineage FROM revisions ORDER BY id",
        |r| {
            Ok(Record::Revision {
                id: r.get(0)?,
                root: r.get(1)?,
                parent: r.get(2)?,
                second: r.get(3)?,
                message: r.get(4)?,
                created_ms: r.get(5)?,
                origin: r.get(6)?,
                lineage: r.get(7)?,
            })
        },
    )?;
    export(
        db,
        &mut out,
        "SELECT id,name,revision,snapshot,floor,ceiling,fence FROM heads ORDER BY id",
        |r| {
            Ok(Record::Head {
                id: r.get(0)?,
                name: r.get(1)?,
                revision: r.get(2)?,
                snapshot: r.get(3)?,
                floor: r.get(4)?,
                ceiling: r.get(5)?,
                fence: r.get(6)?,
            })
        },
    )?;
    export(
        db,
        &mut out,
        "SELECT id,CAST(data AS TEXT) FROM branch_pages ORDER BY id",
        |r| {
            Ok(Record::Page {
                id: r.get(0)?,
                data: r.get(1)?,
            })
        },
    )?;
    out.flush().map_err(backend_error)?;
    let mut file = out.into_inner().map_err(backend_error)?;
    let bytes = file.stream_position().map_err(backend_error)?;
    if bytes.div_ceil(CHUNK as u64) > MAX_CHUNKS {
        return Err(FsError::new(ErrorCode::Eoverflow));
    }
    file.rewind().map_err(backend_error)?;
    Ok((file, payloads, bytes))
}

fn export(
    db: &Connection,
    out: &mut impl Write,
    sql: &str,
    read: fn(&rusqlite::Row<'_>) -> rusqlite::Result<Record>,
) -> Result<()> {
    let mut statement = db.prepare(sql).map_err(backend_error)?;
    for record in statement.query_map([], read).map_err(backend_error)? {
        write_record(out, record.map_err(backend_error)?)?;
    }
    Ok(())
}

fn write_record(out: &mut impl Write, record: Record) -> Result<()> {
    if let Record::Page { id, data } = &record {
        validate_page(id, data)?;
    }
    serde_json::to_writer(&mut *out, &record).map_err(backend_error)?;
    out.write_all(b"\n").map_err(backend_error)
}

// Match the v1 page codec for every stored row, even unreachable pages.
fn validate_page(id: &str, data: &str) -> Result<()> {
    let mut hash = Sha256::new();
    hash.update(b"mount-rs/branch-page/v1\0");
    hash.update(data.as_bytes());
    if format!("{:x}", hash.finalize()) != id {
        return Err(invalid());
    }
    Ok(())
}

fn validate_graph(db: &Connection) -> Result<Payloads> {
    // Only parent edges keep revisions live. An origin is historical
    // provenance and may refer to a revision already swept by collection.
    let bad: bool = db.query_row(
        "SELECT
           EXISTS(SELECT 1 FROM pragma_foreign_key_check)
           OR NOT EXISTS(SELECT 1 FROM heads WHERE name='main' AND snapshot=0)
           OR (SELECT max(id) FROM heads) > (SELECT seq FROM sqlite_sequence WHERE name='heads')
           OR (SELECT max(id) FROM revisions) > (SELECT seq FROM sqlite_sequence WHERE name='revisions')
           OR EXISTS(SELECT 1 FROM revisions r
                LEFT JOIN revisions p ON p.id=r.parent
                LEFT JOIN revisions s ON s.id=r.second
                WHERE r.id<1 OR r.origin<1 OR r.origin>=r.id
                   OR (r.parent IS NULL AND (r.lineage IS NOT NULL OR r.second IS NOT NULL))
                   OR (r.parent IS NOT NULL AND r.lineage IS NOT coalesce(p.lineage,p.id))
                   OR (r.second IS NOT NULL AND r.lineage IS NOT coalesce(s.lineage,s.id)))
           OR EXISTS(SELECT 1 FROM heads
                WHERE id<1 OR snapshot NOT IN (0,1)
                   OR (snapshot=1 AND (floor<>0 OR ceiling<>0)))",
        [], |r| r.get(0)
    ).map_err(backend_error)?;
    if bad {
        return Err(invalid());
    }
    let next: u64 = db
        .query_row(
            "SELECT next_range FROM repository WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(backend_error)?;
    let mut heads = db
        .prepare("SELECT name,snapshot,floor,ceiling FROM heads ORDER BY floor")
        .map_err(backend_error)?;
    let mut start = 2;
    let mut rows = heads.query([]).map_err(backend_error)?;
    while let Some(row) = rows.next().map_err(backend_error)? {
        validate_name(&row.get::<_, String>(0).map_err(backend_error)?)?;
        if !row.get::<_, bool>(1).map_err(backend_error)? {
            let floor = row.get::<_, u64>(2).map_err(backend_error)?;
            let ceiling = row.get::<_, u64>(3).map_err(backend_error)?;
            if floor < start || ceiling <= floor || ceiling > next {
                return Err(invalid());
            }
            start = ceiling;
        }
    }

    let mut payloads = Payloads::new();
    let mut all_roots = Vec::new();
    let mut roots = db
        .prepare(
            "SELECT r.root,min(h.ceiling) FROM revisions r
         LEFT JOIN heads h ON h.revision=r.id AND h.snapshot=0 GROUP BY r.root",
        )
        .map_err(backend_error)?;
    let mut rows = roots.query([]).map_err(backend_error)?;
    while let Some(row) = rows.next().map_err(backend_error)? {
        let root: String = row.get(0).map_err(backend_error)?;
        let ceiling: Option<u64> = row.get(1).map_err(backend_error)?;
        let ns = pages::load(db, &root)?;
        all_roots.push(root);
        if ns.next_inode > ceiling.unwrap_or(next) {
            return Err(invalid());
        }
        for node in ns.nodes.values() {
            if let NodeData::File(file) = &node.data {
                for extent in &file.extents {
                    let end = extent
                        .block_offset
                        .checked_add(extent.length)
                        .ok_or_else(invalid)?;
                    let current = payloads.entry(extent.block.clone()).or_default();
                    *current = (*current).max(end);
                }
            }
        }
    }
    // Namespace materialization uses ordered directory entries. The separate
    // lookup index is also required for lazy read-only path traversal.
    if !pages::live_blocks(db, &all_roots)?
        .iter()
        .eq(payloads.keys())
    {
        return Err(invalid());
    }
    Ok(payloads)
}

fn hydrate(stage: &Path, file: File, receipt: &Checkpoint) -> Result<Payloads> {
    let mut records =
        serde_json::Deserializer::from_reader(BufReader::new(file)).into_iter::<Record>();
    let Some(Record::Catalog {
        format,
        repository_id,
        authority,
        next_range,
        revision_high,
        head_high,
    }) = records.next().transpose().map_err(backend_error)?
    else {
        return Err(invalid());
    };
    if format != receipt.format
        || repository_id != receipt.repository_id
        || authority != receipt.authority.to_hex()
    {
        return Err(invalid());
    }

    let path = stage.join(CATALOG);
    drop(create_file(&path)?);
    let mut db = connect(&path)?;
    let tx = db.transaction().map_err(backend_error)?;
    // Always build the trusted local schema. Copy data only and preserve the
    // new random repository identity generated by initialize.
    let seed = mount_rs_chunked::initial_namespace(&ChunkedOptions::fixed("recover", 4096)?)?;
    let fresh = initialize(&tx, receipt.authority, None, &seed)?;
    if fresh == repository_id {
        return Err(invalid());
    }
    tx.execute_batch("DELETE FROM heads; DELETE FROM revisions; DELETE FROM branch_pages;")
        .map_err(backend_error)?;
    tx.execute(
        "UPDATE repository SET next_range=?1 WHERE singleton=1",
        [next_range],
    )
    .map_err(backend_error)?;
    for record in records {
        match record.map_err(backend_error)? {
            Record::Catalog { .. } => return Err(invalid()),
            Record::Revision {
                id,
                root,
                parent,
                second,
                message,
                created_ms,
                origin,
                lineage,
            } => {
                tx.prepare_cached(
                    "INSERT INTO revisions(id,root,parent,second,message,created_ms,origin,lineage)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                )
                .map_err(backend_error)?
                .execute(params![
                    id, root, parent, second, message, created_ms, origin, lineage
                ])
                .map_err(backend_error)?;
            }
            Record::Head {
                id,
                name,
                revision,
                snapshot,
                floor,
                ceiling,
                fence,
            } => {
                tx.prepare_cached(
                    "INSERT INTO heads(id,name,revision,snapshot,floor,ceiling,fence)
                     VALUES(?1,?2,?3,?4,?5,?6,?7)",
                )
                .map_err(backend_error)?
                .execute(params![id, name, revision, snapshot, floor, ceiling, fence])
                .map_err(backend_error)?;
            }
            Record::Page { id, data } => {
                validate_page(&id, &data)?;
                tx.prepare_cached("INSERT INTO branch_pages(id,data) VALUES(?1,?2)")
                    .map_err(backend_error)?
                    .execute(params![id, data.as_bytes()])
                    .map_err(backend_error)?;
            }
        }
    }
    for (table, high) in [("revisions", revision_high), ("heads", head_high)] {
        if tx
            .execute(
                "UPDATE sqlite_sequence SET seq=?2 WHERE name=?1 AND seq<=?2",
                params![table, high],
            )
            .map_err(backend_error)?
            != 1
        {
            return Err(invalid());
        }
    }
    let payloads = validate_graph(&tx)?;
    tx.commit().map_err(backend_error)?;
    // Switch only after the fully synchronous rollback-journal transaction.
    // Close the final handle so the complete database is in one file.
    db.execute_batch("PRAGMA journal_mode=WAL;")
        .map_err(backend_error)?;
    db.close().map_err(|(_, e)| backend_error(e))?;
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(backend_error)?;
    Ok(payloads)
}

fn stage_at(path: &Path) -> Result<(PathBuf, tempfile::TempDir)> {
    match fs::symlink_metadata(path) {
        Ok(_) => return Err(FsError::new(ErrorCode::Eexist)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(backend_error(e)),
    }
    let name = path.file_name().ok_or_else(invalid)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(backend_error)?;
    let stage = tempfile::tempdir_in(&parent).map_err(backend_error)?;
    Ok((parent.join(name), stage))
}

fn publish(target: &Path, stage: tempfile::TempDir) -> Result<PathBuf> {
    // An exclusive mkdir fences competing recoveries. Link the complete
    // database last and never overwrite an existing file, even in a race.
    #[cfg(unix)]
    let created = {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(target)
    };
    #[cfg(not(unix))]
    let created = fs::create_dir(target);
    created.map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            FsError::new(ErrorCode::Eexist)
        } else {
            backend_error(e)
        }
    })?;
    create_file(&target.join(PIN))?
        .sync_all()
        .map_err(backend_error)?;
    // The retention lock must survive any crash that leaves a visible catalog.
    #[cfg(unix)]
    File::open(target)
        .and_then(|f| f.sync_all())
        .map_err(backend_error)?;
    fs::hard_link(stage.path().join(CATALOG), target.join(CATALOG)).map_err(backend_error)?;
    stage.close().map_err(backend_error)?;
    #[cfg(unix)]
    for dir in [target, target.parent().ok_or_else(invalid)?] {
        File::open(dir)
            .and_then(|f| f.sync_all())
            .map_err(backend_error)?;
    }
    Ok(target.to_owned())
}
