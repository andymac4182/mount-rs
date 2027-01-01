//! The catalog stays on one host. Only authenticated worker Drives handle
//! raw immutable blocks. Operators use separate control Drives, and file
//! clients can only reach ordinary registered filesystem operations.
mod receipts;
use super::*;
use crate::branches::{BranchCommand, BranchService};
use crate::catalog::CatalogSnapshot;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use mount_rs_branches::{Head, Repository};
use mount_rs_core::storage::{
    BlockId, BlockInput, BlockStore, ConcurrentBackingId, MetadataStore, Namespace, NodeData,
    WriterLease,
};
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_remote_protocol::{
    branch_delta,
    worker::{
        BARRIER_BATCH_VERSION, JSON_DELTA_VERSION, Lease, MAX_BATCH, MAX_BLOCK_BYTES,
        MAX_METADATA_BYTES, MAX_PAGED_SNAPSHOT_BYTES, MAX_TTL_MS, PART_BYTES,
        PUBLISH_FLUSH_VERSION, WORKER_VERSION, WorkerReply as Reply, WorkerRequest as Request,
    },
};
use receipts::Receipts;
use serde_json::json;
use std::time::Duration;

type Wire<T> = Result<T, WireError>;
pub(super) type Routes = BTreeMap<String, BTreeMap<String, Arc<dyn Coordinator>>>;

#[async_trait]
pub(super) trait Coordinator: Send + Sync {
    async fn provisioned_view(
        &self,
        _catalog: &CatalogSnapshot,
        _drive: &str,
    ) -> Wire<Arc<dyn FsDriver>> {
        Err(error("EACCES"))
    }

    async fn branch_http(
        &self,
        _catalog: &CatalogSnapshot,
        _identity: &SessionIdentity,
        _command: BranchCommand,
    ) -> Wire<Value> {
        Err(error("EACCES"))
    }

    async fn route(
        &self,
        catalog: &CatalogSnapshot,
        identity: &SessionIdentity,
        operation: &Operation,
        session: &OnceLock<WorkerSession>,
    ) -> Wire<Value>;
}

impl DriveDispatcher {
    pub(super) async fn coordinate(
        &self,
        catalog: &CatalogSnapshot,
        identity: &SessionIdentity,
        drive: &str,
        operation: &Operation,
        handles: &SessionHandles,
    ) -> Wire<Value> {
        if handles.closed.load(Ordering::Acquire) {
            return Err(error("ESTALE"));
        }
        let host = self
            .coordinators
            .get(&identity.partition_id)
            .and_then(|p| p.get(drive))
            .ok_or_else(|| error("EACCES"))?;
        host.route(catalog, identity, operation, &handles.worker)
            .await
    }

    pub(crate) async fn branch_http(
        &self,
        identity: &SessionIdentity,
        control: &str,
        command: BranchCommand,
    ) -> Wire<Value> {
        let catalog = self
            .catalog
            .load_shared_current()
            .await
            .map_err(|_| error("EACCES"))?;
        let partition = &identity.partition_id;
        let definition = catalog
            .partitions
            .get(partition)
            .and_then(|partition| partition.drives.get(control))
            .ok_or_else(|| error("EACCES"))?;
        let registered = self
            .definitions
            .get(partition)
            .and_then(|definitions| definitions.get(control));
        if definition.driver["kind"] != "branch_control" || registered != Some(&definition.driver) {
            return Err(error("EACCES"));
        }
        // Each command checks the grants on its actual operands. A file-only
        // subject does not need an administrative control grant just to route.
        let service = self
            .coordinators
            .get(partition)
            .and_then(|services| services.get(control))
            .ok_or_else(|| error("EACCES"))?;
        service.branch_http(&catalog, identity, command).await
    }

    fn add_coordinator(
        &mut self,
        partition: &str,
        drive: &str,
        definition: Value,
        handler: Arc<dyn Coordinator>,
    ) -> Result<(), &'static str> {
        if self.registered(partition, drive) {
            return Err("duplicate Drive registration");
        }
        self.coordinators
            .entry(partition.to_owned())
            .or_default()
            .insert(drive.to_owned(), handler);
        self.definitions
            .entry(partition.to_owned())
            .or_default()
            .insert(drive.to_owned(), definition);
        Ok(())
    }

    /// Install a control-only endpoint. The control grant is checked before
    /// evaluating the command's additional source and target grants.
    pub fn register_branch_control<B: BlockStore + Clone + 'static>(
        &mut self,
        drive: &str,
        service: Arc<BranchService<B>>,
    ) -> Result<(), &'static str> {
        let partition = service.control_partition(&self.catalog)?;
        let repository = service.repository_id().to_owned();
        self.add_coordinator(
            &partition,
            drive,
            service.control_definition().driver,
            service.clone(),
        )?;
        self.provisioned_repositories
            .entry(partition)
            .or_default()
            .entry(repository)
            .or_insert(service);
        Ok(())
    }

    /// Trusted storage worker only. Never grant this endpoint to a mounted
    /// client. The connection owns the metadata base, upload receipts and
    /// lease for exactly one branch incarnation.
    pub async fn register_branch_worker<B: BlockStore + Clone + 'static>(
        &mut self,
        partition: &str,
        drive: &str,
        repo: Repository<B>,
        selector: &str,
    ) -> Wire<()> {
        let head = repo.named_head(selector).await.map_err(fs_error)?;
        if head.snapshot {
            return Err(error("EROFS"));
        }
        let definition = json!({"kind":"branch_worker", "repository":repo.repository_id(),
            "name":head.name, "id":head.id});
        self.add_coordinator(
            partition,
            drive,
            definition,
            Arc::new(WorkerDrive {
                repo,
                head,
                tag: Arc::new(()),
            }),
        )
        .map_err(|_| error("EEXIST"))
    }
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> Coordinator for BranchService<B> {
    async fn provisioned_view(
        &self,
        catalog: &CatalogSnapshot,
        drive: &str,
    ) -> Wire<Arc<dyn FsDriver>> {
        BranchService::provisioned_view(self, catalog, drive).await
    }

    async fn branch_http(
        &self,
        catalog: &CatalogSnapshot,
        identity: &SessionIdentity,
        command: BranchCommand,
    ) -> Wire<Value> {
        self.execute_as(catalog, identity, command).await
    }

    async fn route(
        &self,
        catalog: &CatalogSnapshot,
        identity: &SessionIdentity,
        operation: &Operation,
        _: &OnceLock<WorkerSession>,
    ) -> Wire<Value> {
        if operation.name != OperationName::BranchControl {
            return Err(error("EACCES"));
        }
        let command: BranchCommand =
            serde_json::from_value(operation.body.clone()).map_err(|_| error("EINVAL"))?;
        self.execute_as(catalog, identity, command).await
    }
}

struct WorkerDrive<B> {
    repo: Repository<B>,
    head: Head,
    tag: Arc<()>,
}

pub(super) struct WorkerSession {
    tag: Arc<()>,
    revision: u64,
    state: TurnLock<Option<Owner>>,
}

struct Owner {
    metadata: Arc<dyn MetadataStore>,
    blocks: Arc<dyn BlockStore>,
    token: WriterLease,
    base: Option<(u64, Namespace)>,
    snapshot_bound: usize,
    outgoing: Option<Transfer>,
    paged: bool,
    outgoing_pages: Option<SnapshotTransfer>,
    incoming: Option<Transfer>,
    // References are admitted from one pinned head and this worker's
    // successful uploads. Open unlinked files can still read old blocks.
    readable: Receipts,
}

struct Transfer {
    revision: u64,
    bytes: Vec<u8>,
    total: usize,
    offset: usize,
}

fn stale() -> WireError {
    error("ESTALE")
}
fn invalid() -> WireError {
    error("EINVAL")
}

fn ttl(ms: u64) -> Wire<Duration> {
    if !(1..=MAX_TTL_MS).contains(&ms) {
        return Err(invalid());
    }
    Ok(Duration::from_millis(ms))
}

impl Owner {
    fn check(&self, lease: &Lease) -> Wire<()> {
        if lease.owner != self.token.owner
            || lease.fence != self.token.fence
            || lease.expires_at_ms != self.token.expires_at_ms
        {
            return Err(stale());
        }
        Ok(())
    }
    async fn current(&self) -> Wire<()> {
        if !self
            .metadata
            .fenced_flush()
            .ok_or_else(stale)?
            .flush_if_current(Arc::new(self.token.clone()))
            .await
            .map_err(fs_error)?
        {
            return Err(stale());
        }
        Ok(())
    }
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> Coordinator for WorkerDrive<B> {
    async fn route(
        &self,
        catalog: &CatalogSnapshot,
        _: &SessionIdentity,
        operation: &Operation,
        session: &OnceLock<WorkerSession>,
    ) -> Wire<Value> {
        if operation.name != OperationName::BranchWorker {
            return Err(error("EACCES"));
        }
        let request = serde_json::from_value(operation.body.clone()).map_err(|_| invalid())?;
        let session = session.get_or_init(|| WorkerSession {
            tag: self.tag.clone(),
            revision: catalog.revision,
            state: TurnLock::default(),
        });
        if !Arc::ptr_eq(&session.tag, &self.tag) || session.revision != catalog.revision {
            return Err(stale());
        }
        encode(self.handle(session, request).await?)
    }
}

impl<B: BlockStore + Clone + 'static> WorkerDrive<B> {
    fn selector(&self) -> String {
        format!("{}#{}", self.head.name, self.head.id)
    }

    async fn handle(&self, session: &WorkerSession, req: Request) -> Wire<Reply> {
        if let Request::Describe { version } = req {
            if !matches!(
                version,
                WORKER_VERSION | BARRIER_BATCH_VERSION | PUBLISH_FLUSH_VERSION | JSON_DELTA_VERSION
            ) {
                return Err(error("ENOTSUP"));
            }
            self.repo
                .named_head(&self.selector())
                .await
                .map_err(fs_error)?;
            self.repo.verify_worker_backing().await.map_err(fs_error)?;
            return Ok(Reply::Description {
                version,
                repository: self.repo.repository_id().into(),
                authority: self.repo.authority().to_hex(),
                branch_id: self.head.id,
                name: self.head.name.clone(),
            });
        }

        let mut state = session.state.lock().await;
        if let Request::Acquire { owner, ttl_ms } = req {
            if owner.is_empty() || owner.len() > 256 || owner.chars().any(char::is_control) {
                return Err(invalid());
            }
            if state.is_some() {
                return Err(error("EBUSY"));
            }
            let duration = ttl(ttl_ms)?;
            let (metadata, blocks) = self
                .repo
                .worker_stores(&self.selector())
                .await
                .map_err(fs_error)?;
            // Both candidates can finish worker_stores before either
            // claims the lease. A proven acquisition conflict must use
            // the same busy response as a later contender. Do not change
            // EAGAIN for publication conflicts or retry an unknown grant.
            let token = metadata
                .acquire_writer(&owner, duration)
                .await
                .map_err(|err| {
                    if err.code == mount_rs_core::ErrorCode::Eagain {
                        error("EBUSY")
                    } else {
                        fs_error(err)
                    }
                })?;
            let lease = Lease::from(&token);
            *state = Some(Owner {
                metadata: Arc::new(metadata),
                blocks: Arc::new(blocks),
                token,
                base: None,
                snapshot_bound: 0,
                outgoing: None,
                paged: false,
                outgoing_pages: None,
                incoming: None,
                readable: Receipts::default(),
            });
            return Ok(Reply::Granted { lease });
        }

        let active = state.as_mut().ok_or_else(stale)?;
        // Check coordinator time even for a continuation or an immutable
        // read. A stale connection must never extend a transfer across an
        // ownership change. Metadata commits also recheck the exact token
        // inside the same transaction as the new head.
        if !matches!(req, Request::Release { .. })
            && std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| stale())?
                .as_millis()
                >= u128::from(active.token.expires_at_ms)
        {
            return Err(stale());
        }
        match req {
            Request::Describe { .. } | Request::Acquire { .. } => Err(invalid()),
            Request::Renew { lease, ttl_ms } => {
                active.check(&lease)?;
                active.token = active
                    .metadata
                    .renew_writer(&active.token, ttl(ttl_ms)?)
                    .await
                    .map_err(fs_error)?;
                Ok(Reply::Granted {
                    lease: Lease::from(&active.token),
                })
            }
            Request::Release { lease } => {
                active.check(&lease)?;
                active
                    .metadata
                    .release_writer(&active.token)
                    .await
                    .map_err(fs_error)?;
                *state = None;
                Ok(Reply::Done)
            }
            Request::FlushCurrent { lease, authority } => {
                active.check(&lease)?;
                if let Some(expected) = &authority
                    && expected != &self.repo.authority().to_hex()
                {
                    return Err(stale());
                }
                active.blocks.flush().await.map_err(fs_error)?;
                if authority.is_some() {
                    self.repo.verify_worker_backing().await.map_err(fs_error)?;
                }
                // Recheck the branch incarnation, exact token and expiry
                // after both I/O operations, even if they ran very slowly.
                active.current().await?;
                Ok(Reply::Done)
            }
            Request::Flush => {
                active.blocks.flush().await.map_err(fs_error)?;
                active.current().await?;
                Ok(Reply::Done)
            }
            Request::Load { known } => active.load(known, false).await,
            Request::Continue { revision, offset } => active.segment(revision, offset),
            Request::LoadPaged { known } => active.load(known, true).await,
            Request::ContinuePaged { revision, offset } => active.next_page(revision, offset).await,
            Request::PublishJson {
                expected,
                lease,
                data,
                flush_blocks,
            } => {
                active.check(&lease)?;
                let authority = flush_blocks.then(|| self.repo.authority());
                active
                    .publish(expected, 0, data.len(), data, true, authority)
                    .await
            }
            Request::Publish {
                expected,
                lease,
                offset,
                total,
                data,
                flush_blocks,
            } => {
                active.check(&lease)?;
                let authority = flush_blocks.then(|| self.repo.authority());
                active
                    .publish(expected, offset, total, data, false, authority)
                    .await
            }
            Request::Get { id } => {
                let key = BlockId(id);
                if !active.readable.covers(&key, 0) {
                    active
                        .readable
                        .check_older([(key.clone(), 0)].into())
                        .await?;
                }
                // An immutable read can overlap a write or another read.
                let store = active.blocks.clone();
                let _pin = active.metadata.clone();
                drop(state);
                let bytes = store.get(&key).await.map_err(fs_error)?;
                if bytes.len() > MAX_BLOCK_BYTES {
                    return Err(error("EFBIG"));
                }
                Ok(Reply::Block {
                    data: STANDARD.encode(bytes),
                })
            }
            Request::Put {
                blocks,
                authority,
                barrier,
            } => {
                if let Some(expected) = authority {
                    if expected != self.repo.authority().to_hex() {
                        return Err(stale());
                    }
                    self.repo.verify_worker_backing().await.map_err(fs_error)?;
                }
                active.put(blocks, barrier).await
            }
        }
    }
}

#[derive(Default)]
struct Snapshot(Vec<u8>);

impl std::io::Write for Snapshot {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_METADATA_BYTES - self.0.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn snapshot(ns: &Namespace) -> Wire<Vec<u8>> {
    let mut buf = Snapshot::default();
    serde_json::to_writer(&mut buf, ns).map_err(|_| error("EFBIG"))?;
    Ok(buf.0)
}

struct SnapshotPage {
    bytes: Vec<u8>,
    done: bool,
}

struct SnapshotTransfer {
    revision: u64,
    offset: usize,
    pages: tokio::sync::mpsc::Receiver<Wire<SnapshotPage>>,
}

struct SnapshotWriter {
    total: usize,
    limit: usize,
    bytes: Vec<u8>,
    pages: Option<tokio::sync::mpsc::Sender<Wire<SnapshotPage>>>,
}

impl SnapshotWriter {
    fn send(&mut self, done: bool) -> std::io::Result<()> {
        if let Some(pages) = &self.pages {
            // An idle session must not pin a blocking worker after even the
            // longest lease could have expired. Drop the producer on expiry.
            tokio::runtime::Handle::current()
                .block_on(pages.send_timeout(
                    Ok(SnapshotPage {
                        bytes: std::mem::take(&mut self.bytes),
                        done,
                    }),
                    Duration::from_millis(MAX_TTL_MS),
                ))
                .map_err(|_| std::io::ErrorKind::BrokenPipe)?;
        }
        Ok(())
    }
}

impl std::io::Write for SnapshotWriter {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let len = bytes.len();
        if len > self.limit - self.total {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.total += len;
        if self.pages.is_some() {
            while !bytes.is_empty() {
                let take = bytes.len().min(PART_BYTES - self.bytes.len());
                let (part, rest) = bytes.split_at(take);
                self.bytes.extend_from_slice(part);
                bytes = rest;
                if self.bytes.len() == PART_BYTES {
                    self.send(false)?;
                }
            }
        }
        Ok(len)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SnapshotTransfer {
    fn start(revision: u64, namespace: Namespace) -> Self {
        let (tx, pages) = tokio::sync::mpsc::channel(1);
        tokio::task::spawn_blocking(move || {
            let mut writer = SnapshotWriter {
                total: 0,
                limit: MAX_PAGED_SNAPSHOT_BYTES,
                bytes: Vec::new(),
                pages: Some(tx.clone()),
            };
            match serde_json::to_writer(&mut writer, &namespace) {
                Ok(()) => {
                    let _ = writer.send(true);
                }
                Err(err) if err.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) => {
                    let _ = tokio::runtime::Handle::current().block_on(
                        tx.send_timeout(Err(error("EFBIG")), Duration::from_millis(MAX_TTL_MS)),
                    );
                }
                Err(_) => {}
            }
        });
        Self {
            revision,
            offset: 0,
            pages,
        }
    }
}

impl Owner {
    async fn load(&mut self, known: Option<u64>, paged: bool) -> Wire<Reply> {
        self.current().await?;
        self.incoming = None;
        // An abandoned transfer cannot satisfy the known-revision shortcut.
        let legacy_pending = self.outgoing.take().is_some();
        let paged_pending = self.outgoing_pages.take().is_some();
        if legacy_pending || paged_pending {
            self.base = None;
        }
        let loaded = self.metadata.load().await.map_err(fs_error)?;
        // Do not hand an expired worker a different owner's new head.
        self.current().await?;
        let revision = loaded.revision;
        if known == Some(revision) && self.base.as_ref().is_some_and(|(id, _)| *id == revision) {
            return Ok(Reply::Unchanged { revision });
        }
        let ns = loaded.namespace.ok_or_else(stale)?;
        ns.validate().map_err(fs_error)?;
        for (_, node) in &ns.nodes {
            if let NodeData::File(layout) = &node.data {
                for ext in &layout.extents {
                    let end = ext
                        .block_offset
                        .checked_add(ext.length)
                        .ok_or_else(invalid)?;
                    if end > MAX_BLOCK_BYTES as u64 {
                        return Err(error("EFBIG"));
                    }
                    self.readable.insert(ext.block.clone(), end);
                    self.readable.trim().await?;
                }
            }
        }
        if paged {
            self.outgoing_pages = Some(SnapshotTransfer::start(revision, ns.clone()));
            self.base = Some((revision, ns));
            self.paged = true;
            return self.next_page(revision, 0).await;
        }
        let bytes = snapshot(&ns)?;
        self.paged = false;
        self.snapshot_bound = bytes.len();
        self.outgoing = Some(Transfer {
            revision,
            total: bytes.len(),
            bytes,
            offset: 0,
        });
        self.base = Some((revision, ns));
        self.segment(revision, 0)
    }

    async fn next_page(&mut self, revision: u64, offset: usize) -> Wire<Reply> {
        let transfer = self.outgoing_pages.as_mut().ok_or_else(stale)?;
        if transfer.revision != revision || transfer.offset != offset {
            return Err(stale());
        }
        let page = match transfer.pages.recv().await.unwrap_or_else(|| Err(stale())) {
            Ok(page) => page,
            Err(error) => {
                self.outgoing_pages = None;
                self.base = None;
                return Err(error);
            }
        };
        transfer.offset += page.bytes.len();
        if page.done {
            self.snapshot_bound = transfer.offset;
            self.outgoing_pages = None;
        }
        Ok(Reply::MetadataPage {
            revision,
            offset,
            done: page.done,
            data: STANDARD.encode(page.bytes),
        })
    }

    fn segment(&mut self, revision: u64, offset: usize) -> Wire<Reply> {
        let transfer = self.outgoing.as_mut().ok_or_else(stale)?;
        if transfer.revision != revision || offset != transfer.offset || offset >= transfer.total {
            return Err(stale());
        }
        let total = transfer.total;
        let end = total.min(offset + PART_BYTES);
        let data = STANDARD.encode(&transfer.bytes[offset..end]);
        transfer.offset = end;
        if end == total {
            self.outgoing = None;
        }
        Ok(Reply::Metadata {
            revision,
            offset,
            total,
            data,
        })
    }

    async fn put(&mut self, encoded: Vec<String>, barrier: bool) -> Wire<Reply> {
        if encoded.is_empty() || encoded.len() > MAX_BATCH {
            return Err(invalid());
        }
        self.readable.trim().await?;
        let mut room = MAX_BLOCK_BYTES;
        let mut blocks = Vec::with_capacity(encoded.len());
        for data in encoded {
            if data.len() > room.div_ceil(3) * 4 {
                return Err(error("EFBIG"));
            }
            let bytes = STANDARD.decode(data).map_err(|_| invalid())?;
            room = room
                .checked_sub(bytes.len())
                .ok_or_else(|| error("EFBIG"))?;
            blocks.push(bytes);
        }
        self.current().await?;
        let mut grouped = None;
        if let Some(writer) = self.blocks.shared_writer()
            && writer.accepts_batches()
        {
            let input: Vec<_> = blocks
                .iter()
                .map(|bytes| BlockInput::Borrowed(bytes))
                .collect();
            grouped = if barrier {
                writer.try_put_barrier_batch(None, &input).await
            } else {
                writer.try_put_batch(&input).await
            }
            .map_err(fs_error)?;
        }
        let ids = if let Some(ids) = grouped {
            ids
        } else {
            let mut ids = Vec::with_capacity(blocks.len());
            for bytes in &blocks {
                ids.push(self.blocks.put(bytes).await.map_err(fs_error)?);
            }
            ids
        };
        if ids.len() != blocks.len() {
            return Err(error("EIO"));
        }
        if !self.blocks.put_includes_flush_barrier() {
            self.blocks.flush().await.map_err(fs_error)?;
        }
        for (id, bytes) in ids.iter().zip(blocks) {
            self.readable.insert(id.clone(), bytes.len() as u64);
        }
        Ok(Reply::Stored {
            ids: ids.into_iter().map(|id| id.0).collect(),
        })
    }

    async fn publish(
        &mut self,
        expected: u64,
        offset: usize,
        total: usize,
        data: String,
        plain_json: bool,
        flush_authority: Option<ConcurrentBackingId>,
    ) -> Wire<Reply> {
        let (revision, base) = self.base.as_ref().ok_or_else(stale)?;
        if expected != *revision || self.outgoing.is_some() || self.outgoing_pages.is_some() {
            return Err(stale());
        }
        let limit = if plain_json {
            PART_BYTES
        } else {
            PART_BYTES.div_ceil(3) * 4
        };
        if total == 0 || total > MAX_METADATA_BYTES || offset >= total || data.len() > limit {
            return Err(invalid());
        }
        let bytes = if plain_json {
            data.into_bytes()
        } else {
            STANDARD.decode(data).map_err(|_| invalid())?
        };
        if bytes.len() != PART_BYTES.min(total - offset) {
            return Err(invalid());
        }
        let delta = if offset == 0 && bytes.len() == total {
            self.incoming = None;
            bytes
        } else {
            if offset == 0 {
                self.incoming = Some(Transfer {
                    revision: expected,
                    bytes: Vec::new(),
                    total,
                    offset: 0,
                });
            }
            let transfer = self.incoming.as_mut().ok_or_else(stale)?;
            if transfer.revision != expected || transfer.total != total || transfer.offset != offset
            {
                return Err(stale());
            }
            transfer.bytes.extend_from_slice(&bytes);
            transfer.offset += bytes.len();
            if transfer.offset < total {
                if flush_authority.is_some() {
                    self.incoming = None;
                    return Err(invalid());
                }
                return Ok(Reply::Accepted {
                    offset: transfer.offset,
                });
            }
            self.incoming.take().ok_or_else(stale)?.bytes
        };
        let next = branch_delta::apply_to_validated_base(base, &delta).map_err(fs_error)?;
        // No transfer can reassign the root, reuse an inode from before this
        // branch's allocation range or publish a dangling immutable block.
        if next.root != base.root
            || next.next_inode < base.next_inode
            || next.default_chunker != base.default_chunker
            || next.default_uid != base.default_uid
            || next.default_gid != base.default_gid
            || next.umask != base.umask
        {
            return Err(invalid());
        }
        let mut missing = BTreeMap::<BlockId, u64>::new();
        if !base.nodes.changes(&next.nodes, |id, old, new| {
            let Some(node) = new else {
                return true;
            };
            if old.is_none() && id < base.next_inode {
                return false;
            }
            if let Some(old) = old
                && std::mem::discriminant(&old.data) != std::mem::discriminant(&node.data)
            {
                return false;
            }
            match &node.data {
                NodeData::File(layout) => layout.extents.iter().all(|ext| {
                    let Some(end) = ext.block_offset.checked_add(ext.length) else {
                        return false;
                    };
                    if !self.readable.covers(&ext.block, end) {
                        let prior = missing.entry(ext.block.clone()).or_default();
                        *prior = (*prior).max(end);
                    }
                    true
                }),
                _ => true,
            }
        }) {
            return Err(error("EACCES"));
        }
        self.readable.check_older(missing).await?;

        // Each patch carries all new data, and references unchanged slices
        // at most once. Allow for the longer object wrappers and map keys in
        // the snapshot. Recount near the limit before admitting the revision.
        let estimate = self
            .snapshot_bound
            .saturating_add(delta.len().saturating_mul(4))
            .saturating_add(1024);
        let limit = if self.paged {
            MAX_PAGED_SNAPSHOT_BYTES
        } else {
            MAX_METADATA_BYTES
        };
        let bound = if estimate > limit {
            let count = next.clone();
            tokio::task::spawn_blocking(move || {
                let mut counter = SnapshotWriter {
                    total: 0,
                    limit,
                    bytes: Vec::new(),
                    pages: None,
                };
                serde_json::to_writer(&mut counter, &count).map_err(|_| error("EFBIG"))?;
                Ok::<_, WireError>(counter.total)
            })
            .await
            .map_err(|_| error("EIO"))??
        } else {
            estimate
        };
        // Before a receipt is available the corresponding PUT has already
        // flushed. SQLite rechecks the exact fence and head after storing
        // the pages, within the same transaction as advancing the head.
        if let Some(authority) = flush_authority {
            self.blocks
                .flush_for_commit(Some(authority))
                .await
                .map_err(fs_error)?;
        }
        let revision = self
            .metadata
            .publish(expected, &self.token, next.clone())
            .await
            .map_err(fs_error)?;
        self.base = Some((revision, next));
        self.snapshot_bound = bound;
        Ok(Reply::Published { revision })
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use std::io::Write;

    #[tokio::test]
    async fn snapshot_writer_bounds_each_page_and_completes_exact_boundary() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let writer = tokio::task::spawn_blocking(move || {
            let mut writer = SnapshotWriter {
                total: 0,
                limit: PART_BYTES * 2,
                bytes: Vec::new(),
                pages: Some(tx),
            };
            writer.write_all(&vec![1; PART_BYTES - 1]).unwrap();
            writer.write_all(&vec![2; PART_BYTES + 1]).unwrap();
            assert_eq!(
                writer.write_all(&[3]).unwrap_err().kind(),
                std::io::ErrorKind::FileTooLarge
            );
            writer.send(true).unwrap();
        });
        let first = rx.recv().await.unwrap().unwrap();
        assert!(!first.done);
        assert_eq!(first.bytes.len(), PART_BYTES);
        assert_eq!(first.bytes.last(), Some(&2));
        let second = rx.recv().await.unwrap().unwrap();
        assert!(!second.done);
        assert_eq!(second.bytes, vec![2; PART_BYTES]);
        let last = rx.recv().await.unwrap().unwrap();
        assert!(last.done);
        assert!(last.bytes.is_empty());
        writer.await.unwrap();
    }
}
