//! The only mutable object is the catalog root. Its bounded hot tail lets a
//! small pack commit without a separate index-object upload. Full tail pages
//! become immutable and can be reused by later catalog generations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use mount_rs_core::storage::{BlockId, ConcurrentBackingId};
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::{GetOptions, GetResult, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use super::{
    HEADER_LEN, MAX_ATTEMPTS, MAX_BYTES, PackedBlockStore, canonical, contended, io, stale, unique,
    validate_id,
};

const PAGE_CAPACITY: usize = 1024;
const MAX_PAGE_BYTES: usize = 256 * 1024;
pub(super) const MAX_ROOT_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Location {
    pub key: String,
    pub offset: u64,
    pub length: u64,
}

pub(super) type Rows = BTreeMap<BlockId, Location>;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    authority: String,
    generation: u64,
    pages: BTreeMap<String, String>,
    tail: Rows,
}

struct RootRead {
    root: Root,
    binding: ConcurrentBackingId,
    version: UpdateVersion,
}

#[derive(Clone)]
pub(super) struct Catalog {
    root: Root,
    binding: ConcurrentBackingId,
    version: UpdateVersion,
    pages: BTreeMap<String, Arc<Rows>>,
}

impl Catalog {
    pub fn binding(&self) -> ConcurrentBackingId {
        self.binding
    }

    pub fn generation(&self) -> u64 {
        self.root.generation
    }

    pub fn lookup(&self, id: &BlockId) -> Option<&Location> {
        self.root
            .tail
            .get(id)
            .or_else(|| self.pages.values().find_map(|page| page.get(id)))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&BlockId, &Location)> {
        self.root
            .tail
            .iter()
            .chain(self.pages.values().flat_map(|page| page.iter()))
    }

    pub fn page_keys(&self) -> impl Iterator<Item = &String> {
        self.pages.keys()
    }
}

impl PackedBlockStore {
    pub(super) fn catalog_path(&self) -> object_store::path::Path {
        self.inner.prefix.clone().join("catalog")
    }

    /// Branch binding checks depend only on the catalog root. Opening or
    /// forking a repository never has to fetch its packed block directory.
    pub(super) async fn authority(&self, create: bool) -> Result<ConcurrentBackingId> {
        let cached = self.inner.cached.lock().unwrap().clone();
        match self.read_root(create, cached.as_deref()).await? {
            Some(header) => Ok(header.binding),
            None => cached.map(|known| known.binding).ok_or_else(corrupt),
        }
    }

    /// None is an authoritative conditional GET match on the cached root.
    async fn read_root(&self, create: bool, cached: Option<&Catalog>) -> Result<Option<RootRead>> {
        for _ in 0..MAX_ATTEMPTS {
            let already_bound = self.inner.identity.get().is_some();
            let etag = cached
                .filter(|_| self.inner.local_root.is_none())
                .and_then(|s| s.version.e_tag.clone());
            let options = GetOptions::new().with_if_none_match(etag);
            self.inner.stats.index_gets.fetch_add(1, Ordering::Relaxed);
            let result = match self
                .inner
                .store
                .get_opts(&self.catalog_path(), options)
                .await
            {
                Ok(result) => result,
                Err(object_store::Error::NotModified { .. }) => {
                    return Ok(None);
                }
                Err(object_store::Error::NotFound { .. }) if already_bound => {
                    return Err(stale());
                }
                Err(object_store::Error::NotFound { .. })
                    if self.inner.identity.get().is_some() =>
                {
                    // Another clone initialized the authority during this GET.
                    continue;
                }
                Err(object_store::Error::NotFound { .. }) if create => {
                    let root = Root {
                        authority: unique(),
                        generation: 1,
                        pages: BTreeMap::new(),
                        tail: Rows::new(),
                    };
                    let _ = self.commit(&root, PutMode::Create).await?;
                    // Always read the winner, including after a successful create.
                    continue;
                }
                Err(error) => return Err(io(error)),
            };
            let mut version = UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            };
            if version.e_tag.is_none() && version.version.is_none() {
                return Err(FsError::enotsup("versioned pack index"));
            }
            let data = self.read_index(result, MAX_ROOT_BYTES).await?;
            if self.inner.local_root.is_some() {
                version.e_tag = Some(hex::encode(Sha256::digest(&data)));
                // LocalFileSystem's stat ETag is unsuitable for CAS. A digest
                // match covers the entire catalog, including the generation.
                if cached.is_some_and(|known| known.version == version) {
                    return Ok(None);
                }
            }
            let root: Root = decode(&data)?;
            let binding = ConcurrentBackingId::from_hex(&root.authority).map_err(|_| corrupt())?;
            if *self.inner.identity.get_or_init(|| binding) != binding {
                return Err(stale());
            }
            if root.generation == 0 || root.tail.len() >= PAGE_CAPACITY {
                return Err(corrupt());
            }
            verify_rows(&root.tail)?;
            return Ok(Some(RootRead {
                root,
                binding,
                version,
            }));
        }
        Err(contended())
    }

    /// Revalidate even cached catalogs against the authority. If a compactor
    /// retires an immutable page while it is being opened, retry the root.
    pub(super) async fn catalog(&self, create: bool, uncached: bool) -> Result<Arc<Catalog>> {
        for _ in 0..MAX_ATTEMPTS {
            let cached = if uncached {
                None
            } else {
                self.inner.cached.lock().unwrap().clone()
            };
            let Some(RootRead {
                root,
                binding,
                version,
            }) = self.read_root(create, cached.as_deref()).await?
            else {
                return cached.ok_or_else(corrupt);
            };
            let mut pages = BTreeMap::new();
            for (key, digest) in &root.pages {
                if !canonical(key, 32) || !canonical(digest, 64) {
                    return Err(corrupt());
                }
                if let Some(known) = &cached
                    && known.root.pages.get(key) == Some(digest)
                    && let Some(page) = known.pages.get(key)
                {
                    pages.insert(key.clone(), page.clone());
                    continue;
                }
                let entries = match self.read_page(binding, key, digest).await {
                    Ok(entries) => entries,
                    Err(error) if error.is(ErrorCode::Enoent) => break,
                    Err(error) => return Err(error),
                };
                pages.insert(key.clone(), Arc::new(entries));
            }
            if pages.len() != root.pages.len() {
                continue;
            }
            let catalog = Arc::new(Catalog {
                root,
                binding,
                version,
                pages,
            });
            *self.inner.cached.lock().unwrap() = Some(catalog.clone());
            return Ok(catalog);
        }
        Err(FsError::backend("packed catalog could not load all pages"))
    }

    async fn read_page(
        &self,
        binding: ConcurrentBackingId,
        key: &str,
        digest: &str,
    ) -> Result<Rows> {
        self.inner.stats.index_gets.fetch_add(1, Ordering::Relaxed);
        let path = self.domain(binding).join("pages").join(key);
        let result = self
            .inner
            .store
            .get_opts(&path, GetOptions::default())
            .await
            .map_err(io)?;
        let data = self.read_index(result, MAX_PAGE_BYTES).await?;
        if hex::encode(Sha256::digest(&data)) != digest {
            return Err(corrupt());
        }
        let entries: Rows = decode(&data)?;
        if entries.is_empty() || entries.len() > PAGE_CAPACITY {
            return Err(corrupt());
        }
        verify_rows(&entries)?;
        Ok(entries)
    }

    /// Recovery must prove a referenced block can still be resolved from
    /// durable data. The current root was just verified. Read the containing
    /// immutable page directly rather than downloading every page per block.
    pub(super) async fn verify_page(&self, catalog: &Catalog, id: &BlockId) -> Result<()> {
        if catalog.root.tail.contains_key(id) {
            return Ok(());
        }
        let (key, _) = catalog
            .pages
            .iter()
            .find(|(_, page)| page.contains_key(id))
            .ok_or_else(corrupt)?;
        let page = self
            .read_page(catalog.binding, key, &catalog.root.pages[key])
            .await?;
        if page.get(id) != catalog.lookup(id) {
            return Err(corrupt());
        }
        Ok(())
    }

    async fn read_index(&self, result: GetResult, limit: usize) -> Result<Bytes> {
        if result.meta.size > limit as u64 || result.range != (0..result.meta.size) {
            return Err(corrupt());
        }
        let bytes = result.bytes().await.map_err(io)?;
        self.inner
            .stats
            .index_bytes_read
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    /// Returns None for a lost compare-and-swap. No data or page can be
    /// published by an unconditional overwrite.
    async fn commit(&self, root: &Root, mode: PutMode) -> Result<Option<UpdateVersion>> {
        let bytes = encode(root, MAX_ROOT_BYTES)?;
        let size = bytes.len();
        self.inner.stats.index_puts.fetch_add(1, Ordering::Relaxed);
        if let (Some(path), PutMode::Update(expected)) = (&self.inner.local_root, &mode) {
            let value = super::local::replace(path, expected, bytes).await?;
            if value.is_some() {
                self.inner
                    .stats
                    .index_bytes_written
                    .fetch_add(size as u64, Ordering::Relaxed);
            } else {
                self.inner.stats.conflicts.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(value);
        }
        match self
            .inner
            .store
            .put_opts(
                &self.catalog_path(),
                bytes.into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(result) => {
                self.inner
                    .stats
                    .index_bytes_written
                    .fetch_add(size as u64, Ordering::Relaxed);
                Ok(Some(result.into()))
            }
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {
                self.inner.stats.conflicts.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
            Err(error) => Err(io(error)),
        }
    }

    pub(super) async fn publish(&self, mut catalog: Catalog) -> Result<bool> {
        catalog.root.generation = catalog
            .root
            .generation
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        let mode = PutMode::Update(catalog.version.clone());
        let Some(version) = self.commit(&catalog.root, mode).await? else {
            return Ok(false);
        };
        if version.e_tag.is_some() || version.version.is_some() {
            catalog.version = version;
            *self.inner.cached.lock().unwrap() = Some(Arc::new(catalog));
        }
        Ok(true)
    }

    async fn write_page(&self, catalog: &mut Catalog, rows: Rows) -> Result<()> {
        let bytes = encode(&rows, MAX_PAGE_BYTES)?;
        let digest = hex::encode(Sha256::digest(&bytes));
        let key = unique();
        let path = self
            .domain(catalog.binding)
            .join("pages")
            .join(key.as_str());
        let size = bytes.len();
        self.inner.stats.index_puts.fetch_add(1, Ordering::Relaxed);
        self.inner
            .store
            .put_opts(
                &path,
                bytes.into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(io)?;
        self.inner
            .stats
            .index_bytes_written
            .fetch_add(size as u64, Ordering::Relaxed);
        catalog.root.pages.insert(key.clone(), digest);
        catalog.pages.insert(key, Arc::new(rows));
        Ok(())
    }

    pub(super) async fn append(&self, catalog: &mut Catalog, additions: Rows) -> Result<()> {
        for (id, value) in additions {
            catalog.root.tail.insert(id, value);
            if catalog.root.tail.len() == PAGE_CAPACITY {
                let rows = std::mem::take(&mut catalog.root.tail);
                self.write_page(catalog, rows).await?;
            }
        }
        Ok(())
    }

    /// Replace just pages touched by logical deletion or physical relocation.
    pub(super) async fn revise(
        &self,
        catalog: &mut Catalog,
        remove: &BTreeSet<BlockId>,
        relocated: &Rows,
    ) -> Result<()> {
        let update = |id: &BlockId, slot: &mut Location| {
            if let Some(next) = relocated.get(id) {
                *slot = next.clone();
            }
            !remove.contains(id)
        };
        catalog.root.tail.retain(update);
        let affected: Vec<_> = catalog
            .pages
            .iter()
            .filter(|(_, rows)| {
                rows.keys()
                    .any(|id| remove.contains(id) || relocated.contains_key(id))
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in affected {
            let mut rows = (*catalog.pages.remove(&key).ok_or_else(corrupt)?).clone();
            catalog.root.pages.remove(&key);
            rows.retain(update);
            if !rows.is_empty() {
                self.write_page(catalog, rows).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn remove(&self, id: &BlockId) -> Result<()> {
        validate_id(id)?;
        let gate = self.inner.writer.lock().await;
        self.drain(&gate).await?;
        for _ in 0..MAX_ATTEMPTS {
            let catalog = self.catalog(false, false).await?;
            if catalog.lookup(id).is_none() {
                return Err(FsError::new(ErrorCode::Enoent));
            }
            let mut after = (*catalog).clone();
            self.revise(&mut after, &BTreeSet::from([id.clone()]), &Rows::new())
                .await?;
            if self.publish(after).await? {
                return Ok(());
            }
        }
        Err(contended())
    }
}

fn verify_rows(rows: &Rows) -> Result<()> {
    for (id, location) in rows {
        validate_id(id).map_err(|_| corrupt())?;
        if !canonical(&location.key, 32)
            || location.offset < HEADER_LEN
            || location
                .offset
                .checked_add(location.length)
                .is_none_or(|end| end > MAX_BYTES as u64 + HEADER_LEN)
        {
            return Err(corrupt());
        }
    }
    Ok(())
}

/// Both catalogs and pages are checksummed to detect partial or corrupt
/// metadata before any index is used to authorize reclamation.
fn encode(value: &impl Serialize, limit: usize) -> Result<Vec<u8>> {
    let mut encoded = vec![0_u8; 36];
    encoded[..4].copy_from_slice(b"MRI1");
    serde_json::to_writer(&mut encoded, value).map_err(|_| corrupt())?;
    if encoded.len() > limit {
        return Err(FsError::new(ErrorCode::Efbig).with_message("packed index is full"));
    }
    let digest = Sha256::digest(&encoded[36..]);
    encoded[4..36].copy_from_slice(&digest);
    Ok(encoded)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let json = bytes.get(36..).ok_or_else(corrupt)?;
    if &bytes[..4] != b"MRI1" || bytes[4..36] != Sha256::digest(json)[..] {
        return Err(corrupt());
    }
    serde_json::from_slice(json).map_err(|_| corrupt())
}

fn corrupt() -> FsError {
    FsError::backend("invalid packed block catalog")
}
