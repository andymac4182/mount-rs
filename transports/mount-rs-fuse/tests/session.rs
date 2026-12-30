use async_trait::async_trait;
use mount_rs_core::{
    Capabilities, DirEntry, FileHandle, FsDriver, FsError, Result, S_IFREG, Stats,
};
use mount_rs_fuse::{
    RequestHeader,
    constants::{
        FUSE_ACCESS, FUSE_BATCH_FORGET, FUSE_BMAP, FUSE_COPY_FILE_RANGE, FUSE_FALLOCATE,
        FUSE_FORGET, FUSE_GETATTR, FUSE_GETLK, FUSE_GETXATTR, FUSE_INTERRUPT, FUSE_IOCTL,
        FUSE_LINK, FUSE_LISTXATTR, FUSE_LOOKUP, FUSE_LSEEK, FUSE_MKDIR, FUSE_MKNOD, FUSE_OPEN,
        FUSE_OPENDIR, FUSE_PAGE_SIZE, FUSE_POLL, FUSE_READ, FUSE_READLINK, FUSE_RELEASE,
        FUSE_RELEASEDIR, FUSE_REMOVEXATTR, FUSE_RENAME, FUSE_RENAME2, FUSE_RMDIR, FUSE_SETATTR,
        FUSE_SETLK, FUSE_SETLKW, FUSE_SETXATTR, FUSE_SETXATTR_EXT, FUSE_STATFS, FUSE_SYMLINK,
        FUSE_UNLINK,
    },
    protocol::{FuseReplyBody, ProtocolContext, decode_reply_body},
    session::{FuseFlushMechanism, FuseSession, FuseSessionOptions},
};
use mount_rs_memfs::MemoryFs;
use std::{sync::Arc, time::Duration};

fn frame(opcode: u32, nodeid: u64, body: &[u8]) -> Vec<u8> {
    frame_with_credentials(opcode, nodeid, body, 0, 0)
}
fn frame_with_credentials(opcode: u32, nodeid: u64, body: &[u8], uid: u32, gid: u32) -> Vec<u8> {
    let mut bytes = RequestHeader {
        len: (40 + body.len()) as u32,
        opcode,
        unique: 42,
        nodeid,
        uid,
        gid,
        pid: 0,
        total_extlen: 0,
    }
    .encode()
    .to_vec();
    bytes.extend(body);
    bytes
}
fn number(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}
fn errno(bytes: &[u8]) -> i32 {
    i32::from_le_bytes(bytes[4..8].try_into().unwrap())
}
fn name_body(name: &str) -> Vec<u8> {
    let mut body = name.as_bytes().to_vec();
    body.push(0);
    body
}
fn mknod_body(mode: u32, dev: u32, name: &str) -> Vec<u8> {
    let mut body = vec![0; 16];
    body[..4].copy_from_slice(&mode.to_le_bytes());
    body[4..8].copy_from_slice(&dev.to_le_bytes());
    body.extend(name_body(name));
    body
}
fn mkdir_body(mode: u32, name: &str) -> Vec<u8> {
    let mut body = vec![0; 8];
    body[..4].copy_from_slice(&mode.to_le_bytes());
    body.extend(name_body(name));
    body
}
fn symlink_body(name: &str, target: &str) -> Vec<u8> {
    let mut body = name_body(name);
    body.extend(name_body(target));
    body
}
fn rename_body(newdir: u64, old: &str, new: &str) -> Vec<u8> {
    let mut body = newdir.to_le_bytes().to_vec();
    body.extend(name_body(old));
    body.extend(name_body(new));
    body
}
fn link_body(oldnodeid: u64, name: &str) -> Vec<u8> {
    let mut body = oldnodeid.to_le_bytes().to_vec();
    body.extend(name_body(name));
    body
}
fn access_body(mask: u32) -> Vec<u8> {
    let mut body = mask.to_le_bytes().to_vec();
    body.extend([0; 4]);
    body
}
fn lock_body(
    fh: u64,
    owner: u64,
    start: u64,
    end: u64,
    type_: u32,
    pid: u32,
    flags: u32,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(48);
    body.extend(fh.to_le_bytes());
    body.extend(owner.to_le_bytes());
    body.extend(start.to_le_bytes());
    body.extend(end.to_le_bytes());
    body.extend(type_.to_le_bytes());
    body.extend(pid.to_le_bytes());
    body.extend(flags.to_le_bytes());
    body.extend([0; 4]);
    body
}
fn lock_release_body(fh: u64, owner: u64) -> Vec<u8> {
    let mut body = Vec::with_capacity(24);
    body.extend(fh.to_le_bytes());
    body.extend([0; 8]);
    body.extend(owner.to_le_bytes());
    body
}
async fn negotiate(session: &mut FuseSession) {
    if session.negotiated.is_some() {
        return;
    }
    let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    let reply = session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();
    assert_eq!(&reply[4..8], &[0; 4]);
}
async fn request(session: &mut FuseSession, op: u32, node: u64, body: &[u8]) -> Vec<u8> {
    if session.negotiated.is_none() && op != 26 {
        negotiate(session).await;
    }
    let reply = session
        .handle(&frame(op, node, body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(number(&reply, 8), 42);
    assert_eq!(&reply[4..8], &[0; 4]);
    assert_eq!(
        u32::from_le_bytes(reply[..4].try_into().unwrap()) as usize,
        reply.len()
    );
    reply[16..].to_vec()
}
async fn failed_request(session: &mut FuseSession, op: u32, node: u64, body: &[u8]) -> i32 {
    negotiate(session).await;
    let reply = session
        .handle(&frame(op, node, body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(number(&reply, 8), 42);
    assert_eq!(reply.len(), 16);
    errno(&reply)
}

fn getattr_with_handle(fh: u64) -> [u8; 16] {
    let mut body = [0; 16];
    body[..4].copy_from_slice(&1u32.to_le_bytes());
    body[8..].copy_from_slice(&fh.to_le_bytes());
    body
}

fn setattr_size_with_handle(fh: u64, size: u64) -> [u8; 88] {
    let mut body = [0; 88];
    body[..4].copy_from_slice(&(8u32 | 64).to_le_bytes());
    body[8..16].copy_from_slice(&fh.to_le_bytes());
    body[16..24].copy_from_slice(&size.to_le_bytes());
    body
}

#[tokio::test]
async fn getattr_rejects_explicit_handle_for_another_inode() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/one", "/two"] {
        let handle = fs.open(path, "w", 0o644).await.unwrap();
        handle.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs);
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, FUSE_LOOKUP, 1, b"two\0").await, 0);
    let two_fh = number(&request(&mut session, 14, two, &[0; 8]).await, 0);

    let reply = session
        .handle(&frame(FUSE_GETATTR, one, &getattr_with_handle(two_fh)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), -9);
}

#[tokio::test]
async fn setattr_rejects_explicit_handle_for_another_inode_before_truncate() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/one", "/two"] {
        let handle = fs.open(path, "w", 0o644).await.unwrap();
        handle.write(b"contents", None).await.unwrap();
        handle.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs.clone());
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, FUSE_LOOKUP, 1, b"two\0").await, 0);
    let two_fh = number(
        &request(&mut session, 14, two, &[2, 0, 0, 0, 0, 0, 0, 0]).await,
        0,
    );

    let reply = session
        .handle(&frame(
            FUSE_SETATTR,
            one,
            &setattr_size_with_handle(two_fh, 1),
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), -9);
    assert_eq!(fs.stat("/one").await.unwrap().size, 8);
    assert_eq!(fs.stat("/two").await.unwrap().size, 8);
}

#[tokio::test]
async fn read_rejects_a_live_handle_for_another_inode() {
    let fs = Arc::new(MemoryFs::empty());
    for (path, contents) in [("/one", b"one".as_slice()), ("/two", b"two".as_slice())] {
        let handle = fs.open(path, "w", 0o644).await.unwrap();
        handle.write(contents, None).await.unwrap();
        handle.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs);
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, FUSE_LOOKUP, 1, b"two\0").await, 0);
    let two_fh = number(&request(&mut session, 14, two, &[0; 8]).await, 0);

    assert_eq!(
        failed_request(&mut session, 15, one, &io_body(two_fh, 0, 3)).await,
        -9
    );
    assert_eq!(
        request(&mut session, 15, two, &io_body(two_fh, 0, 3)).await,
        b"two"
    );
}

#[tokio::test]
async fn write_rejects_a_live_handle_for_another_inode_without_mutation() {
    let fs = Arc::new(MemoryFs::empty());
    for (path, contents) in [("/one", b"one".as_slice()), ("/two", b"two".as_slice())] {
        let handle = fs.open(path, "w", 0o644).await.unwrap();
        handle.write(contents, None).await.unwrap();
        handle.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs.clone());
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, FUSE_LOOKUP, 1, b"two\0").await, 0);
    let two_fh = number(
        &request(&mut session, 14, two, &[2, 0, 0, 0, 0, 0, 0, 0]).await,
        0,
    );
    let mut body = io_body(two_fh, 0, 4);
    body.extend(b"evil");

    assert_eq!(failed_request(&mut session, 16, one, &body).await, -9);
    assert_eq!(fs.stat("/one").await.unwrap().size, 3);
    assert_eq!(fs.stat("/two").await.unwrap().size, 3);
    assert_eq!(
        request(&mut session, 15, two, &io_body(two_fh, 0, 3)).await,
        b"two"
    );
}

#[tokio::test]
async fn file_handle_control_operations_reject_another_inode_and_keep_handle_live() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/one", "/two"] {
        let handle = fs.open(path, "w", 0o644).await.unwrap();
        handle.write(b"data", None).await.unwrap();
        handle.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs);
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, FUSE_LOOKUP, 1, b"two\0").await, 0);
    let two_fh = number(
        &request(&mut session, 14, two, &[2, 0, 0, 0, 0, 0, 0, 0]).await,
        0,
    );
    let mut fsync = vec![0; 16];
    fsync[..8].copy_from_slice(&two_fh.to_le_bytes());
    let controls = [
        (25, release_body(two_fh)),
        (20, fsync),
        (FUSE_GETLK, lock_body(two_fh, 10, 0, 3, 0, 123, 0)),
        (FUSE_SETLK, lock_body(two_fh, 10, 0, 3, 1, 123, 0)),
        (FUSE_SETLKW, lock_body(two_fh, 10, 0, 3, 1, 123, 0)),
        (18, release_body(two_fh)),
    ];
    let mut observed = Vec::new();
    for (opcode, body) in controls {
        let reply = session
            .handle(&frame(opcode, one, &body))
            .await
            .unwrap()
            .unwrap();
        observed.push((opcode, errno(&reply)));
    }
    assert_eq!(
        observed,
        [
            (25, -9),
            (20, -9),
            (FUSE_GETLK, -9),
            (FUSE_SETLK, -9),
            (FUSE_SETLKW, -9),
            (18, -9)
        ]
    );
    assert_eq!(session.open_handles(), 1);
    assert_eq!(
        request(&mut session, 15, two, &io_body(two_fh, 0, 4)).await,
        b"data"
    );
    request(&mut session, 18, two, &release_body(two_fh)).await;
}

#[tokio::test]
async fn getattr_rejects_unknown_explicit_handle() {
    let fs = Arc::new(MemoryFs::empty());
    let handle = fs.open("/one", "w", 0o644).await.unwrap();
    handle.close().await.unwrap();
    let mut session = FuseSession::new(fs);
    let one = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);

    let reply = session
        .handle(&frame(FUSE_GETATTR, one, &getattr_with_handle(999)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), -9);
}

#[tokio::test]
async fn init_rejects_max_request_too_small_for_a_page_write_frame() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::with_options(
        fs,
        FuseSessionOptions {
            max_request: 80 + FUSE_PAGE_SIZE - 1,
            ..FuseSessionOptions::default()
        },
    );
    let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();

    let reply = session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();
    assert_eq!(errno(&reply), -22);
    assert!(session.negotiated.is_none());
}

#[tokio::test]
async fn init_accepts_exact_page_write_frame_capacity() {
    let fs = Arc::new(MemoryFs::empty());
    let handle = fs.open("/file", "w", 0o644).await.unwrap();
    handle.close().await.unwrap();
    let mut session = FuseSession::with_options(
        fs,
        FuseSessionOptions {
            max_request: 80 + FUSE_PAGE_SIZE,
            ..FuseSessionOptions::default()
        },
    );
    negotiate(&mut session).await;
    assert_eq!(
        session.negotiated.as_ref().unwrap().max_write,
        FUSE_PAGE_SIZE as u32
    );
    let inode = number(&request(&mut session, FUSE_LOOKUP, 1, b"file\0").await, 0);
    let fh = number(
        &request(&mut session, 14, inode, &[2, 0, 0, 0, 0, 0, 0, 0]).await,
        0,
    );
    let mut body = io_body(fh, 0, FUSE_PAGE_SIZE as u32);
    body.extend(vec![b'x'; FUSE_PAGE_SIZE]);
    assert_eq!(frame(16, inode, &body).len(), 80 + FUSE_PAGE_SIZE);
    assert_eq!(
        number(&request(&mut session, 16, inode, &body).await, 0),
        FUSE_PAGE_SIZE as u64
    );
}

struct ReadCloseDriver {
    inner: Arc<MemoryFs>,
    clean: bool,
}

#[async_trait]
impl FsDriver for ReadCloseDriver {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            durable_writes: true,
            ..self.inner.capabilities()
        }
    }

    fn supports_clean_read_close(&self) -> bool {
        self.clean
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.inner.open(path, flags, mode).await
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: mount_rs_core::OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        self.inner.open_flags(path, flags, mode).await
    }
}

#[tokio::test]
async fn only_plain_reads_on_opted_in_drivers_can_skip_the_kernel_close_flush() {
    use mount_rs_fuse::constants::{
        FOPEN_NOFLUSH, FUSE_FLOCK_LOCKS, FUSE_POSIX_LOCKS, FUSE_WRITEBACK_CACHE,
    };
    let fs = Arc::new(MemoryFs::empty());
    fs.write_file("/probe", b"read").await.unwrap();
    let no_flush =
        |body: &[u8]| u32::from_le_bytes(body[8..12].try_into().unwrap()) & FOPEN_NOFLUSH != 0;
    for clean in [false, true] {
        let mut session = FuseSession::new(Arc::new(ReadCloseDriver {
            inner: fs.clone(),
            clean,
        }));
        let inode = number(&request(&mut session, FUSE_LOOKUP, 1, b"probe\0").await, 0);
        let read = request(&mut session, FUSE_OPEN, inode, &[0; 8]).await;
        assert_eq!(no_flush(&read), clean);
        for bits in [1u64, 2, 0o1001] {
            let write = request(&mut session, FUSE_OPEN, inode, &bits.to_le_bytes()).await;
            assert!(!no_flush(&write));
        }
        // An explicit synchronization still goes through the file handle.
        let mut sync = [0; 16];
        sync[..8].copy_from_slice(&read[..8]);
        request(&mut session, 20, inode, &sync).await;
        sync[8] = 1;
        request(&mut session, 20, inode, &sync).await;
        let mut create = vec![0; 16];
        create[..4].copy_from_slice(&0o102u32.to_le_bytes());
        create[4..8].copy_from_slice(&0o640u32.to_le_bytes());
        create.extend(format!("second-{clean}\0").as_bytes());
        let created = request(&mut session, 35, 1, &create).await;
        assert!(!no_flush(&created[128..]));
        for flags in [FUSE_FLOCK_LOCKS, FUSE_POSIX_LOCKS, FUSE_WRITEBACK_CACHE] {
            session.negotiated.as_mut().unwrap().flags = flags;
            assert!(!no_flush(
                &request(&mut session, FUSE_OPEN, inode, &[0; 8]).await
            ));
        }
        let negotiated = session.negotiated.as_mut().unwrap();
        negotiated.flags = 0;
        negotiated.minor = 34;
        assert!(!no_flush(
            &request(&mut session, FUSE_OPEN, inode, &[0; 8]).await
        ));
        session.destroy().await;
    }
}

struct NoMknodDriver {
    inner: Arc<MemoryFs>,
}

#[async_trait]
impl FsDriver for NoMknodDriver {
    fn capabilities(&self) -> Capabilities {
        let mut capabilities = self.inner.capabilities();
        capabilities.mknod = false;
        capabilities
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.inner.stat(path).await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.inner.readdir(path).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.inner.open(path, flags, mode).await
    }

    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.inner.lchown(path, uid, gid).await
    }

    async fn mknod(&self, _path: &str, _mode: u32, _dev: u64) -> Result<()> {
        Err(FsError::enosys("mknod"))
    }
}

#[tokio::test]
async fn lifecycle_requires_handshake_and_rejects_requests_after_destroy() {
    let mut session = FuseSession::new(Arc::new(MemoryFs::empty()));
    let reply = session
        .handle(&frame(3, 1, &[0; 16]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -5);
    request(&mut session, 3, 1, &[0; 16]).await;
    request(&mut session, 38, 0, &[]).await;
    let reply = session
        .handle(&frame(3, 1, &[0; 16]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -19);
    session.destroy().await;
    assert!(session.is_destroyed());
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn construction_options_control_identity_timeouts_cache_and_errors() {
    let fs: Arc<dyn FsDriver> = Arc::new(MemoryFs::empty());
    let file = fs.open("/visible", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    fs.link("/visible", "/alias").await.unwrap();

    let mut path_identity = FuseSession::with_options(
        Arc::clone(&fs),
        FuseSessionOptions {
            max_request: 1024 * 1024,
            use_driver_ino: false,
            attr_timeout: Duration::new(1, 250_000_000),
            entry_timeout: Duration::new(2, 500_000_000),
            negative_timeout: Duration::new(3, 750_000_000),
            keep_cache: false,
            flush_mechanism: FuseFlushMechanism::Noflush,
            ..FuseSessionOptions::default()
        },
    );
    assert!(!path_identity.options().use_driver_ino);
    assert_eq!(
        path_identity.options().attr_timeout,
        Duration::new(1, 250_000_000)
    );
    assert_eq!(
        path_identity.options().entry_timeout,
        Duration::new(2, 500_000_000)
    );
    assert_eq!(
        path_identity.options().negative_timeout,
        Duration::new(3, 750_000_000)
    );
    assert!(!path_identity.options().keep_cache);
    assert_eq!(
        path_identity.options().flush_mechanism,
        FuseFlushMechanism::Noflush
    );
    assert_eq!(path_identity.max_request, 1024 * 1024);
    let path_visible = number(&request(&mut path_identity, 1, 1, b"visible\0").await, 0);
    assert!(path_identity.negotiated.is_some());
    let path_alias = number(&request(&mut path_identity, 1, 1, b"alias\0").await, 0);
    assert_ne!(path_visible, path_alias);

    let missing = request(&mut path_identity, 1, 1, b"missing\0").await;
    assert_eq!(number(&missing, 0), 0);
    assert_eq!(number(&missing, 16), 3);
    assert_eq!(
        u32::from_le_bytes(missing[32..36].try_into().unwrap()),
        750_000_000
    );

    let lookup = request(&mut path_identity, 1, 1, b"visible\0").await;
    assert_eq!(number(&lookup, 16), 2);
    assert_eq!(
        u32::from_le_bytes(lookup[32..36].try_into().unwrap()),
        500_000_000
    );
    assert_eq!(number(&lookup, 24), 1);
    assert_eq!(
        u32::from_le_bytes(lookup[36..40].try_into().unwrap()),
        250_000_000
    );

    let inode = number(&lookup, 0);
    let getattr = request(&mut path_identity, 3, inode, &[0; 16]).await;
    assert_eq!(number(&getattr, 0), 1);
    assert_eq!(
        u32::from_le_bytes(getattr[8..12].try_into().unwrap()),
        250_000_000
    );

    let open = request(&mut path_identity, 14, inode, &[0; 8]).await;
    assert_eq!(u32::from_le_bytes(open[8..12].try_into().unwrap()), 0);
    assert_eq!(path_identity.open_handles(), 1);

    let error = failed_request(&mut path_identity, FUSE_READLINK, inode, &[]).await;
    assert_eq!(error, -22);
    assert_eq!(
        path_identity.take_last_error().unwrap().code,
        mount_rs_core::ErrorCode::Einval
    );
    assert!(path_identity.take_last_error().is_none());

    path_identity.destroy().await;
    assert!(path_identity.is_destroyed());
    assert_eq!(path_identity.open_handles(), 0);
}

#[tokio::test]
async fn directory_handles_are_counted_and_released() {
    let mut session = FuseSession::new(Arc::new(MemoryFs::empty()));
    let created = request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, "dir")).await;
    let directory = number(&created, 0);
    let opened = request(&mut session, FUSE_OPENDIR, directory, &[0; 8]).await;
    let handle = number(&opened, 0);
    assert_eq!(session.open_handles(), 1);

    let mut release = vec![0; 24];
    release[..8].copy_from_slice(&handle.to_le_bytes());
    request(&mut session, FUSE_RELEASEDIR, directory, &release).await;
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn directory_handle_operations_reject_another_inode_and_keep_handle_live() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs);
    let one = number(
        &request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, "one")).await,
        0,
    );
    let two = number(
        &request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, "two")).await,
        0,
    );
    let two_fh = number(&request(&mut session, FUSE_OPENDIR, two, &[0; 8]).await, 0);
    let mut fsync = vec![0; 16];
    fsync[..8].copy_from_slice(&two_fh.to_le_bytes());
    let controls = [
        (28, io_body(two_fh, 0, 4096)),
        (44, io_body(two_fh, 0, 4096)),
        (30, fsync),
        (29, release_body(two_fh)),
    ];
    let mut observed = Vec::new();
    for (opcode, body) in controls {
        let reply = session
            .handle(&frame(opcode, one, &body))
            .await
            .unwrap()
            .unwrap();
        observed.push((opcode, errno(&reply)));
    }
    assert_eq!(observed, [(28, -9), (44, -9), (30, -9), (29, -9)]);
    assert_eq!(session.open_handles(), 1);
    assert!(
        !request(&mut session, 28, two, &io_body(two_fh, 0, 4096))
            .await
            .is_empty()
    );
    request(&mut session, 29, two, &release_body(two_fh)).await;
}

#[tokio::test]
async fn simple_namespace_operations_roundtrip_and_cleanup_inode_paths() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());

    let directory = number(
        &request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o750, "dir")).await,
        0,
    );
    let target = number(
        &request(
            &mut session,
            FUSE_MKNOD,
            1,
            &mknod_body(S_IFREG | 0o640, 0x1234, "target"),
        )
        .await,
        0,
    );
    let symlink = number(
        &request(
            &mut session,
            FUSE_SYMLINK,
            directory,
            &symlink_body("alias", "../target"),
        )
        .await,
        0,
    );
    assert_eq!(
        request(&mut session, FUSE_READLINK, symlink, &[]).await,
        b"../target"
    );

    let hardlink = request(
        &mut session,
        FUSE_LINK,
        1,
        &link_body(target, "target-hard"),
    )
    .await;
    assert_eq!(number(&hardlink, 0), target);
    assert_eq!(fs.stat("/target").await.unwrap().nlink, 2);

    request(
        &mut session,
        FUSE_RENAME,
        1,
        &rename_body(1, "dir", "moved"),
    )
    .await;
    assert_eq!(session.inodes.require_path(directory).unwrap(), "/moved");
    assert_eq!(
        session.inodes.require_path(symlink).unwrap(),
        "/moved/alias"
    );
    assert!(fs.lstat("/moved/alias").await.is_ok());

    assert_eq!(
        failed_request(&mut session, FUSE_RMDIR, 1, &name_body("moved")).await,
        -39
    );
    assert!(session.inodes.at("/moved").is_some());

    request(&mut session, FUSE_UNLINK, 1, &name_body("target-hard")).await;
    assert!(session.inodes.at("/target-hard").is_none());
    assert_eq!(fs.stat("/target").await.unwrap().nlink, 1);

    request(&mut session, FUSE_UNLINK, directory, &name_body("alias")).await;
    assert!(session.inodes.at("/moved/alias").is_none());
    assert!(session.inodes.get(symlink).unwrap().paths.is_empty());

    request(&mut session, FUSE_RMDIR, 1, &name_body("moved")).await;
    assert!(fs.lstat("/moved").await.is_err());
    assert!(session.inodes.at("/moved").is_none());
    assert!(session.inodes.get(directory).unwrap().paths.is_empty());
}

#[tokio::test]
async fn simple_namespace_errors_preserve_backend_and_inode_state() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());
    let directory = number(
        &request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, "dir")).await,
        0,
    );
    let file = number(
        &request(
            &mut session,
            FUSE_MKNOD,
            1,
            &mknod_body(S_IFREG | 0o644, 0, "file"),
        )
        .await,
        0,
    );
    request(
        &mut session,
        FUSE_MKNOD,
        directory,
        &mknod_body(S_IFREG | 0o600, 0, "child"),
    )
    .await;

    assert_eq!(
        failed_request(
            &mut session,
            FUSE_SYMLINK,
            1,
            &symlink_body("file", "target")
        )
        .await,
        -17
    );
    assert_eq!(
        failed_request(
            &mut session,
            FUSE_MKNOD,
            1,
            &mknod_body(S_IFREG | 0o600, 0, "file"),
        )
        .await,
        -17
    );
    assert_eq!(
        failed_request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, "dir")).await,
        -17
    );
    assert_eq!(
        failed_request(&mut session, FUSE_UNLINK, 1, &name_body("dir")).await,
        -21
    );
    assert_eq!(
        failed_request(&mut session, FUSE_RMDIR, 1, &name_body("file")).await,
        -20
    );
    assert_eq!(
        failed_request(&mut session, FUSE_RMDIR, 1, &name_body("dir")).await,
        -39
    );
    assert_eq!(
        failed_request(&mut session, FUSE_UNLINK, 1, &name_body("missing")).await,
        -2
    );
    assert_eq!(
        failed_request(
            &mut session,
            FUSE_RENAME,
            1,
            &rename_body(1, "missing", "new")
        )
        .await,
        -2
    );
    assert_eq!(
        failed_request(&mut session, FUSE_LINK, 1, &link_body(u64::MAX, "alias")).await,
        -116
    );

    assert!(fs.lstat("/dir").await.is_ok());
    assert!(fs.lstat("/dir/child").await.is_ok());
    assert!(fs.lstat("/file").await.is_ok());
    assert!(fs.lstat("/new").await.is_err());
    assert!(session.inodes.at("/dir").is_some());
    assert!(session.inodes.at("/dir/child").is_some());
    assert_eq!(session.inodes.require_path(file).unwrap(), "/file");
}

#[tokio::test]
async fn mknod_falls_back_only_for_regular_files_without_driver_support() {
    let fs = Arc::new(MemoryFs::empty());
    let driver = Arc::new(NoMknodDriver { inner: fs.clone() });
    let mut session = FuseSession::new(driver);

    let regular = request(
        &mut session,
        FUSE_MKNOD,
        1,
        &mknod_body(S_IFREG | 0o600, 0, "regular"),
    )
    .await;
    assert_eq!(
        number(&regular, 0),
        session.inodes.at("/regular").unwrap().nodeid
    );
    assert_eq!(fs.lstat("/regular").await.unwrap().mode & 0o7777, 0o600);

    assert_eq!(
        failed_request(
            &mut session,
            FUSE_MKNOD,
            1,
            &mknod_body(0o010_600, 0x22, "fifo"),
        )
        .await,
        -38
    );
    assert!(fs.lstat("/fifo").await.is_err());
    assert!(session.inodes.at("/fifo").is_none());
}

#[tokio::test]
async fn namespace_name_limit_matches_statfs_and_rejects_long_frames() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());
    let maximum = "m".repeat(255);
    request(&mut session, FUSE_MKDIR, 1, &mkdir_body(0o755, &maximum)).await;
    assert!(fs.lstat(&format!("/{maximum}")).await.is_ok());

    let file = number(
        &request(
            &mut session,
            FUSE_MKNOD,
            1,
            &mknod_body(S_IFREG | 0o600, 0, "file"),
        )
        .await,
        0,
    );
    let too_long = "n".repeat(256);
    let cases = [
        (FUSE_LOOKUP, 1, name_body(&too_long)),
        (FUSE_SYMLINK, 1, symlink_body(&too_long, "target")),
        (FUSE_MKNOD, 1, mknod_body(S_IFREG | 0o600, 0, &too_long)),
        (FUSE_MKDIR, 1, mkdir_body(0o755, &too_long)),
        (FUSE_UNLINK, 1, name_body(&too_long)),
        (FUSE_RMDIR, 1, name_body(&too_long)),
        (FUSE_RENAME, 1, rename_body(1, &too_long, "new")),
        (FUSE_LINK, 1, link_body(file, &too_long)),
    ];
    for (opcode, nodeid, body) in cases {
        assert_eq!(
            failed_request(&mut session, opcode, nodeid, &body).await,
            -36,
            "opcode {opcode}"
        );
    }
    assert!(fs.lstat("/new").await.is_err());
    assert!(session.inodes.at("/new").is_none());
    assert!(session.inodes.at(&format!("/{too_long}")).is_none());
}

#[tokio::test]
async fn access_dispatch_checks_credentials_and_fixed_wire_mask() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/owned", "w", 0o640).await.unwrap();
    file.close().await.unwrap();
    fs.chown("/owned", 1000, 2000).await.unwrap();
    fs.chmod("/owned", 0o640).await.unwrap();
    fs.symlink("owned", "/alias").await.unwrap();

    let mut session = FuseSession::new(fs.clone());
    let inode = number(&request(&mut session, 1, 1, b"owned\0").await, 0);
    let access = |mask: u32| {
        let mut body = mask.to_le_bytes().to_vec();
        body.extend([0; 4]);
        body
    };
    let success = session
        .handle(&frame_with_credentials(34, inode, &access(6), 1000, 2000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&success[4..8], &[0; 4]);
    assert_eq!(success.len(), 16);

    let group_read = session
        .handle(&frame_with_credentials(34, inode, &access(4), 3000, 2000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&group_read[4..8], &[0; 4]);

    let other_read = session
        .handle(&frame_with_credentials(34, inode, &access(4), 3000, 4000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        i32::from_le_bytes(other_read[4..8].try_into().unwrap()),
        -13
    );

    let invalid_mask = session
        .handle(&frame_with_credentials(34, inode, &access(8), 1000, 2000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        i32::from_le_bytes(invalid_mask[4..8].try_into().unwrap()),
        -22
    );

    let alias = number(&request(&mut session, FUSE_LOOKUP, 1, b"alias\0").await, 0);
    let through_symlink = session
        .handle(&frame_with_credentials(
            FUSE_ACCESS,
            alias,
            &access_body(6),
            1000,
            2000,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&through_symlink[4..8], &[0; 4]);

    fs.chmod("/owned", 0o600).await.unwrap();
    let root_read = session
        .handle(&frame_with_credentials(
            FUSE_ACCESS,
            inode,
            &access_body(4),
            0,
            0,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&root_read[4..8], &[0; 4]);
    let root_execute = session
        .handle(&frame_with_credentials(
            FUSE_ACCESS,
            inode,
            &access_body(1),
            0,
            0,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&root_execute), -13);
}

#[tokio::test]
async fn byte_range_locks_report_conflicts_and_release_by_owner() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/locked", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let mut session = FuseSession::new(fs);
    let inode = number(&request(&mut session, FUSE_LOOKUP, 1, b"locked\0").await, 0);
    let open = request(&mut session, 14, inode, &[0; 8]).await;
    let fh = number(&open, 0);

    request(
        &mut session,
        FUSE_SETLK,
        inode,
        &lock_body(fh, 10, 10, 19, 1, 111, 0),
    )
    .await;

    let conflict = request(
        &mut session,
        FUSE_GETLK,
        inode,
        &lock_body(fh, 20, 15, 25, 0, 222, 0),
    )
    .await;
    let FuseReplyBody::Lk(conflict) = decode_reply_body(
        FUSE_GETLK,
        &conflict,
        Some(ProtocolContext {
            minor: 41,
            setxattr_ext: false,
        }),
    )
    .unwrap() else {
        panic!("GETLK returned a non-lock reply");
    };
    assert_eq!(conflict.lk.start, 10);
    assert_eq!(conflict.lk.end, 19);
    assert_eq!(conflict.lk.type_, 1);
    assert_eq!(conflict.lk.pid, 111);

    let same_owner = request(
        &mut session,
        FUSE_GETLK,
        inode,
        &lock_body(fh, 10, 15, 25, 0, 222, 0),
    )
    .await;
    let FuseReplyBody::Lk(same_owner) = decode_reply_body(
        FUSE_GETLK,
        &same_owner,
        Some(ProtocolContext {
            minor: 41,
            setxattr_ext: false,
        }),
    )
    .unwrap() else {
        panic!("GETLK returned a non-lock reply");
    };
    assert_eq!(same_owner.lk.type_, 2);

    assert_eq!(
        failed_request(
            &mut session,
            FUSE_SETLK,
            inode,
            &lock_body(fh, 20, 15, 25, 1, 222, 0),
        )
        .await,
        -11
    );
    assert_eq!(
        failed_request(
            &mut session,
            FUSE_SETLKW,
            inode,
            &lock_body(fh, 20, 15, 25, 1, 222, 0),
        )
        .await,
        -11
    );
    assert_eq!(
        failed_request(
            &mut session,
            FUSE_SETLK,
            inode,
            &lock_body(fh, 20, 15, 25, 1, 222, 2),
        )
        .await,
        -22
    );

    request(
        &mut session,
        FUSE_SETLK,
        inode,
        &lock_body(fh, 10, 10, 19, 2, 111, 0),
    )
    .await;
    request(
        &mut session,
        FUSE_SETLK,
        inode,
        &lock_body(fh, 20, 15, 25, 1, 222, 0),
    )
    .await;
    request(
        &mut session,
        FUSE_RELEASE,
        inode,
        &lock_release_body(fh, 20),
    )
    .await;
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn batch_forget_is_validated_before_no_reply_inode_release() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/one", "/two"] {
        let file = fs.open(path, "w", 0o644).await.unwrap();
        file.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs);
    let one = number(&request(&mut session, 1, 1, b"one\0").await, 0);
    let two = number(&request(&mut session, 1, 1, b"two\0").await, 0);

    let mut malformed = 1u32.to_le_bytes().to_vec();
    malformed.extend([0; 4]);
    let rejected = session
        .handle(&frame(FUSE_BATCH_FORGET, 0, &malformed))
        .await;
    assert!(rejected.is_err());
    assert_eq!(session.inodes.get(one).unwrap().nlookup, 1);
    assert_eq!(session.inodes.get(two).unwrap().nlookup, 1);

    let mut batch = 2u32.to_le_bytes().to_vec();
    batch.extend([0; 4]);
    for inode in [one, two] {
        batch.extend(inode.to_le_bytes());
        batch.extend(1u64.to_le_bytes());
    }
    assert!(
        session
            .handle(&frame(FUSE_BATCH_FORGET, 0, &batch))
            .await
            .unwrap()
            .is_none()
    );
    assert!(session.inodes.get(one).is_none());
    assert!(session.inodes.get(two).is_none());
}

#[tokio::test]
async fn malformed_forget_is_ignored_without_releasing_inode() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/one", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let mut session = FuseSession::new(fs);
    let inode = number(&request(&mut session, FUSE_LOOKUP, 1, b"one\0").await, 0);

    assert!(
        session
            .handle(&frame(FUSE_FORGET, inode, &[0; 3]))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(session.inodes.get(inode).unwrap().nlookup, 1);

    let mut valid = Vec::new();
    valid.extend(1u64.to_le_bytes());
    assert!(
        session
            .handle(&frame(FUSE_FORGET, inode, &valid))
            .await
            .unwrap()
            .is_none()
    );
    assert!(session.inodes.get(inode).is_none());
}

#[tokio::test]
async fn interrupt_rejects_bad_wire_and_classifies_unknown_target_without_teardown() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/still-alive", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let mut session = FuseSession::new(fs);
    let entry = request(&mut session, 1, 1, b"still-alive\0").await;
    assert_eq!(entry.len(), 128);

    let malformed = session
        .handle(&frame(FUSE_INTERRUPT, 0, &[0; 7]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(malformed[4..8].try_into().unwrap()), -22);

    let target = 0x6162_6364_6566_6768u64.to_le_bytes();
    let interrupt = session
        .handle(&frame(FUSE_INTERRUPT, 0, &target))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(interrupt[4..8].try_into().unwrap()), -11);
    assert_eq!(number(&interrupt, 8), 42);

    assert_eq!(
        number(&request(&mut session, 1, 1, b"still-alive\0").await, 0),
        number(&entry, 0)
    );
}

#[tokio::test]
async fn poll_rejects_bad_wire_and_keeps_valid_poll_at_explicit_enosys_boundary() {
    let mut session = FuseSession::new(Arc::new(MemoryFs::empty()));
    let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();

    let malformed = session
        .handle(&frame(FUSE_POLL, 1, &[0; 23]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(malformed[4..8].try_into().unwrap()), -22);

    let mut trailing = vec![0; 24];
    trailing.push(0);
    let trailing_reply = session
        .handle(&frame(FUSE_POLL, 1, &trailing))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        i32::from_le_bytes(trailing_reply[4..8].try_into().unwrap()),
        -22
    );

    let valid = session
        .handle(&frame(FUSE_POLL, 1, &[0; 24]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(valid[4..8].try_into().unwrap()), -38);
    assert_eq!(number(&valid, 8), 42);

    // The unsupported POLL path is observationally safe: it does not tear
    // down the negotiated session or mutate the inode table.
    let entry = session
        .handle(&frame(1, 1, b"missing\0"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(entry[4..8].try_into().unwrap()), -2);
}

#[tokio::test]
async fn advanced_operations_fail_closed_and_remain_explicitly_unsupported() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/old", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let mut session = FuseSession::new(fs.clone());
    let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();

    let errno = |reply: &[u8]| i32::from_le_bytes(reply[4..8].try_into().unwrap());

    for (opcode, size) in [
        (FUSE_FALLOCATE, 32usize),
        (FUSE_LSEEK, 24usize),
        (FUSE_COPY_FILE_RANGE, 56usize),
    ] {
        let short = session
            .handle(&frame(opcode, 1, &vec![0; size - 1]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&short), -22, "short {opcode} frame");

        let mut trailing_body = vec![0; size];
        trailing_body.push(0);
        let trailing = session
            .handle(&frame(opcode, 1, &trailing_body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&trailing), -22, "trailing {opcode} frame");
    }

    // RENAME2 has a fixed header followed by exactly two NUL-terminated
    // names. The missing second name is rejected before any backend call.
    let mut malformed_rename2 = vec![0; 16];
    malformed_rename2.extend(b"old\0");
    let malformed = session
        .handle(&frame(FUSE_RENAME2, 1, &malformed_rename2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&malformed), -22);

    for flags in [1u32, 2, 4] {
        let mut rename2_with_flags = vec![0; 16];
        rename2_with_flags[..8].copy_from_slice(&1u64.to_le_bytes());
        rename2_with_flags[8..12].copy_from_slice(&flags.to_le_bytes());
        rename2_with_flags.extend(b"old\0new\0");
        let unsupported = session
            .handle(&frame(FUSE_RENAME2, 1, &rename2_with_flags))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&unsupported), -38, "rename2 flags {flags}");
        assert!(fs.lstat("/old").await.is_ok());
        assert!(fs.lstat("/new").await.is_err());
    }

    let mut rename2 = vec![0; 16];
    rename2[..8].copy_from_slice(&1u64.to_le_bytes());
    rename2.extend(b"old\0new\0");
    let plain = session
        .handle(&frame(FUSE_RENAME2, 1, &rename2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&plain), 0);
    for (opcode, body) in [
        (FUSE_FALLOCATE, vec![0; 32]),
        (FUSE_LSEEK, vec![0; 24]),
        (FUSE_COPY_FILE_RANGE, vec![0; 56]),
    ] {
        let reply = session
            .handle(&frame(opcode, 1, &body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), -38, "valid {opcode} frame");
    }

    // ENOSYS is a boundary, not a best-effort fallocate/copy/seek. The
    // successful plain RENAME2 remains visible while the unsupported
    // operations leave the negotiated session usable.
    assert!(fs.lstat("/old").await.is_err());
    assert!(fs.lstat("/new").await.is_ok());
    let lookup = session
        .handle(&frame(1, 1, b"new\0"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&lookup), 0);
}

#[tokio::test]
async fn unsupported_codec_operations_validate_bodies_before_enosys() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs);
    negotiate(&mut session).await;

    let errno = |reply: &[u8]| i32::from_le_bytes(reply[4..8].try_into().unwrap());
    for (opcode, valid_body) in [
        (FUSE_BMAP, vec![0; 16]),
        (FUSE_GETXATTR, {
            let mut body = vec![0; 8];
            body.extend(b"user.test\0");
            body
        }),
        (FUSE_LISTXATTR, vec![0; 8]),
        (FUSE_SETXATTR, {
            let mut body = vec![0; 8];
            body[..4].copy_from_slice(&1u32.to_le_bytes());
            body.extend(b"user.test\0v");
            body
        }),
        (FUSE_REMOVEXATTR, b"user.test\0".to_vec()),
    ] {
        let mut malformed = valid_body.clone();
        malformed.pop();
        let reply = session
            .handle(&frame(opcode, 1, &malformed))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), -22, "malformed opcode {opcode}");

        let reply = session
            .handle(&frame(opcode, 1, &valid_body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), -38, "valid unsupported opcode {opcode}");
    }

    let mut extended = FuseSession::with_options(
        Arc::new(MemoryFs::empty()),
        FuseSessionOptions {
            init: mount_rs_fuse::init::Preferences {
                flags: FUSE_SETXATTR_EXT,
                ..Default::default()
            },
            ..FuseSessionOptions::default()
        },
    );
    negotiate(&mut extended).await;
    let mut extended_body = vec![0; 16];
    extended_body[..4].copy_from_slice(&1u32.to_le_bytes());
    extended_body.extend(b"user.test\0v");
    let mut malformed_extended = extended_body.clone();
    malformed_extended.pop();
    let reply = extended
        .handle(&frame(FUSE_SETXATTR, 1, &malformed_extended))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), -22, "malformed extended SETXATTR");
    let reply = extended
        .handle(&frame(FUSE_SETXATTR, 1, &extended_body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), -38, "valid extended SETXATTR");
}

fn io_body(handle: u64, offset: u64, size: u32) -> Vec<u8> {
    let mut body = vec![0; 40];
    body[..8].copy_from_slice(&handle.to_le_bytes());
    body[8..16].copy_from_slice(&offset.to_le_bytes());
    body[16..20].copy_from_slice(&size.to_le_bytes());
    body
}
fn release_body(handle: u64) -> Vec<u8> {
    let mut body = vec![0; 24];
    body[..8].copy_from_slice(&handle.to_le_bytes());
    body
}

fn ioctl_body(declared_input_size: u32, input: &[u8]) -> Vec<u8> {
    let mut body = vec![0; 32];
    body[..8].copy_from_slice(&u64::MAX.to_le_bytes());
    body[12..16].copy_from_slice(&0x1234u32.to_le_bytes());
    body[16..24].copy_from_slice(&0x5678u64.to_le_bytes());
    body[24..28].copy_from_slice(&declared_input_size.to_le_bytes());
    body[28..32].copy_from_slice(&8u32.to_le_bytes());
    body.extend(input);
    body
}

#[tokio::test]
async fn ioctl_is_strictly_framed_and_explicitly_unsupported_without_mutation() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/stable", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let before = fs.lstat("/stable").await.unwrap();
    let mut session = FuseSession::new(fs.clone());
    let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();

    let errno = |reply: &[u8]| i32::from_le_bytes(reply[4..8].try_into().unwrap());
    for body in [vec![0; 31], ioctl_body(3, b"ab"), ioctl_body(0, b"\xA5")] {
        let reply = session
            .handle(&frame(FUSE_IOCTL, 0, &body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), -22);
    }

    for body in [ioctl_body(0, b""), ioctl_body(3, b"abc")] {
        let reply = session
            .handle(&frame(FUSE_IOCTL, 0, &body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), -38);
    }

    let after = fs.lstat("/stable").await.unwrap();
    assert_eq!(after.mode, before.mode);
    assert_eq!(after.size, before.size);
    assert!(session.negotiated.is_some());
    let lookup = session
        .handle(&frame(1, 1, b"stable\0"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&lookup), 0);
}

#[tokio::test]
async fn directory_and_symlink_mutations_through_frames() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());
    let mut mkdir = vec![0; 8];
    mkdir[..4].copy_from_slice(&0o750u32.to_le_bytes());
    mkdir.extend(b"old\0");
    let directory = number(&request(&mut session, 9, 1, &mkdir).await, 0);
    let link = number(
        &request(&mut session, 6, directory, b"link\0../target\0").await,
        0,
    );
    assert_eq!(request(&mut session, 5, link, &[]).await, b"../target");
    let mut rename = 1u64.to_le_bytes().to_vec();
    rename.extend(b"old\0new\0");
    request(&mut session, 12, 1, &rename).await;
    assert_eq!(session.inodes.require_path(directory).unwrap(), "/new");
    assert_eq!(session.inodes.require_path(link).unwrap(), "/new/link");
    assert_eq!(fs.lstat("/new").await.unwrap().mode & 0o7777, 0o750);
    let reply = session
        .handle(&frame(11, 1, b"new\0"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -39);
    request(&mut session, 10, directory, b"link\0").await;
    request(&mut session, 11, 1, b"new\0").await;
    assert!(fs.lstat("/new").await.is_err());
    assert!(session.inodes.require_path(link).is_err());
}

#[tokio::test]
async fn create_still_sets_ownership_when_only_open_and_lchown_are_available() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(Arc::new(NoMknodDriver { inner: fs.clone() }));
    negotiate(&mut session).await;
    let mut body = vec![0; 16];
    body[..4].copy_from_slice(&0o1302u32.to_le_bytes());
    body[4..8].copy_from_slice(&0o600u32.to_le_bytes());
    body.extend(b"legacy\0");
    let reply = session
        .handle(&frame_with_credentials(35, 1, &body, 21, 22))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(errno(&reply), 0);
    let stat = fs.stat("/legacy").await.unwrap();
    assert_eq!((stat.uid, stat.gid), (21, 22));
    let node = number(&reply, 16);
    let handle = number(&reply, 144);
    request(&mut session, 18, node, &release_body(handle)).await;
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn create_only_installs_credentials_on_a_new_file() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());
    negotiate(&mut session).await;
    let mut body = vec![0; 16];
    body[4..8].copy_from_slice(&0o640u32.to_le_bytes());
    body.extend(b"owned\0");
    // The current name can already exist by the time CREATE is handled.
    // A nonexclusive open must not chown it. Exclusive errors are final.
    for (flags, uid, gid, expected) in [
        (0o302u32, 41, 51, 0),
        (0o302, 42, 52, -17),
        (0o102, 43, 53, 0),
        (0o1102, 44, 54, 0),
        (0o2, 45, 55, 0),
    ] {
        body[..4].copy_from_slice(&flags.to_le_bytes());
        let reply = session
            .handle(&frame_with_credentials(35, 1, &body, uid, gid))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(errno(&reply), expected);
        if expected == 0 {
            let inode = number(&reply, 16);
            let handle = number(&reply, 144);
            request(&mut session, 18, inode, &release_body(handle)).await;
        }
        assert_eq!(session.open_handles(), 0);
        let stat = fs.stat("/owned").await.unwrap();
        assert_eq!((stat.uid, stat.gid, stat.mode & 0o777), (41, 51, 0o640));
    }
}

#[tokio::test]
async fn create_sync_and_statfs_roundtrip() {
    let fs = Arc::new(MemoryFs::empty());
    let mut session = FuseSession::new(fs.clone());
    let mut create = vec![0; 16];
    create[..4].copy_from_slice(&0x42u32.to_le_bytes());
    create[4..8].copy_from_slice(&0o640u32.to_le_bytes());
    create.extend(b"created\0");
    let reply = request(&mut session, 35, 1, &create).await;
    assert_eq!(reply.len(), 144);
    let inode = number(&reply, 0);
    let handle = number(&reply, 128);
    let mut write = io_body(handle, 0, 4);
    write.extend(b"data");
    request(&mut session, 16, inode, &write).await;
    let mut sync = vec![0; 16];
    sync[..8].copy_from_slice(&handle.to_le_bytes());
    request(&mut session, 20, inode, &sync).await;
    sync[8] = 1;
    request(&mut session, 20, inode, &sync).await;
    let stats = request(&mut session, 17, inode, &[]).await;
    assert_eq!(stats.len(), 80);
    assert_eq!(number(&stats, 24), fs.statfs("/").await.unwrap().files);
    let decoded = decode_reply_body(
        FUSE_STATFS,
        &stats,
        Some(ProtocolContext {
            minor: 41,
            setxattr_ext: false,
        }),
    )
    .unwrap();
    assert!(
        matches!(decoded, FuseReplyBody::Statfs(value) if value.namelen == 255 && value.bsize == 4096)
    );
    assert_eq!(fs.stat("/created").await.unwrap().mode & 0o7777, 0o640);
    request(&mut session, 18, inode, &release_body(handle)).await;
}

#[tokio::test]
async fn readlink_uses_typed_wire_encoding_and_rejects_embedded_nul() {
    let fs = Arc::new(MemoryFs::empty());
    fs.symlink("target/λ", "/unicode").await.unwrap();
    // MemoryFs intentionally permits this driver-level value so the transport
    // must enforce the FUSE wire invariant, just like the pinned oracle.
    fs.symlink("target\0tail", "/nul").await.unwrap();

    let mut session = FuseSession::new(fs);
    let unicode = number(&request(&mut session, 1, 1, b"unicode\0").await, 0);
    assert_eq!(
        request(&mut session, 5, unicode, &[]).await,
        "target/λ".as_bytes()
    );

    let nul = number(&request(&mut session, 1, 1, b"nul\0").await, 0);
    let reply = session.handle(&frame(5, nul, &[])).await.unwrap().unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -5);
    assert_eq!(reply.len(), 16);
}

#[tokio::test]
async fn directory_plus_only_acquires_visible_live_entries_and_preserves_cookies() {
    use mount_rs_fuse::protocol::{dirent_plus_size, unpack_dirents, unpack_dirents_plus};

    let fs = Arc::new(MemoryFs::empty());
    let names = ["a-longer-name-λ", "b", "c-vanished", "d"];
    for name in names {
        let file = fs.open(&format!("/{name}"), "w", 0o640).await.unwrap();
        file.write(name.as_bytes(), None).await.unwrap();
        file.close().await.unwrap();
    }
    let mut session = FuseSession::with_options(
        fs.clone(),
        FuseSessionOptions {
            entry_timeout: Duration::new(2, 300),
            attr_timeout: Duration::new(4, 500),
            ..Default::default()
        },
    );
    let handle = number(&request(&mut session, FUSE_OPENDIR, 1, &[0; 8]).await, 0);
    let plain = request(&mut session, 28, 1, &io_body(handle, 0, 4096)).await;
    let entries = unpack_dirents(&plain).unwrap();
    assert_eq!(entries.len(), names.len() + 2);
    let vanished = &entries[4].name;
    fs.unlink(&format!("/{vanished}")).await.unwrap();
    let size: usize = entries[2..5]
        .iter()
        .map(|e| dirent_plus_size(e.name.len(), None))
        .sum();
    let page = request(&mut session, 44, 1, &io_body(handle, 2, size as u32)).await;
    assert_eq!(page.len(), size);
    let rows = unpack_dirents_plus(&page, None).unwrap();
    assert_eq!(rows.len(), 3);
    for (actual, expected) in rows.iter().zip(&entries[2..5]) {
        assert_eq!(actual.dirent.name, expected.name);
        assert_eq!(actual.dirent.off, expected.off);
        let path = format!("/{}", expected.name);
        let entry = &actual.entry;
        if &expected.name == vanished {
            assert_eq!((entry.nodeid, actual.dirent.ino), (0, 0));
            assert!(session.inodes.at(&path).is_none());
        } else {
            assert_eq!(actual.dirent.ino, expected.ino);
            assert_eq!(entry.attr.ino, expected.ino);
            assert_eq!(entry.attr.size, expected.name.len() as u64);
            assert_eq!((entry.entry_valid, entry.entry_valid_nsec), (2, 300));
            assert_eq!((entry.attr_valid, entry.attr_valid_nsec), (4, 500));
            assert_eq!(session.inodes.get(entry.nodeid).unwrap().nlookup, 1);
        }
    }
    assert!(
        session
            .inodes
            .at(&format!("/{}", entries[5].name))
            .is_none()
    );
    let next = request(&mut session, 44, 1, &io_body(handle, 5, 4096)).await;
    let last = unpack_dirents_plus(&next, None).unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].dirent, entries[5]);
    assert!(
        request(&mut session, 44, 1, &io_body(handle, 6, u32::MAX))
            .await
            .is_empty()
    );
    let dots = request(&mut session, 44, 1, &io_body(handle, 0, 320)).await;
    let dots = unpack_dirents_plus(&dots, None).unwrap();
    assert_eq!(dots.len(), 2);
    assert!(dots.iter().all(|e| e.entry.nodeid == 0));
    request(&mut session, FUSE_RELEASEDIR, 1, &release_body(handle)).await;
}

#[tokio::test]
async fn directory_pages_use_stable_cookies_and_refresh_on_rewind() {
    let fs = Arc::new(MemoryFs::empty());
    let file = fs.open("/a", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    let mut session = FuseSession::new(fs.clone());
    let opened = request(&mut session, 27, 1, &[0; 8]).await;
    let handle = number(&opened, 0);
    assert!(
        request(&mut session, 28, 1, &io_body(handle, 0, 31))
            .await
            .is_empty()
    );
    let first = request(&mut session, 28, 1, &io_body(handle, 0, 32)).await;
    assert_eq!(&first[24..25], b".");
    assert_eq!(number(&first, 8), 1);
    let second = request(&mut session, 28, 1, &io_body(handle, 1, 32)).await;
    assert_eq!(&second[24..26], b"..");
    let third = request(&mut session, 28, 1, &io_body(handle, 2, 32)).await;
    assert_eq!(&third[24..25], b"a");
    let file = fs.open("/b", "w", 0o644).await.unwrap();
    file.close().await.unwrap();
    assert!(
        request(&mut session, 28, 1, &io_body(handle, 3, 32))
            .await
            .is_empty()
    );
    let refreshed = request(&mut session, 28, 1, &io_body(handle, 0, 4096)).await;
    assert_eq!(refreshed.len(), 128);
    assert_eq!(&refreshed[120..121], b"b");
    assert!(session.inodes.at("/a").is_none());
    assert!(
        request(&mut session, 44, 1, &io_body(handle, 2, 159))
            .await
            .is_empty()
    );
    assert!(session.inodes.at("/a").is_none());
    let plus = request(&mut session, 44, 1, &io_body(handle, 2, 160)).await;
    assert_eq!(plus.len(), 160);
    let id = number(&plus, 0);
    assert_eq!(session.inodes.get(id).unwrap().nlookup, 1);
    session
        .handle(&frame(2, id, &1u64.to_le_bytes()))
        .await
        .unwrap();
    assert!(session.inodes.get(id).is_none());
    request(&mut session, 29, 1, &release_body(handle)).await;
    let reply = session
        .handle(&frame(28, 1, &io_body(handle, 0, 32)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -9);
}

async fn replace_fixture() -> (FuseSession, u64, u64) {
    let fs = Arc::new(MemoryFs::empty());
    for (path, bytes) in [("/live", "before"), ("/tmp", "after")] {
        let file = fs.open(path, "w", 0o644).await.unwrap();
        file.write(bytes.as_bytes(), None).await.unwrap();
        file.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs);
    let old = number(&request(&mut session, FUSE_LOOKUP, 1, b"live\0").await, 0);
    let new = number(&request(&mut session, FUSE_LOOKUP, 1, b"tmp\0").await, 0);
    (session, old, new)
}

#[tokio::test]
async fn rename_between_lookup_and_open_preserves_both_versions() {
    let (mut session, old, new) = replace_fixture().await;
    request(&mut session, FUSE_RENAME, 1, &rename_body(1, "tmp", "live")).await;
    assert_eq!(
        number(&request(&mut session, FUSE_LOOKUP, 1, b"live\0").await, 0),
        new
    );
    let old_fh = number(&request(&mut session, FUSE_OPEN, old, &[0; 8]).await, 0);
    let late_fh = number(&request(&mut session, FUSE_OPEN, old, &[0; 8]).await, 0);
    let new_fh = number(&request(&mut session, FUSE_OPEN, new, &[0; 8]).await, 0);
    assert_eq!(session.open_handles(), 3);
    assert_ne!(old_fh, late_fh);
    assert_eq!(
        request(&mut session, FUSE_READ, old, &io_body(old_fh, 0, 32)).await,
        b"before"
    );
    assert_eq!(
        failed_request(&mut session, FUSE_READ, new, &io_body(old_fh, 0, 32)).await,
        -9
    );
    request(&mut session, FUSE_RELEASE, old, &release_body(old_fh)).await;
    // A writable or truncating open must never use the shared read pin.
    assert_eq!(
        failed_request(&mut session, FUSE_OPEN, old, &[2, 2, 0, 0, 0, 0, 0, 0]).await,
        -2
    );
    assert!(
        session
            .handle(&frame(FUSE_FORGET, old, &1u64.to_le_bytes()))
            .await
            .unwrap()
            .is_none()
    );
    assert!(session.inodes.get(old).is_none());
    assert_eq!(
        request(&mut session, FUSE_READ, old, &io_body(late_fh, 2, 32)).await,
        b"fore"
    );
    assert_eq!(
        request(&mut session, FUSE_READ, new, &io_body(new_fh, 0, 32)).await,
        b"after"
    );
    request(&mut session, FUSE_RELEASE, old, &release_body(late_fh)).await;
    request(&mut session, FUSE_RELEASE, new, &release_body(new_fh)).await;
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn replaced_lookup_survives_getattr_and_partial_forget_until_final_batch() {
    let (mut session, old, _) = replace_fixture().await;
    assert_eq!(
        number(&request(&mut session, FUSE_LOOKUP, 1, b"live\0").await, 0),
        old
    );
    let mut body = rename_body(1, "tmp", "live");
    body.splice(8..8, [0; 8]);
    request(&mut session, FUSE_RENAME2, 1, &body).await;
    session
        .handle(&frame(FUSE_FORGET, old, &1u64.to_le_bytes()))
        .await
        .unwrap();
    assert_eq!(
        number(
            &request(&mut session, FUSE_GETATTR, old, &[0; 16]).await,
            24
        ),
        6
    );
    request(&mut session, FUSE_ACCESS, old, &access_body(4)).await;
    assert_eq!(session.open_handles(), 0);
    let batch = [1u64, old, 1]
        .into_iter()
        .flat_map(u64::to_le_bytes)
        .collect::<Vec<_>>();
    assert!(
        session
            .handle(&frame(FUSE_BATCH_FORGET, 0, &batch))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        failed_request(&mut session, FUSE_OPEN, old, &[0; 8]).await,
        -116
    );
}

#[tokio::test]
async fn detached_read_without_identity_requests_kernel_revalidation() {
    let fs = Arc::new(MemoryFs::empty());
    for path in ["/live", "/tmp"] {
        fs.open(path, "w", 0o644)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }
    let mut session = FuseSession::with_options(
        fs,
        FuseSessionOptions {
            use_driver_ino: false,
            ..Default::default()
        },
    );
    let old = number(&request(&mut session, FUSE_LOOKUP, 1, b"live\0").await, 0);
    request(&mut session, FUSE_RENAME, 1, &rename_body(1, "tmp", "live")).await;
    assert_eq!(
        failed_request(&mut session, FUSE_OPEN, old, &[0; 8]).await,
        -116
    );
    assert_eq!(
        failed_request(&mut session, FUSE_GETATTR, old, &[0; 16]).await,
        -116
    );
    assert_eq!(
        failed_request(&mut session, FUSE_ACCESS, old, &access_body(4)).await,
        -116
    );
    assert_eq!(session.open_handles(), 0);
    let new = number(&request(&mut session, FUSE_LOOKUP, 1, b"live\0").await, 0);
    assert_ne!(old, new);
    request(&mut session, FUSE_OPEN, new, &[0; 8]).await;
    session.destroy().await;
}

#[tokio::test]
async fn failed_rename_leaves_no_pin_and_destroy_drops_unforgotten_replacements() {
    let (mut session, old, _) = replace_fixture().await;
    assert_eq!(
        failed_request(
            &mut session,
            FUSE_RENAME,
            1,
            &rename_body(1, "missing", "live")
        )
        .await,
        -2
    );
    assert_eq!(session.inodes.require_path(old).unwrap(), "/live");
    request(&mut session, FUSE_RENAME, 1, &rename_body(1, "tmp", "live")).await;
    request(&mut session, FUSE_OPEN, old, &[0; 8]).await;
    session.destroy().await;
    assert_eq!(session.open_handles(), 0);
}

#[tokio::test]
async fn file_io_and_orphan_handles_through_fuse_frames() {
    let fs = Arc::new(MemoryFs::empty());
    let initial = fs.open("/file", "w", 0o644).await.unwrap();
    initial.write(b"abcdef", None).await.unwrap();
    initial.close().await.unwrap();
    let mut session = FuseSession::new(fs.clone());
    let entry = request(&mut session, 1, 1, b"file\0").await;
    assert_eq!(entry.len(), 128);
    let inode = number(&entry, 0);
    let opened = request(&mut session, 14, inode, &[2, 0, 0, 0, 0, 0, 0, 0]).await;
    let handle = number(&opened, 0);
    let mut write = io_body(handle, 1, 2);
    write.extend(b"XY");
    assert_eq!(
        request(&mut session, 16, inode, &write).await,
        [2, 0, 0, 0, 0, 0, 0, 0]
    );
    assert_eq!(
        request(&mut session, 15, inode, &io_body(handle, 0, 32)).await,
        b"aXYdef"
    );
    fs.unlink("/file").await.unwrap();
    session.inodes.unbind("/file");
    let mut getattr = vec![0; 16];
    getattr[0] = 1;
    getattr[8..].copy_from_slice(&handle.to_le_bytes());
    let attributes = request(&mut session, 3, inode, &getattr).await;
    assert_eq!(attributes.len(), 104);
    assert_eq!(number(&attributes, 24), 6);
    request(&mut session, 18, inode, &release_body(handle)).await;
    let reply = session
        .handle(&frame(15, inode, &io_body(handle, 0, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(reply[4..8].try_into().unwrap()), -9);
    assert!(
        session
            .handle(&frame(2, inode, &1u64.to_le_bytes()))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn uncached_sessions_emit_zero_ttls_and_direct_io_for_open_and_create() {
    use mount_rs_fuse::{FOPEN_DIRECT_IO, FUSE_DIRECT_IO_ALLOW_MMAP, FUSE_WRITEBACK_CACHE};
    let fs = Arc::new(MemoryFs::empty());
    fs.open("/visible", "w", 0o600)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let mut options = FuseSessionOptions::default();
    options.init.flags |= FUSE_WRITEBACK_CACHE | FUSE_DIRECT_IO_ALLOW_MMAP;
    let options = options.without_kernel_cache();
    assert_eq!(
        options.init.flags & (FUSE_WRITEBACK_CACHE | FUSE_DIRECT_IO_ALLOW_MMAP),
        0
    );
    let mut session = FuseSession::with_options(fs, options);
    let lookup = request(&mut session, 1, 1, b"visible\0").await;
    assert_eq!(&lookup[16..40], &[0; 24]);
    // Zero negative TTL returns ENOENT instead of a cacheable negative entry.
    let missing = session
        .handle(&frame(1, 1, b"missing\0"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i32::from_le_bytes(missing[4..8].try_into().unwrap()), -2);
    let inode = number(&lookup, 0);
    let attrs = request(&mut session, 3, inode, &[0; 16]).await;
    assert_eq!(&attrs[..12], &[0; 12]);
    let opened = request(&mut session, 14, inode, &[0; 8]).await;
    assert_eq!(
        u32::from_le_bytes(opened[8..12].try_into().unwrap()),
        FOPEN_DIRECT_IO
    );
    let mut create = vec![0; 16];
    create[..4].copy_from_slice(&0x42u32.to_le_bytes());
    create[4..8].copy_from_slice(&0o600u32.to_le_bytes());
    create.extend(b"created-uncached\0");
    let created = request(&mut session, 35, 1, &create).await;
    assert_eq!(&created[16..40], &[0; 24]);
    assert_eq!(
        u32::from_le_bytes(created[136..140].try_into().unwrap()),
        FOPEN_DIRECT_IO
    );
}

#[tokio::test]
async fn metadata_requests_reject_unknown_or_wrong_inode_handles_before_mutation() {
    let fs = Arc::new(MemoryFs::empty());
    for name in ["/first", "/second"] {
        let file = fs.open(name, "w", 0o600).await.unwrap();
        file.write(b"unchanged", Some(0)).await.unwrap();
        file.close().await.unwrap();
    }
    let mut session = FuseSession::new(fs.clone());
    let first = number(&request(&mut session, 1, 1, b"first\0").await, 0);
    let second = number(&request(&mut session, 1, 1, b"second\0").await, 0);
    let opened = request(&mut session, 14, first, &[2, 0, 0, 0, 0, 0, 0, 0]).await;
    let first_handle = number(&opened, 0);
    for (node, handle) in [(first, u64::MAX), (second, first_handle)] {
        let mut getattr = vec![0; 16];
        getattr[..4].copy_from_slice(&1u32.to_le_bytes());
        getattr[8..16].copy_from_slice(&handle.to_le_bytes());
        let response = session
            .handle(&frame(3, node, &getattr))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(i32::from_le_bytes(response[4..8].try_into().unwrap()), -9);
        let mut setattr = vec![0; 88];
        setattr[..4].copy_from_slice(&(64u32 | 8).to_le_bytes());
        setattr[8..16].copy_from_slice(&handle.to_le_bytes());
        // Truncate to zero must not run on either the supplied or fallback inode.
        let response = session
            .handle(&frame(4, node, &setattr))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(i32::from_le_bytes(response[4..8].try_into().unwrap()), -9);
        for opcode in [15, 16, 18, 20, 25] {
            let mut body = match opcode {
                15 | 16 => io_body(handle, 0, 1),
                20 => vec![0; 16],
                _ => vec![0; 24],
            };
            body[..8].copy_from_slice(&handle.to_le_bytes());
            if opcode == 16 {
                body.push(b'X');
            }
            let reply = session
                .handle(&frame(opcode, node, &body))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                i32::from_le_bytes(reply[4..8].try_into().unwrap()),
                -9,
                "mismatched handle for opcode {opcode}"
            );
        }
        assert_eq!(fs.stat("/first").await.unwrap().size, 9);
        assert_eq!(fs.stat("/second").await.unwrap().size, 9);
    }
    request(&mut session, 18, first, &release_body(first_handle)).await;
}

#[tokio::test]
async fn directory_handles_reject_wrong_inode_without_closing_the_valid_session() {
    let fs = Arc::new(MemoryFs::empty());
    fs.mkdir("/left", Default::default()).await.unwrap();
    fs.mkdir("/right", Default::default()).await.unwrap();
    let mut session = FuseSession::new(fs);
    let left = number(&request(&mut session, 1, 1, b"left\0").await, 0);
    let right = number(&request(&mut session, 1, 1, b"right\0").await, 0);
    let opened = request(&mut session, 27, left, &[0; 8]).await;
    let handle = number(&opened, 0);
    for (node, supplied_handle) in [(right, handle), (left, u64::MAX)] {
        for opcode in [28, 44, 30, 29] {
            let mut body = match opcode {
                28 | 44 => io_body(supplied_handle, 0, 4096),
                30 => vec![0; 16],
                _ => vec![0; 24],
            };
            body[..8].copy_from_slice(&supplied_handle.to_le_bytes());
            let reply = session
                .handle(&frame(opcode, node, &body))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                i32::from_le_bytes(reply[4..8].try_into().unwrap()),
                -9,
                "directory handle mismatch for opcode {opcode}"
            );
        }
    }
    assert!(
        !request(&mut session, 28, left, &io_body(handle, 0, 4096))
            .await
            .is_empty()
    );
    request(&mut session, 29, left, &release_body(handle)).await;
}
