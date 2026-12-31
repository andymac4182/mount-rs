//! FsDriver adapter over the bounded remote request protocol.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use mount_rs_core::driver::{CreateEntryRequest, CreatedEntries};
use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FsDriver, FsError, GuardedMutation,
    GuardedMutationResult, GuardedRead, GuardedReadResult, MkdirOptions, PathIdentity, Stats,
    StatsFs,
};
use mount_rs_remote_protocol::inline::{self, OpenReadResult};
use mount_rs_remote_protocol::{Operation, OperationName};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::{
    connection::{ClientError, RemoteConnection},
    workspace_io::WorkspaceIo,
};

const MAX_IO: usize = 1024 * 1024;
const MAX_DIRECTORY_ENTRIES: usize = 4096;

#[derive(Clone)]
pub struct RemoteFsDriver {
    connection: Arc<RemoteConnection>,
    drive_id: Arc<str>,
    capabilities: Capabilities,
    guarded_reads: bool,
    guarded_mutations: bool,
    stable_inode_ids: bool,
    detached_attributes: bool,
    utimens: bool,
    inline_file_io: bool,
    exclusive_session: bool,
    workspace: bool,
    create_entry: bool,
    workspace_create: bool,
    workspace_set_times: bool,
    workspace_io: Option<WorkspaceIo>,
    workspace_write_stat: bool,
    clean_read_close: bool,
}

impl RemoteFsDriver {
    pub async fn new(
        connection: Arc<RemoteConnection>,
        drive_id: String,
    ) -> Result<Self, ClientError> {
        Self::new_with_workspace(connection, drive_id, false).await
    }

    pub async fn new_with_workspace(
        connection: Arc<RemoteConnection>,
        drive_id: String,
        workspace: bool,
    ) -> Result<Self, ClientError> {
        let value = connection
            .request(
                &drive_id,
                Operation {
                    name: OperationName::Capabilities,
                    body: if workspace {
                        json!({"workspace": true})
                    } else {
                        Value::Null
                    },
                },
            )
            .await?;
        let guarded_reads = value
            .get("guarded_reads")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let guarded_mutations = value
            .get("guarded_mutations")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let stable_inode_ids = value
            .get("stable_inode_ids")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let detached_attributes = value
            .get("detached_handle_attributes")
            .and_then(Value::as_bool)
            == Some(true);
        let utimens = value
            .get("utimens")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let inline_file_io = value.get("inline_file_io").and_then(Value::as_bool) == Some(true);
        let exclusive_session =
            value.get("exclusive_session").and_then(Value::as_bool) == Some(true);
        let clean_read_close = exclusive_session
            && value.get("clean_read_close").and_then(Value::as_bool) == Some(true);
        let workspace =
            exclusive_session && value.get("workspace").and_then(Value::as_bool) == Some(true);
        let create_entry = workspace && value["create_entry"].as_bool() == Some(true);
        let workspace_create = create_entry && value["workspace_create"].as_bool() == Some(true);
        let workspace_set_times = workspace && value["workspace_set_times"].as_bool() == Some(true);
        let drive_id: Arc<str> = drive_id.into();
        let workspace_io = (workspace && value["workspace_io"].as_bool() == Some(true))
            .then(|| WorkspaceIo::new(connection.clone(), drive_id.clone()));
        let workspace_write_stat =
            workspace_io.is_some() && value["workspace_write_stat"].as_bool() == Some(true);
        let capabilities = serde_json::from_value(value).map_err(|_| ClientError::Protocol)?;
        Ok(Self {
            connection,
            drive_id,
            capabilities,
            guarded_reads,
            guarded_mutations,
            stable_inode_ids,
            detached_attributes,
            utimens,
            inline_file_io,
            exclusive_session,
            workspace,
            create_entry,
            workspace_create,
            workspace_set_times,
            workspace_io,
            workspace_write_stat,
            clean_read_close,
        })
    }

    /// The server reserves this Drive for the lifetime of this connection.
    pub fn exclusive_session(&self) -> bool {
        self.exclusive_session
    }

    pub fn workspace(&self) -> bool {
        self.workspace
    }

    pub async fn drain_workspace_io(&self) -> mount_rs_core::Result<()> {
        if let Some(io) = &self.workspace_io {
            io.drain().await.map_err(fs_error)?;
        }
        Ok(())
    }

    async fn call<T: DeserializeOwned>(
        &self,
        name: OperationName,
        body: Value,
    ) -> mount_rs_core::Result<T> {
        call(&self.connection, &self.drive_id, name, body).await
    }

    fn handle(&self, id: u64) -> Arc<dyn FileHandle> {
        Arc::new(RemoteHandle {
            connection: Arc::clone(&self.connection),
            drive_id: Arc::clone(&self.drive_id),
            id,
            workspace_io: self.workspace_io.clone(),
            workspace_write_stat: self.workspace_write_stat,
            closed: AtomicBool::new(false),
        })
    }

    async fn open_handle(&self, body: Value) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
        let reply = self
            .connection
            .request(
                &self.drive_id,
                Operation {
                    name: OperationName::Open,
                    body,
                },
            )
            .await
            .map_err(fs_error)?;
        let id = reply
            .as_u64()
            .filter(|id| *id != 0)
            .ok_or_else(|| self.invalid_file_response())?;
        Ok(self.handle(id))
    }

    fn invalid_file_response(&self) -> FsError {
        // A malformed reply may leave an unidentifiable open handle or
        // an ambiguous write. Terminate the session and never replay.
        self.connection.close();
        FsError::new(ErrorCode::Eproto)
    }
}

async fn call<T: DeserializeOwned>(
    connection: &RemoteConnection,
    drive_id: &str,
    name: OperationName,
    body: Value,
) -> mount_rs_core::Result<T> {
    let value = connection
        .request(drive_id, Operation { name, body })
        .await
        .map_err(fs_error)?;
    serde_json::from_value(value).map_err(|_| FsError::new(ErrorCode::Eproto))
}

pub(crate) fn fs_error(error: ClientError) -> FsError {
    let code = match error {
        ClientError::Remote(code) => match code.as_str() {
            "EPERM" => ErrorCode::Eperm,
            "ENOENT" => ErrorCode::Enoent,
            "EINTR" => ErrorCode::Eintr,
            "EIO" => ErrorCode::Eio,
            "ENXIO" => ErrorCode::Enxio,
            "EBADF" => ErrorCode::Ebadf,
            "EAGAIN" => ErrorCode::Eagain,
            "ENOMEM" => ErrorCode::Enomem,
            "EACCES" => ErrorCode::Eacces,
            "EBUSY" => ErrorCode::Ebusy,
            "EEXIST" => ErrorCode::Eexist,
            "EXDEV" => ErrorCode::Exdev,
            "ENODEV" => ErrorCode::Enodev,
            "ENOTDIR" => ErrorCode::Enotdir,
            "EISDIR" => ErrorCode::Eisdir,
            "EINVAL" => ErrorCode::Einval,
            "ENFILE" => ErrorCode::Enfile,
            "EMFILE" => ErrorCode::Emfile,
            "EFBIG" => ErrorCode::Efbig,
            "ENOSPC" => ErrorCode::Enospc,
            "ESPIPE" => ErrorCode::Espipe,
            "EROFS" => ErrorCode::Erofs,
            "EMLINK" => ErrorCode::Emlink,
            "ERANGE" => ErrorCode::Erange,
            "ENAMETOOLONG" => ErrorCode::Enametoolong,
            "ENOSYS" => ErrorCode::Enosys,
            "ENOTEMPTY" => ErrorCode::Enotempty,
            "ELOOP" => ErrorCode::Eloop,
            "ENODATA" => ErrorCode::Enodata,
            "EPROTO" => ErrorCode::Eproto,
            "EOVERFLOW" => ErrorCode::Eoverflow,
            "ENOTSUP" => ErrorCode::Enotsup,
            "ESTALE" => ErrorCode::Estale,
            "EDQUOT" => ErrorCode::Edquot,
            _ => ErrorCode::Eproto,
        },
        ClientError::Authentication | ClientError::Credential => ErrorCode::Eacces,
        ClientError::Transport | ClientError::Protocol => ErrorCode::Eio,
    };
    FsError::new(code)
}

struct RemoteHandle {
    connection: Arc<RemoteConnection>,
    drive_id: Arc<str>,
    id: u64,
    workspace_io: Option<WorkspaceIo>,
    workspace_write_stat: bool,
    /// Set by close before it sends. A call that reaches the server after
    /// the close finds the handle gone and gets `EBADF` there; one that is
    /// ahead of it is ordered against the close by the provider's own
    /// handle, which is where that ordering has to hold anyway, because the
    /// server's sweeps close handles without asking any client.
    closed: AtomicBool,
}

impl Drop for RemoteHandle {
    fn drop(&mut self) {
        if !*self.closed.get_mut() {
            self.connection
                .abandon_handle(Arc::clone(&self.drive_id), self.id);
        }
    }
}

impl RemoteHandle {
    async fn call<T: DeserializeOwned>(
        &self,
        name: OperationName,
        mut body: Value,
    ) -> mount_rs_core::Result<T> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        body["handle"] = json!(self.id);
        call(&self.connection, &self.drive_id, name, body).await
    }
}

#[async_trait]
impl FileHandle for RemoteHandle {
    fn fd(&self) -> Option<u64> {
        Some(self.id)
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> mount_rs_core::Result<usize> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        let length = buffer.len().min(MAX_IO);
        self.connection
            .read(&self.drive_id, self.id, position, &mut buffer[..length])
            .await
            .map_err(fs_error)
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> mount_rs_core::Result<usize> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        if let (Some(io), Some(position)) = (&self.workspace_io, position)
            && buffer.len() <= inline::MAX_BYTES
        {
            return io
                .write(&self.connection, self.id, position, buffer, false)
                .await
                .map(|(count, _)| count)
                .map_err(fs_error);
        }
        self.connection
            .write(
                &self.drive_id,
                self.id,
                position,
                &buffer[..buffer.len().min(MAX_IO)],
            )
            .await
            .map_err(fs_error)
    }

    async fn write_with_stat(
        &self,
        buffer: &[u8],
        position: u64,
    ) -> mount_rs_core::Result<(usize, Option<Stats>)> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        if self.workspace_write_stat
            && let Some(io) = &self.workspace_io
            && buffer.len() <= inline::MAX_BYTES
        {
            return io
                .write(&self.connection, self.id, position, buffer, true)
                .await
                .map_err(fs_error);
        }
        self.write(buffer, Some(position))
            .await
            .map(|count| (count, None))
    }

    fn write_requires_completion(&self) -> bool {
        self.workspace_io.is_some()
    }

    async fn release(&self) -> mount_rs_core::Result<()> {
        let Some(io) = &self.workspace_io else {
            return self.close().await;
        };
        if self.closed.swap(true, Ordering::AcqRel) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        io.close(self.id).await.map_err(fs_error)
    }

    async fn stat(&self) -> mount_rs_core::Result<Stats> {
        self.call(OperationName::HandleStat, json!({})).await
    }
    async fn truncate(&self, length: u64) -> mount_rs_core::Result<()> {
        self.call(OperationName::HandleTruncate, json!({"length":length}))
            .await
    }
    async fn sync(&self) -> mount_rs_core::Result<()> {
        self.call(OperationName::HandleSync, json!({})).await
    }
    async fn datasync(&self) -> mount_rs_core::Result<()> {
        self.call(OperationName::HandleDatasync, json!({})).await
    }
    async fn close(&self) -> mount_rs_core::Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        self.connection
            .close_handle(&self.drive_id, self.id)
            .await
            .map_err(fs_error)
    }
}

#[async_trait]
impl FsDriver for RemoteFsDriver {
    fn capabilities(&self) -> Capabilities {
        self.capabilities
    }
    fn supports_clean_read_close(&self) -> bool {
        self.clean_read_close
    }
    fn supports_guarded_reads(&self) -> bool {
        self.guarded_reads
    }
    fn supports_guarded_mutations(&self) -> bool {
        self.guarded_mutations
    }
    fn stable_inode_ids(&self) -> bool {
        self.stable_inode_ids
    }
    fn supports_detached_handle_attributes(&self) -> bool {
        self.detached_attributes
    }

    async fn guarded_read(&self, request: GuardedRead) -> mount_rs_core::Result<GuardedReadResult> {
        if !self.guarded_reads {
            return Err(FsError::enotsup("guarded read"));
        }
        let body = serde_json::to_value(request).map_err(|_| FsError::new(ErrorCode::Einval))?;
        self.call(OperationName::GuardedRead, body).await
    }

    async fn guarded_mutation(
        &self,
        request: GuardedMutation,
    ) -> mount_rs_core::Result<GuardedMutationResult> {
        if !self.guarded_mutations {
            return Err(FsError::enotsup("guarded mutation"));
        }
        let expects_handle = matches!(&request, GuardedMutation::Open { .. });
        let body = serde_json::to_value(request).map_err(|_| FsError::new(ErrorCode::Einval))?;
        let response: Value = self.call(OperationName::GuardedMutation, body).await?;
        // A different success variant can hide an allocated handle. Reject
        // it here before a lookup can treat it as an unsupported pin.
        match (expects_handle, response.get("kind").and_then(Value::as_str)) {
            (false, Some("applied")) => Ok(GuardedMutationResult::Applied),
            (false, Some("created")) => {
                let identity: PathIdentity = serde_json::from_value(
                    response
                        .get("identity")
                        .cloned()
                        .ok_or_else(|| self.invalid_file_response())?,
                )
                .map_err(|_| self.invalid_file_response())?;
                Ok(GuardedMutationResult::Created(identity))
            }
            (true, Some("opened")) => {
                let identity: PathIdentity = serde_json::from_value(
                    response
                        .get("identity")
                        .cloned()
                        .ok_or_else(|| self.invalid_file_response())?,
                )
                .map_err(|_| self.invalid_file_response())?;
                let id = response
                    .get("handle")
                    .and_then(Value::as_u64)
                    .filter(|id| *id != 0)
                    .ok_or_else(|| self.invalid_file_response())?;
                let handle = self.handle(id);
                Ok(GuardedMutationResult::Opened { handle, identity })
            }
            _ => Err(self.invalid_file_response()),
        }
    }

    async fn stat(&self, path: &str) -> mount_rs_core::Result<Stats> {
        self.call(OperationName::Stat, json!({"path":path})).await
    }
    async fn lstat(&self, path: &str) -> mount_rs_core::Result<Stats> {
        self.call(OperationName::Lstat, json!({"path":path})).await
    }
    async fn statfs(&self, path: &str) -> mount_rs_core::Result<StatsFs> {
        self.call(OperationName::Statfs, json!({"path":path})).await
    }
    async fn readdir(&self, path: &str) -> mount_rs_core::Result<Vec<DirEntry>> {
        self.readdir_bounded(path, MAX_DIRECTORY_ENTRIES).await
    }
    async fn readdir_bounded(
        &self,
        path: &str,
        max_entries: usize,
    ) -> mount_rs_core::Result<Vec<DirEntry>> {
        if max_entries == 0 || max_entries > MAX_DIRECTORY_ENTRIES {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let entries: Vec<DirEntry> = self
            .call(
                OperationName::ReaddirBounded,
                json!({"path":path,"max_entries":max_entries}),
            )
            .await?;
        if entries.len() > max_entries {
            return Err(FsError::new(ErrorCode::Eproto));
        }
        Ok(entries)
    }
    async fn read_file(&self, path: &str) -> mount_rs_core::Result<Vec<u8>> {
        let (handle, prefix) = if self.inline_file_io {
            let reply = self
                .connection
                .request(
                    &self.drive_id,
                    Operation {
                        name: OperationName::OpenRead,
                        body: json!({"path":path}),
                    },
                )
                .await
                .map_err(fs_error)?;
            let decode =
                |text: &str| inline::decode(text).map_err(|_| self.invalid_file_response());
            match serde_json::from_value(reply).map_err(|_| self.invalid_file_response())? {
                OpenReadResult::Complete(data) => return decode(&data),
                OpenReadResult::More {
                    handle,
                    data_base64,
                } => (self.handle(handle.get()), decode(&data_base64)?),
            }
        } else {
            (self.open(path, "r", 0).await?, Vec::new())
        };
        mount_rs_core::driver::read_file_from_handle(handle, path, prefix).await
    }

    async fn write_file(&self, path: &str, data: &[u8]) -> mount_rs_core::Result<()> {
        if !self.inline_file_io || data.len() > inline::MAX_BYTES {
            return mount_rs_core::driver::write_file_through_handle(self, path, data).await;
        }
        let encoded = inline::encode(data).map_err(|_| FsError::new(ErrorCode::Einval))?;
        let mut body = json!({"path":path});
        // Direct assignment lets the request reuse the encoded buffer.
        body["data_base64"] = Value::String(encoded);
        let reply = self
            .connection
            .request(
                &self.drive_id,
                Operation {
                    name: OperationName::Write,
                    body,
                },
            )
            .await
            .map_err(fs_error)?;
        if !reply.is_null() {
            return Err(self.invalid_file_response());
        }
        Ok(())
    }

    async fn open(
        &self,
        path: &str,
        flags: &str,
        mode: u32,
    ) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
        self.open_handle(json!({"path":path,"flags":flags,"mode":mode}))
            .await
    }
    fn supports_parallel_create_entries(&self) -> bool {
        self.create_entry
    }

    async fn try_create_entry(
        &self,
        path: &str,
        flags: mount_rs_core::OpenFlags,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> mount_rs_core::Result<Option<(Arc<dyn FileHandle>, Stats)>> {
        if !self.create_entry || !flags.create || !flags.exclusive {
            return Ok(None);
        }
        let reply: Value = self
            .call(
                OperationName::Open,
                json!({"path":path,"flags":flags,"mode":mode,"create_owner":{"uid":uid,"gid":gid}}),
            )
            .await?;
        if reply.is_null() {
            return Ok(None);
        }
        let (id, stats): (std::num::NonZeroU64, Stats) =
            serde_json::from_value(reply).map_err(|_| self.invalid_file_response())?;
        Ok(Some((self.handle(id.get()), stats)))
    }

    fn supports_set_times_with_stat(&self) -> bool {
        self.workspace_set_times
    }

    async fn try_set_times_with_stat(
        &self,
        target: &mount_rs_core::PathGuard,
        atime_ms: Option<i64>,
        mtime_ms: Option<i64>,
    ) -> mount_rs_core::Result<Option<Stats>> {
        if !self.supports_set_times_with_stat() {
            return Ok(None);
        }
        self.call(
            OperationName::WorkspaceSetTimes,
            json!({ "target": target, "atime_ms": atime_ms, "mtime_ms": mtime_ms }),
        )
        .await
    }

    async fn try_create_entries(
        &self,
        requests: &[CreateEntryRequest],
    ) -> mount_rs_core::Result<Option<CreatedEntries>> {
        use mount_rs_remote_protocol::workspace_create::{MAX_ITEMS, Reply};

        if !self.workspace_create || requests.len() > MAX_ITEMS || requests.is_empty() {
            return Ok(None);
        }
        let body = serde_json::to_value(requests).map_err(|_| FsError::new(ErrorCode::Einval))?;
        let value = self
            .connection
            .request(
                &self.drive_id,
                Operation {
                    name: OperationName::WorkspaceCreate,
                    body,
                },
            )
            .await
            .map_err(fs_error)?;
        let reply: Reply<Stats> =
            serde_json::from_value(value).map_err(|_| self.invalid_file_response())?;
        let mut ids = HashSet::with_capacity(requests.len());
        if reply.entries.len() != requests.len()
            || reply
                .entries
                .iter()
                .any(|result| matches!(result, Ok(Some((id, _))) if !ids.insert(*id)))
            || reply.parents.keys().any(|parent| {
                !requests
                    .iter()
                    .any(|request| request.parent() == Some(parent.as_str()))
            })
        {
            return Err(self.invalid_file_response());
        }
        let entries = reply
            .entries
            .into_iter()
            .map(|result| {
                result
                    .map(|entry| entry.map(|(id, stats)| (self.handle(id.get()), stats)))
                    .map_err(|error| fs_error(ClientError::Remote(error.code)))
            })
            .collect();
        Ok(Some(CreatedEntries {
            entries,
            parents: reply.parents,
        }))
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: mount_rs_core::OpenFlags,
        mode: u32,
    ) -> mount_rs_core::Result<Arc<dyn FileHandle>> {
        self.open_handle(json!({"path":path,"flags":flags,"mode":mode}))
            .await
    }
    async fn mkdir(
        &self,
        path: &str,
        options: MkdirOptions,
    ) -> mount_rs_core::Result<Option<String>> {
        self.call(
            OperationName::Mkdir,
            json!({"path":path,"recursive":options.recursive,"mode":options.mode.unwrap_or(0o777)}),
        )
        .await
    }
    async fn rmdir(&self, path: &str) -> mount_rs_core::Result<()> {
        self.call(OperationName::Rmdir, json!({"path":path})).await
    }
    async fn unlink(&self, path: &str) -> mount_rs_core::Result<()> {
        self.call(OperationName::Unlink, json!({"path":path})).await
    }
    async fn rename(&self, old_path: &str, new_path: &str) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Rename,
            json!({"path":old_path,"destination":new_path}),
        )
        .await
    }
    async fn link(&self, existing_path: &str, new_path: &str) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Link,
            json!({"path":existing_path,"destination":new_path}),
        )
        .await
    }
    async fn symlink(&self, target: &str, path: &str) -> mount_rs_core::Result<()> {
        self.call(OperationName::Symlink, json!({"target":target,"path":path}))
            .await
    }
    async fn readlink(&self, path: &str) -> mount_rs_core::Result<String> {
        self.call(OperationName::Readlink, json!({"path":path}))
            .await
    }
    async fn chmod(&self, path: &str, mode: u32) -> mount_rs_core::Result<()> {
        self.call(OperationName::Chmod, json!({"path":path,"mode":mode}))
            .await
    }
    async fn chown(&self, path: &str, uid: u32, gid: u32) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Chown,
            json!({"path":path,"uid":uid,"gid":gid}),
        )
        .await
    }
    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Lchown,
            json!({"path":path,"uid":uid,"gid":gid}),
        )
        .await
    }
    async fn truncate(&self, path: &str, length: u64) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Truncate,
            json!({"path":path,"length":length}),
        )
        .await
    }
    fn has_utimens(&self) -> bool {
        self.utimens
    }
    async fn utimens(
        &self,
        path: &str,
        atime_ns: i128,
        mtime_ns: i128,
        follow_symlinks: bool,
    ) -> mount_rs_core::Result<()> {
        self.call(OperationName::Utimens, json!({"path":path,"atime":atime_ns.to_string(),"mtime":mtime_ns.to_string(),"follow":follow_symlinks})).await
    }
    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Utimes,
            json!({"path":path,"atime":atime_ms,"mtime":mtime_ms}),
        )
        .await
    }
    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Lutimes,
            json!({"path":path,"atime":atime_ms,"mtime":mtime_ms}),
        )
        .await
    }
    async fn mknod(&self, path: &str, mode: u32, dev: u64) -> mount_rs_core::Result<()> {
        self.call(
            OperationName::Mknod,
            json!({"path":path,"mode":mode,"dev":dev}),
        )
        .await
    }
    async fn syncfs(&self) -> mount_rs_core::Result<()> {
        self.drain_workspace_io().await?;
        self.call(OperationName::Syncfs, Value::Null).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{ClientError, Transport};
    use mount_rs_remote_protocol::Message;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeTransport {
        seen: Mutex<Vec<Operation>>,
        guards: bool,
        hosting: Option<(bool, bool)>,
        inline: Option<Value>,
        open_reply: Option<Value>,
        bad_write_reply: bool,
        stall_read: bool,
        closed: tokio::sync::Notify,
        positions: Mutex<Vec<u64>>,
        writes: Mutex<Vec<usize>>,
    }

    #[async_trait]
    impl Transport for FakeTransport {
        async fn exchange(&self, message: Message) -> Result<Message, ClientError> {
            let Message::Request {
                request_id,
                operation,
                ..
            } = message
            else {
                panic!("request expected")
            };
            let response = match operation.name {
                OperationName::Capabilities => {
                    let mut value = serde_json::to_value(Capabilities::default()).unwrap();
                    if self.guards {
                        value["guarded_reads"] = json!(true);
                        value["guarded_mutations"] = json!(true);
                        value["stable_inode_ids"] = json!(true);
                        value["utimens"] = json!(true);
                    }
                    if self.inline.is_some() {
                        value["inline_file_io"] = json!(true);
                    }
                    if let Some((exclusive, clean)) = self.hosting {
                        value["exclusive_session"] = json!(exclusive);
                        value["clean_read_close"] = json!(clean);
                    }
                    value
                }
                OperationName::Stat => {
                    serde_json::json!({"dev":1,"ino":2,"mode":33188,"nlink":1,"uid":0,"gid":0,"rdev":0,"size":0,"blksize":4096,"blocks":0,"atime_ms":0,"mtime_ms":0,"ctime_ms":0,"birthtime_ms":0})
                }
                OperationName::GuardedRead => {
                    json!({"Stat":{"dev":1,"ino":2,"mode":33188,"nlink":1,"uid":0,"gid":0,"rdev":0,"size":0,"blksize":4096,"blocks":0,"atime_ms":0,"mtime_ms":0,"ctime_ms":0,"birthtime_ms":0}})
                }
                OperationName::GuardedMutation => self
                    .open_reply
                    .clone()
                    .unwrap_or_else(|| json!({"kind":"applied"})),
                OperationName::Open => self.open_reply.clone().unwrap_or(json!(7)),
                OperationName::OpenRead => self.inline.clone().expect("unsupported extension"),
                OperationName::WorkspaceIo => {
                    let items: Vec<mount_rs_remote_protocol::workspace_io::Item> =
                        serde_json::from_value(operation.body.clone()).unwrap();
                    let replies: Vec<mount_rs_remote_protocol::workspace_io::Reply> = items
                        .into_iter()
                        .map(|item| match item {
                            mount_rs_remote_protocol::workspace_io::Item::Close { .. } => Ok(None),
                            mount_rs_remote_protocol::workspace_io::Item::Write {
                                data_base64,
                                ..
                            } => Ok(Some(
                                mount_rs_remote_protocol::workspace_io::Written::Count(
                                    inline::decode(&data_base64).unwrap().len(),
                                ),
                            )),
                        })
                        .collect();
                    json!(replies)
                }
                OperationName::Write if self.bad_write_reply => json!("unexpected"),
                _ => Value::Null,
            };
            let close = operation.name == OperationName::HandleClose;
            self.seen.lock().unwrap().push(operation);
            if close {
                self.closed.notify_one();
            }
            Ok(Message::Response {
                request_id,
                result: Ok(response),
            })
        }

        async fn read(
            &self,
            _id: u64,
            request: &mount_rs_remote_protocol::binary::IoRequest<&str>,
            buffer: &mut [u8],
        ) -> Result<usize, ClientError> {
            assert_eq!(request.handle, 7);
            let pos = request.position.unwrap();
            self.positions.lock().unwrap().push(pos);
            if self.stall_read {
                std::future::pending::<()>().await;
            }
            let bytes = &b"abc"[pos as usize..];
            buffer[..bytes.len()].copy_from_slice(bytes);
            Ok(bytes.len())
        }

        async fn write(
            &self,
            _id: u64,
            request: &mount_rs_remote_protocol::binary::IoRequest<&str>,
            data: &[u8],
        ) -> Result<usize, ClientError> {
            assert_eq!((request.handle, request.position), (7, Some(0)));
            self.writes.lock().unwrap().push(data.len());
            Ok(data.len())
        }
    }

    #[tokio::test]
    async fn workspace_queue_reports_each_write_and_drains_releases_in_order() {
        let transport = Arc::new(FakeTransport::default());
        let connection = RemoteConnection::from_transport(transport.clone());
        let io = WorkspaceIo::new(connection.clone(), "drive".into());
        io.close(1).await.unwrap();
        let (first, second) = tokio::join!(
            io.write(&connection, 2, 0, b"one", false),
            io.write(&connection, 3, 5, b"four", false),
        );
        assert_eq!(first.unwrap(), (3, None));
        assert_eq!(second.unwrap(), (4, None));
        io.drain().await.unwrap();
        let requests = transport.seen.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].name, OperationName::WorkspaceIo);
        let items = requests[0].body.as_array().unwrap();
        assert_eq!(
            items
                .iter()
                .map(|item| item["handle"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
    }

    #[tokio::test]
    async fn open_handles_share_the_drive_name_until_the_last_close() {
        let transport = Arc::new(FakeTransport::default());
        let connection = RemoteConnection::from_transport(transport.clone());
        let driver = RemoteFsDriver::new(connection, "drive".into())
            .await
            .unwrap();
        let name = Arc::downgrade(&driver.drive_id);
        let handle = driver.open("/one", "r", 0).await.unwrap();
        drop(driver);
        assert_eq!(name.upgrade().as_deref(), Some("drive"));
        let mut buffer = [0; 3];
        assert_eq!(handle.read(&mut buffer, Some(0)).await.unwrap(), 3);
        assert_eq!(&buffer, b"abc");
        handle.close().await.unwrap();
        drop(handle);
        assert!(name.upgrade().is_none());
        assert_eq!(
            transport.seen.lock().unwrap().last().unwrap().name,
            OperationName::HandleClose
        );
    }

    #[tokio::test]
    async fn cancelling_a_file_read_releases_the_unreturned_handle_once() {
        for advertised in [false, true] {
            let transport = Arc::new(FakeTransport {
                inline: advertised.then(|| json!({"more":{"handle":7,"data_base64":"YWI="}})),
                stall_read: true,
                ..Default::default()
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            let driver = RemoteFsDriver::new(connection, "drive".into())
                .await
                .unwrap();
            tokio::select! {
                biased;
                _ = driver.read_file("/a") => panic!("read completed"),
                _ = std::future::ready(()) => {}
            }
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                transport.closed.notified(),
            )
            .await
            .unwrap();
            driver.stat("/next").await.unwrap();
            let seen = transport.seen.lock().unwrap();
            assert_eq!(seen.len(), 4);
            assert_eq!(seen[2].name, OperationName::HandleClose);
            assert_eq!(seen[2].body, json!({"handle":7}));
            assert_eq!(seen[3].name, OperationName::Stat);
        }
    }

    #[tokio::test]
    async fn file_operations_require_negotiation_and_resume_on_the_original_handle() {
        for advertised in [false, true] {
            let transport = Arc::new(FakeTransport {
                inline: advertised.then(|| json!({"more":{"handle":7,"data_base64":"YWI="}})),
                ..Default::default()
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            let volume = mount_rs_core::Loopback::new(
                RemoteFsDriver::new(connection, "drive".into())
                    .await
                    .unwrap(),
            );
            assert_eq!(volume.read_file("/a").await.unwrap(), b"abc");
            assert_eq!(
                *transport.positions.lock().unwrap(),
                [if advertised { 2 } else { 0 }, 3]
            );
            let limit = inline::MAX_BYTES;
            volume.write_file("/a", &vec![0xff; limit]).await.unwrap();
            volume
                .write_file("/a", &vec![0xff; limit + 1])
                .await
                .unwrap();
            let seen = transport.seen.lock().unwrap();
            let writes = transport.writes.lock().unwrap();
            assert_eq!(seen[2].name, OperationName::HandleClose);
            if advertised {
                assert_eq!(seen[1].name, OperationName::OpenRead);
                assert_eq!(seen[3].name, OperationName::Write);
                assert_eq!(
                    inline::decode(seen[3].body["data_base64"].as_str().unwrap()).unwrap(),
                    vec![0xff; limit]
                );
                assert_eq!(*writes, [limit + 1]);
            } else {
                assert_eq!(seen[1].name, OperationName::Open);
                assert_eq!(seen[3].name, OperationName::Open);
                assert_eq!(*writes, [limit, limit + 1]);
            }
            assert_eq!(seen[seen.len() - 2].name, OperationName::Open);
            assert_eq!(seen.last().unwrap().name, OperationName::HandleClose);
        }
    }

    #[tokio::test]
    async fn malformed_open_replies_invalidate_the_session_without_replay() {
        for reply in [json!(0), Value::Null, json!("7")] {
            let transport = Arc::new(FakeTransport {
                open_reply: Some(reply),
                ..Default::default()
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            let driver = RemoteFsDriver::new(connection, "drive".into())
                .await
                .unwrap();
            let Err(error) = driver.open("/a", "w", 0o644).await else {
                panic!("accepted invalid handle")
            };
            assert_eq!(error.code, ErrorCode::Eproto);
            assert!(driver.stat("/a").await.is_err());
            assert_eq!(transport.seen.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn malformed_guarded_open_discards_the_session() {
        for reply in [
            json!({"kind":"applied"}),
            json!({"kind":"created","identity":{"dev":1,"ino":2}}),
            json!({"kind":"opened","handle":7}),
            json!({"kind":"opened","handle":0,"identity":{"dev":1,"ino":2}}),
        ] {
            let transport = Arc::new(FakeTransport {
                guards: true,
                open_reply: Some(reply),
                ..Default::default()
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            let driver = RemoteFsDriver::new(connection, "drive".into())
                .await
                .unwrap();
            let request = GuardedMutation::Open {
                parent: mount_rs_core::PathGuard {
                    path: "/".into(),
                    identity: PathIdentity { dev: 1, ino: 1 },
                },
                name: "a".into(),
                observed: mount_rs_core::ObservedEntry::Any,
                flags: mount_rs_core::OpenFlags::parse("w", "/a").unwrap(),
                mode: 0o644,
            };
            let Err(error) = driver.guarded_mutation(request).await else {
                panic!("accepted invalid guarded handle")
            };
            assert_eq!(error.code, ErrorCode::Eproto);
            assert!(driver.stat("/a").await.is_err());
            assert_eq!(transport.seen.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn guarded_setattr_rejects_opened_reply_without_replay() {
        let transport = Arc::new(FakeTransport {
            guards: true,
            open_reply: Some(json!({"kind":"opened","handle":7,"identity":{"dev":1,"ino":2}})),
            ..Default::default()
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        let driver = RemoteFsDriver::new(connection, "drive".into())
            .await
            .unwrap();
        let request = GuardedMutation::Setattr {
            target: mount_rs_core::PathGuard {
                path: "/a".into(),
                identity: PathIdentity { dev: 1, ino: 2 },
            },
            change: mount_rs_core::GuardedSetattr {
                mode: Some(0o600),
                ..Default::default()
            },
        };
        let Err(error) = driver.guarded_mutation(request).await else {
            panic!("accepted an opened reply for setattr")
        };
        assert_eq!(error.code, ErrorCode::Eproto);
        assert_eq!(driver.stat("/a").await.unwrap_err().code, ErrorCode::Eio);
        let seen = transport.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].name, OperationName::Capabilities);
        assert_eq!(seen[1].name, OperationName::GuardedMutation);
    }

    #[tokio::test]
    async fn malformed_inline_replies_invalidate_the_session_without_fallback() {
        for reply in [
            json!({"complete":"!"}),
            json!({"more":{"handle":0,"data_base64":""}}),
            Value::Null,
        ] {
            let bad_write_reply = reply.is_null();
            let transport = Arc::new(FakeTransport {
                inline: Some(reply),
                bad_write_reply,
                ..Default::default()
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            let driver = RemoteFsDriver::new(connection, "drive".into())
                .await
                .unwrap();
            let failure = if bad_write_reply {
                driver.write_file("/a", b"x").await.unwrap_err()
            } else {
                driver.read_file("/a").await.unwrap_err()
            };
            assert_eq!(failure.code, ErrorCode::Eproto);
            assert!(driver.stat("/a").await.is_err());
            assert_eq!(transport.seen.lock().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn clean_read_close_requires_both_an_exclusive_session_and_explicit_opt_in() {
        for exclusive in [false, true] {
            for clean in [false, true] {
                let transport = Arc::new(FakeTransport {
                    hosting: Some((exclusive, clean)),
                    ..Default::default()
                });
                let driver = RemoteFsDriver::new(
                    RemoteConnection::from_transport(transport),
                    "drive".into(),
                )
                .await
                .unwrap();
                assert_eq!(driver.exclusive_session(), exclusive);
                assert_eq!(driver.supports_clean_read_close(), exclusive && clean);
            }
        }
    }

    #[tokio::test]
    async fn forwards_stat_and_keeps_guard_claims_false() {
        let transport = Arc::new(FakeTransport::default());
        let connection = RemoteConnection::from_transport(transport.clone());
        let driver = RemoteFsDriver::new(connection, "drive".into())
            .await
            .unwrap();
        assert!(!driver.supports_guarded_reads());
        assert!(!driver.supports_guarded_mutations());
        assert!(!driver.supports_clean_read_close());
        assert!(!driver.stable_inode_ids());
        assert_eq!(driver.stat("/hello").await.unwrap().ino, 2);
        let seen = transport.seen.lock().unwrap();
        assert_eq!(seen[1].name, OperationName::Stat);
        assert_eq!(seen[1].body, serde_json::json!({"path":"/hello"}));
    }

    #[tokio::test]
    async fn decoded_exclusive_create_preserves_no_truncate() {
        let transport = Arc::new(FakeTransport::default());
        let connection = RemoteConnection::from_transport(transport.clone());
        let driver = RemoteFsDriver::new(connection, "drive".into())
            .await
            .unwrap();
        let flags = mount_rs_core::OpenFlags {
            read: false,
            write: true,
            create: true,
            truncate: false,
            append: false,
            exclusive: true,
        };
        let handle = driver.open_flags("/new", flags, 0o644).await.unwrap();
        assert_eq!(handle.fd(), Some(7));
        let seen = transport.seen.lock().unwrap();
        assert_eq!(seen[1].name, OperationName::Open);
        assert_eq!(
            seen[1].body,
            json!({"path":"/new","flags":{"read":false,"write":true,"create":true,"truncate":false,"append":false,"exclusive":true},"mode":0o644})
        );
    }

    #[tokio::test]
    async fn forwards_negotiated_guard_ops_and_closed_handle_is_badf() {
        let transport = Arc::new(FakeTransport {
            guards: true,
            ..FakeTransport::default()
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        let driver = RemoteFsDriver::new(connection, "drive".into())
            .await
            .unwrap();
        assert!(driver.supports_guarded_reads());
        assert!(driver.supports_guarded_mutations());
        assert!(driver.stable_inode_ids());
        assert!(driver.has_utimens());
        let target = mount_rs_core::PathGuard {
            path: "/hello".into(),
            identity: PathIdentity { dev: 1, ino: 2 },
        };
        let read = driver
            .guarded_read(GuardedRead::Stat {
                target: target.clone(),
            })
            .await
            .unwrap();
        assert!(matches!(read, GuardedReadResult::Stat(stats) if stats.ino == 2));
        let mutation = driver
            .guarded_mutation(GuardedMutation::Setattr {
                target,
                change: mount_rs_core::GuardedSetattr::default(),
            })
            .await
            .unwrap();
        assert!(matches!(mutation, GuardedMutationResult::Applied));
        let handle = driver.open("/hello", "r", 0).await.unwrap();
        handle.close().await.unwrap();
        assert_eq!(handle.stat().await.unwrap_err().code, ErrorCode::Ebadf);
    }
}
