//! Private Linux NBD transport backed by a fenced branch volume.
use super::volume::{SECTOR, Volume};
use crate::CliError;
use std::fs::{File, OpenOptions};
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixStream as StdSocket;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

// Linux UAPI linux/nbd.h.
const SET_SOCK: libc::c_ulong = 0xab00;
const SET_BLKSIZE: libc::c_ulong = 0xab01;
const DO_IT: libc::c_ulong = 0xab03;
const CLEAR_SOCK: libc::c_ulong = 0xab04;
const SET_SIZE_BLOCKS: libc::c_ulong = 0xab07;
const DISCONNECT: libc::c_ulong = 0xab08;
const SET_TIMEOUT: libc::c_ulong = 0xab09;
const SET_FLAGS: libc::c_ulong = 0xab0a;
const HAS_FLAGS_AND_FLUSH: usize = (1 << 0) | (1 << 2);
const REQUEST_MAGIC: u32 = 0x2560_9513;
const REPLY_MAGIC: u32 = 0x6744_6698;
const MAX_REQUEST: usize = 32 * 1024 * 1024;

fn ioctl(fd: RawFd, command: libc::c_ulong, arg: usize) -> io::Result<()> {
    // All commands above take an integer argument; the caller owns the fd.
    if unsafe { libc::ioctl(fd, command, arg) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn nbd_error(error: impl std::fmt::Display) -> CliError {
    CliError::runtime(format!("block workspace: {error}"))
}

fn open_idle_device(path: &Path) -> io::Result<(File, PathBuf)> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if path.parent() != Some(Path::new("/dev"))
        || !name.strip_prefix("nbd").is_some_and(|suffix| {
            !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        return Err(io::Error::other("expected /dev/nbdN"));
    }
    let sysfs = Path::new("/sys/class/block").join(name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let metadata = file.metadata()?;
    let dev = metadata.rdev();
    let identity = format!("{}:{}", libc::major(dev), libc::minor(dev));
    if !metadata.file_type().is_block_device()
        || std::fs::read_to_string(sysfs.join("dev"))?.trim() != identity
    {
        return Err(io::Error::other(
            "device path does not match the NBD device",
        ));
    }
    // Hold an exclusive advisory reservation across setup, operation and cleanup.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } < 0 {
        return Err(io::Error::last_os_error());
    }
    if sysfs.join("pid").exists() || std::fs::read_to_string(sysfs.join("size"))?.trim() != "0" {
        return Err(io::Error::other("NBD device is already configured"));
    }
    Ok((file, sysfs))
}

struct Device {
    file: Arc<File>,
    close_socket: StdSocket,
    configured: bool,
    kernel: Option<JoinHandle<io::Result<()>>>,
    server: Option<JoinHandle<io::Result<()>>>,
}

impl Device {
    async fn start(path: &Path, volume: Volume) -> io::Result<Self> {
        let (file, sysfs) = open_idle_device(path)?;
        let fd = file.as_raw_fd();
        let (server_socket, kernel_socket) = StdSocket::pair()?;
        let close_socket = server_socket.try_clone()?;
        server_socket.set_nonblocking(true)?;
        let server_socket = UnixStream::from_std(server_socket)?;
        ioctl(fd, SET_SOCK, kernel_socket.as_raw_fd() as usize)?;
        let mut device = Self {
            file: Arc::new(file),
            close_socket,
            configured: true,
            kernel: None,
            server: None,
        };
        let size = volume.len();
        ioctl(fd, SET_BLKSIZE, SECTOR)?;
        ioctl(fd, SET_SIZE_BLOCKS, size / SECTOR)?;
        ioctl(fd, SET_TIMEOUT, 60)?;
        ioctl(fd, SET_FLAGS, HAS_FLAGS_AND_FLUSH)?;
        drop(kernel_socket);
        let file = device.file.clone();
        device.server = Some(tokio::spawn(serve(server_socket, volume)));
        device.kernel = Some(tokio::task::spawn_blocking(move || {
            match ioctl(file.as_raw_fd(), DO_IT, 0) {
                Err(error)
                    if matches!(error.raw_os_error(), Some(libc::EPIPE | libc::ENOTCONN)) =>
                {
                    Ok(())
                }
                result => result,
            }
        }));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let sectors = (size / 512).to_string();
        loop {
            if !device.active() || tokio::time::Instant::now() >= deadline {
                return Err(io::Error::other("NBD kernel device did not start"));
            }
            if std::fs::read_to_string(sysfs.join("size"))?.trim() == sectors
                && sysfs.join("pid").exists()
            {
                return Ok(device);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn active(&self) -> bool {
        self.kernel.as_ref().is_some_and(|task| !task.is_finished())
            && self.server.as_ref().is_some_and(|task| !task.is_finished())
    }

    async fn close(&mut self) -> io::Result<()> {
        let fd = self.file.as_raw_fd();
        let disconnected = ioctl(fd, DISCONNECT, 0);
        let _ = self.close_socket.shutdown(Shutdown::Both);
        let kernel = self
            .kernel
            .take()
            .expect("started NBD kernel task")
            .await
            .map_err(io::Error::other)?;
        let server = self
            .server
            .take()
            .expect("started NBD server task")
            .await
            .map_err(io::Error::other)?;
        let clear = ioctl(fd, CLEAR_SOCK, 0);
        self.configured = clear.is_err();
        kernel?;
        server?;
        clear?;
        if disconnected.is_err_and(|err| {
            !matches!(
                err.raw_os_error(),
                Some(libc::EINVAL | libc::ENOTCONN | libc::EPIPE)
            )
        }) {
            return Err(io::Error::other("NBD disconnect failed"));
        }
        Ok(())
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        if self.kernel.is_some() || self.server.is_some() {
            let _ = ioctl(self.file.as_raw_fd(), DISCONNECT, 0);
        }
        let _ = self.close_socket.shutdown(Shutdown::Both);
        if self.configured {
            let _ = ioctl(self.file.as_raw_fd(), CLEAR_SOCK, 0);
        }
    }
}

async fn serve(mut socket: UnixStream, mut volume: Volume) -> io::Result<()> {
    let mut request = [0; 28];
    let mut write_buffer = Vec::new();
    loop {
        if socket.read(&mut request[..1]).await? == 0 {
            return disconnected(&volume);
        }
        socket.read_exact(&mut request[1..]).await?;
        let magic = u32::from_be_bytes(request[..4].try_into().unwrap());
        let op = u32::from_be_bytes(request[4..8].try_into().unwrap());
        let offset = usize::try_from(u64::from_be_bytes(request[16..24].try_into().unwrap()))
            .map_err(io::Error::other)?;
        let count = u32::from_be_bytes(request[24..].try_into().unwrap()) as usize;
        if magic != REQUEST_MAGIC
            || count > MAX_REQUEST
            || offset > volume.len()
            || count > volume.len() - offset
            || !(offset | count).is_multiple_of(SECTOR)
        {
            return Err(io::Error::other("invalid NBD request"));
        }
        let mut error = 0u32;
        match op {
            0 => {}
            1 => {
                write_buffer.resize(count, 0);
                socket.read_exact(&mut write_buffer).await?;
                volume.write(offset, &write_buffer);
            }
            2 if offset == 0 && count == 0 => return disconnected(&volume),
            3 if offset == 0 && count == 0 => {
                if let Err(failure) = volume.flush().await {
                    error = failure.code.errno() as u32;
                    reply(&mut socket, &request, error).await?;
                    return Err(io::Error::other(failure));
                }
            }
            _ => error = libc::EINVAL as u32,
        }
        reply(&mut socket, &request, error).await?;
        if op == 0 && error == 0 {
            socket.write_all(volume.read(offset, count)).await?;
        }
    }
}

fn disconnected(volume: &Volume) -> io::Result<()> {
    if volume.is_dirty() {
        return Err(io::Error::other("NBD detached with uncommitted writes"));
    }
    Ok(())
}

async fn reply(socket: &mut UnixStream, request: &[u8; 28], error: u32) -> io::Result<()> {
    let mut reply = [0; 16];
    reply[..4].copy_from_slice(&REPLY_MAGIC.to_be_bytes());
    reply[4..8].copy_from_slice(&error.to_be_bytes());
    reply[8..].copy_from_slice(&request[8..16]);
    socket.write_all(&reply).await
}

pub(super) struct Mount {
    device: Device,
    path: PathBuf,
}

impl Mount {
    pub(super) async fn mount(
        volume: Volume,
        device_path: &Path,
        path: &Path,
    ) -> Result<Self, CliError> {
        let mut device = Device::start(device_path, volume)
            .await
            .map_err(nbd_error)?;
        let result = tokio::process::Command::new("mount")
            .args(["-t", "ext4", "-o", "nosuid,nodev"])
            .arg(device_path)
            .arg(path)
            .output()
            .await;
        if let Err(error) = mount_output(result) {
            let _ = device.close().await;
            return Err(error);
        }
        Ok(Self {
            device,
            path: path.to_owned(),
        })
    }

    pub(super) async fn warm(&self) -> Result<(), CliError> {
        let file = self.device.file.clone();
        // Warm the block inode after ext4 has established its block size.
        tokio::task::spawn_blocking(move || file.read_exact_at(&mut vec![0; 1024 * 1024], 0))
            .await
            .map_err(nbd_error)?
            .map_err(nbd_error)
    }

    pub(super) fn active(&self) -> bool {
        self.device.active()
    }

    pub(super) async fn unmount(&mut self) -> Result<(), CliError> {
        if crate::runtime::mountpoint_is_mounted(&self.path).await? {
            let mounted = std::fs::metadata(&self.path).map_err(nbd_error)?;
            let device = self.device.file.metadata().map_err(nbd_error)?;
            if mounted.dev() != device.rdev() {
                return Err(nbd_error("a different device occupies the mountpoint"));
            }
            mount_output(
                tokio::process::Command::new("umount")
                    .arg(&self.path)
                    .output()
                    .await,
            )?;
        }
        self.device.close().await.map_err(nbd_error)
    }
}

fn mount_output(result: io::Result<std::process::Output>) -> Result<(), CliError> {
    let output = result.map_err(nbd_error)?;
    if !output.status.success() {
        return Err(nbd_error(String::from_utf8_lossy(&output.stderr).trim()));
    }
    Ok(())
}
