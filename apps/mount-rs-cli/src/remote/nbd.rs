//! Private Linux NBD transport backed by a fenced branch volume.
use super::volume::{SECTOR, Volume};
use crate::CliError;
use std::fs::{File, OpenOptions};
use std::io;
use std::net::Shutdown;
use std::ops::Range;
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
const BASE_WARM_BYTES: usize = 1024 * 1024;
const EXT4_HEADER_BYTES: usize = 64 * 1024;
const MAX_WARM_BYTES: usize = 16 * 1024 * 1024;
const WARM_READ_BYTES: usize = 256 * 1024;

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
    let mut io_buffer = Vec::new();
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
            0 => {
                match volume.read(offset, count, &mut io_buffer).await {
                    Ok(bytes) => {
                        reply(&mut socket, &request, 0).await?;
                        socket.write_all(bytes).await?;
                    }
                    Err(failure) => {
                        reply(&mut socket, &request, failure.code.errno() as u32).await?;
                        return Err(io::Error::other(failure));
                    }
                }
                continue;
            }
            1 => {
                io_buffer.resize(count, 0);
                socket.read_exact(&mut io_buffer).await?;
                if let Err(failure) = volume.write(offset, &io_buffer).await {
                    reply(&mut socket, &request, failure.code.errno() as u32).await?;
                    return Err(io::Error::other(failure));
                }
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

// The ext4 primary group descriptors locate inode tables even when flex_bg
// stores several groups' tables together. The first descriptor block is
// contiguous with the superblock even on filesystems with meta_bg.
// https://www.kernel.org/doc/html/latest/filesystems/ext4/group_descr.html
fn ext4_inode_tables(header: &[u8], volume_size: usize) -> Option<Vec<Range<usize>>> {
    const META_BG: u32 = 0x0010;
    const BIT_64: u32 = 0x0080;
    let superblock = header.get(1024..2048)?;
    let u16_at = |offset| u16::from_le_bytes(superblock[offset..offset + 2].try_into().unwrap());
    let u32_at = |offset| u32::from_le_bytes(superblock[offset..offset + 4].try_into().unwrap());
    let incompatible = u32_at(0x60);
    let log_block_size = u32_at(0x18);
    if u16_at(0x38) != 0xef53 || log_block_size > 6 {
        return None;
    }

    let block_size = 1024 << log_block_size;
    let first_block = u32_at(0x14) as usize;
    let block_count = u32_at(0x04) as usize;
    let blocks_per_group = u32_at(0x20) as usize;
    let inode_count = u32_at(0x28) as usize;
    let inode_size = usize::from(u16_at(0x58));
    if first_block != usize::from(block_size == 1024)
        || blocks_per_group == 0
        || inode_count == 0
        || !(128..=block_size).contains(&inode_size)
        || block_count > volume_size / block_size
    {
        return None;
    }
    let is_64_bit = incompatible & BIT_64 != 0;
    let descriptor_size = if is_64_bit {
        let size = usize::from(u16_at(0xfe));
        if size < 64 || size > block_size || !size.is_power_of_two() || u32_at(0x150) != 0 {
            return None;
        }
        size
    } else {
        32
    };

    let groups = block_count
        .checked_sub(first_block)?
        .div_ceil(blocks_per_group);
    if incompatible & META_BG != 0 {
        // Later meta groups put descriptors in their own block groups.
        // s_first_meta_bg counts the legacy descriptor blocks.
        let contiguous_blocks = (u32_at(0x104) as usize).max(1);
        if groups.div_ceil(block_size / descriptor_size) > contiguous_blocks {
            return None;
        }
    }
    let table_blocks = inode_count.checked_mul(inode_size)?.div_ceil(block_size);
    let descriptors_start = (first_block + 1) * block_size;
    let descriptors_end = descriptors_start.checked_add(groups.checked_mul(descriptor_size)?)?;
    let descriptors = header.get(descriptors_start..descriptors_end)?;
    let mut ranges = Vec::new();
    for descriptor in descriptors.chunks_exact(descriptor_size) {
        if is_64_bit && descriptor[0x28..0x2c] != [0; 4] {
            return None;
        }
        let start = u32::from_le_bytes(descriptor[0x08..0x0c].try_into().unwrap()) as usize;
        let end = start.checked_add(table_blocks)?;
        if start <= first_block || end > block_count {
            return None;
        }
        ranges.push(start * block_size..end * block_size);
    }
    Some(ranges)
}

pub(super) struct Mount {
    device: Device,
    path: PathBuf,
    warm_ranges: Vec<Range<usize>>,
}

impl Mount {
    pub(super) async fn mount(
        mut volume: Volume,
        device_path: &Path,
        path: &Path,
    ) -> Result<Self, CliError> {
        let size = volume.len();
        let tables = match volume.image() {
            Some(image) => ext4_inode_tables(image, size),
            None => {
                let mut header = Vec::new();
                let bytes = volume
                    .read(0, size.min(EXT4_HEADER_BYTES), &mut header)
                    .await
                    .map_err(nbd_error)?;
                ext4_inode_tables(bytes, size)
            }
        };
        let mut warm_ranges = tables.unwrap_or_default();
        warm_ranges.push(0..size.min(BASE_WARM_BYTES));
        warm_ranges.sort_unstable_by_key(|range| range.start);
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
            warm_ranges,
        })
    }

    pub(super) async fn warm(&mut self) -> Result<(), CliError> {
        let file = self.device.file.clone();
        let ranges = std::mem::take(&mut self.warm_ranges);
        if ranges.is_empty() {
            return Ok(());
        }
        // Warm the block inode after ext4 has established its block size.
        tokio::task::spawn_blocking(move || {
            let mut buffer = vec![0; WARM_READ_BYTES];
            let mut previous_end = 0;
            let mut remaining = MAX_WARM_BYTES;
            for range in ranges {
                let mut offset = range.start.max(previous_end);
                while offset < range.end && remaining != 0 {
                    let len = (range.end - offset).min(remaining).min(buffer.len());
                    file.read_exact_at(&mut buffer[..len], offset as u64)?;
                    offset += len;
                    remaining -= len;
                }
                previous_end = previous_end.max(range.end);
                if remaining == 0 {
                    break;
                }
            }
            Ok::<_, io::Error>(())
        })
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

#[cfg(test)]
mod tests {
    use super::ext4_inode_tables;

    #[test]
    fn reads_inode_table_locations_from_64_bit_group_descriptors() {
        let mut image = vec![0; 32 * 4096];
        let sb = &mut image[1024..2048];
        sb[0x04..0x08].copy_from_slice(&32u32.to_le_bytes());
        sb[0x18..0x1c].copy_from_slice(&2u32.to_le_bytes());
        sb[0x20..0x24].copy_from_slice(&16u32.to_le_bytes());
        sb[0x28..0x2c].copy_from_slice(&32u32.to_le_bytes());
        sb[0x38..0x3a].copy_from_slice(&0xef53u16.to_le_bytes());
        sb[0x58..0x5a].copy_from_slice(&256u16.to_le_bytes());
        sb[0x60..0x64].copy_from_slice(&0x80u32.to_le_bytes());
        sb[0xfe..0x100].copy_from_slice(&64u16.to_le_bytes());
        image[4096 + 8..4096 + 12].copy_from_slice(&5u32.to_le_bytes());
        image[4096 + 64 + 8..4096 + 64 + 12].copy_from_slice(&8u32.to_le_bytes());

        assert_eq!(
            ext4_inode_tables(&image[..8192], image.len()),
            Some(vec![20480..28672, 32768..40960])
        );

        image[4096 + 64 + 8..4096 + 64 + 12].copy_from_slice(&31u32.to_le_bytes());
        assert_eq!(ext4_inode_tables(&image, image.len()), None);
    }

    #[test]
    fn warms_meta_bg_when_all_descriptors_are_contiguous() {
        let mut image = vec![0; 65 * 4 * 4096];
        let sb = &mut image[1024..2048];
        sb[0x04..0x08].copy_from_slice(&256u32.to_le_bytes());
        sb[0x18..0x1c].copy_from_slice(&2u32.to_le_bytes());
        sb[0x20..0x24].copy_from_slice(&4u32.to_le_bytes());
        sb[0x28..0x2c].copy_from_slice(&16u32.to_le_bytes());
        sb[0x38..0x3a].copy_from_slice(&0xef53u16.to_le_bytes());
        sb[0x58..0x5a].copy_from_slice(&256u16.to_le_bytes());
        sb[0x60..0x64].copy_from_slice(&0x90u32.to_le_bytes());
        sb[0xfe..0x100].copy_from_slice(&64u16.to_le_bytes());
        let table_blocks = (0..64).map(|group| group * 4 + 3);
        for (descriptor, table) in image[4096..8192].chunks_exact_mut(64).zip(table_blocks) {
            descriptor[8..12].copy_from_slice(&(table as u32).to_le_bytes());
        }

        let ranges = ext4_inode_tables(&image, image.len()).unwrap();
        assert_eq!(ranges.len(), 64);
        assert_eq!(ranges[63], 255 * 4096..256 * 4096);

        // The descriptor for group 64 is in the next meta group.
        image[1028..1032].copy_from_slice(&260u32.to_le_bytes());
        assert_eq!(ext4_inode_tables(&image, image.len()), None);

        // After conversion from the legacy layout, both blocks can precede
        // the first meta group.
        image[1024 + 0x104..1024 + 0x108].copy_from_slice(&2u32.to_le_bytes());
        image[8192 + 8..8192 + 12].copy_from_slice(&259u32.to_le_bytes());
        let ranges = ext4_inode_tables(&image, image.len()).unwrap();
        assert_eq!(ranges.len(), 65);
        assert_eq!(ranges[64], 259 * 4096..260 * 4096);
    }
}
