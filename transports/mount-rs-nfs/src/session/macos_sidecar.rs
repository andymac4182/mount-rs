use mount_rs_core::FileType;

use super::{FsResult, Nfs3Session, OpenFlags, ProvisionalOpenedHandle, same_backend_inode};

// macOS NFSv3 keeps file metadata in AppleDouble files. Git interprets
// entries below refs as ref names, even when they are private OS metadata.
// Keep those files addressable by name so the kernel can still read and
// update xattrs. Apply the exception only to enumeration of Git ref paths.
fn git_ref_directory(path: &str) -> bool {
    path.match_indices("/.git/").any(|(start, marker)| {
        let inside = &path[start + marker.len()..];
        inside == "refs"
            || inside.starts_with("refs/")
            || inside == "logs/refs"
            || inside.starts_with("logs/refs/")
    })
}

const HEADER_SIZE: usize = 50;

fn apple_double_header(header: &[u8; HEADER_SIZE], size: u64) -> bool {
    // Two macOS entries: Finder info (including xattrs), then resource fork.
    // Check their actual ranges before interpreting a same-prefix file as
    // metadata. Unknown variants are exposed as ordinary directory entries.
    const PREFIX: &[u8] = b"\0\x05\x16\x07\0\x02\0\0Mac OS X        \0\x02";
    let field = |offset| {
        u64::from(u32::from_be_bytes(
            header[offset..offset + 4]
                .try_into()
                .expect("fixed header field"),
        ))
    };
    let finder_length = field(34);
    let resource_offset = field(42);
    header.starts_with(PREFIX)
        && field(26) == 9
        && field(30) == HEADER_SIZE as u64
        && finder_length >= 32
        && HEADER_SIZE as u64 + finder_length <= resource_offset
        && field(38) == 2
        && resource_offset + field(46) <= size
}

impl Nfs3Session {
    pub(super) async fn directory_names(&self, path: &str) -> FsResult<Vec<String>> {
        let entries = self.driver.readdir(path).await?;
        if !self.macos_git_sidecars || !git_ref_directory(path) {
            return Ok(entries.into_iter().map(|entry| entry.name).collect());
        }
        let mut names = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.file_type == FileType::File
                && entry.name.starts_with("._")
                && Self::check_name(&entry.name).is_ok()
                && self
                    .macos_sidecar(&Self::join_path(path, &entry.name))
                    .await
                    .unwrap_or(false)
            {
                continue;
            }
            names.push(entry.name);
        }
        Ok(names)
    }

    async fn macos_sidecar(&self, path: &str) -> FsResult<bool> {
        let before = self.driver.lstat(path).await?;
        if !before.is_file() || before.size < HEADER_SIZE as u64 {
            return Ok(false);
        }
        let _active = self.begin_retention()?;
        let handle = self
            .driver
            .open_flags(path, OpenFlags::READ_ONLY, 0)
            .await?;
        let mut opened = ProvisionalOpenedHandle::new(handle, self.retained_handles.clone());
        let stats = opened.as_ref().stat().await?;
        let mut header = [0; HEADER_SIZE];
        let mut pos = 0;
        if stats.is_file() && same_backend_inode(&before, &stats) {
            while pos < header.len() {
                let count = opened
                    .as_ref()
                    .read(&mut header[pos..], Some(pos as u64))
                    .await?;
                if count == 0 || count > header.len() - pos {
                    break;
                }
                pos += count;
            }
        }
        opened.close().await;
        Ok(pos == header.len() && apple_double_header(&header, stats.size))
    }
}

#[cfg(test)]
mod tests {
    use mount_rs_core::MkdirOptions;
    use mount_rs_memfs::{MemoryFs, MemoryOptions};

    use super::*;

    #[tokio::test]
    async fn git_sidecar_enumeration_preserves_metadata_and_ordinary_files() {
        let session = Nfs3Session::new(MemoryFs::new(MemoryOptions::default()), Default::default());
        let mut data = vec![0; 82];
        data[..26].copy_from_slice(b"\0\x05\x16\x07\0\x02\0\0Mac OS X        \0\x02");
        for (offset, value) in [(26, 9u32), (30, 50), (34, 32), (38, 2), (42, 82)] {
            data[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
        }
        let driver = &session.driver;
        driver
            .mkdir(
                "/checkout/.git/refs/heads",
                MkdirOptions {
                    recursive: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let refs = "/checkout/.git/refs/heads";
        let apple = format!("{refs}/._main");
        driver.write_file(&apple, &data).await.unwrap();
        driver.write_file("/checkout/._main", &data).await.unwrap();
        let mut ordinary = data.clone();
        ordinary[42..46].copy_from_slice(&0u32.to_be_bytes());
        driver
            .write_file(&format!("{refs}/._malformed"), &ordinary)
            .await
            .unwrap();
        driver
            .symlink(&apple, &format!("{refs}/._link"))
            .await
            .unwrap();
        driver
            .write_file(&format!("{refs}/main"), b"ref")
            .await
            .unwrap();

        assert!(
            session
                .directory_names(refs)
                .await
                .unwrap()
                .contains(&"._main".to_owned())
        );
        let session = session.with_macos_git_sidecars();
        let mut entries = session.directory_names(refs).await.unwrap();
        entries.sort();
        assert_eq!(entries, ["._link", "._malformed", "main"]);
        assert_eq!(session.driver.read_file(&apple).await.unwrap(), data);
        assert!(
            session
                .directory_names("/checkout")
                .await
                .unwrap()
                .contains(&"._main".to_owned())
        );
        session.destroy().await;
    }
}
