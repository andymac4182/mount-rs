pub(super) fn advise_eviction(root: &std::path::Path) {
    use std::os::fd::AsRawFd;
    for scope in root.read_dir().unwrap() {
        for entry in scope.unwrap().path().read_dir().unwrap() {
            let entry = entry.unwrap();
            let sidecar = entry
                .file_name()
                .as_encoded_bytes()
                .starts_with(b"blocks.sqlite-");
            let file = match std::fs::File::open(entry.path()) {
                // SQLite can remove a sidecar while closing its connection.
                Err(e) if sidecar && e.kind() == std::io::ErrorKind::NotFound => continue,
                result => result.unwrap(),
            };
            file.sync_all().unwrap();
            // SAFETY: The descriptor remains open for the entire advisory call.
            assert_eq!(
                unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) },
                0
            );
        }
    }
}
