//! One ring per shared budget. The blocking callers retain their admission and
//! invalidation guards until completion, even after cancellation. Only the read
//! runs on the ring thread. Path checks and SHA-256 stay on parallel workers.
use super::HEADER;
use std::{fs::File, io};
use tokio::sync::{mpsc, oneshot};

type Entry = ([u8; HEADER], Vec<u8>);
struct Request {
    file: File,
    size: usize,
    offset: u64,
    standalone: bool,
    reply: oneshot::Sender<io::Result<Entry>>,
}

#[derive(Clone)]
pub(super) struct Ring(mpsc::Sender<Request>);

impl Ring {
    pub(super) fn start() -> io::Result<Self> {
        let (send, mut requests) = mpsc::channel::<Request>(64);
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("mount-cache-ring".into())
            .spawn(move || {
                let runtime = match tokio_uring::Runtime::new(tokio_uring::builder().entries(128)) {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = ready.send(Err(e));
                        return;
                    }
                };
                let _ = ready.send(Ok(()));
                runtime.block_on(async move {
                    while let Some(req) = requests.recv().await {
                        tokio_uring::spawn(async move {
                            let result =
                                read_entry(req.file, req.size, req.offset, req.standalone).await;
                            let _ = req.reply.send(result);
                        });
                    }
                });
            })?;
        started.recv().map_err(io::Error::other)??;
        Ok(Self(send))
    }

    pub(super) fn read(
        &self,
        file: File,
        size: usize,
        offset: u64,
        standalone: bool,
    ) -> io::Result<Entry> {
        let (reply, result) = oneshot::channel();
        self.0
            .blocking_send(Request {
                file,
                size,
                offset,
                standalone,
                reply,
            })
            .map_err(|_| io::Error::other("cache ring stopped"))?;
        result.blocking_recv().map_err(io::Error::other)?
    }
}

async fn read_entry(file: File, size: usize, offset: u64, standalone: bool) -> io::Result<Entry> {
    let file = tokio_uring::fs::File::from_std(file);
    // An extra byte detects growth between metadata and read, including empty blocks.
    let (result, mut parts) = file
        .readv_at(
            vec![
                Vec::with_capacity(HEADER),
                Vec::with_capacity(size + usize::from(standalone)),
            ],
            offset,
        )
        .await;
    if result? != HEADER + size || parts[0].len() != HEADER || parts[1].len() != size {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let payload = parts.pop().unwrap();
    Ok((parts[0].as_slice().try_into().unwrap(), payload))
}
