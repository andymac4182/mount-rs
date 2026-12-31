//! One bounded I/O queue per negotiated workspace Drive.
use std::{num::NonZeroU64, sync::Arc, time::Duration};

use mount_rs_remote_protocol::{
    Operation, OperationName, inline,
    workspace_io::{Item, MAX_ITEMS, Reply, Written},
};
use tokio::sync::{mpsc, oneshot};

use crate::connection::{ClientError, RemoteConnection};

#[derive(Clone)]
pub(crate) struct WorkspaceIo(mpsc::Sender<Job>);

enum Job {
    Io(Item, Option<oneshot::Sender<Result<Written, ClientError>>>),
    Drain(oneshot::Sender<()>),
}

struct CancelWrite<'a>(&'a RemoteConnection, bool);

impl Drop for CancelWrite<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.close();
        }
    }
}

impl WorkspaceIo {
    pub(crate) fn new(connection: Arc<RemoteConnection>, drive: Arc<str>) -> Self {
        let (tx, rx) = mpsc::channel(128);
        tokio::spawn(async move {
            if run(&connection, &drive, rx).await.is_err() {
                connection.close();
            }
        });
        Self(tx)
    }

    pub(crate) async fn write(
        &self,
        connection: &RemoteConnection,
        id: u64,
        position: u64,
        data: &[u8],
        return_stat: bool,
    ) -> Result<(usize, Option<mount_rs_core::Stats>), ClientError> {
        let item = Item::Write {
            handle: NonZeroU64::new(id).ok_or(ClientError::Protocol)?,
            position,
            data_base64: inline::encode(data).map_err(|_| ClientError::Protocol)?,
            return_stat,
        };
        let (tx, rx) = oneshot::channel();
        self.0
            .send(Job::Io(item, Some(tx)))
            .await
            .map_err(|_| ClientError::Transport)?;
        let mut cancel = CancelWrite(connection, true);
        let result = rx.await.map_err(|_| ClientError::Transport)?;
        cancel.1 = false;
        let (count, stat) = match result? {
            Written::Count(count) => (count, None),
            Written::WithStat { count, stat } => {
                let stat = serde_json::from_value(stat).map_err(|_| {
                    connection.close();
                    ClientError::Protocol
                })?;
                (count, Some(stat))
            }
        };
        if count > data.len() {
            connection.close();
            return Err(ClientError::Protocol);
        }
        Ok((count, stat))
    }

    pub(crate) async fn close(&self, id: u64) -> Result<(), ClientError> {
        let handle = NonZeroU64::new(id).ok_or(ClientError::Protocol)?;
        self.0
            .send(Job::Io(Item::Close { handle }, None))
            .await
            .map_err(|_| ClientError::Transport)
    }

    pub(crate) async fn drain(&self) -> Result<(), ClientError> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(Job::Drain(tx))
            .await
            .map_err(|_| ClientError::Transport)?;
        rx.await.map_err(|_| ClientError::Transport)
    }
}

async fn run(
    connection: &RemoteConnection,
    drive: &str,
    mut rx: mpsc::Receiver<Job>,
) -> Result<(), ClientError> {
    let mut next = None;
    while let Some(job) = match next.take() {
        Some(job) => Some(job),
        None => rx.recv().await,
    } {
        let Job::Io(item, reply) = job else {
            if let Job::Drain(reply) = job {
                let _ = reply.send(());
            }
            continue;
        };
        let mut has_write = reply.is_some();
        let mut items = vec![item];
        let mut replies = vec![reply];
        // RELEASE has no application reply to wait for. Give closes a short
        // window to meet a write or another close. A waiting writer does
        // not wait out that window.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(4);
        tokio::task::yield_now().await;
        while items.len() < MAX_ITEMS {
            let job = if has_write {
                rx.try_recv().ok()
            } else {
                tokio::time::timeout_at(deadline, rx.recv())
                    .await
                    .ok()
                    .flatten()
            };
            match job {
                Some(Job::Io(item, reply)) => {
                    has_write |= reply.is_some();
                    items.push(item);
                    replies.push(reply);
                }
                other => {
                    next = other;
                    break;
                }
            }
        }
        let body = serde_json::to_value(items).map_err(|_| ClientError::Protocol)?;
        let response = connection
            .request(
                drive,
                Operation {
                    name: OperationName::WorkspaceIo,
                    body,
                },
            )
            .await?;
        let results: Vec<Reply> =
            serde_json::from_value(response).map_err(|_| ClientError::Protocol)?;
        if results.len() != replies.len() {
            return Err(ClientError::Protocol);
        }
        for (reply, result) in replies.into_iter().zip(results) {
            match (reply, result) {
                (Some(reply), Ok(Some(count))) => {
                    let _ = reply.send(Ok(count));
                }
                (Some(reply), Err(error)) => {
                    let _ = reply.send(Err(ClientError::Remote(error.code)));
                }
                (None, Ok(None)) => {}
                (None, Err(error)) if error.code == "EBADF" => {}
                (None, Err(error)) => return Err(ClientError::Remote(error.code)),
                _ => return Err(ClientError::Protocol),
            }
        }
    }
    Ok(())
}
