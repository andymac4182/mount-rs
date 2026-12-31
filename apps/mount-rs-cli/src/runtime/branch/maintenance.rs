use super::{BlockStore, CliError, CtrlCHandler, Duration, Repository, json, output};
use mount_rs_core::{ErrorCode, FsError};

struct Scan {
    revision: u64,
    next_offset: Option<u64>,
}

impl Scan {
    fn offset(&self, revision: u64) -> Option<u64> {
        if self.revision == revision {
            self.next_offset
        } else {
            Some(0)
        }
    }
}

pub(super) async fn watch<B: BlockStore + Clone + 'static>(
    repository: &Repository<B>,
    target: &str,
    path: &str,
    interval: Duration,
) -> Result<(), CliError> {
    let mut signal = CtrlCHandler::install().await?;
    let head = repository.named_head(target).await?;
    if head.snapshot {
        return Err(FsError::new(ErrorCode::Erofs).into());
    }
    let selector = format!("{}#{}", head.name, head.id);
    let mut scan = Scan {
        revision: head.revision,
        next_offset: Some(0),
    };
    let stop = signal.wait();
    tokio::pin!(stop);
    let mut delay = Duration::ZERO;
    loop {
        tokio::select! {
            biased;
            result = &mut stop => return result,
            _ = tokio::time::sleep(delay) => {}
        }
        delay = interval;
        let revision = repository.named_head(&selector).await?.revision;
        let Some(offset) = scan.offset(revision) else {
            continue;
        };
        // Finish any started pass before observing a stop. The repository
        // checks idle ownership and the exact revision again at publication.
        match repository
            .compact_file(&selector, path, offset, Some(revision))
            .await
        {
            Ok(result) => {
                scan = Scan {
                    revision: result.revision.id,
                    next_offset: result.next_offset,
                };
                output(&json!({"status": "scanned", "result": result}))?;
            }
            Err(error) if matches!(error.code, ErrorCode::Ebusy | ErrorCode::Eagain) => {
                output(&json!({
                    "status": "deferred", "code": error.code.as_str(),
                    "branch": selector, "revision": revision,
                }))?;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Scan;

    #[test]
    fn scan_restarts_only_after_revision_changes() {
        let scanning = Scan {
            revision: 4,
            next_offset: Some(17),
        };
        assert_eq!(scanning.offset(4), Some(17));
        assert_eq!(scanning.offset(5), Some(0));
        let completed = Scan {
            revision: 7,
            next_offset: None,
        };
        assert_eq!(completed.offset(7), None);
        assert_eq!(completed.offset(8), Some(0));
    }
}
