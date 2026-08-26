#[path = "support/log_stream_laws.rs"]
mod log_stream_laws;

use anyhow::Result;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use tickr::data_directory::DataDirectory;
use tickr::local_log_staging::LocalLogStagingStream;
use tickr_executor::log_stream::LogStream;
use tickr_proto::coord::log_stream::{AcceptOutcome, LogExit};

#[tokio::test]
async fn local_adapter_satisfies_log_stream_laws() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    std::fs::set_permissions(temporary.path(), std::fs::Permissions::from_mode(0o700))?;
    let directory = Arc::new(DataDirectory::admit(temporary.path())?);
    log_stream_laws::assert_log_stream_laws(move |identity, _| {
        let directory = Arc::clone(&directory);
        Box::pin(async move {
            Ok(Box::new(LocalLogStagingStream::open(&directory, identity)?) as Box<dyn LogStream>)
        })
    })
    .await
}

#[test]
fn lite_local_accepts_ten_thousand_records_with_one_recovery_pass() -> Result<()> {
    let temporary = tempfile::tempdir()?;
    std::fs::set_permissions(temporary.path(), std::fs::Permissions::from_mode(0o700))?;
    let directory = DataDirectory::admit(temporary.path())?;
    let identity = log_stream_laws::identity(uuid::Uuid::new_v4(), 1);
    let mut stream = LocalLogStagingStream::open(&directory, identity.clone())?;

    for sequence in 0..10_000 {
        assert_eq!(
            stream.accept(log_stream_laws::submission(
                &identity,
                sequence,
                b"linear accepted Log record",
            ))?,
            AcceptOutcome::Accepted,
        );
    }
    assert_eq!(stream.committed_frontier(), Some(9_999));
    stream.finish_cleanly(LogExit::Status(0))?;
    let seal = stream.seal()?;
    drop(stream);

    let mut recovered = LocalLogStagingStream::open_existing(&directory, identity)?;
    assert_eq!(recovered.replay().len(), 10_001);
    assert_eq!(recovered.committed_frontier(), Some(9_999));
    assert_eq!(recovered.seal()?, seal);
    Ok(())
}
