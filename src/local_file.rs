#[cfg(any(feature = "assets", feature = "bot-api", feature = "telegram"))]
use std::path::PathBuf;
use std::{
    fs::{self, File, Metadata, OpenOptions},
    io,
    path::Path,
};
#[cfg(any(feature = "assets", feature = "bot-api", feature = "telegram"))]
use tokio_util::task::AbortOnDropHandle;

/// Check, open, and inspect the descriptor in one blocking job. The returned
/// length belongs to the opened file, not an earlier observation of the path.
#[cfg(any(feature = "assets", feature = "bot-api", feature = "telegram"))]
pub(crate) async fn open_regular(path: PathBuf) -> io::Result<(tokio::fs::File, u64)> {
    let (file, len) = open_regular_descriptor(path).await?;
    Ok((tokio::fs::File::from_std(file), len))
}

/// Inspect the same opened descriptor as dispatch without constructing an
/// async reader that preflight would immediately discard.
#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) async fn regular_len(path: PathBuf) -> io::Result<u64> {
    open_regular_descriptor(path).await.map(|(_, len)| len)
}

#[cfg(any(feature = "assets", feature = "bot-api", feature = "telegram"))]
async fn open_regular_descriptor(path: PathBuf) -> io::Result<(File, u64)> {
    AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
        open_regular_blocking(&path)
    }))
    .await
    .map_err(io::Error::other)?
}

pub(crate) fn open_regular_blocking(path: &Path) -> io::Result<(File, u64)> {
    fn length(metadata: Metadata) -> io::Result<u64> {
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a regular file",
            ));
        }
        Ok(metadata.len())
    }

    // Avoid knowingly opening special files. On Unix, a race replacing the
    // path with a FIFO still must not block the opener waiting for a writer.
    length(fs::metadata(path)?)?;
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
    }
    let file = options.open(path)?;
    let len = length(file.metadata()?)?;
    Ok((file, len))
}
