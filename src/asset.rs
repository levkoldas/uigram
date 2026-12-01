//! Portable content-addressed media identities. Storage is enabled with `assets`.
use serde::{Deserialize, Serialize};

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) mod upload;

/// Immutable input for a fresh upload. Import mutable files through `Assets`.
/// This cannot contain a Telegram file ID, external URL, or mutable filesystem path.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Source {
    Bytes {
        data: bytes::Bytes,
        filename: String,
    },
    Stored(Reference),
}
impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadSource")
            .field("bytes", &self.size())
            .finish_non_exhaustive()
    }
}
impl Source {
    pub fn size(&self) -> u64 {
        match self {
            Self::Bytes { data, .. } => data.len() as u64,
            Self::Stored(v) => v.size,
        }
    }
    pub fn filename(&self) -> &str {
        match self {
            Self::Bytes { filename, .. } => filename,
            Self::Stored(v) => &v.filename,
        }
    }
    pub fn validate(&self, limit: u64) -> Result<(), crate::transport::TransportError> {
        let invalid = |reason: &str| crate::transport::TransportError::Invalid(reason.into());
        match self {
            Self::Bytes { filename, .. } => validate_filename(filename).map_err(invalid)?,
            Self::Stored(reference) => reference.validate().map_err(invalid)?,
        }
        if self.size() == 0 || self.size() > limit {
            return Err(invalid("upload is empty or exceeds its size limit"));
        }
        Ok(())
    }
}

/// A digest identifies exact bytes. The namespace names a configured store, never a URL
/// or credential. Filenames are presentation metadata, not part of the object key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Reference {
    pub namespace: String,
    pub sha256: [u8; 32],
    pub size: u64,
    pub filename: String,
}

const MAX_NAMESPACE_BYTES: usize = 128;

pub(crate) fn validate_namespace(namespace: &str) -> Result<(), &'static str> {
    if namespace.is_empty()
        || namespace.len() > MAX_NAMESPACE_BYTES
        || !namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("invalid asset namespace");
    }
    Ok(())
}

impl Reference {
    pub fn validate(&self) -> Result<(), &'static str> {
        validate_namespace(&self.namespace)?;
        validate_filename(&self.filename)
    }

    /// Stable object storage path for this namespace and digest.
    /// Size and presentation filename do not participate in the path.
    #[cfg(feature = "assets")]
    pub fn object_path(&self) -> Result<object_store::path::Path, &'static str> {
        validate_namespace(&self.namespace)?;
        Ok(self.path_in_namespace(&self.namespace))
    }

    /// Assemble a path using a namespace already validated by the caller.
    #[cfg(feature = "assets")]
    pub(crate) fn path_in_namespace(&self, namespace: &str) -> object_store::path::Path {
        let mut digest = [0; 64];
        for (pair, byte) in digest.as_chunks_mut::<2>().0.iter_mut().zip(&self.sha256) {
            *pair = crate::codec::hex_pair(*byte);
        }
        let digest = std::str::from_utf8(&digest).expect("lowercase ASCII digest");
        object_store::path::Path::from_iter(["uigram", "assets", "v1", namespace, digest])
    }
}

pub(crate) fn validate_filename(filename: &str) -> Result<(), &'static str> {
    if filename.is_empty()
        || filename.len() > 255
        || matches!(filename, "." | "..")
        || filename
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | ':'))
    {
        return Err("asset filename must be a single safe path component, at most 255 bytes");
    }
    Ok(())
}
