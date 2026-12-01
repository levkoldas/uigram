//! Verified sources retain their lease through upload and mutation dispatch.
use super::Source;
use crate::{model::MediaSource, transport::TransportError};
fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}

pub(crate) struct Prepared<'a> {
    pub source: MediaSource,
    #[cfg(feature = "assets")]
    _lease: Option<crate::assets::Lease<'a>>,
    _lifetime: std::marker::PhantomData<&'a ()>,
}
pub(crate) async fn prepare<'a>(
    source: &Source,
    #[cfg(feature = "assets")] assets: Option<&'a crate::assets::Assets>,
) -> Result<Prepared<'a>, TransportError> {
    match source {
        Source::Bytes { data, filename } => Ok(Prepared {
            source: MediaSource::Bytes {
                data: data.clone(),
                filename: filename.clone(),
            },
            #[cfg(feature = "assets")]
            _lease: None,
            _lifetime: std::marker::PhantomData,
        }),
        Source::Stored(reference) => {
            #[cfg(feature = "assets")]
            {
                let lease = assets
                    .ok_or_else(|| invalid("stored upload requires a configured asset store"))?
                    .checkout(reference)
                    .await?;
                Ok(Prepared {
                    source: MediaSource::File(lease.path().to_owned()),
                    _lease: Some(lease),
                    _lifetime: std::marker::PhantomData,
                })
            }
            #[cfg(not(feature = "assets"))]
            {
                let _ = reference;
                Err(invalid("stored upload requires the assets feature"))
            }
        }
    }
}
