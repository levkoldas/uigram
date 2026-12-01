use crate::{model::MediaSource, transport::TransportError};

pub(crate) struct Prepared<'a> {
    pub source: MediaSource,
    #[cfg(feature = "assets")]
    _lease: Option<crate::assets::Lease<'a>>,
    _lifetime: std::marker::PhantomData<&'a ()>,
}
/// A lease retains both the verified file and admission permit until its upload
/// finishes. Batch callers must release each lease before checking out the next.
pub(crate) async fn prepare<'a>(
    source: &MediaSource,
    #[cfg(feature = "assets")] assets: Option<&'a crate::assets::Assets>,
) -> Result<Prepared<'a>, TransportError> {
    if let MediaSource::Stored(reference) = source {
        #[cfg(feature = "assets")]
        {
            let lease = assets
                .ok_or_else(|| super::invalid("sticker assets require a configured store"))?
                .checkout(reference)
                .await?;
            return Ok(Prepared {
                source: MediaSource::File(lease.path().to_owned()),
                _lease: Some(lease),
                _lifetime: std::marker::PhantomData,
            });
        }
        #[cfg(not(feature = "assets"))]
        {
            let _ = reference;
            return Err(super::invalid("stored stickers require the assets feature"));
        }
    }
    Ok(Prepared {
        source: source.clone(),
        #[cfg(feature = "assets")]
        _lease: None,
        _lifetime: std::marker::PhantomData,
    })
}
