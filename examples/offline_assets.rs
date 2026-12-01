//! Snapshot a local file and check backing-object integrity without credentials.
use bytes::Bytes;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uigram::{
    assets::{
        AssetTransport, Assets,
        object_store::{ObjectStoreExt, local::LocalFileSystem},
    },
    engine::Engine,
    model::*,
    simulation::SimulatedTransport,
    store::MemoryStore,
    text::Text,
    transport::TransportError,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let source_directory = tempfile::tempdir()?;
    let object_directory = tempfile::tempdir()?;
    let path = source_directory.path().join("report.txt");
    let original = b"The original report";
    tokio::fs::write(&path, original).await?;

    let open = || LocalFileSystem::new_with_prefix(object_directory.path()).map(Arc::new);
    let assets = Assets::new("example", open()?)?;
    let reference = assets.import_file(&path).await?;
    drop(assets);
    tokio::fs::remove_file(path).await?;

    // A reopened store retrieves and hashes the full asset without the original
    // path or a warm temporary-file cache.
    let objects = open()?;
    let reopened = Arc::new(Assets::new("example", objects.clone())?);
    reopened.verify(&reference).await?;
    let mut message = Message::text("report", "");
    message.content = Content::Media {
        media: Arc::new(Media {
            kind: MediaKind::Document,
            source: MediaSource::Stored(reference.clone()),
            mime_type: "text/plain".into(),
            filename: None,
            duration_seconds: None,
            width: None,
            height: None,
            performer: None,
            title: None,
            spoiler: false,
            options: Default::default(),
            live_photo_video: None,
        }),
        caption: Text::plain("Saved report"),
        caption_above: false,
    };
    let transport = Arc::new(SimulatedTransport::default());
    let engine = Engine::new(
        Arc::new(MemoryStore::default()),
        Arc::new(AssetTransport::new(transport.clone(), reopened.clone())),
    );
    let scope = Scope::private(BotId(1), UserId(42));
    let state = engine
        .render(
            &scope,
            Screen::new("report", [message]),
            None,
            &CancellationToken::new(),
        )
        .await?;
    assert!(state.pending.is_empty());
    assert_eq!(transport.call_count()?, 1);
    println!(
        "Verified {} bytes after deleting the source; simulated one delivery.",
        reference.size
    );

    // The delivery warmed the snapshot cache. Replace only the backing object in
    // this disposable fixture. Keeping the length unchanged tests the checksum.
    let changed = b"The modified report";
    assert_eq!(changed.len(), original.len());
    objects
        .put(
            &reference.object_path()?,
            Bytes::from_static(changed).into(),
        )
        .await?;
    match reopened.verify(&reference).await {
        Err(TransportError::Invalid(reason)) if reason == "stored asset checksum mismatch" => {}
        Err(error) => return Err(error.into()),
        Ok(()) => return Err("backend health check accepted a corrupted object".into()),
    }
    assert_eq!(transport.call_count()?, 1);
    println!("Backend health check detected a checksum mismatch; no additional delivery calls.");
    Ok(())
}
