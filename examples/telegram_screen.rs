//! Explicit live example. Running this sends a screen to UIGRAM_DEMO_USER_ID.
#[cfg(all(feature = "telegram", feature = "redb"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::{num::NonZeroUsize, sync::Arc};
    use tokio_util::sync::CancellationToken;
    use uigram::{
        engine::Engine,
        model::*,
        store::RedbStore,
        telegram::{connection::Connection, session::PersistentSession},
    };
    let api_id = std::env::var("TELEGRAM_API_ID")?.parse()?;
    let api_hash = std::env::var("TELEGRAM_API_HASH")?;
    let token = std::env::var("TELEGRAM_BOT_TOKEN")?;
    let user = UserId(std::env::var("UIGRAM_DEMO_USER_ID")?.parse()?);
    let session = Arc::new(PersistentSession::open("telegram.session")?);
    let connection = Connection::bot(
        session,
        api_id,
        &api_hash,
        &token,
        NonZeroUsize::new(128).expect("positive capacity"),
    )
    .await?;
    let scope = Scope::private(connection.transport.bot(), user);
    let engine = Engine::new(
        Arc::new(RedbStore::open("ui.redb")?),
        connection.transport.clone(),
    );
    let result = engine
        .render(
            &scope,
            Screen::text("welcome", "Hello from Uigram."),
            None,
            &CancellationToken::new(),
        )
        .await;
    let shutdown = connection.shutdown().await;
    result?;
    let _ = shutdown?; // This example never starts ingestion.
    Ok(())
}

#[cfg(not(all(feature = "telegram", feature = "redb")))]
fn main() {
    eprintln!("Enable the telegram and redb features for this example.");
}
