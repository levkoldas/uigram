//! No network or credentials: recover a guest receipt and edit its managed screen.
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::{Engine, EngineError},
    event::QueryId,
    guest::{Config, Journal, Query, Sent, Transport},
    inline::ResultItem,
    model::*,
    receipt::Protocol,
    simulation::{CallKind, SimulatedTransport},
    store::MemoryStore,
    transport::TransportError,
};

#[derive(Default)]
struct OfflineGuest(AtomicUsize);
#[async_trait]
impl Transport for OfflineGuest {
    fn bot(&self) -> BotId {
        BotId(1)
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn answer(
        &self,
        _: &Query,
        _: &ResultItem,
        _: &CancellationToken,
    ) -> Result<Sent, TransportError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Sent {
            // A synthetic legacy TL inline identity, with DC 2 and ID 1.
            inline_message_id: "mtproto:iT0MiQIAAAABAAAAAAAAAAcAAAAAAAAA".into(),
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::default());
    let cancel = CancellationToken::new();
    let transport = OfflineGuest::default();
    let id = QueryId::Mtproto(-42);
    let query = Query {
        scope: Scope {
            bot: BotId(1),
            target: Target::guest(Peer::Channel(77), None, &id)?,
            owner: Some(UserId(99)),
            viewport: "answer".into(),
        },
        id,
        actor: Some(UserId(99)),
    };
    let result = ResultItem::article("answer", "Answer", Message::text("body", "First answer"));
    let journal = Journal::new(store.clone(), Config::default())?;
    let posted = journal.answer(&transport, &query, &result, &cancel).await?;
    println!("Guest reply confirmed (one answer call).");
    drop(journal);

    let reopened = Journal::new(store.clone(), Config::default())?;
    let recovered = reopened
        .answer(&transport, &query, &result, &cancel)
        .await?;
    assert_eq!(recovered, posted);
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!("New journal on the same in-memory store recovered the receipt without resending.");

    let scope = recovered.scope()?;
    let messages = Arc::new(SimulatedTransport::default());
    messages.seed_inline(&scope, recovered.result.message.clone())?;
    let engine = Engine::new(store, messages.clone());
    for _ in 0..2 {
        recovered
            .initialize(&engine, "guest-answer", &cancel)
            .await?;
    }
    assert_eq!(messages.call_count()?, 0);
    println!("Adopted the reply twice with no render calls.");

    let updated = Message::text("body", "Updated answer");
    engine
        .render(
            &scope,
            Screen::new("guest-answer", [updated.clone()]),
            None,
            &cancel,
        )
        .await?;
    let has_updated_text = || {
        messages.inspect_messages(
            &scope,
            |observed| matches!(observed, [message] if message.message == updated),
        )
    };
    assert!(has_updated_text()?);
    let edited_once =
        messages.inspect_calls(|calls| calls.iter().map(|call| call.kind).eq([CallKind::Edit]))?;
    assert!(edited_once);
    println!("One managed edit changed the simulated text to “Updated answer”.");

    assert!(matches!(
        recovered.initialize(&engine, "guest-answer", &cancel).await,
        Err(EngineError::Resolution(reason)) if reason == "inline scope already has managed state"
    ));
    assert!(has_updated_text()?);
    assert_eq!(messages.call_count()?, 1);
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!(
        "Old receipt rejected: inline scope already has managed state. Text and call counts unchanged."
    );
    Ok(())
}
