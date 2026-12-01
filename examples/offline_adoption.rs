//! Adopt a confirmed copy and recover a simulated edit whose response was lost.
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uigram::{
    adoption::*,
    engine::{Engine, EngineError},
    event::RawFormat,
    forwarding,
    model::*,
    simulation::{CallKind, Fault, SimulatedTransport},
    store::{DeliveryState, MemoryStore, OperationId},
    transport::{RawResponse, TransportError},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let scope = Scope::private(BotId(1), UserId(7));
    let copied_id = MessageId(10);
    let receipt = forwarding::Outcome {
        command: forwarding::Command {
            id: OperationId::default(),
            bot: scope.bot,
            source: Peer::Channel(42),
            destination: scope.target.clone(),
            messages: vec![MessageId(1)],
            silent: false,
            protect_content: false,
            operation: forwarding::Operation::CopyMany {
                remove_caption: false,
            },
        },
        deliveries: vec![forwarding::Delivery {
            source: None,
            destination: copied_id,
        }],
        unresolved: vec![],
        not_sent: vec![],
        skipped: Some(0),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes: r#"{"ok":true,"result":[{"message_id":10}]}"#.into(),
        },
    };
    let batch = Batch::forwarded(
        &receipt,
        scope.clone(),
        vec![Snapshot {
            id: copied_id,
            current: Message::text("copy-10", "Confirmed destination content"),
            poll: None,
            grouping: Grouping::Standalone,
        }],
    )?;
    let transport = Arc::new(SimulatedTransport::default());
    transport.seed_adoption(&batch)?;
    let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
    let cancel = CancellationToken::new();
    let state = engine.adopt(batch.clone(), "copied", 0, &cancel).await?;
    assert_eq!(transport.call_count()?, 0);
    println!(
        "Adopted confirmed copy {} with no simulator calls",
        copied_id.0
    );

    transport.inject(Fault {
        kind: CallKind::Edit,
        after_apply: true,
        error: TransportError::Uncertain("simulated lost edit response".into()),
    })?;
    let mut desired = state.desired.unwrap();
    desired.messages[0].content = Message::text("copy-10", "Edited destination content").content;
    let assert_edited_copy = |messages: &[ObservedMessage]| {
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].remote, RemoteMessage::Chat(copied_id));
        assert_eq!(messages[0].message.content, desired.messages[0].content);
    };
    match engine
        .render(&scope, desired.clone(), Some(state.generation), &cancel)
        .await
    {
        Err(EngineError::Transport(TransportError::Uncertain(_))) => {}
        Err(error) => return Err(error.into()),
        Ok(_) => panic!("expected the simulator to lose the edit response"),
    }
    assert_eq!(transport.call_count()?, 1);
    transport.inspect_messages(&scope, assert_edited_copy)?;
    println!(
        "Simulator applied the edit to {} but lost its response",
        copied_id.0
    );

    let replayed = engine.adopt(batch, "copied", 0, &cancel).await?;
    assert_eq!(replayed.observed, state.observed);
    assert_eq!(replayed.pending.len(), 1);
    assert_eq!(replayed.pending[0].delivery, DeliveryState::Uncertain);
    assert_eq!(transport.call_count()?, 1);
    println!("Identical adoption replay left the uncertain edit pending without dispatching it");

    let recovered = engine.recover(&scope, &cancel).await?;
    assert!(recovered.pending.is_empty());
    assert_edited_copy(&recovered.observed);
    transport.inspect_messages(&scope, assert_edited_copy)?;
    transport.inspect_calls(|calls| {
        assert_eq!(calls.len(), 2);
        assert_eq!([calls[0].kind, calls[1].kind], [CallKind::Edit; 2]);
    })?;
    println!(
        "Recovery retried the edit; the simulator returned NotModified and the engine settled it"
    );

    engine.render(&scope, desired, None, &cancel).await?;
    assert_eq!(transport.call_count()?, 2);
    println!("Repeated screen made no calls (total: 0 sends, 2 edit attempts, 0 deletes)");
    Ok(())
}
