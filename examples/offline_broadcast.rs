//! Run a screen broadcast and reconcile a lost send acknowledgement offline.

use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use uigram::{
    broadcast::{Broadcaster, Config, Recipient, Request, StaticAudience, Status},
    engine::{DeliveryResolution, Engine},
    inbox::{HeldResolution, Inbox, InboxConfig},
    model::{BotId, Scope, Screen, UserId},
    plan::Action,
    runtime::{Context, Handler, Pipeline, Runtime, RuntimeConfig},
    simulation::{CallKind, Fault, SimulatedTransport},
    store::{DeliveryState, MemoryStore},
    transport::TransportError,
};
use uuid::Uuid;

async fn drain(inbox: &Inbox, broadcast: &Broadcaster) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::new(
        inbox.clone(),
        Pipeline::new(Arc::new(broadcast.clone())),
        RuntimeConfig {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let stop = CancellationToken::new();
    stop.cancel(); // Drain ready work without waiting for new ingress.
    assert!(runtime.run(stop).await?.ready_work_drained);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::default());
    let transport = Arc::new(SimulatedTransport::new(false));
    let engine = Engine::new(store.clone(), transport.clone());
    let inbox = Inbox::new(store, InboxConfig::default())?;
    let mut broadcast = Broadcaster::new(
        engine.clone(),
        Config {
            batch_size: 2,
            ..Default::default()
        },
    )?;
    broadcast.register(
        "release-audience:v1".into(),
        Arc::new(StaticAudience::new(
            (1..=3)
                .map(|id| Recipient {
                    key: format!("{id:03}"),
                    target: Scope::private(BotId(1), UserId(id)).target,
                })
                .collect(),
        )?),
    )?;
    let cancel = CancellationToken::new();
    let scope = broadcast
        .start(
            &Scope::private(BotId(1), UserId(99)),
            Request {
                id: Uuid::from_u128(1),
                source: "release-audience:v1".into(),
                snapshot: serde_json::Value::Null,
                delivery: Screen::text("release", "A new release is ready.").into(),
            },
            &cancel,
        )
        .await?;

    // Process exactly the first batch so the fault lands on the last recipient.
    inbox.discover(None, 100).await?;
    let first = inbox
        .claim(&scope, Duration::from_secs(60))
        .await?
        .expect("first broadcast job");
    broadcast
        .handle(&Context::from_claim(first.clone(), cancel.clone()))
        .await?;
    inbox.complete(&first).await?;

    transport.inject(Fault {
        kind: CallKind::Send,
        after_apply: true,
        error: TransportError::Uncertain("simulated lost send acknowledgement".into()),
    })?;
    drain(&inbox, &broadcast).await?;

    let progress = broadcast.status(&scope).await?;
    let reviewed = inbox.inspect(&scope).await?;
    let held_head = reviewed.held_head().expect("held broadcast continuation");
    let recipient = progress.active.as_ref().expect("frozen active recipient");
    assert_eq!((progress.status, progress.delivered), (Status::Running, 2));
    assert!(progress.blocked.is_none());
    assert_eq!(recipient.key, "003");
    println!(
        "Campaign {:?}; continuation held. Confirmed recipients so far: {}.",
        progress.status, progress.delivered
    );

    let delivery = progress
        .request
        .recipient_scope(&scope, recipient.target.clone())?;
    let (_, state) = engine.repository().load(&delivery).await?;
    assert!(state.observed.is_empty());
    assert_eq!(state.pending.len(), 1);
    let pending = &state.pending[0];
    assert_eq!(pending.delivery, DeliveryState::Uncertain);
    let Action::Send { message } = &pending.planned.action else {
        panic!("expected the pending screen send");
    };
    let attempted = transport.inspect_calls(|calls| {
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2].kind, CallKind::Send);
        assert_eq!(calls[2].scope, delivery);
        assert_eq!(calls[2].operation, Some(pending.id));
        calls.len()
    })?;
    println!(
        "Recipient {}, message {:?}, operation {:?}: potential delivery; no acknowledged receipt.",
        recipient.key, message.key, pending.id
    );

    // This is the simulator's authoritative state, not a live delivery lookup.
    let remote = transport.inspect_messages(&delivery, |observed| {
        assert_eq!(observed.len(), 1);
        assert_eq!(&observed[0].message, message);
        observed[0].remote.clone()
    })?;
    println!(
        "Simulator-only observation confirms remote {remote:?}; the app cannot infer live delivery from a lost reply."
    );
    engine
        .resolve_send(
            &delivery,
            pending.id,
            DeliveryResolution::Delivered(remote),
            &cancel,
        )
        .await?;
    println!("Recorded delivery evidence; retrying the reviewed held continuation.");
    inbox
        .resolve_held(&scope, held_head, HeldResolution::Retry)
        .await?;
    // The frozen terminal recipient needs no audience source after restart.
    let recovered = Broadcaster::new(engine, Config::default())?;
    drain(&inbox, &recovered).await?;

    let progress = recovered.status(&scope).await?;
    assert_eq!((progress.status, progress.delivered), (Status::Complete, 3));
    assert!(progress.active.is_none());
    assert_eq!(transport.call_count()?, attempted);
    assert_eq!(
        transport.inspect_messages(&delivery, |messages| messages.len())?,
        1
    );
    println!(
        "Campaign {:?}. Confirmed recipients total: {}. \
         No resend: transport calls stayed at {}; one simulated message at the recovered destination.",
        progress.status, progress.delivered, attempted
    );
    Ok(())
}
