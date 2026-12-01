//! Offline single-product simulation. Replace the in-memory provider with an atomic,
//! durable entitlement transaction that deduplicates by `delivery.operation`.
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;
use uigram::{
    event::{Envelope, Event, EventId},
    model::{BotId, MessageId, Peer, Scope, UserId},
    payment::{
        Charge, Payment, Received, Refunded,
        ledger::{
            Action, Approval, Delivery, Error, Expected, Failure, Fulfillment, Key, Ledger,
            Outcome, Pending, Phase, Product, Progress, Receipt, Resolution,
        },
    },
    store::{MemoryStore, OperationId},
};

#[derive(Default)]
struct DemoEntitlement(Mutex<EntitlementState>);

#[derive(Default)]
struct EntitlementState {
    active: bool,
    calls: usize,
    receipts: BTreeMap<OperationId, Receipt>,
}

impl DemoEntitlement {
    fn read_receipt(&self, operation: OperationId) -> Option<Receipt> {
        let state = self.0.lock().expect("demo provider mutex poisoned");
        state.receipts.get(&operation).cloned()
    }

    fn assert_effects(&self, active: bool, count: usize) {
        let state = self.0.lock().expect("demo provider mutex poisoned");
        assert_eq!(state.active, active);
        assert_eq!(state.receipts.len(), count);
        assert_eq!(state.calls, count, "unexpected provider replay");
    }
}

#[async_trait]
impl Fulfillment for DemoEntitlement {
    async fn execute(&self, delivery: &Delivery<'_>, _: &CancellationToken) -> Outcome {
        // One lock models a transaction storing the effect and its receipt together.
        // A real provider must persist this deduplication across process restarts.
        let mut state = self.0.lock().expect("demo provider mutex poisoned");
        let EntitlementState {
            active,
            calls,
            receipts,
        } = &mut *state;
        *calls += 1;
        match receipts.entry(delivery.operation) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                *active = delivery.phase == Phase::Grant;
                let receipt = entry.insert(Receipt {
                    operation: delivery.operation,
                    reference: format!("simulation-{}", delivery.operation.0),
                    data: serde_json::json!({"active": *active}),
                });
                // Lose the first grant reply only after recording the effect and receipt.
                if delivery.phase == Phase::Grant {
                    Err(Failure::Uncertain)
                } else {
                    Ok(receipt.clone())
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ledger = Ledger::new(Arc::new(MemoryStore::default()), Default::default())?;
    let provider = DemoEntitlement::default();
    let cancel = CancellationToken::new();
    let charge = Charge {
        telegram: "demo-charge".into(),
        provider: None,
    };
    // In an application this envelope comes from the durable Telegram event handler.
    let mut event = Envelope {
        message_metadata: None,
        id: EventId("demo-payment".into()),
        scope: Scope::private(BotId(1), UserId(42)),
        actor: Some(UserId(42)),
        actor_language_code: None,
        received_at_ms: 1,
        event: Event::Payment {
            id: MessageId(1),
            sender: Some(Peer::User(42)),
            edited: false,
            outgoing: false,
            payment: Box::new(Payment::Received(Received {
                currency: "XTR".into(),
                total_amount: 250,
                payload: b"order-123".to_vec().into(),
                charge: charge.clone(),
                shipping_option_id: None,
                order_info: None,
                recurring: false,
                first_recurring: false,
                subscription_until: None,
            })),
        },
        raw: None,
    };
    let key = Key::from_envelope(&event)?;
    let observed = ledger.observe(&event, &cancel).await?;
    assert_eq!(ledger.observe(&event, &cancel).await?, observed);

    // Load these expected values from your trusted order record; do not approve by
    // copying unverified invoice payloads into an expected purchase.
    let approval = Approval {
        expected: Expected {
            product: Product::Invoice,
            payer: UserId(42),
            currency: "XTR".into(),
            total_amount: 250,
            payload: b"order-123".to_vec().into(),
        },
        grant: Action {
            kind: "demo.activate".into(),
            data: serde_json::Value::Null,
        },
        revoke: Action {
            kind: "demo.deactivate".into(),
            data: serde_json::Value::Null,
        },
    };
    ledger
        .approve(&key, observed.revision, &approval, &cancel)
        .await?;
    let mut changed = approval;
    changed.revoke.kind = "demo.other-action".into();
    assert!(matches!(
        ledger
            .approve(&key, observed.revision, &changed, &cancel)
            .await,
        Err(Error::Conflict)
    ));

    let initial = ledger.drive(&key, &provider, &cancel).await?;
    let Progress::Pending(Pending::Uncertain {
        phase: Phase::Grant,
        attempt,
    }) = initial.progress()
    else {
        panic!("expected the grant to be uncertain after the lost reply");
    };
    let uncertain_grant = Progress::Pending(Pending::Uncertain {
        phase: Phase::Grant,
        attempt,
    });
    let repeated = ledger.drive(&key, &provider, &cancel).await?;
    assert!(repeated.progress() == uncertain_grant);
    provider.assert_effects(true, 1);
    println!("Simulation: granted once and retained the receipt, but the grant reply was lost.");

    // Refund evidence does not establish whether the grant happened.
    event.id = EventId("demo-refund".into());
    event.event = Event::Payment {
        id: MessageId(2),
        sender: Some(Peer::User(42)),
        edited: false,
        outgoing: false,
        payment: Box::new(Payment::Refunded(Refunded {
            currency: "XTR".into(),
            total_amount: 250,
            payload: Some(b"order-123".to_vec().into()),
            charge,
            peer: None,
        })),
    };
    let refunded = ledger.observe(&event, &cancel).await?;
    assert!(refunded.refunded());
    assert!(refunded.progress() == uncertain_grant);
    assert_eq!(ledger.observe(&event, &cancel).await?, refunded);
    let blocked = ledger.drive(&key, &provider, &cancel).await?;
    assert!(blocked.progress() == uncertain_grant);
    assert!(blocked.revoke.is_none());
    provider.assert_effects(true, 1);
    println!("Simulation: refund recorded; the uncertain grant was not replayed or compensated.");

    // The original call has returned. Read the simulated provider's own record,
    // using its stable operation ID for lookup and the ledger attempt for fencing.
    let receipt = provider
        .read_receipt(key.operation(Phase::Grant)?)
        .expect("simulated provider should retain the committed grant receipt");
    let resolved = ledger
        .resolve(
            &key,
            Phase::Grant,
            attempt,
            Resolution::Applied(receipt),
            &cancel,
        )
        .await?;
    assert!(matches!(
        resolved.progress(),
        Progress::Ready {
            phase: Phase::Revoke,
            ..
        }
    ));
    provider.assert_effects(true, 1);

    for _ in 0..2 {
        let completed = ledger.drive(&key, &provider, &cancel).await?;
        assert!(completed.progress() == Progress::Reversed);
    }
    provider.assert_effects(false, 2);
    println!("Simulation: provider receipt resolved the original attempt; compensated once.");
    Ok(())
}
