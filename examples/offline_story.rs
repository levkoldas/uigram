//! Demonstrate a lost story-deletion response and fenced recovery, without a bot
//! token, network connection, or files. The server evidence below is simulated.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;
use uigram::{
    business::{self, Account},
    event::RawFormat,
    model::{BotId, Peer, UserId},
    operation::{Resolution, Status, Transport},
    receipt::Protocol,
    store::{MemoryStore, OperationId, StoreError},
    story::{Action, Command, Confirmation, Error, Journal, Outcome, Reference},
    transport::{RawResponse, TransportError},
};

struct LostResponse(AtomicUsize);
#[async_trait::async_trait]
impl Transport<Command> for LostResponse {
    fn bot(&self) -> BotId {
        BotId(1)
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(&self, _: &Command, _: &CancellationToken) -> Result<Outcome, TransportError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(TransportError::Uncertain("simulated response loss".into()))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::default());
    let journal = Journal::new(store.clone(), Default::default())?;
    let transport = LostResponse(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let command = Command {
        id: OperationId::default(),
        bot: BotId(1),
        protocol: Protocol::BotApi,
        native: None,
        account: Account {
            connection: business::Id::BotApi("offline-connection".into()),
            owner: UserId(42),
        },
        action: Action::Delete { id: 7 },
    };
    println!("Offline simulation only: no live Telegram evidence or requests.");
    assert!(matches!(
        journal.execute(&transport, &command, &cancel).await,
        Err(Error::Uncertain { .. })
    ));
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!("1. A simulated deletion response was lost. Do not resend an uncertain operation.");

    // The simulated request has returned. In production, quiesce the old
    // dispatch before reviewing evidence or attempting resolution.
    let snapshot = journal.inspect(&command, &cancel).await?.unwrap();
    assert!(matches!(
        snapshot.status,
        Status::Uncertain { partial: None }
    ));
    println!("2. Quiesce the old dispatch, then inspect the journal for the current attempt.");

    // This fixture stands in for authoritative evidence for this exact command.
    let confirmed = Outcome {
        command: command.clone(),
        story: Reference {
            owner: Peer::User(42),
            id: 7,
        },
        confirmation: Confirmation::Deleted {
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes: b"{\"ok\":true,\"result\":true}".as_slice().into(),
            },
        },
    };
    confirmed.validate()?;
    println!("3. Verify authoritative evidence for the original command (simulated here).");

    let different_attempt = OperationId::default();
    assert!(different_attempt != snapshot.attempt);
    assert!(matches!(
        journal
            .resolve(
                &command,
                different_attempt,
                Resolution::Confirmed(Box::new(confirmed.clone())),
                &cancel,
            )
            .await,
        Err(Error::Store(StoreError::Conflict))
    ));
    let current = journal.inspect(&command, &cancel).await?.unwrap();
    assert!(
        current == snapshot,
        "the conflicting resolution changed the journal entry"
    );
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!(
        "4. Resolution with a different attempt returned a conflict. \
         The entry remains uncertain; simulated RPC count is still 1."
    );

    assert!(matches!(
        journal.execute(&transport, &command, &cancel).await,
        Err(Error::Uncertain { .. })
    ));
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    let settled = journal
        .resolve(
            &command,
            current.attempt,
            Resolution::Confirmed(Box::new(confirmed.clone())),
            &cancel,
        )
        .await?;
    assert!(matches!(settled.status, Status::Confirmed { outcome } if *outcome == confirmed));
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!(
        "5. Apply the verified evidence with the exact current attempt; the journal is settled."
    );

    let reopened = Journal::new(store, Default::default())?;
    assert!(matches!(
        reopened.execute(&transport, &command, &cancel).await,
        Ok(receipt) if receipt == confirmed
    ));
    assert_eq!(transport.0.load(Ordering::SeqCst), 1);
    println!(
        "6. Reopen the journal and replay the stored receipt without resending; \
         simulated RPC count is still 1."
    );
    Ok(())
}
