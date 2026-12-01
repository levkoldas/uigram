//! Verify and restore a portable state archive without Telegram credentials.
use tokio_util::sync::CancellationToken;
use uigram::{
    model::{BotId, Scope, UserId},
    store::{MemoryStore, Record, Store, archive},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let source = MemoryStore::default();
    let earlier = Scope::private(BotId(1), UserId(42));
    let mut later = Scope::private(BotId(1), UserId(43));
    later.target = Scope::private(BotId(1), UserId(41)).target;
    assert!(earlier.storage_key() < later.storage_key());
    let records = [(&earlier, "en-US"), (&later, "fr-FR")];
    for (scope, language) in records {
        let mut record = Record::default();
        record.state.data.insert("language".into(), language.into());
        assert!(source.compare_exchange(scope, None, &record, None).await?);
    }

    // No workers are running. Production installations must stop their writers
    // for a consistent portable backup, or use a native database snapshot.
    let mut output = Vec::new();
    let config = archive::Config::default();
    let cancel = CancellationToken::new();
    let manifest = archive::export(&source, &mut output, &config, &cancel).await?;
    let verified = archive::verify(output.as_slice(), &config, &cancel).await?;
    assert_eq!(verified, manifest);
    println!(
        "Archive verified: {} records, {} bytes, SHA-256 {}",
        verified.records, verified.bytes, verified.sha256
    );

    // Remove the final newline so the verifier cannot read a complete footer.
    let truncated = &output[..output.len() - 1];
    let error = archive::verify(truncated, &config, &cancel)
        .await
        .expect_err("accepted a truncated archive");
    assert!(matches!(
        error,
        archive::Error::Invalid("truncated archive")
    ));
    println!("Truncated copy rejected: {error}");

    let mut prepared = archive::prepare(output.as_slice(), &config, &cancel).await?;
    assert_eq!(prepared.manifest(), &manifest);

    let occupied = MemoryStore::default();
    assert!(
        occupied
            .compare_exchange(&later, None, &Record::default(), None)
            .await?
    );
    let before = serde_json::to_vec(&occupied.load(&later).await?.expect("existing record"))?;
    match prepared.apply(&occupied, &cancel).await {
        Err(archive::Error::Conflict { scope }) if *scope == later => {}
        Err(error) => return Err(error.into()),
        Ok(_) => panic!("restore accepted a conflicting record"),
    }
    assert!(occupied.load(&earlier).await?.is_none());
    let after = serde_json::to_vec(&occupied.load(&later).await?.expect("existing record"))?;
    assert!(before == after, "conflicting record changed");
    println!("Collision preflight rejected restore: earlier slot empty, existing record unchanged");

    let destination = MemoryStore::default();
    let first = prepared.apply(&destination, &cancel).await?;
    let repeated = prepared.apply(&destination, &cancel).await?;
    assert_eq!(
        first,
        archive::Applied {
            inserted: 2,
            already_present: 0,
        }
    );
    assert_eq!(
        repeated,
        archive::Applied {
            inserted: 0,
            already_present: 2,
        }
    );
    for (scope, language) in records {
        let restored = destination.load(scope).await?.expect("restored record");
        assert_eq!(
            restored
                .state
                .data
                .get("language")
                .and_then(serde_json::Value::as_str),
            Some(language)
        );
    }
    println!(
        "Restore: {} inserted; reapply: {} inserted, {} already present",
        first.inserted, repeated.inserted, repeated.already_present
    );
    Ok(())
}
