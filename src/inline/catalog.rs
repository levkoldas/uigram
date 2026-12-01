//! Bounded, persistent evidence for adopting chosen inline results.
use super::*;
use crate::{
    engine::{Engine, EngineError},
    event::RawFormat,
    receipt::Protocol,
    store::{OperationId, RecordChange, Repository, State, Store, StoreError, state_payload_size},
    time::{Clock, DispatchInterrupted, dispatch_before},
};
use std::{
    borrow::{Borrow, Cow},
    collections::{BTreeMap, HashMap, btree_map, hash_map},
    io::{self, Write},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

pub(crate) type StoredCatalog = BTreeMap<String, Entry<'static>>;

pub(super) fn expiry_now(clock: &Clock) -> u64 {
    clock.now() / 1000
}

fn storage_timeout() -> Error {
    StoreError::Unavailable("inline catalog storage operation timed out".into()).into()
}

fn answer_expired() -> Error {
    invalid("catalog retention must extend beyond the answer cache").into()
}

fn prepared_evidence_expired() -> Error {
    invalid("prepared-message catalog retention has expired").into()
}

#[derive(Clone, Copy)]
struct Cutoff {
    at: Instant,
    error: fn() -> Error,
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), Error> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(())
}

impl Cutoff {
    fn check(self, cancel: &CancellationToken) -> Result<(), Error> {
        check_cancel(cancel)?;
        if Instant::now() >= self.at {
            return Err((self.error)());
        }
        Ok(())
    }
}

fn inline_source(envelope: &Envelope, remote: &str) -> Result<Protocol, TransportError> {
    let provenance = || invalid("inline feedback lacks adapter provenance");
    let raw = envelope
        .raw
        .as_ref()
        .filter(|raw| !raw.bytes.is_empty())
        .ok_or_else(provenance)?;
    let protocol = match raw.format {
        RawFormat::Mtproto { layer: 1.. } => Protocol::Native,
        RawFormat::BotApi => Protocol::BotApi,
        RawFormat::Mtproto { .. } => return Err(provenance()),
    };
    if !matches!(&envelope.scope.target, Target::Inline { id } if id == remote)
        || protocol.inline_id_payload(remote).is_none()
    {
        return Err(invalid("inline feedback target or protocol mismatch"));
    }
    Ok(protocol)
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error(transparent)]
    Preparation(#[from] prepared::Error),
    /// Inspect the preparation journal before taking any recovery action.
    /// A remote token was received but has not cleared the catalog's durability checks.
    #[error("prepared-message attempt {attempt:?} receipt could not be persisted: {source}")]
    PreparedReceiptNotStored {
        attempt: OperationId,
        source: StoreError,
    },
    #[error("the confirmed prepared-message token has expired; renewal needs a new command ID")]
    PreparedExpired,
    #[cfg(feature = "security")]
    #[error(transparent)]
    Verification(#[from] crate::security::VerificationError),
    #[error("inline catalog operation cancelled")]
    Cancelled,
}
#[derive(Debug, Clone)]
pub struct Config {
    pub max_entries: usize,
    /// Maximum compact JSON bytes for the catalog, including its object delimiters.
    pub max_bytes: usize,
    /// Budget for one catalog read or update, including local evidence processing.
    pub io_timeout: Duration,
    /// Bounds for durable preparation intent, claims and receipts.
    pub preparation: crate::operation::Config,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_entries: 1024,
            max_bytes: 4 * 1024 * 1024,
            io_timeout: Duration::from_secs(5),
            preparation: crate::operation::Config::default(),
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry<'a> {
    bot: BotId,
    owner: Option<UserId>,
    protocol: Protocol,
    result: Cow<'a, ResultItem>,
    expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    callback: Option<callbacks::Metadata>,
}
crate::stars::redacted!(Entry<'_>);

impl Entry<'_> {
    fn identity(&self) -> Result<String, StoreError> {
        identity(self.bot, self.owner, self.protocol, &self.result)
    }

    fn may_alias(&self, other: &Entry<'_>) -> bool {
        self.owner != other.owner
            && self.bot == other.bot
            && self.protocol == other.protocol
            && self.result == other.result
    }

    // A write can compare many audiences against the same offered result.
    // Encode it once, only if the model matches, then compare exact JSON
    // without rehashing it for every owner. Model equality alone conflates
    // values like -0.0 and 0.0, which have distinct serialized identities.
    fn matches_offered_alias(
        &self,
        candidate: &Entry<'_>,
        json: &mut Option<Vec<u8>>,
    ) -> Result<bool, StoreError> {
        if !self.may_alias(candidate) {
            return Ok(false);
        }
        let expected = match json {
            Some(bytes) => bytes,
            None => json.insert(
                crate::codec::encode_bounded(self.result.as_ref(), MAX_INLINE_JSON_BYTES)
                    .map_err(|_| invalid_alias())?,
            ),
        };
        crate::codec::matches_json(candidate.result.as_ref(), expected).map_err(|_| invalid_alias())
    }
}

fn invalid_alias() -> StoreError {
    StoreError::Corrupt("invalid inline result alias".into())
}
fn identity(
    bot: BotId,
    owner: Option<UserId>,
    protocol: Protocol,
    result: &ResultItem,
) -> Result<String, StoreError> {
    let digest = identity_digest(bot, owner, protocol, result)
        .map_err(|_| StoreError::Invalid("inline result exceeds catalog bounds".into()))?;
    Ok(crate::codec::prefixed_hex("", &digest))
}

fn identity_digest(
    bot: BotId,
    owner: Option<UserId>,
    protocol: Protocol,
    result: &ResultItem,
) -> Result<[u8; 32], serde_json::Error> {
    crate::codec::json_digest(&(bot, owner, protocol, result), MAX_INLINE_JSON_BYTES)
}

pub(super) fn prepared_digest(
    request: &Prepare,
    protocol: Protocol,
) -> Result<[u8; 32], serde_json::Error> {
    identity_digest(request.bot, Some(request.user), protocol, &request.result)
}
fn seconds(duration: Duration) -> Result<u64, TransportError> {
    if duration.is_zero() {
        return Err(invalid("prepared-message retention must be positive"));
    }
    duration
        .as_secs()
        .checked_add(u64::from(duration.subsec_nanos() != 0))
        .ok_or_else(|| invalid("prepared-message retention overflow"))
}
fn sum(values: &[u64]) -> Result<u64, TransportError> {
    values
        .iter()
        .try_fold(0_u64, |total, value| total.checked_add(*value))
        .ok_or_else(|| invalid("prepared-message retention overflow"))
}
fn scope(bot: BotId) -> Scope {
    // An internal store partition, never passed to a Telegram transport.
    Scope {
        bot,
        target: Target::Inline {
            id: "uigram:inline-catalog".into(),
        },
        owner: None,
        viewport: "__uigram_inline_catalog".into(),
    }
}
type AliasIdentity = (Protocol, [u8; 32]);

#[derive(Default)]
struct AliasDigests {
    row: crate::codec::DigestWriter,
    result: crate::codec::DigestWriter,
}

impl Write for AliasDigests {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.row.write_all(bytes)?;
        self.result.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AliasDigests {
    fn of(entry: &Entry<'_>) -> Result<([u8; 32], AliasIdentity), serde_json::Error> {
        // Preserve the durable JSON tuple exactly. Only its last element
        // contributes to the audience-independent result fingerprint.
        let mut hashes = Self::default();
        let mut prefix = crate::codec::BoundedWriter::new(&mut hashes.row, MAX_INLINE_JSON_BYTES);
        prefix.write_all(b"[").map_err(serde_json::Error::io)?;
        serde_json::to_writer(&mut prefix, &entry.bot)?;
        prefix.write_all(b",").map_err(serde_json::Error::io)?;
        serde_json::to_writer(&mut prefix, &entry.owner)?;
        prefix.write_all(b",").map_err(serde_json::Error::io)?;
        serde_json::to_writer(&mut prefix, &entry.protocol)?;
        prefix.write_all(b",").map_err(serde_json::Error::io)?;
        let remaining = prefix.remaining() - 1; // Closing bracket.
        crate::codec::write_bounded(&entry.result, &mut hashes, remaining)?;
        hashes.row.write_all(b"]").map_err(serde_json::Error::io)?;
        Ok((
            hashes.row.finish(),
            (entry.protocol, hashes.result.finish()),
        ))
    }
}

fn checked_catalog(
    value: Option<Box<StoredCatalog>>,
    config: &Config,
) -> Result<StoredCatalog, Error> {
    let entries = value.map(|entries| *entries).unwrap_or_default();
    if entries.len() > config.max_entries {
        return Err(StoreError::Corrupt("oversized inline catalog".into()).into());
    }
    crate::codec::check_size(&entries, config.max_bytes)
        .map_err(|_| StoreError::Corrupt("oversized inline catalog".into()))?;
    Ok(entries)
}

fn validate_stored_entry(
    id: &str,
    entry: &Entry<'_>,
    definition_scope: &Scope,
    group_aliases: bool,
) -> Result<Option<AliasIdentity>, StoreError> {
    let identity_mismatch = || StoreError::Corrupt("inline catalog identity mismatch".into());
    if entry.bot != definition_scope.bot
        || entry.owner.is_some_and(|owner| owner.0 <= 0)
        || entry.expires_at == 0
    {
        return Err(identity_mismatch());
    }
    // Recheck the same static definition rules as registration, but do not
    // invalidate historical disclosures solely because time has passed.
    entry
        .result
        .validate_fields(definition_scope)
        .map_err(|_| StoreError::Corrupt("invalid inline result definition".into()))?;
    entry
        .result
        .validate_widget_protocol(entry.protocol)
        .map_err(|_| StoreError::Corrupt("invalid inline widget protocol".into()))?;
    let (digest, alias) = if group_aliases {
        AliasDigests::of(entry).map(|(digest, alias)| (digest, Some(alias)))
    } else {
        identity_digest(entry.bot, entry.owner, entry.protocol, &entry.result)
            .map(|digest| (digest, None))
    }
    .map_err(|_| StoreError::Corrupt("invalid inline result identity".into()))?;
    if !crate::codec::matches_hex(id, &digest) {
        return Err(identity_mismatch());
    }
    Ok(alias)
}

struct StoredAliases<M> {
    by_result: HashMap<AliasIdentity, Option<OperationId>>,
    by_callback: BTreeMap<OperationId, (AliasIdentity, M)>,
}

impl<M: Borrow<callbacks::Metadata>> StoredAliases<M> {
    fn new() -> Self {
        Self {
            by_result: HashMap::new(),
            by_callback: BTreeMap::new(),
        }
    }

    fn observe(
        &mut self,
        entry: &Entry<'_>,
        identity: AliasIdentity,
        callback: Option<M>,
    ) -> Result<(), StoreError> {
        let conflict =
            || StoreError::Corrupt("invalid or conflicting inline callback identity".into());
        let id = callback.as_ref().map(|callback| callback.borrow().id);
        match self.by_result.entry(identity) {
            hash_map::Entry::Vacant(slot) => {
                slot.insert(id);
            }
            hash_map::Entry::Occupied(slot) if *slot.get() != id => return Err(conflict()),
            hash_map::Entry::Occupied(_) => {}
        }
        let Some(callback) = callback else {
            return Ok(());
        };
        let metadata = callback.borrow();
        if u64::from(metadata.expires_at) > entry.expires_at {
            return Err(conflict());
        }
        match self.by_callback.entry(metadata.id) {
            btree_map::Entry::Vacant(slot) => {
                metadata
                    .validate(&entry.result)
                    .map_err(|_| StoreError::Corrupt("invalid inline callback metadata".into()))?;
                slot.insert((identity, callback));
            }
            btree_map::Entry::Occupied(slot) => {
                let (previous, registered) = slot.get();
                let registered: &callbacks::Metadata = registered.borrow();
                if *previous != identity || registered != metadata {
                    return Err(conflict());
                }
            }
        }
        Ok(())
    }
}

struct Decoded {
    entries: StoredCatalog,
    pruned: bool,
    has_live_callbacks: bool,
}

fn prepare_upsert(
    value: Option<Box<StoredCatalog>>,
    config: &Config,
    bot: BotId,
    now: u64,
    check: impl Fn() -> Result<(), Error>,
) -> Result<Decoded, Error> {
    let definition_scope = super::scope(bot);
    let mut entries = checked_catalog(value, config)?;
    let group_aliases = entries.values().any(|entry| entry.callback.is_some());
    let mut aliases = StoredAliases::new();
    let mut pruned = false;
    let mut has_live_callbacks = false;
    for (id, entry) in &entries {
        check()?;
        let identity = validate_stored_entry(id, entry, &definition_scope, group_aliases)?;
        let expired = entry.expires_at <= now;
        pruned |= expired;
        has_live_callbacks |= entry.callback.is_some() && !expired;
        if let Some(identity) = identity {
            aliases.observe(entry, identity, entry.callback.as_ref())?;
        }
    }
    if pruned {
        entries.retain(|_, entry| entry.expires_at > now);
    }
    Ok(Decoded {
        entries,
        pruned,
        has_live_callbacks,
    })
}

enum Lookup<'a> {
    Chosen(&'a str),
    #[cfg(feature = "security")]
    Callback(OperationId),
}

fn find_entry(
    value: Option<Box<StoredCatalog>>,
    config: &Config,
    bot: BotId,
    lookup: Lookup<'_>,
    check: impl Fn() -> Result<(), Error>,
) -> Result<Option<Entry<'static>>, Error> {
    let object = checked_catalog(value, config)?;
    let group_aliases = object.values().any(|entry| entry.callback.is_some());
    let definition_scope = super::scope(bot);
    let mut aliases = StoredAliases::new();
    let mut selected: Option<(Entry<'static>, Option<OperationId>)> = None;
    for (id, mut entry) in object {
        check()?;
        let identity = validate_stored_entry(&id, &entry, &definition_scope, group_aliases)?;
        let callback = entry.callback.take();
        let callback_id = callback.as_ref().map(|callback| callback.id);
        if let Some(identity) = identity {
            aliases.observe(&entry, identity, callback)?;
        }
        let matched = match lookup {
            Lookup::Chosen(chosen) => chosen == id.as_str(),
            #[cfg(feature = "security")]
            Lookup::Callback(wanted) => callback_id == Some(wanted),
        };
        if !matched {
            continue;
        }
        if let Some((prior, _)) = &mut selected {
            // Only a callback lookup can match multiple rows. All its
            // aliases have identical content and metadata; at the time
            // of selection the group is live if any alias is still live.
            prior.expires_at = prior.expires_at.max(entry.expires_at);
        } else {
            selected = Some((entry, callback_id));
        }
    }
    Ok(selected.map(|(mut entry, callback_id)| {
        entry.callback = callback_id.map(|id| {
            aliases
                .by_callback
                .remove(&id)
                .expect("validated callback representative")
                .1
        });
        entry
    }))
}

fn check_catalog_size(
    entries: &StoredCatalog,
    max_bytes: usize,
    check: impl Fn() -> Result<(), Error>,
) -> Result<(), Error> {
    let mut remaining = max_bytes.checked_sub(2).ok_or(StoreError::Capacity)?;
    for (index, (id, entry)) in entries.iter().enumerate() {
        check()?;
        remaining = remaining
            .checked_sub(id.len() + 3 + usize::from(index != 0))
            .ok_or(StoreError::Capacity)?;
        remaining -= state_payload_size(entry, remaining, 3).map_err(|error| match error {
            crate::store::PayloadSizeError::TooLarge => StoreError::Capacity,
            crate::store::PayloadSizeError::TooDeep => {
                StoreError::Invalid("inline catalog exceeds nesting limit".into())
            }
            crate::store::PayloadSizeError::Encoding => {
                StoreError::Invalid("inline catalog serialization".into())
            }
        })?;
    }
    Ok(())
}

fn inherited_callbacks<'a>(
    entries: &BTreeMap<String, Entry<'_>>,
    additions: &BTreeMap<&'a str, Entry<'_>>,
    check: impl Fn() -> Result<(), Error>,
) -> Result<BTreeMap<&'a str, callbacks::Metadata>, Error> {
    // One answer cannot repeat a logical result ID. Match all unresolved
    // additions in one pass, preserving the first match in durable ID order.
    let mut pending: BTreeMap<_, _> = additions
        .iter()
        .filter(|&(&id, offered)| {
            offered.callback.is_none()
                && entries.get(id).is_none_or(|prior| prior.callback.is_none())
        })
        .map(|(&id, offered)| (offered.result.id.as_str(), (id, offered, None)))
        .collect();
    let mut inherited = BTreeMap::new();
    for entry in entries.values() {
        if pending.is_empty() {
            break;
        }
        check()?;
        let logical_id = entry.result.id.as_str();
        if let Some(metadata) = &entry.callback
            && let Some((id, offered, json)) = pending.get_mut(logical_id)
            && offered.matches_offered_alias(entry, json)?
        {
            inherited.insert(*id, metadata.clone());
            pending.remove(logical_id);
        }
    }
    Ok(inherited)
}

/// Durable inline evidence. A Unix clock sampled at construction advances
/// monotonically for expiry checks made through this catalog.
pub struct Catalog {
    repository: Repository,
    config: Config,
    preparations: prepared::Journal,
    clock: Clock,
}
impl Catalog {
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self, Error> {
        if config.max_entries == 0
            || config.max_entries > 4096
            || config.max_bytes < 2
            || config.max_bytes > 16 * 1024 * 1024
            || config.io_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.io_timeout)
                .is_none()
        {
            return Err(StoreError::Invalid("invalid inline catalog bounds".into()).into());
        }
        Ok(Self {
            preparations: prepared::Journal::new(store.clone(), config.preparation.clone())?,
            repository: Repository::new(store),
            config,
            clock: Clock::new(),
        })
    }

    fn expiry_cutoff(&self, seconds: u64, error: fn() -> Error) -> Option<Cutoff> {
        // If the epoch does not fit in milliseconds, it lies beyond any
        // expiry this catalog's clock can reach.
        let at = self.clock.instant_at_ms(seconds.checked_mul(1000)?)?;
        Some(Cutoff { at, error })
    }

    fn answer_cutoff(&self, expires_at: u64, answer: &Answer) -> Option<Cutoff> {
        if answer.results.is_empty() {
            return None;
        }
        self.expiry_cutoff(
            expires_at.saturating_sub(u64::from(answer.cache_time)),
            answer_expired,
        )
    }
    /// Persist and submit the same immutable answer in one call. A lost response
    /// leaves its catalog evidence intact; this method never retries dispatch.
    /// For nonempty answers, interruption after polling the adapter is
    /// uncertain: the retention deadline is not a remote rollback.
    pub async fn answer(
        &self,
        transport: &dyn super::Transport,
        query: &Query<'_>,
        answer: Answer,
        expires_at: u64,
        cancel: &CancellationToken,
    ) -> Result<Answer, Error> {
        if transport.bot() != query.bot || transport.protocol() != query.protocol() {
            return Err(invalid("inline transport belongs to another bot or protocol").into());
        }
        let offered = self.register(query, answer, expires_at, cancel).await?;
        if let Some(cutoff) = self.answer_cutoff(expires_at, &offered) {
            // Keep the retention guard in force while the adapter waits for
            // admission or builds its request, not just until its first poll.
            match dispatch_before(cutoff.at, cancel, async |child| {
                transport.answer(query, &offered, child).await
            })
            .await
            {
                Ok(result) => result?,
                Err(DispatchInterrupted::Before(_)) => {
                    check_cancel(cancel)?;
                    return Err((cutoff.error)());
                }
                Err(DispatchInterrupted::During(reason)) => {
                    return Err(TransportError::Uncertain(format!(
                        "inline answer {reason} while attempting dispatch"
                    ))
                    .into());
                }
            }
        } else {
            check_cancel(cancel)?;
            transport.answer(query, &offered, cancel).await?;
        }
        Ok(offered)
    }
    /// Persist exact content before answering, replacing result IDs in the owned
    /// answer with 64-byte content hashes. Logical IDs remain in Selection::result.
    /// Retention must cover Telegram's answer cache and the application's feedback
    /// horizon. Capacity failure applies backpressure instead of evicting live evidence.
    pub async fn register(
        &self,
        query: &Query<'_>,
        mut answer: Answer,
        expires_at: u64,
        cancel: &CancellationToken,
    ) -> Result<Answer, Error> {
        let validity = self.answer_cutoff(expires_at, &answer);
        self.timed(cancel, validity, async |cutoff| {
            query.validate()?;
            check_catalog_wire_size(
                answer.validated_size(query.bot)?,
                answer.results.iter().map(|result| result.id.as_str()),
                "inline answer with its catalog IDs exceeds 1 MiB",
            )?;
            if answer.results.is_empty() {
                return Ok(answer);
            }
            let protocol = query.protocol();
            let owner = answer.personal.then_some(query.actor);
            let entry = |result| Entry {
                bot: query.bot,
                owner,
                protocol,
                result: Cow::Borrowed(result),
                expires_at,
                callback: None,
            };
            let mut ids = Vec::with_capacity(answer.results.len());
            for result in &answer.results {
                cutoff.check(cancel)?;
                result.validate_widget_protocol(protocol)?;
                ids.push(entry(result).identity()?);
            }
            let additions = ids
                .iter()
                .zip(&answer.results)
                .map(|(id, result)| (id.as_str(), entry(result)))
                .collect();
            self.upsert(query.bot, additions, cutoff, cancel).await?;
            cutoff.check(cancel)?;
            for (result, id) in answer.results.iter_mut().zip(ids) {
                result.id = id;
            }
            Ok(answer)
        })
        .await
    }
    /// Exact preparation intent and receipts, including fenced recovery after a
    /// lost response. Resolution requires quiescence and authoritative evidence.
    pub fn preparations(&self) -> &prepared::Journal {
        &self.preparations
    }
    /// Register personally scoped content without dispatching an RPC. Returns
    /// the result ID to use on the wire, the same as for a personal inline answer.
    /// The original request and its logical result ID remain unchanged.
    pub async fn register_prepared(
        &self,
        request: &Prepare,
        protocol: Protocol,
        expires_at: u64,
        cancel: &CancellationToken,
    ) -> Result<String, Error> {
        self.timed(
            cancel,
            self.expiry_cutoff(expires_at, prepared_evidence_expired),
            async |cutoff| {
                request.validate_catalog_definition()?;
                request.result.validate_dates_at(crate::text::unix_now())?;
                request.result.validate_widget_protocol(protocol)?;
                Ok(self
                    .upsert_prepared(request, protocol, expires_at, None, cutoff, cancel)
                    .await?
                    .into_owned())
            },
        )
        .await
    }

    async fn upsert_prepared<'id>(
        &self,
        request: &Prepare,
        protocol: Protocol,
        expires_at: u64,
        known_id: Option<&'id str>,
        cutoff: Cutoff,
        cancel: &CancellationToken,
    ) -> Result<Cow<'id, str>, Error> {
        cutoff.check(cancel)?;
        let entry = Entry {
            bot: request.bot,
            owner: Some(request.user),
            protocol,
            result: Cow::Borrowed(&request.result),
            expires_at,
            callback: None,
        };
        let id = match known_id {
            Some(id) => Cow::Borrowed(id),
            None => Cow::Owned(entry.identity()?),
        };
        self.upsert(
            request.bot,
            BTreeMap::from([(id.as_ref(), entry)]),
            cutoff,
            cancel,
        )
        .await?;
        Ok(id)
    }
    /// Persist content, claim one preparation, retain its receipt, then cover the
    /// server expiry plus feedback retention before exposing the token. Reusing a
    /// confirmed command restores catalog evidence without another Telegram call.
    /// A saved token is not proof of publication and contains no destination ID.
    pub async fn prepare(
        &self,
        transport: &dyn super::Transport,
        command: &prepared::Command,
        feedback_retention: Duration,
        cancel: &CancellationToken,
    ) -> Result<prepared::Outcome, Error> {
        use crate::operation::{Error as JournalError, Status};
        command.validate(transport.bot(), transport.protocol())?;
        let feedback = seconds(feedback_retention)?;
        // The transport identity check above already validated this command.
        if let Some(snapshot) = self
            .preparations
            .inspect_id(command.request.bot, command.id, cancel)
            .await?
        {
            if snapshot.command != *command {
                return Err(JournalError::Conflict.into());
            }
            match snapshot.status {
                Status::Confirmed { outcome } => {
                    self.retain_prepared(&outcome, feedback, None, cancel)
                        .await?;
                    return Ok(*outcome);
                }
                Status::InFlight => return Err(JournalError::InFlight(snapshot.attempt).into()),
                Status::PreparationExpired => {
                    return Err(JournalError::PreparationExpired(snapshot.attempt).into());
                }
                Status::Uncertain { partial } => {
                    return Err(JournalError::Uncertain {
                        attempt: snapshot.attempt,
                        partial,
                    }
                    .into());
                }
                Status::Forbidden { reason } => {
                    return Err(TransportError::Forbidden(reason).into());
                }
                Status::Ready { .. } | Status::Throttled { .. } => {}
            }
        }
        command
            .request
            .result
            .validate_dates_at(crate::text::unix_now())?;
        // A finite reservation covers admission, dispatch, receipt commit and
        // final catalog storage. Check it again immediately before dispatch.
        let request = seconds(self.config.preparation.request_timeout)?;
        let journal_io = seconds(self.config.preparation.io_timeout)?;
        let catalog_io = seconds(self.config.io_timeout)?;
        let registered_until = sum(&[
            expiry_now(&self.clock),
            request,
            request,
            journal_io,
            journal_io,
            journal_io,
            catalog_io,
            catalog_io,
            feedback,
            1,
        ])?;
        let id = self
            .timed(
                cancel,
                self.expiry_cutoff(registered_until, prepared_evidence_expired),
                async |cutoff| {
                    self.upsert_prepared(
                        &command.request,
                        command.protocol,
                        registered_until,
                        None,
                        cutoff,
                        cancel,
                    )
                    .await
                },
            )
            .await?;
        let dispatch = prepared::Dispatch {
            inner: transport,
            clock: &self.clock,
            wire_id: id.as_ref(),
            registered_until,
            completion_seconds: sum(&[request, journal_io, catalog_io, 1])?,
        };
        let outcome = match self.preparations.execute(&dispatch, command, cancel).await {
            Ok(outcome) => outcome,
            Err(JournalError::OutcomeNotStored {
                attempt,
                outcome,
                source,
            }) if outcome.is_ok() => {
                // The raw journal error carries the server token. The catalog
                // cannot release it before confirming both receipt and retention.
                return Err(Error::PreparedReceiptNotStored { attempt, source });
            }
            Err(error) => return Err(error.into()),
        };
        self.retain_prepared(
            &outcome,
            feedback,
            Some((id.as_ref(), registered_until)),
            cancel,
        )
        .await?;
        Ok(outcome)
    }
    async fn retain_prepared(
        &self,
        outcome: &prepared::Outcome,
        feedback: u64,
        reservation: Option<(&str, u64)>,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let token_expiry = outcome.prepared.expires_at;
        if token_expiry <= expiry_now(&self.clock) {
            return Err(Error::PreparedExpired);
        }
        let expires_at = sum(&[token_expiry, feedback])?;
        // The acknowledged reservation for this command already covers
        // shorter receipts. An older confirmed command may need its evidence
        // restored, and a longer receipt still requires an extension.
        if !reservation.is_some_and(|(_, until)| expires_at <= until) {
            self.timed(
                cancel,
                self.expiry_cutoff(token_expiry, || Error::PreparedExpired),
                async |cutoff| {
                    self.upsert_prepared(
                        &outcome.command.request,
                        outcome.command.protocol,
                        expires_at,
                        reservation.map(|(id, _)| id),
                        cutoff,
                        cancel,
                    )
                    .await?;
                    Ok(())
                },
            )
            .await?;
        }
        // Storage can be slow; do not expose a token that expired while restoring.
        if token_expiry <= expiry_now(&self.clock) {
            return Err(Error::PreparedExpired);
        }
        check_cancel(cancel)
    }

    async fn timed<T>(
        &self,
        cancel: &CancellationToken,
        validity: Option<Cutoff>,
        work: impl AsyncFnOnce(Cutoff) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let io = Instant::now()
            .checked_add(self.config.io_timeout)
            .ok_or_else(|| StoreError::Invalid("inline catalog deadline overflow".into()))?;
        let cutoff = validity.filter(|limit| limit.at <= io).unwrap_or(Cutoff {
            at: io,
            error: storage_timeout,
        });
        let value = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = crate::time::before_deadline(cutoff.at, work(cutoff)) => {
                result.ok_or_else(cutoff.error)??
            }
        };
        // A backend error or definitive rejection is not a timeout, but a
        // success in the poll that crossed the cutoff cannot authorize work.
        cutoff.check(cancel)?;
        Ok(value)
    }

    async fn lookup<T>(
        &self,
        bot: BotId,
        cancel: &CancellationToken,
        lookup: Lookup<'_>,
        select: impl FnOnce(Option<Entry<'static>>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.timed(cancel, None, async |cutoff| {
            let check = || cutoff.check(cancel);
            let record = self.repository.backend().load_state(&scope(bot)).await?;
            check()?;
            let entry = find_entry(
                record.and_then(|record| record.state.inline_catalog),
                &self.config,
                bot,
                lookup,
                check,
            )?;
            check()?;
            select(entry)
        })
        .await
    }

    async fn upsert(
        &self,
        bot: BotId,
        additions: BTreeMap<&str, Entry<'_>>,
        cutoff: Cutoff,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let partition = scope(bot);
        let check = || cutoff.check(cancel);
        check()?;
        let propose = |state: &mut State| -> Result<bool, Error> {
            check()?;
            let now = expiry_now(&self.clock);
            let Decoded {
                mut entries,
                pruned: mut changed,
                has_live_callbacks,
            } = prepare_upsert(state.inline_catalog.take(), &self.config, bot, now, check)?;
            let mut inherited = if has_live_callbacks {
                inherited_callbacks(&entries, &additions, check)?
            } else {
                BTreeMap::new()
            };
            for (&id, offered) in &additions {
                check()?;
                if let Some(callback) = &offered.callback {
                    // Metadata is independent of audience. Link even aliases
                    // already registered under the immutable result's wire ID.
                    let mut json = None;
                    for (key, entry) in &mut entries {
                        check()?;
                        let same_result =
                            key == id || offered.matches_offered_alias(entry, &mut json)?;
                        if let Some(existing) = &entry.callback
                            && (same_result || existing.id == callback.id)
                            && (!same_result || existing != callback)
                        {
                            return Err(StoreError::Conflict.into());
                        }
                        if same_result && entry.callback.is_none() {
                            entry.callback = Some(callback.clone());
                            entry.expires_at = entry.expires_at.max(u64::from(callback.expires_at));
                            changed = true;
                        }
                    }
                }
                let direct = offered.callback.as_ref();
                let inherited = inherited.remove(id);
                let callback = direct.or(inherited.as_ref());
                let expires_at = callback.map_or(offered.expires_at, |callback| {
                    offered.expires_at.max(u64::from(callback.expires_at))
                });
                if let Some(prior) = entries.get_mut(id) {
                    changed |= expires_at > prior.expires_at;
                    prior.expires_at = prior.expires_at.max(expires_at);
                    // Direct signed metadata was handled by the alias scan.
                    if let Some(inherited) = inherited {
                        prior.callback = Some(inherited);
                        changed = true;
                    }
                    continue;
                }
                entries.insert(
                    id.to_owned(),
                    Entry {
                        expires_at,
                        callback: direct.cloned().or(inherited),
                        bot: offered.bot,
                        owner: offered.owner,
                        protocol: offered.protocol,
                        result: Cow::Owned(offered.result.as_ref().clone()),
                    },
                );
                changed = true;
            }
            check()?;
            if entries.len() > self.config.max_entries {
                return Err(StoreError::Capacity.into());
            }
            if !changed {
                return Ok(false);
            }
            check_catalog_size(&entries, self.config.max_bytes, check)?;
            state.inline_catalog = Some(Box::new(entries));
            check()?;
            Ok(true)
        };
        self.repository
            .decide_state(&partition, |state| match propose(state) {
                Ok(false) => Ok(RecordChange::ReadOnly(Ok(()))),
                Ok(true) => Ok(RecordChange::Write(Ok(()))),
                Err(Error::Store(error)) => Err(error),
                Err(error) => Ok(RecordChange::ReadOnly(Err(error))),
            })
            .await?
    }
    /// Persist a signed offer before answering/preparing it. For direct transport
    /// calls use the returned wire result. For Catalog::answer/prepare use the
    /// signed offer's original logical result; their upsert retains this metadata.
    /// Matching, still-retained audience aliases also acquire the signed routing.
    #[cfg(feature = "security")]
    pub async fn register_offer(
        &self,
        codec: &crate::security::CallbackCodec,
        offer: &callbacks::Offer,
        expires_at: u64,
        cancel: &CancellationToken,
    ) -> Result<ResultItem, Error> {
        self.timed(
            cancel,
            self.expiry_cutoff(u64::from(offer.expires_at), || {
                crate::security::VerificationError::Expired.into()
            }),
            async |cutoff| {
                let size = offer.verify_registration(codec, || expiry_now(&self.clock))?;
                check_catalog_wire_size(
                    size,
                    [offer.result.id.as_str()],
                    "inline result with its catalog ID exceeds 1 MiB",
                )?;
                if expires_at < u64::from(offer.expires_at) {
                    return Err(
                        invalid("inline catalog retention must cover callback expiry").into(),
                    );
                }
                cutoff.check(cancel)?;
                let entry = Entry {
                    bot: offer.bot,
                    owner: offer.owner,
                    protocol: offer.protocol,
                    result: Cow::Borrowed(&offer.result),
                    expires_at,
                    callback: Some(offer.metadata().into_owned()),
                };
                let id = entry.identity()?;
                self.upsert(
                    offer.bot,
                    BTreeMap::from([(id.as_str(), entry)]),
                    cutoff,
                    cancel,
                )
                .await?;
                cutoff.check(cancel)?;
                offer.result.validate_dates_at(crate::text::unix_now())?;
                let mut result = offer.result.clone();
                result.id = id;
                Ok(result)
            },
        )
        .await
    }

    /// Authenticate an offered action and resolve its application owner/viewport.
    /// Do this before inbox admission so ordering and middleware use the resolved
    /// scope. The callback identifies a real source, not its current content.
    #[cfg(feature = "security")]
    pub async fn resolve_callback(
        &self,
        codec: &crate::security::CallbackCodec,
        envelope: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<Option<callbacks::Callback>, Error> {
        use crate::{
            callback_query::{DataCallback, data_callback},
            security::{OfferToken, VerificationError},
        };
        let DataCallback { message, data, .. } =
            data_callback(envelope).map_err(|_| invalid("invalid inline data callback context"))?;
        let Some(RemoteMessage::Inline(remote)) = message else {
            return Err(invalid("inline recovery requires an inline data callback source").into());
        };
        let actor = envelope
            .actor
            .filter(|actor| actor.0 > 0)
            .ok_or_else(|| invalid("inline callback lacks its actor"))?;
        let protocol = inline_source(envelope, remote)?;
        let token = OfferToken::decode(data)?;
        let lookup = Lookup::Callback(OperationId(token.id_hint()));
        self.lookup(envelope.scope.bot, cancel, lookup, |entry| {
            let now = || expiry_now(&self.clock);
            let Some(entry) = entry.filter(|entry| entry.expires_at > now()) else {
                return Ok(None);
            };
            if entry.protocol != protocol {
                return Err(VerificationError::Authentication.into());
            }
            let metadata = entry.callback.expect("selected callback entry");
            let mut offer = callbacks::Offer {
                id: metadata.id,
                bot: entry.bot,
                owner: metadata.owner,
                protocol: entry.protocol,
                viewport: metadata.viewport,
                result: entry.result.into_owned(),
                bindings: metadata.bindings,
                expires_at: metadata.expires_at,
            };
            let action = offer.verify(codec, &token, actor, now)?;
            let mut resolved = envelope.clone();
            resolved.scope.owner = offer.owner;
            resolved.scope.viewport = offer.viewport.clone();
            resolved
                .validate_scope()
                .map_err(|_| invalid("resolved inline callback context is invalid"))?;
            Ok(Some(callbacks::Callback {
                envelope: resolved,
                offer,
                action,
                clock: self.clock.clone(),
            }))
        })
        .await
    }
    /// Unknown, expired or feedback-without-message-ID results cannot initialize
    /// a screen. Only a possible catalog ID requires a store read; an outage
    /// during that lookup remains an error.
    pub async fn chosen(
        &self,
        envelope: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<Option<Selection>, Error> {
        envelope
            .validate_scope()
            .map_err(|e| invalid(&e.to_string()))?;
        if envelope.actor.is_none_or(|actor| actor.0 <= 0) {
            return Err(invalid("chosen feedback lacks its actor").into());
        }
        let Event::ChosenInline {
            result_id, message, ..
        } = &envelope.event
        else {
            return Err(invalid("event is not chosen inline feedback").into());
        };
        let id = match message {
            Some(RemoteMessage::Inline(id)) => id,
            None => return Ok(None),
            Some(_) => return Err(invalid("chosen feedback requires an inline message").into()),
        };
        let protocol = inline_source(envelope, id)?;
        bounded(result_id, 1, MAX_RESULT_ID_BYTES)?;
        if result_id.len() != MAX_RESULT_ID_BYTES
            || !result_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Ok(None);
        }
        self.lookup(
            envelope.scope.bot,
            cancel,
            Lookup::Chosen(result_id),
            |entry| {
                let Some(entry) = entry else {
                    return Ok(None);
                };
                if entry.expires_at <= expiry_now(&self.clock) {
                    return Ok(None);
                }
                if entry.protocol != protocol
                    || entry
                        .owner
                        .is_some_and(|owner| Some(owner) != envelope.actor)
                {
                    return Err(TransportError::Forbidden(
                        "chosen inline result belongs to another bot, protocol or actor".into(),
                    )
                    .into());
                }
                let mut selection_scope = envelope.scope.clone();
                if let Some(callback) = entry.callback {
                    selection_scope.owner = callback.owner;
                    selection_scope.viewport = callback.viewport;
                    selection_scope.validate().map_err(|_| {
                        StoreError::Corrupt("invalid inline catalog callback scope".into())
                    })?;
                }
                Ok(Some(Selection {
                    scope: selection_scope,
                    result: entry.result.into_owned(),
                }))
            },
        )
        .await
    }
}
pub struct Selection {
    pub scope: Scope,
    pub result: ResultItem,
}
impl Selection {
    /// Uses the existing engine's non-overwriting adoption path. Repeated feedback
    /// cannot overwrite a screen that has already advanced to a newer state.
    pub async fn initialize(
        &self,
        engine: &Engine,
        screen_id: impl Into<String>,
        cancel: &CancellationToken,
    ) -> Result<State, Error> {
        Ok(engine
            .initialize_inline(
                &self.scope,
                Screen::new(screen_id, [self.result.message.clone()]),
                cancel,
            )
            .await?)
    }
}
