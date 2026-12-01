//! Bounded refresh of native file references after a definite Telegram rejection.
//!
//! The default resolver refetches a normal source message. Applications may supply
//! a resolver for other origins. Refresh changes wire credentials only, never the
//! journaled content, destination, or random ID. This is separate from upload reuse.
use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{StreamExt, stream::FuturesUnordered};
use grammers_client::{Client, tl};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use super::{GrammersTransport, PeerResolver, io, validation::peer_id};
use crate::{model::*, transport::TransportError};

type Result<T> = std::result::Result<T, TransportError>;

// AsyncFnMut cannot express that its lending future is Send on stable Rust.
pub(super) trait Invoke<R: tl::RemoteCall, T = <R as tl::RemoteCall>::Return> {
    fn invoke<'a>(&'a mut self, request: &'a R) -> impl Future<Output = Result<T>> + Send;
}

pub(super) struct Scoped<'a>(pub &'a GrammersTransport, pub &'a Scope);

impl<R: tl::RemoteCall + Send + Sync + 'static> Invoke<R> for Scoped<'_> {
    async fn invoke<'a>(&'a mut self, request: &'a R) -> Result<R::Return> {
        self.0
            .invoke_as(self.1, super::business::Need::Reply, request)
            .await
    }
}

pub(super) struct ScopedWire<'a, const LIMIT: usize>(pub &'a GrammersTransport, pub &'a Scope);

impl<R: tl::RemoteCall + Send + Sync + 'static, const LIMIT: usize> Invoke<R, Option<bytes::Bytes>>
    for ScopedWire<'_, LIMIT>
{
    async fn invoke<'a>(&'a mut self, request: &'a R) -> Result<Option<bytes::Bytes>> {
        self.0.invoke_as_wire::<LIMIT, _>(self.1, request).await
    }
}

pub(super) struct Conversion<'a>(pub &'a GrammersTransport);

impl Invoke<tl::functions::messages::UploadMedia> for Conversion<'_> {
    async fn invoke<'a>(
        &'a mut self,
        request: &'a tl::functions::messages::UploadMedia,
    ) -> Result<tl::enums::MessageMedia> {
        self.0
            .invoke_render_reply::<_, io::CanonicalReply<_, { super::render_rpc::MAX_WIRE_BYTES }>>(
                None, request,
            )
            .await?
            .into_read()
            .map_err(|_| io::unusable_read())
    }
}

pub(super) struct Inline<'a>(pub &'a GrammersTransport, pub i32);

impl Invoke<tl::functions::messages::EditInlineBotMessage> for Inline<'_> {
    async fn invoke<'a>(
        &'a mut self,
        request: &'a tl::functions::messages::EditInlineBotMessage,
    ) -> Result<bool> {
        self.0.admit(request, None, None).await?;
        self.0.invoke_render_rpc(Some(self.1), request).await
    }
}

pub(super) struct Draft<'a>(pub &'a GrammersTransport);

impl Invoke<tl::functions::messages::SetTyping> for Draft<'_> {
    async fn invoke<'a>(
        &'a mut self,
        request: &'a tl::functions::messages::SetTyping,
    ) -> Result<bool> {
        self.0.invoke_render_rpc(None, request).await
    }
}

pub(super) struct Sticker<'a>(pub &'a Client, pub &'a tokio_util::sync::CancellationToken);

impl<R: tl::RemoteCall + Sync> Invoke<R, bytes::Bytes> for Sticker<'_> {
    async fn invoke<'a>(&'a mut self, request: &'a R) -> Result<bytes::Bytes> {
        super::sticker::mutate_wire(self.0, request, self.1).await
    }
}

mod rejection;
pub(super) use rejection::restore_name;
use rejection::{PollSlot, Selection};

const SOURCE_UNAVAILABLE: &str = "media source is unavailable";
const SOURCE_NO_MEDIA: &str = "source no longer contains the original media";
const BAD_SOURCE_CREDENTIALS: &str = "invalid or oversized native media reference";
const NO_RENEWAL: &str = "source did not provide renewed file credentials";
const NO_ORIGIN: &str =
    "expired reference has no source message; configure a reference resolver for other origins";

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}

/// Resolves the same bot, file ID and media kind with a current file reference.
/// Read failures must not be interpreted as the destination message disappearing.
/// Return `NotFound` only when the origin itself is confirmed missing, not
/// when its peer could not be resolved. A confirmed absence can authorize
/// replacing cached upload credentials with a new upload.
#[async_trait]
pub trait Refresher: Send + Sync + 'static {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference>;
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Best-effort weighted cache capacity, independent of active refresh work.
    pub cache_bytes: u64,
    /// May tighten, but not exceed, [`MediaReference::MAX_REFERENCE_BYTES`].
    pub max_reference_bytes: usize,
    pub max_sources: usize,
    pub concurrency: usize,
    /// Nonzero idle expiry, at most 1,000 fixed 365-day years and representable
    /// as an offset from the current platform's `Instant`.
    pub time_to_idle: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            cache_bytes: 8 * 1024 * 1024,
            max_reference_bytes: MediaReference::MAX_REFERENCE_BYTES,
            max_sources: 64,
            concurrency: 8,
            time_to_idle: Duration::from_secs(3600),
        }
    }
}

/// Structural input checks also run before media preparation. Empty tokens may
/// represent stale credentials; expiry recovery requires usable, changed credentials.
pub(super) fn validate_reference(bot: BotId, reference: &MediaReference) -> Result<()> {
    if bot.0 <= 0
        || reference.bot != bot
        || reference.id == 0
        || reference.dc_id <= 0
        || reference.file_reference.len() > MediaReference::MAX_REFERENCE_BYTES
        || reference.photo_size.as_ref().is_some_and(|s| s.len() > 32)
        || reference
            .origin
            .is_some_and(|(peer, id)| peer.bare_id() <= 0 || id.0 <= 0)
    {
        return Err(invalid("invalid or foreign-bot native media reference"));
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    bot: BotId,
    kind: u8,
    id: i64,
    access_hash: i64,
    token: TokenDigest,
    dc_id: i32,
    origin: Option<(Peer, MessageId)>,
    wire_only: bool,
}

impl Key {
    fn new(reference: &MediaReference, token: TokenDigest) -> Self {
        Self {
            bot: reference.bot,
            kind: reference.kind as u8,
            id: reference.id,
            access_hash: reference.access_hash,
            token,
            dc_id: reference.dc_id,
            origin: reference.origin,
            wire_only: false,
        }
    }

    fn wire_only(&self) -> Self {
        Self {
            wire_only: true,
            ..self.clone()
        }
    }
}

struct SourceGroup<'a> {
    sources: &'a [&'a MediaReference],
    token: Option<TokenDigest>,
    warmed: Option<Warmed>,
}

impl<'a> SourceGroup<'a> {
    fn new(sources: &'a [&'a MediaReference]) -> Self {
        Self {
            sources,
            token: None,
            warmed: None,
        }
    }

    fn warm_key(&self, warmed: &Warmed) -> Key {
        Key::new(
            self.sources[warmed.source],
            self.token.expect("warmed group"),
        )
    }
}

struct Warmed {
    source: usize,
    fresh: Arc<MediaReference>,
}

/// Cache entries that supplied the credentials written for a replay.
pub(super) struct Renewal {
    key: Key,
    alias: Option<Key>,
    fresh: Arc<MediaReference>,
}

/// A warmed cache entry that may be replaced only if it is still the same entry.
pub(super) struct Alias {
    key: Key,
    original: bytes::Bytes,
    rejected: Arc<MediaReference>,
}

/// Shared cache and refresh admission. Equal rejected references share one fetch.
#[derive(Clone)]
pub struct Cache {
    config: Config,
    entries: moka::future::Cache<Key, Arc<MediaReference>>,
    slots: Arc<Semaphore>,
}
impl Default for Cache {
    fn default() -> Self {
        Self::new(Config::default()).expect("valid reference cache defaults")
    }
}
impl Cache {
    /// Returns [`TransportError::Invalid`] when any cache limit is unsupported.
    pub fn new(config: Config) -> Result<Self> {
        // Moka's builder panics above 1,000 fixed 365-day years.
        const MAX_TIME_TO_IDLE: Duration = Duration::from_secs(1_000 * 365 * 24 * 3600);
        if config.time_to_idle > MAX_TIME_TO_IDLE {
            return Err(invalid(
                "native reference cache time_to_idle exceeds 1000 fixed 365-day years",
            ));
        }
        if !(1..=MediaReference::MAX_REFERENCE_BYTES).contains(&config.max_reference_bytes)
            || config.max_sources == 0
            || config.max_sources > 1024
            || config.concurrency == 0
            || config.concurrency > Semaphore::MAX_PERMITS
            || config.time_to_idle.is_zero()
            || std::time::Instant::now()
                .checked_add(config.time_to_idle)
                .is_none()
        {
            return Err(invalid("invalid native reference cache limits"));
        }
        Ok(Self {
            entries: moka::future::Cache::builder()
                .max_capacity(config.cache_bytes)
                .weigher(|_: &Key, value: &Arc<MediaReference>| {
                    (512 + value.file_reference.len()) as u32
                })
                .time_to_idle(config.time_to_idle)
                .build(),
            slots: Arc::new(Semaphore::new(config.concurrency)),
            config,
        })
    }
    fn check_reference(&self, bot: BotId, reference: &MediaReference) -> Result<()> {
        validate_reference(bot, reference)?;
        if reference.file_reference.len() > self.config.max_reference_bytes {
            return Err(invalid(BAD_SOURCE_CREDENTIALS));
        }
        Ok(())
    }
    /// Validate every known input, including repeated slots, before uploads or
    /// destructive planning work. Use this cache's configured resource limits.
    pub(super) fn validate_media<'a>(
        &self,
        bot: BotId,
        media: impl Iterator<Item = &'a Media>,
    ) -> Result<()> {
        for (index, reference) in media_references(media).enumerate() {
            if index >= self.config.max_sources {
                return Err(invalid("too many native media references"));
            }
            self.check_reference(bot, reference)?;
        }
        Ok(())
    }
    fn checked(&self, old: &MediaReference, fresh: MediaReference) -> Result<MediaReference> {
        self.check_reference(old.bot, &fresh)?;
        if (fresh.kind, fresh.id) != (old.kind, old.id) {
            // A mismatched resolver result is not proof that the origin lost
            // its media. Do not let it authorize a replacement upload.
            return Err(invalid(
                "native reference resolver returned a different media identity",
            ));
        }
        if fresh.file_reference.is_empty() || fresh.same_file_credentials(old) {
            return Err(invalid(NO_RENEWAL));
        }
        Ok(fresh)
    }
    pub async fn clear(&self) {
        self.entries.invalidate_all();
        self.entries.run_pending_tasks().await;
    }
    /// Reuse a previously verified renewal without IO. The caller's selector
    /// and original source address are preserved.
    pub async fn cached(&self, old: &MediaReference) -> Result<Option<MediaReference>> {
        Ok(self
            .cached_entry(old)
            .await?
            .map(|(_, fresh)| current_reference(old, &fresh)))
    }

    async fn cached_entry(
        &self,
        old: &MediaReference,
    ) -> Result<Option<(Key, Arc<MediaReference>)>> {
        self.check_reference(old.bot, old)?;
        if self.config.cache_bytes == 0 {
            return Ok(None);
        }
        let key = Key::new(old, token_digest(&old.file_reference));
        Ok(self.entries.get(&key).await.map(|fresh| (key, fresh)))
    }

    pub(super) async fn cached_with_alias(
        &self,
        old: &MediaReference,
    ) -> Result<Option<(MediaReference, Alias)>> {
        Ok(self.cached_entry(old).await?.map(|(key, fresh)| {
            (
                current_reference(old, &fresh),
                Alias {
                    key,
                    original: old.file_reference.clone(),
                    rejected: fresh,
                },
            )
        }))
    }
    /// Refresh an explicitly rejected reference, with bounded shared IO.
    pub async fn refresh(
        &self,
        old: &MediaReference,
        source: &dyn Refresher,
    ) -> Result<MediaReference> {
        self.refresh_with_alias(old, source, None)
            .await
            .map(|(reference, _)| reference)
    }

    pub(super) async fn refresh_with_alias(
        &self,
        current: &MediaReference,
        source: &dyn Refresher,
        alias: Option<&Alias>,
    ) -> Result<(MediaReference, Renewal)> {
        self.check_reference(current.bot, current)?;
        let key = Key::new(current, token_digest(&current.file_reference));
        let (fresh, _) = self.refresh_keyed(&key, current, source).await?;
        if let Some(alias) = alias {
            self.advance_alias(
                alias.key.clone(),
                &alias.original,
                &alias.rejected,
                fresh.clone(),
            )
            .await;
        }
        self.entries.run_pending_tasks().await;
        Ok((
            current_reference(current, &fresh),
            Renewal {
                key,
                alias: alias.map(|alias| alias.key.clone()),
                fresh,
            },
        ))
    }

    async fn refresh_keyed(
        &self,
        key: &Key,
        old: &MediaReference,
        source: &dyn Refresher,
    ) -> Result<(Arc<MediaReference>, bool)> {
        let mut fetched = false;
        let reference = self
            .entries
            .try_get_with_by_ref(key, async {
                let _slot = self
                    .slots
                    .acquire()
                    .await
                    .map_err(|_| invalid("reference cache closed"))?;
                fetched = true;
                let fresh = source.refresh(old).await.map_err(source_error)?;
                let fresh = self.checked(old, fresh)?;
                if key.wire_only && Wire::of(&fresh) == Wire::of(old) {
                    return Err(invalid(NO_RENEWAL));
                }
                Ok(Arc::new(fresh))
            })
            .await
            .map_err(|error: Arc<TransportError>| (*error).clone())?;
        Ok((reference, fetched))
    }

    async fn refresh_for_resend(
        &self,
        key: Key,
        old: &MediaReference,
        source: &dyn Refresher,
    ) -> Result<Renewal> {
        let wire = Wire::of(old);
        let (mut fresh, fetched) = self.refresh_keyed(&key, old, source).await?;
        if Wire::of(&fresh) == wire {
            if fetched {
                // The origin was already checked for this rejection.
                return Err(invalid(NO_RENEWAL));
            }
            // A cached or coalesced download may supply only a DC change.
            // Keep that download hint until a second lookup yields new wire
            // credentials. Checking the initializer outcome avoids a race
            // between a miss probe and joining an in-flight download refresh.
            let current = current_reference(old, &fresh);
            let (newer, _) = self
                .refresh_keyed(&key.wire_only(), &current, source)
                .await?;
            self.replace_if_current(key.clone(), &fresh, Some(newer.clone()))
                .await;
            fresh = newer;
        }
        Ok(Renewal {
            key,
            alias: None,
            fresh,
        })
    }

    async fn advance_alias(
        &self,
        key: Key,
        original: &bytes::Bytes,
        rejected: &Arc<MediaReference>,
        fresh: Arc<MediaReference>,
    ) {
        // A token may recur with a different hash or DC. Remove only a
        // mapping that would send the caller back to its exact credentials.
        let unchanged = fresh.access_hash == key.access_hash
            && fresh.dc_id == key.dc_id
            && fresh.file_reference == *original;
        let next = (!unchanged).then_some(fresh);
        self.replace_if_current(key, rejected, next).await;
    }

    async fn replace_if_current(
        &self,
        key: Key,
        previous: &Arc<MediaReference>,
        next: Option<Arc<MediaReference>>,
    ) {
        use moka::ops::compute::Op;
        self.entries
            .entry(key)
            .and_compute_with(|entry| {
                let op = if entry.is_some_and(|entry| Arc::ptr_eq(entry.value(), previous)) {
                    next.map_or(Op::Remove, Op::Put)
                } else {
                    Op::Nop
                };
                std::future::ready(op)
            })
            .await;
    }

    pub(super) async fn forget_rejected(&self, renewal: Renewal) {
        // Remove only the entries that supplied the rejected result; a late
        // reply must not discard a replacement installed by another caller.
        self.retire_key(renewal.key, &renewal.fresh).await;
        if let Some(alias) = renewal.alias {
            self.retire_key(alias, &renewal.fresh).await;
        }
    }

    async fn retire_key(&self, key: Key, rejected: &Arc<MediaReference>) {
        let alternate = key.wire_only();
        if self
            .entries
            .get(&alternate)
            .await
            .is_some_and(|cached| Arc::ptr_eq(&cached, rejected))
        {
            self.replace_if_current(alternate, rejected, None).await;
        }
        self.replace_if_current(key, rejected, None).await;
    }

    async fn refresh_group(
        &self,
        group: &SourceGroup<'_>,
        source: &dyn Refresher,
    ) -> Result<(Renewal, Option<TransportError>)> {
        let mut failure = None;
        let preferred = group.warmed.as_ref().map(|warmed| warmed.source);
        let token = group
            .warmed
            .as_ref()
            .map(|warmed| token_digest(&warmed.fresh.file_reference))
            .or(group.token)
            .unwrap_or_else(|| token_digest(&group.sources[0].file_reference));
        // Try the cache entry that supplied the rejected credentials before
        // alternate origins, which may fail or flood-wait unnecessarily.
        let origins = preferred
            .into_iter()
            .chain((0..group.sources.len()).filter(|&index| Some(index) != preferred));
        for index in origins {
            let old = group.sources[index];
            let current = group
                .warmed
                .as_ref()
                .map(|warmed| current_reference(old, &warmed.fresh));
            let current = current.as_ref().unwrap_or(old);
            let key = Key::new(current, token);
            match self.refresh_for_resend(key, current, source).await {
                Ok(mut renewal) => {
                    if let Some(warmed) = &group.warmed {
                        let key = group.warm_key(warmed);
                        self.advance_alias(
                            key.clone(),
                            &old.file_reference,
                            &warmed.fresh,
                            renewal.fresh.clone(),
                        )
                        .await;
                        renewal.alias = Some(key);
                    }
                    return Ok((renewal, failure.filter(|error| !is_reuse_rejection(error))));
                }
                Err(error @ TransportError::FloodWait(_)) => return Err(error),
                Err(error) => record_refresh_failure(&mut failure, error),
            }
        }
        Err(failure.expect("each group has at least one source"))
    }

    pub(super) async fn execute<R, T>(
        &self,
        bot: BotId,
        mut sources: Vec<&MediaReference>,
        mut request: R,
        source: &dyn Refresher,
        mut invoke: impl Invoke<R, T> + Send,
    ) -> Result<T>
    where
        R: Request + tl::RemoteCall + Send + Sync,
    {
        let limit = self.config.max_sources;
        if sources.len() > limit {
            return Err(invalid("too many native media references"));
        }
        if sources.is_empty() {
            return invoke.invoke(&request).await;
        }
        // Match the actual credentials, not just the file identity. Sorting
        // groups equal wire bytes without hashing every source and TL slot.
        // Within a group, retain each distinct cache/source identity once.
        for old in &sources {
            self.check_reference(bot, old)?;
        }
        let mut single;
        let mut multiple;
        let groups: &mut [SourceGroup<'_>] = if sources.len() == 1 {
            single = [SourceGroup::new(&sources)];
            &mut single
        } else {
            sources.sort_unstable_by_key(|&old| source_order(old));
            sources.dedup_by_key(|old| source_order(old));
            multiple = sources
                .chunk_by(|left, right| Wire::of(left) == Wire::of(right))
                .map(SourceGroup::new)
                .collect::<Vec<_>>();
            &mut multiple
        };
        // Preparation can create usable TL references with no refetch source
        // (for example, after converting a fresh album upload). Do not charge
        // these against the reference lookup budget or keep an index for them.
        let mut slot_sources = Vec::new();
        let mut ordinal = 0;
        let cache_enabled = self.config.cache_bytes != 0;
        request.visit(&mut |photo, id, hash, reference| {
            let field = ordinal;
            ordinal += 1;
            if slot_sources.len() > limit {
                return;
            }
            let wire = Wire::new(photo, id, *hash, reference);
            if let Ok(index) =
                groups.binary_search_by(|group| Wire::of(group.sources[0]).cmp(&wire))
            {
                if cache_enabled {
                    groups[index]
                        .token
                        .get_or_insert_with(|| token_digest(reference));
                }
                slot_sources.push(LinkedSlot {
                    field,
                    index,
                    selected: false,
                });
            }
        });
        if slot_sources.len() > limit {
            return Err(invalid("too many native media references"));
        }
        if slot_sources.is_empty() {
            return invoke.invoke(&request).await;
        }
        let mut any_warmed = false;
        for group in &mut *groups {
            let Some(token) = group.token else {
                continue;
            };
            for (index, old) in group.sources.iter().enumerate() {
                let key = Key::new(old, token);
                if let Some(fresh) = self.entries.get(&key).await
                    && Wire::of(&fresh) != Wire::of(old)
                {
                    any_warmed = true;
                    group.warmed = Some(Warmed {
                        source: index,
                        fresh,
                    });
                    break;
                }
            }
        }
        if any_warmed {
            visit_linked(&mut request, &mut slot_sources, |slot, hash, reference| {
                if let Some(warmed) = &groups[slot.index].warmed {
                    write_credentials(hash, reference, &warmed.fresh);
                }
            });
        }
        let (rejection, selection) = match invoke.invoke(&request).await {
            Ok(result) => return Ok(result),
            Err(error) => {
                let Some(selection) = rejection::selection(&error) else {
                    return Err(error);
                };
                (error, selection)
            }
        };
        // An item's position is not a flattened field index: it may contain
        // more than one reference, and several positions may share a group.
        let mut needed = vec![GroupSelection::default(); groups.len()];
        visit_selection(
            &mut request,
            &mut slot_sources,
            selection,
            |slot, selected| {
                slot.selected = selected;
                needed[slot.index].renewal |= selected;
            },
        );
        if !needed.iter().any(|selection| selection.renewal) {
            return Err(rejection);
        }
        // The cache still shares its real IO limit and per-key fetches across calls.
        let mut inputs = groups.iter().enumerate();
        let mut pending = FuturesUnordered::new();
        let mut renewals: Vec<Option<Renewal>> = (0..groups.len()).map(|_| None).collect();
        let mut renewed = false;
        let mut failure = None;
        loop {
            while pending.len() < self.config.concurrency {
                let Some((index, group)) = inputs.next() else {
                    break;
                };
                if !needed[index].renewal {
                    continue;
                }
                pending.push(async move {
                    self.refresh_group(group, source)
                        .await
                        .map(|(renewal, failure)| (index, renewal, failure))
                });
            }
            match pending.next().await {
                None => break,
                Some(Ok((index, renewal, inconclusive))) => {
                    if let Some(error) = inconclusive {
                        record_refresh_failure(&mut failure, error);
                    }
                    renewals[index] = Some(renewal);
                    renewed = true;
                }
                Some(Err(error @ TransportError::FloodWait(_))) => return Err(error),
                Some(Err(error)) => record_refresh_failure(&mut failure, error),
            }
        }
        drop(pending);
        self.entries.run_pending_tasks().await;
        if !renewed {
            return Err(failure.unwrap_or(rejection));
        }
        visit_linked(&mut request, &mut slot_sources, |slot, hash, reference| {
            if slot.selected
                && let Some(renewal) = &renewals[slot.index]
            {
                write_credentials(hash, reference, &renewal.fresh);
            }
        });
        // Exactly one replay follows a definite rejection. All non-reference
        // fields, including uploaded handles and random_id, remain unchanged.
        let error = match invoke.invoke(&request).await {
            Ok(result) => return Ok(result),
            Err(error) => error,
        };
        if let Some(selection) = rejection::selection(&error) {
            needed.fill(GroupSelection::default());
            visit_selection(
                &mut request,
                &mut slot_sources,
                selection,
                |slot, rejected| {
                    if rejected {
                        let group = &mut needed[slot.index];
                        if slot.selected && renewals[slot.index].is_some() {
                            group.renewal = true;
                        } else {
                            group.warmed = true;
                        }
                    }
                },
            );
            for ((group, renewal), rejected) in groups.iter().zip(renewals).zip(needed) {
                if rejected.renewal
                    && let Some(renewal) = renewal
                {
                    self.forget_rejected(renewal).await;
                }
                if rejected.warmed
                    && let Some(warmed) = &group.warmed
                {
                    // This slot kept the initial credentials on the replay.
                    // Do not remove the alias if another slot advanced it.
                    self.retire_key(group.warm_key(warmed), &warmed.fresh).await;
                }
            }
            Err(failure.unwrap_or(error))
        } else {
            Err(error)
        }
    }
}

#[derive(Clone, Copy, Default)]
struct GroupSelection {
    renewal: bool,
    warmed: bool,
}

struct LinkedSlot {
    field: usize,
    index: usize,
    selected: bool,
}

fn visit_linked(
    request: &mut impl Request,
    slots: &mut [LinkedSlot],
    mut visit: impl FnMut(&mut LinkedSlot, &mut i64, &mut Vec<u8>),
) {
    let mut slots = slots.iter_mut().peekable();
    let mut field = 0;
    request.visit(&mut |_, _, hash, reference| {
        if slots.peek().is_some_and(|slot| slot.field == field) {
            visit(slots.next().expect("peeked slot"), hash, reference);
        }
        field += 1;
    });
}

fn visit_selection(
    request: &mut impl Request,
    slots: &mut [LinkedSlot],
    selection: Selection,
    mut visit: impl FnMut(&mut LinkedSlot, bool),
) {
    if selection == Selection::All {
        for slot in slots {
            visit(slot, true);
        }
        return;
    }
    let mut fields = BTreeSet::new();
    let mut record = |_, _, _: &mut i64, reference: &mut Vec<u8>| {
        fields.insert(std::ptr::from_mut(reference).addr());
    };
    request.visit_selected(selection, &mut record);
    // Compare addresses only within this traversal, not across an await.
    visit_linked(request, slots, |slot, _, reference| {
        visit(slot, fields.contains(&std::ptr::from_mut(reference).addr()));
    });
}

fn current_reference(old: &MediaReference, fresh: &MediaReference) -> MediaReference {
    MediaReference {
        bot: old.bot,
        kind: old.kind,
        id: old.id,
        access_hash: fresh.access_hash,
        file_reference: fresh.file_reference.clone(),
        dc_id: fresh.dc_id,
        photo_size: old.photo_size.clone(),
        origin: old.origin,
    }
}

fn record_refresh_failure(failure: &mut Option<TransportError>, error: TransportError) {
    // Re-upload requires proof of rejection; never let a definite failure
    // from another origin or slot displace an inconclusive read.
    if failure.as_ref().is_none_or(is_reuse_rejection) {
        *failure = Some(error);
    }
}

fn source_error(error: TransportError) -> TransportError {
    match error {
        TransportError::NotFound => invalid(SOURCE_UNAVAILABLE),
        error
            if matches!(error, TransportError::Uncertain(_))
                || rejection::selection(&error).is_some() =>
        {
            TransportError::Retryable(
                "source refetch failed after a definite media rejection".into(),
            )
        }
        TransportError::NotModified => invalid("source refetch did not return media"),
        other => other,
    }
}

pub(super) fn is_reuse_rejection(error: &TransportError) -> bool {
    rejection::selection(error).is_some()
        || matches!(error, TransportError::Invalid(reason) if matches!(reason.as_str(),
            SOURCE_UNAVAILABLE | SOURCE_NO_MEDIA | NO_RENEWAL | NO_ORIGIN))
}

pub(super) fn media_sources<'a>(media: impl Iterator<Item = &'a Media>) -> Vec<&'a MediaReference> {
    media_references(media).collect()
}
fn media_references<'a>(
    media: impl Iterator<Item = &'a Media>,
) -> impl Iterator<Item = &'a MediaReference> {
    media.flat_map(|media| {
        media
            .sources()
            .filter_map(|source| match source {
                MediaSource::Reference(reference) => Some(reference),
                _ => None,
            })
            .chain(media.options.attached_stickers.iter())
    })
}
fn photo(kind: MediaKind) -> bool {
    matches!(kind, MediaKind::Photo | MediaKind::LivePhoto)
}

pub(crate) struct MessageSource {
    pub bot: BotId,
    pub client: Client,
    pub peers: Arc<dyn PeerResolver>,
}

#[async_trait]
impl Refresher for MessageSource {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference> {
        if old.bot != self.bot {
            return Err(invalid("reference belongs to another bot"));
        }
        let (peer, id) = old.origin.ok_or_else(|| invalid(NO_ORIGIN))?;
        if peer_id(peer).is_none() || id.0 <= 0 {
            return Err(invalid("invalid media source peer or message ID"));
        }
        let input = self
            .peers
            .resolve(peer)
            .await
            .map_err(|error| match error {
                TransportError::NotFound | TransportError::NotModified => {
                    TransportError::Retryable(
                        "native media source peer could not be resolved".into(),
                    )
                }
                other => other,
            })?;
        let Some(tl::enums::Message::Message(message)) =
            io::get_message(&self.client, peer, input, id).await?
        else {
            return Err(invalid(SOURCE_UNAVAILABLE));
        };
        find_in_parts(old, message.media.as_ref(), message.rich_message.as_ref())
    }
}

fn find_in_parts(
    old: &MediaReference,
    media: Option<&tl::enums::MessageMedia>,
    rich: Option<&tl::enums::RichMessage>,
) -> Result<MediaReference> {
    let failure = std::cell::Cell::new(SOURCE_NO_MEDIA);
    let dc_only = std::cell::Cell::new(None);
    let fresh = search_parts(old, media, rich, &failure, &dc_only)
        .or_else(|| dc_only.get())
        .ok_or_else(|| invalid(failure.get()))?;
    Ok(MediaReference {
        bot: old.bot,
        kind: old.kind,
        id: old.id,
        access_hash: fresh.access_hash,
        file_reference: bytes::Bytes::copy_from_slice(fresh.token),
        dc_id: fresh.dc_id,
        photo_size: old.photo_size.clone(),
        origin: old.origin,
    })
}

#[derive(Clone, Copy)]
struct ObservedCredentials<'a> {
    access_hash: i64,
    token: &'a [u8],
    dc_id: i32,
}

fn search_parts<'a>(
    old: &MediaReference,
    media: Option<&'a tl::enums::MessageMedia>,
    rich: Option<&'a tl::enums::RichMessage>,
    failure: &std::cell::Cell<&'static str>,
    dc_only: &std::cell::Cell<Option<ObservedCredentials<'a>>>,
) -> Option<ObservedCredentials<'a>> {
    use tl::enums::MessageMedia as M;
    let credentials = |access_hash, token: &'a [u8], dc_id| {
        if dc_id <= 0 || token.len() > MediaReference::MAX_REFERENCE_BYTES {
            failure.set(BAD_SOURCE_CREDENTIALS);
            return None;
        }
        let same_wire = access_hash == old.access_hash && token == old.file_reference.as_ref();
        if token.is_empty() || (same_wire && dc_id == old.dc_id) {
            if failure.get() != BAD_SOURCE_CREDENTIALS {
                failure.set(NO_RENEWAL);
            }
            return None;
        }
        let found = ObservedCredentials {
            access_hash,
            token,
            dc_id,
        };
        if same_wire {
            // Preserve the first usable DC for downloads, but keep looking
            // for a candidate that also changes the mutation's credentials.
            if dc_only.get().is_none() {
                dc_only.set(Some(found));
            }
            None
        } else {
            Some(found)
        }
    };

    let find_photo = |value: &'a tl::enums::Photo, live| {
        let kind = if live {
            MediaKind::LivePhoto
        } else {
            MediaKind::Photo
        };
        let tl::enums::Photo::Photo(photo) = value else {
            return None;
        };
        if old.kind != kind || photo.id != old.id {
            return None;
        }
        credentials(photo.access_hash, &photo.file_reference, photo.dc_id)
    };
    let find_document = |value: &'a tl::enums::Document, hint, allow_unhinted| {
        let tl::enums::Document::Document(document) = value else {
            return None;
        };
        if photo(old.kind) || document.id != old.id {
            return None;
        }
        let raw_kind = super::received_media::document_kind(document);
        let observed_kind = if raw_kind == MediaKind::Document {
            hint
        } else {
            raw_kind
        };
        // Main documents and Live Photo companions may also have legacy
        // attribute-only references; retain their kind when renewing them.
        if observed_kind != old.kind && !(allow_unhinted && raw_kind == old.kind) {
            return None;
        }
        credentials(
            document.access_hash,
            &document.file_reference,
            document.dc_id,
        )
    };

    let found = match media {
        Some(M::PaidMedia(paid)) => paid.extended_media.iter().find_map(|item| match item {
            tl::enums::MessageExtendedMedia::Media(item)
                if matches!(item.media, M::Photo(_) | M::Document(_)) =>
            {
                search_parts(old, Some(&item.media), None, failure, dc_only)
            }
            _ => None,
        }),
        Some(M::Poll(poll)) => {
            let tl::enums::Poll::Poll(definition) = &poll.poll;
            let tl::enums::PollResults::Results(results) = &poll.results;
            // Ignore malformed recursive polls in the source response.
            poll.attached_media
                .as_ref()
                .into_iter()
                .chain(results.solution_media.as_ref())
                .chain(definition.answers.iter().filter_map(|answer| match answer {
                    tl::enums::PollAnswer::Answer(answer) => answer.media.as_ref(),
                    _ => None,
                }))
                .filter(|part| !matches!(part, M::Poll(_)))
                .find_map(|part| search_parts(old, Some(part), None, failure, dc_only))
        }
        Some(M::Document(document)) => document
            .video_cover
            .as_ref()
            .and_then(|cover| find_photo(cover, false))
            .or_else(|| {
                document
                    .alt_documents
                    .iter()
                    .flatten()
                    .filter(|alternate| !super::received_media::auxiliary_video(alternate))
                    .find_map(|alternate| find_document(alternate, MediaKind::Video, false))
            })
            .or_else(|| {
                document.document.as_ref().and_then(|main| {
                    find_document(
                        main,
                        super::received_media::message_document_hint(document),
                        true,
                    )
                })
            }),
        Some(M::Photo(photo)) => photo
            .photo
            .as_ref()
            .and_then(|value| find_photo(value, photo.live_photo))
            .or_else(|| {
                photo
                    .video
                    .as_ref()
                    .and_then(|video| find_document(video, MediaKind::Video, true))
            }),
        _ => None,
    };
    found.or_else(|| {
        let Some(tl::enums::RichMessage::Message(rich)) = rich else {
            return None;
        };
        rich.photos
            .iter()
            .find_map(|photo| find_photo(photo, false))
            .or_else(|| {
                rich.documents
                    .iter()
                    .find_map(|document| find_document(document, MediaKind::Document, false))
            })
    })
}

type Visitor<'a> = dyn FnMut(bool, i64, &mut i64, &mut Vec<u8>) + 'a;
pub(crate) trait Request {
    fn visit(&mut self, visitor: &mut Visitor<'_>);
    fn visit_selected(&mut self, _selection: Selection, _visitor: &mut Visitor<'_>) {}
}
impl Request for tl::functions::messages::UploadMedia {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        visit_media(&mut self.media, visitor);
    }
    fn visit_selected(&mut self, selection: Selection, visitor: &mut Visitor<'_>) {
        if !matches!(self.media, tl::enums::InputMedia::PaidMedia(_))
            && selection == Selection::Item(0)
        {
            self.visit(visitor);
        } else {
            visit_media_selection(&mut self.media, selection, visitor);
        }
    }
}
type TokenDigest = [u8; 32];

fn token_digest(token: &[u8]) -> TokenDigest {
    Sha256::digest(token).into()
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Wire<'a> {
    photo: bool,
    id: i64,
    access_hash: i64,
    token: &'a [u8],
}

impl<'a> Wire<'a> {
    fn new(photo: bool, id: i64, access_hash: i64, token: &'a [u8]) -> Self {
        Self {
            photo,
            id,
            access_hash,
            token,
        }
    }

    fn of(reference: &'a MediaReference) -> Self {
        Self::new(
            photo(reference.kind),
            reference.id,
            reference.access_hash,
            &reference.file_reference,
        )
    }
}

fn source_order(reference: &MediaReference) -> (Wire<'_>, i64, u8, i32, Option<(Peer, MessageId)>) {
    (
        Wire::of(reference),
        reference.bot.0,
        reference.kind as u8,
        reference.dc_id,
        reference.origin,
    )
}
pub(super) fn write_credentials(hash: &mut i64, reference: &mut Vec<u8>, fresh: &MediaReference) {
    *hash = fresh.access_hash;
    if reference.as_slice() != fresh.file_reference.as_ref() {
        fresh.file_reference.as_ref().clone_into(reference);
    }
}
fn visit_photo(photo: &mut tl::enums::InputPhoto, visitor: &mut Visitor<'_>) {
    if let tl::enums::InputPhoto::Photo(photo) = photo {
        visitor(
            true,
            photo.id,
            &mut photo.access_hash,
            &mut photo.file_reference,
        );
    }
}
fn visit_document(document: &mut tl::enums::InputDocument, visitor: &mut Visitor<'_>) {
    if let tl::enums::InputDocument::Document(document) = document {
        visitor(
            false,
            document.id,
            &mut document.access_hash,
            &mut document.file_reference,
        );
    }
}
fn visit_media(media: &mut tl::enums::InputMedia, visitor: &mut Visitor<'_>) {
    use tl::enums::InputMedia as M;
    match media {
        M::PaidMedia(paid) => {
            for item in &mut paid.extended_media {
                visit_media(item, visitor);
            }
        }
        M::Poll(media) => {
            if let Some(attachment) = &mut media.attached_media {
                visit_media(attachment, visitor);
            }
            if let Some(attachment) = &mut media.solution_media {
                visit_media(attachment, visitor);
            }
            let tl::enums::Poll::Poll(poll) = &mut media.poll;
            for answer in &mut poll.answers {
                if let tl::enums::PollAnswer::InputPollAnswer(answer) = answer
                    && let Some(attachment) = &mut answer.media
                {
                    visit_media(attachment, visitor);
                }
            }
        }
        M::Photo(media) => {
            visit_photo(&mut media.id, visitor);
            if let Some(video) = &mut media.video {
                visit_document(video, visitor);
            }
        }
        M::Document(media) => {
            visit_document(&mut media.id, visitor);
            if let Some(cover) = &mut media.video_cover {
                visit_photo(cover, visitor);
            }
        }
        M::UploadedPhoto(media) => {
            for sticker in media.stickers.iter_mut().flatten() {
                visit_document(sticker, visitor);
            }
            if let Some(video) = &mut media.video {
                visit_document(video, visitor);
            }
        }
        M::UploadedDocument(media) => {
            for sticker in media.stickers.iter_mut().flatten() {
                visit_document(sticker, visitor);
            }
            if let Some(cover) = &mut media.video_cover {
                visit_photo(cover, visitor);
            }
        }
        M::DocumentExternal(media) => {
            if let Some(cover) = &mut media.video_cover {
                visit_photo(cover, visitor);
            }
        }
        _ => {}
    }
}
fn visit_cover(media: &mut tl::enums::InputMedia, visitor: &mut Visitor<'_>) {
    use tl::enums::InputMedia as M;
    let cover = match media {
        M::Document(media) => &mut media.video_cover,
        M::UploadedDocument(media) => &mut media.video_cover,
        M::DocumentExternal(media) => &mut media.video_cover,
        _ => return,
    };
    if let Some(cover) = cover {
        visit_photo(cover, visitor);
    }
}

fn visit_media_selection(
    media: &mut tl::enums::InputMedia,
    selection: Selection,
    visitor: &mut Visitor<'_>,
) {
    if let Selection::Poll { slot, cover } = selection {
        visit_poll_media(media, slot, cover, visitor);
    } else if let tl::enums::InputMedia::PaidMedia(paid) = media {
        let (index, cover) = match selection {
            Selection::Item(index) => (index, false),
            Selection::Cover(Some(index)) => (index, true),
            _ => return,
        };
        if let Some(item) = paid.extended_media.get_mut(index) {
            if cover {
                visit_cover(item, visitor);
            } else {
                visit_media(item, visitor);
            }
        }
    } else if matches!(selection, Selection::Cover(None | Some(0))) {
        visit_cover(media, visitor);
    }
}
fn visit_poll_media(
    media: &mut tl::enums::InputMedia,
    slot: PollSlot,
    cover: bool,
    visitor: &mut Visitor<'_>,
) {
    let tl::enums::InputMedia::Poll(media) = media else {
        return;
    };
    let attachment = match slot {
        PollSlot::Attachment => media.attached_media.as_mut(),
        PollSlot::Solution => media.solution_media.as_mut(),
        PollSlot::Answer(index) => {
            let tl::enums::Poll::Poll(poll) = &mut media.poll;
            match poll.answers.get_mut(index) {
                Some(tl::enums::PollAnswer::InputPollAnswer(answer)) => answer.media.as_mut(),
                _ => None,
            }
        }
    };
    if let Some(attachment) = attachment {
        if cover {
            visit_cover(attachment, visitor);
        } else {
            match attachment {
                tl::enums::InputMedia::Photo(media) => visit_photo(&mut media.id, visitor),
                tl::enums::InputMedia::Document(media) => visit_document(&mut media.id, visitor),
                _ => {}
            }
        }
    }
}
fn visit_rich(rich: &mut tl::enums::InputRichMessage, visitor: &mut Visitor<'_>) {
    let files = match rich {
        tl::enums::InputRichMessage::Message(message) => {
            for photo in message.photos.iter_mut().flatten() {
                visit_photo(photo, visitor);
            }
            for document in message.documents.iter_mut().flatten() {
                visit_document(document, visitor);
            }
            return;
        }
        tl::enums::InputRichMessage::Html(message) => &mut message.files,
        tl::enums::InputRichMessage::Markdown(message) => &mut message.files,
    };
    for file in files.iter_mut().flatten() {
        match file {
            tl::enums::InputRichFile::Photo(file) => visit_photo(&mut file.photo, visitor),
            tl::enums::InputRichFile::Document(file) => visit_document(&mut file.document, visitor),
        }
    }
}
impl Request for tl::functions::messages::SendMessage {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        if let Some(rich) = &mut self.rich_message {
            visit_rich(rich, visitor);
        }
    }
}
impl Request for tl::functions::messages::SendMedia {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        visit_media(&mut self.media, visitor);
    }
    fn visit_selected(&mut self, selection: Selection, visitor: &mut Visitor<'_>) {
        visit_media_selection(&mut self.media, selection, visitor);
    }
}
impl Request for tl::functions::messages::SendMultiMedia {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        for item in &mut self.multi_media {
            let tl::enums::InputSingleMedia::Media(item) = item;
            visit_media(&mut item.media, visitor);
        }
    }
    fn visit_selected(&mut self, selection: Selection, visitor: &mut Visitor<'_>) {
        let (index, cover) = match selection {
            Selection::Item(index) => (index, false),
            Selection::Cover(Some(index)) => (index, true),
            _ => return,
        };
        if let Some(tl::enums::InputSingleMedia::Media(item)) = self.multi_media.get_mut(index) {
            if cover {
                visit_cover(&mut item.media, visitor);
            } else {
                visit_media(&mut item.media, visitor);
            }
        }
    }
}
macro_rules! optional_media_request {
    ($($kind:path),* $(,)?) => {$(
        impl Request for $kind {
            fn visit(&mut self, visitor: &mut Visitor<'_>) {
                if let Some(media) = &mut self.media {
                    visit_media(media, visitor);
                }
                if let Some(rich) = &mut self.rich_message {
                    visit_rich(rich, visitor);
                }
            }
            fn visit_selected(&mut self, selection: Selection, visitor: &mut Visitor<'_>) {
                if let Some(media) = &mut self.media {
                    visit_media_selection(media, selection, visitor);
                }
            }
        }
    )*};
}
optional_media_request!(
    tl::functions::messages::EditMessage,
    tl::functions::messages::EditInlineBotMessage,
    tl::functions::ephemeral::SendMessage,
    tl::functions::ephemeral::EditMessage,
);
impl Request for tl::functions::messages::SetTyping {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        if let tl::enums::SendMessageAction::InputSendMessageRichMessageDraftAction(action) =
            &mut self.action
        {
            visit_rich(&mut action.rich_message, visitor);
        }
    }
}

impl Request for tl::functions::stickers::CreateStickerSet {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        for item in &mut self.stickers {
            let tl::enums::InputStickerSetItem::Item(item) = item;
            visit_document(&mut item.document, visitor);
        }
        if let Some(thumb) = &mut self.thumb {
            visit_document(thumb, visitor);
        }
    }
    fn visit_selected(&mut self, selection: Selection, visitor: &mut Visitor<'_>) {
        if let Selection::Item(index) = selection
            && let Some(tl::enums::InputStickerSetItem::Item(item)) = self.stickers.get_mut(index)
        {
            visit_document(&mut item.document, visitor);
        }
    }
}
impl Request for tl::functions::stickers::AddStickerToSet {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        let tl::enums::InputStickerSetItem::Item(item) = &mut self.sticker;
        visit_document(&mut item.document, visitor);
    }
}
impl Request for tl::functions::stickers::ReplaceSticker {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        visit_document(&mut self.sticker, visitor);
        let tl::enums::InputStickerSetItem::Item(item) = &mut self.new_sticker;
        visit_document(&mut item.document, visitor);
    }
}
macro_rules! sticker_reference {
    ($($kind:ident),* $(,)?) => {$(
        impl Request for tl::functions::stickers::$kind {
            fn visit(&mut self, visitor: &mut Visitor<'_>) {
                visit_document(&mut self.sticker, visitor);
            }
        }
    )*};
}
sticker_reference!(ChangeStickerPosition, RemoveStickerFromSet, ChangeSticker);
impl Request for tl::functions::stickers::SetStickerSetThumb {
    fn visit(&mut self, visitor: &mut Visitor<'_>) {
        if let Some(thumb) = &mut self.thumb {
            visit_document(thumb, visitor);
        }
    }
}
impl Request for tl::functions::stickers::RenameStickerSet {
    fn visit(&mut self, _: &mut Visitor<'_>) {}
}
impl Request for tl::functions::stickers::DeleteStickerSet {
    fn visit(&mut self, _: &mut Visitor<'_>) {}
}
