//! Business connection routing and confirmation are separate from ordinary chats.
use super::{GrammersTransport, InvocationError, io};
use crate::{
    model::*,
    plan::{ActionBatch, ActionRef},
    transport::TransportError,
};
use async_trait::async_trait;
use grammers_client::{Client, tl};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

type Result<T> = std::result::Result<T, TransportError>;
pub(super) type Snapshot = Arc<tl::types::BotBusinessConnection>;
const MAX_CONNECTION_REPLY_BYTES: usize = 4 * 1024 * 1024;

fn invalid_metadata() -> TransportError {
    invalid("invalid business connection metadata")
}

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
fn forbidden(reason: &str) -> TransportError {
    TransportError::Forbidden(reason.into())
}

pub(super) fn id(scope: &Scope) -> Option<&str> {
    match &scope.target {
        Target::Chat {
            business_connection,
            ..
        } => business_connection.as_deref(),
        _ => None,
    }
}
fn validate_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 4096 || id.chars().any(char::is_control) {
        return Err(invalid("invalid business connection ID"));
    }
    Ok(())
}
pub(super) fn validate_scope(scope: &Scope) -> Result<()> {
    if let Some(id) = id(scope) {
        validate_id(id)?;
        if !matches!(
            scope.target,
            Target::Chat {
                peer: peer @ Peer::User(_),
                ..
            } if peer.bot_api_id().is_some()
        ) {
            return Err(invalid("business rendering requires a private chat"));
        }
    }
    Ok(())
}
pub(super) fn validate(connection: &tl::types::BotBusinessConnection) -> Result<()> {
    validate_id(&connection.connection_id)?;
    valid_metadata(connection)
        .then_some(())
        .ok_or_else(invalid_metadata)
}
fn valid_metadata(connection: &tl::types::BotBusinessConnection) -> bool {
    Peer::User(connection.user_id).bot_api_id().is_some()
        && connection.dc_id > 0
        && connection.date > 0
}

#[async_trait]
trait Source: Send + Sync {
    async fn fetch(&self, id: &str) -> Result<tl::types::BotBusinessConnection>;
}
#[async_trait]
impl Source for Client {
    async fn fetch(&self, id: &str) -> Result<tl::types::BotBusinessConnection> {
        let request = tl::functions::account::GetBotBusinessConnection {
            connection_id: id.into(),
        };
        let result = io::invoke_reply::<io::CanonicalReply<_, MAX_CONNECTION_REPLY_BYTES>, _>(
            self, &request, None,
        )
        .await
        .map_err(io::map_read_invocation)?
        .into_read()?;
        extract(id, result)
    }
}
fn extract(id: &str, result: tl::enums::Updates) -> Result<tl::types::BotBusinessConnection> {
    use tl::enums::{Update, Updates};
    let update = match result {
        Updates::Updates(mut value) if value.updates.len() == 1 => value.updates.pop(),
        Updates::Combined(mut value) if value.updates.len() == 1 => value.updates.pop(),
        Updates::UpdateShort(value) => Some(value.update),
        _ => None,
    };
    let Some(Update::BotBusinessConnect(update)) = update else {
        return Err(invalid(
            "business lookup did not return exactly one connection",
        ));
    };
    let tl::enums::BotBusinessConnection::Connection(connection) = update.connection;
    if connection.connection_id != id {
        return Err(invalid("business lookup returned another connection"));
    }
    Ok(connection)
}

enum Observed {
    Current(Snapshot),
    // A malformed update with a usable ID still supersedes old rights.
    Malformed,
    Superseded,
    Rejected,
}
impl Observed {
    fn snapshot(&self) -> Result<Snapshot> {
        match self {
            Self::Current(snapshot) => Ok(Arc::clone(snapshot)),
            Self::Malformed => Err(invalid_metadata()),
            Self::Superseded => Err(forbidden("business connection superseded")),
            Self::Rejected => Err(forbidden("business connection rejected by Telegram")),
        }
    }
}

#[derive(Default)]
struct Entry {
    owner: Option<i64>,
    value: Option<Observed>,
    fetch: Option<Arc<tokio::sync::Mutex<()>>>,
}
impl Entry {
    fn cached(&self) -> Result<Option<Snapshot>> {
        self.value.as_ref().map(Observed::snapshot).transpose()
    }

    fn idle(&self) -> bool {
        self.fetch
            .as_ref()
            .is_none_or(|fetch| Arc::strong_count(fetch) == 1)
            && !matches!(&self.value, Some(Observed::Current(value)) if Arc::strong_count(value) > 1)
    }
}

#[derive(Default)]
struct Cache {
    entries: BTreeMap<Arc<str>, Entry>,
    // One current connection per owner for this bot. Both maps share the ID key.
    owners: BTreeMap<i64, Arc<str>>,
    owner_evictions: u64,
}
impl Cache {
    fn admit(&mut self, id: &str, capacity: usize) -> Result<()> {
        if self.entries.contains_key(id) {
            return Ok(());
        }
        validate_id(id)?;
        if self.entries.len() >= capacity {
            // An active lookup pins its entry, and an active caller pins its snapshot.
            let Some(idle) = self
                .entries
                .iter()
                .find(|(_, entry)| entry.idle())
                .map(|(id, _)| Arc::clone(id))
            else {
                return Err(TransportError::Retryable(
                    "business cache admission is full".into(),
                ));
            };
            let evicted = self.entries.remove(&idle).expect("selected cache entry");
            if let Some(owner) = evicted.owner
                && self.owners.get(&owner) == Some(&idle)
            {
                self.owners.remove(&owner);
                self.owner_evictions = self.owner_evictions.wrapping_add(1);
            }
        }
        self.entries.insert(id.into(), Entry::default());
        Ok(())
    }

    fn retire_previous(&mut self, owner: i64, id: &str) {
        if let Some(previous) = self.owners.get(&owner)
            && previous.as_ref() != id
        {
            self.entries
                .get_mut(previous)
                .expect("owner points to a cached connection")
                .value = Some(Observed::Superseded);
        }
    }

    fn install_current(&mut self, connection: Snapshot) {
        let owner = connection.user_id;
        let id = connection.connection_id.as_str();
        let (key, _) = self
            .entries
            .get_key_value(id)
            .expect("admitted business ID");
        if self.owners.get(&owner) != Some(key) {
            self.owners.insert(owner, Arc::clone(key));
        }
        let entry = self.entries.get_mut(id).expect("admitted business ID");
        entry.owner = Some(owner);
        entry.value = Some(Observed::Current(connection));
    }
}

pub(super) struct Connections {
    cache: Mutex<Cache>,
    source: Arc<dyn Source>,
    capacity: usize,
}
impl Connections {
    pub(super) fn new(client: Client) -> Self {
        Self {
            cache: Mutex::default(),
            source: Arc::new(client),
            capacity: 4096,
        }
    }
    fn cache(&self) -> Result<MutexGuard<'_, Cache>> {
        self.cache
            .lock()
            .map_err(|_| invalid("business cache poisoned"))
    }
    pub(super) fn observe(&self, connection: tl::types::BotBusinessConnection) -> Result<()> {
        validate_id(&connection.connection_id)?;
        self.install(connection)?
            .then_some(())
            .ok_or_else(invalid_metadata)
    }
    pub(super) fn observe_update(
        &self,
        connection: tl::types::BotBusinessConnection,
    ) -> Result<()> {
        if validate_id(&connection.connection_id).is_err() {
            // This update cannot address a valid cached connection. The pump
            // still retains it as a raw event for application inspection.
            return Ok(());
        }
        self.install(connection).map(|_| ())
    }
    fn install(&self, connection: tl::types::BotBusinessConnection) -> Result<bool> {
        let id = connection.connection_id.as_str();
        let mut cache = self.cache()?;
        let bound = cache.entries.get(id).and_then(|entry| entry.owner);
        if !valid_metadata(&connection) || bound.is_some_and(|owner| owner != connection.user_id) {
            cache.admit(id, self.capacity)?;
            cache
                .entries
                .get_mut(id)
                .expect("admitted business ID")
                .value = Some(Observed::Malformed);
            return Ok(false);
        }
        // A disconnect for an already superseded ID does not revoke the
        // replacement. A later enabled observation can bind that ID again.
        if connection.disabled
            && bound == Some(connection.user_id)
            && cache
                .owners
                .get(&connection.user_id)
                .is_some_and(|current| current.as_ref() != id)
        {
            return Ok(true);
        }
        // Withdraw old authority even if the new entry cannot be admitted yet.
        cache.retire_previous(connection.user_id, id);
        cache.admit(id, self.capacity)?;
        cache.install_current(Arc::new(connection));
        Ok(true)
    }
    pub(super) async fn get(&self, id: &str) -> Result<Snapshot> {
        let fetch = {
            let mut cache = self.cache()?;
            cache.admit(id, self.capacity)?;
            let entry = cache.entries.get_mut(id).expect("admitted business ID");
            if let Some(value) = entry.cached()? {
                return Ok(value);
            }
            Arc::clone(entry.fetch.get_or_insert_with(Default::default))
        };
        let _fetch = fetch.lock().await;
        let owner_evictions = {
            let cache = self.cache()?;
            if let Some(value) = cache.entries[id].cached()? {
                return Ok(value);
            }
            cache.owner_evictions
        };
        let fetched = self.source.fetch(id).await;
        let mut cache = self.cache()?;
        // An observation arriving during this read wins even if the RPC failed.
        if let Some(value) = cache.entries[id].cached()? {
            return Ok(value);
        }
        let fetched = fetched.map_err(crate::business::control::read_error)?;
        validate(&fetched)?;
        if fetched.connection_id != id {
            return Err(invalid("business lookup returned another connection"));
        }
        if cache
            .owners
            .get(&fetched.user_id)
            .is_some_and(|current| current.as_ref() != id)
        {
            let entry = cache.entries.get_mut(id).expect("pinned business ID");
            entry.owner = Some(fetched.user_id);
            entry.value = Some(Observed::Superseded);
            return Observed::Superseded.snapshot();
        }
        if cache.owner_evictions != owner_evictions {
            // The owner's newer authority could have been observed and then
            // evicted while the requested ID was being resolved.
            return Err(TransportError::Retryable(
                "business cache changed during connection lookup".into(),
            ));
        }
        let fetched = Arc::new(fetched);
        cache.install_current(Arc::clone(&fetched));
        Ok(fetched)
    }

    pub(super) fn dispatch_error(&self, used: &Snapshot, error: InvocationError) -> TransportError {
        if let InvocationError::Rpc(rejection) = &error
            && rejection.name == "BUSINESS_CONNECTION_INVALID"
        {
            if rejection.code != 400 || rejection.value.is_some() {
                return TransportError::Uncertain(
                    "unexpected native business connection rejection".into(),
                );
            }
            let mut cache = match self.cache() {
                Ok(cache) => cache,
                Err(error) => return error,
            };
            if let Some(entry) = cache.entries.get_mut(used.connection_id.as_str())
                && matches!(&entry.value, Some(Observed::Current(current)) if Arc::ptr_eq(used, current))
            {
                entry.value = Some(Observed::Rejected);
            }
            return forbidden("business connection rejected by Telegram");
        }
        super::map_error(error)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Need {
    Reply,
    Delete,
}
fn authorize(
    scope: &Scope,
    connection: &tl::types::BotBusinessConnection,
    need: Need,
) -> Result<()> {
    if id(scope) != Some(connection.connection_id.as_str()) {
        return Err(invalid(
            "business connection does not match the destination",
        ));
    }
    if connection.disabled {
        return Err(forbidden("business connection disabled"));
    }
    if matches!(scope.target, Target::Chat { peer: Peer::User(user), .. } if user == connection.user_id)
    {
        return Err(invalid(
            "business messages cannot target the connected account itself",
        ));
    }
    authorize_right(connection, need)
}

fn authorize_right(connection: &tl::types::BotBusinessConnection, need: Need) -> Result<()> {
    let rights = connection.rights.as_ref().map(|r| {
        let tl::enums::BusinessBotRights::Rights(r) = r;
        r
    });
    let allowed = match need {
        Need::Reply => rights.is_some_and(|r| r.reply),
        // The server remains authoritative about the target's sender and age.
        Need::Delete => {
            rights.is_some_and(|r| r.delete_sent_messages || r.delete_received_messages)
        }
    };
    if !allowed {
        return Err(forbidden(
            "business connection lacks the required message rights",
        ));
    }
    Ok(())
}
impl GrammersTransport {
    pub(super) async fn business_check(
        &self,
        scope: &Scope,
        need: Need,
    ) -> Result<Option<Snapshot>> {
        let Some(id) = id(scope) else { return Ok(None) };
        self.authorized_business_connection(scope, id, need)
            .await
            .map(Some)
    }

    pub(super) async fn authorized_business_connection(
        &self,
        scope: &Scope,
        id: &str,
        need: Need,
    ) -> Result<Snapshot> {
        validate_scope(scope)?;
        let connection = self.business.get(id).await?;
        authorize(scope, &connection, need)?;
        Ok(connection)
    }
    pub(super) async fn business_preflight(
        &self,
        scope: &Scope,
        actions: ActionBatch<'_>,
    ) -> Result<()> {
        let Some(id) = id(scope) else { return Ok(()) };
        let mut needs = actions.iter().filter_map(|action| match action {
            ActionRef::Send { .. } | ActionRef::Edit { .. } => Some(Need::Reply),
            ActionRef::Delete { .. } => Some(Need::Delete),
            ActionRef::Adopt { .. } => None,
        });
        let Some(first) = needs.next() else {
            return Ok(());
        };
        let connection = self
            .authorized_business_connection(scope, id, first)
            .await?;
        // There are only two distinct rights; use the same snapshot for both.
        if let Some(other) = needs.find(|need| *need != first) {
            authorize_right(&connection, other)?;
        }
        Ok(())
    }
}

pub(super) fn raw<'a>(
    scope: &Scope,
    update: &'a tl::enums::Update,
    allow_edit: bool,
) -> Option<&'a tl::types::Message> {
    let expected = id(scope)?;
    let (connection, message) = match update {
        tl::enums::Update::BotNewBusinessMessage(u) => (u.connection_id.as_str(), &u.message),
        tl::enums::Update::BotEditBusinessMessage(u) if allow_edit => {
            (u.connection_id.as_str(), &u.message)
        }
        _ => return None,
    };
    let tl::enums::Message::Message(message) = message else {
        return None;
    };
    (connection == expected
        && message.id > 0
        && message.out
        && message.via_business_bot_id == Some(scope.bot.0)
        && message.guestchat_via_from.is_none()
        && super::topic::matches(scope, message))
    .then_some(message)
}

pub(super) fn confirmed(
    scope: &Scope,
    owner: i64,
    result: &tl::enums::Updates,
    edit: Option<MessageId>,
) -> Result<RemoteMessage> {
    if let [update] = super::updates_ref(result)
        && let Some(message) = raw(scope, update, edit.is_some())
        && edit.is_none_or(|id| id.0 == message.id)
        && message
            .from_id
            .as_ref()
            .is_none_or(|from| matches!(from, tl::enums::Peer::User(user) if user.user_id == owner))
    {
        return Ok(RemoteMessage::Chat(MessageId(message.id)));
    }
    Err(TransportError::Uncertain(
        "Telegram response did not confirm the intended business message".into(),
    ))
}
