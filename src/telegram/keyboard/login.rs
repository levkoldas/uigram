//! Resolve login identities before any render cleanup or upload. Only validated
//! bot peers enter the bounded, short-lived cache; errors are never cached.
use super::*;
use crate::plan::{ActionBatch, ActionRef};
use async_trait::async_trait;
use grammers_client::Client;
use moka::future::Cache;
use std::{
    collections::{BTreeSet, btree_map::Entry},
    sync::Arc,
    time::Duration,
};

#[async_trait]
trait Source: Send + Sync {
    async fn resolve(
        &self,
        username: &str,
    ) -> Result<tl::enums::contacts::ResolvedPeer, TransportError>;
}

struct Telegram(Client);
#[async_trait]
impl Source for Telegram {
    async fn resolve(
        &self,
        username: &str,
    ) -> Result<tl::enums::contacts::ResolvedPeer, TransportError> {
        self.0
            .invoke(&tl::functions::contacts::ResolveUsername {
                username: username.into(),
                referer: None,
            })
            .await
            .map_err(|error| match super::super::map_error(error) {
                // Lookup has no externally visible side effect. A lost lookup reply
                // is safe to repeat and must not become an uncertain message send.
                TransportError::Uncertain(message) => TransportError::Retryable(message),
                other => other,
            })
    }
}

pub(in crate::telegram) struct Logins {
    source: Arc<dyn Source>,
    cache: Cache<LoginName, tl::types::InputUser>,
}

impl Logins {
    pub(in crate::telegram) fn new(client: Client) -> Self {
        Self::with_source(Arc::new(Telegram(client)))
    }
    fn with_source(source: Arc<dyn Source>) -> Self {
        Self {
            source,
            cache: Cache::builder()
                .max_capacity(1024)
                .time_to_live(Duration::from_secs(60))
                .build(),
        }
    }
    async fn resolve(&self, name: &LoginName) -> Result<tl::types::InputUser, TransportError> {
        self.cache
            .try_get_with_by_ref(name, async {
                let username = name.as_str();
                bot(username, self.source.resolve(username).await?)
            })
            .await
            .map_err(|error| (*error).clone())
    }

    /// Called after the adapter has validated the complete action batch.
    pub(in crate::telegram) async fn preflight(
        &self,
        actions: ActionBatch<'_>,
    ) -> Result<(), TransportError> {
        let mut names = BTreeSet::new();
        for action in actions.iter() {
            match action {
                ActionRef::Edit { kind, .. } if crate::widget::is_state_edit(kind) => {}
                ActionRef::Send { message } | ActionRef::Edit { message, .. } => {
                    names.extend(usernames(&message.keyboard));
                }
                ActionRef::Adopt { .. } | ActionRef::Delete { .. } => {}
            }
        }
        for name in names {
            self.resolve(&name).await?;
        }
        Ok(())
    }
    pub(in crate::telegram) async fn markup(
        &self,
        keyboard: &Keyboard,
    ) -> Result<Option<tl::enums::ReplyMarkup>, TransportError> {
        validate(keyboard)?;
        let mut users = BTreeMap::new();
        for name in usernames(keyboard) {
            if let Entry::Vacant(entry) = users.entry(name) {
                entry.insert(self.resolve(&name).await?);
            }
        }
        markup_with_logins(keyboard, &users)
    }
}

fn usernames(keyboard: &Keyboard) -> impl Iterator<Item = LoginName> + '_ {
    keyboard.inline_buttons().filter_map(|button| {
        let ButtonAction::Login(login) = &button.action else {
            return None;
        };
        login.bot_username.as_deref().map(LoginName::new)
    })
}

fn bot(
    username: &str,
    result: tl::enums::contacts::ResolvedPeer,
) -> Result<tl::types::InputUser, TransportError> {
    let tl::enums::contacts::ResolvedPeer::Peer(result) = result;
    let tl::enums::Peer::User(peer) = result.peer else {
        return Err(TransportError::Invalid(
            "login username did not resolve to a bot".into(),
        ));
    };
    let mut matches = result.users.iter().filter(|user| user.id() == peer.user_id);
    let user = matches.next();
    if matches.next().is_some() {
        return Err(TransportError::Invalid(
            "login lookup returned multiple records for the resolved bot".into(),
        ));
    }
    let Some(tl::enums::User::User(user)) = user else {
        return Err(TransportError::Invalid(
            "login lookup omitted the resolved bot".into(),
        ));
    };
    let matches_name = user
        .username
        .as_ref()
        .is_some_and(|n| n.eq_ignore_ascii_case(username))
        || user.usernames.as_ref().is_some_and(|names| {
            names.iter().any(|name| {
                let tl::enums::Username::Username(name) = name;
                name.active && !name.expired && name.username.eq_ignore_ascii_case(username)
            })
        });
    if !user.bot || user.deleted || user.min || user.id <= 0 || !matches_name {
        return Err(TransportError::Invalid(
            "login lookup returned an unavailable or mismatched bot".into(),
        ));
    }
    let access_hash = user.access_hash.ok_or_else(|| {
        TransportError::Invalid("login lookup omitted bot access credentials".into())
    })?;
    Ok(tl::types::InputUser {
        user_id: user.id,
        access_hash,
    })
}
