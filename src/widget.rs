//! Widget requests and state observations. Wallet evidence is not payment settlement.
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    event::QueryId,
    model::{MessageId, Peer, Target, UserId},
    receipt::Protocol,
};

pub(crate) mod content;
pub mod control;
pub mod quota;
pub use content::{Definition, Html, Outgoing, Source};
mod received;
pub(crate) use received::validate_body as validate_received_body;
pub use received::{NativeMetadata, Received};

pub(crate) fn validate_receipt(
    content: &crate::model::Content,
    id: Option<&Id>,
    protocol: Option<Protocol>,
) -> Result<(), crate::transport::TransportError> {
    match content {
        crate::model::Content::Widget(value) => value.confirm_id(id, protocol),
        _ if id.is_none() => Ok(()),
        _ => Err(control::uncertain()),
    }
}

pub(crate) fn is_state_edit(kind: crate::plan::EditKind) -> bool {
    matches!(
        kind,
        crate::plan::EditKind::WidgetData
            | crate::plan::EditKind::WidgetPublicData
            | crate::plan::EditKind::WidgetChatData
    )
}

/// Inline publication of a new shared widget omits its assigned ID. Only this
/// observation may lack a required ID; chat send receipts remain strict.
pub(crate) fn validate_observed(
    observed: &crate::model::ObservedMessage,
) -> Result<(), crate::transport::TransportError> {
    use crate::model::{Content, RemoteMessage};
    if matches!(&observed.remote, RemoteMessage::Inline(_))
        && observed.widget.is_none()
        && matches!(&observed.message.content, Content::Widget(value)
            if matches!(&value.source, Source::New { definition, .. } if definition.shared))
    {
        return Ok(());
    }
    validate_receipt(&observed.message.content, observed.widget.as_ref(), None)
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn render_command(
    scope: &crate::model::Scope,
    remote: &crate::model::RemoteMessage,
    message: &crate::model::Message,
    kind: crate::plan::EditKind,
    protocol: Protocol,
) -> Result<control::Command, crate::transport::TransportError> {
    use crate::model::{Content, RemoteMessage};
    let Content::Widget(widget) = &message.content else {
        return Err(control::invalid(
            "widget state edit requires widget content",
        ));
    };
    message
        .validate()
        .and_then(|_| message.validate_context(scope))
        .and_then(|_| widget.validate_protocol(protocol))
        .map_err(|_| control::invalid("invalid widget edit context"))?;
    let target = match (&scope.target, remote) {
        (Target::Chat { peer, .. }, RemoteMessage::Chat(message)) => control::MessageTarget::Chat {
            peer: *peer,
            message: *message,
        },
        (Target::Inline { id }, RemoteMessage::Inline(actual)) if id == actual => {
            control::MessageTarget::Inline { id: id.clone() }
        }
        _ => {
            return Err(control::invalid(
                "widget edit destination differs from scope",
            ));
        }
    };
    let (public_data, chat_data) = widget.state_patch(kind)?;
    Ok(control::Command {
        id: crate::store::OperationId::default(),
        bot: scope.bot,
        protocol,
        action: control::Action::EditMessage {
            message: target,
            public_data: public_data.map(str::to_owned),
            chat_data: chat_data.map(str::to_owned),
        },
    })
}

/// Native shared-widget IDs and opaque HTTP IDs cannot be interchanged.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Id {
    Native(i64),
    BotApi(String),
}
impl std::fmt::Debug for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Native(_) => "Id::Native(..)",
            Self::BotApi(_) => "Id::BotApi(..)",
        })
    }
}
impl Id {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::Native(_) => Protocol::Native,
            Self::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Native(id) if *id != 0 => Ok(()),
            Self::BotApi(id) if !id.is_empty() && id.len() <= 4096 => Ok(()),
            _ => Err(Error),
        }
    }
}

/// Actual query location. Missing destinations never become the sender's chat.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Message {
        peer: Peer,
        message: MessageId,
        chat_instance: String,
        chat_type: Option<String>,
    },
    Inline {
        message: String,
        chat_instance: String,
        chat_type: Option<String>,
    },
    /// HTTP can omit both message identities. The explicit normalizer fallback
    /// remains in use until an application resolves independently known context.
    Unavailable {
        chat_instance: String,
        chat_type: Option<String>,
    },
    /// A request from a shared copy has no message or chat-instance identity.
    SharedCopy,
}
impl std::fmt::Debug for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Message { .. } => "Origin::Message(..)",
            Self::Inline { .. } => "Origin::Inline(..)",
            Self::Unavailable { .. } => "Origin::Unavailable(..)",
            Self::SharedCopy => "Origin::SharedCopy",
        })
    }
}
impl Origin {
    pub fn target(&self) -> Option<Target> {
        match self {
            Self::Message { peer, .. } => Some(chat_target(*peer)),
            Self::Inline { message, .. } => Some(Target::Inline {
                id: message.clone(),
            }),
            _ => None,
        }
    }
    pub(crate) fn matches_target(&self, target: &Target) -> bool {
        match (self, target) {
            (
                Self::Message { peer, .. },
                Target::Chat {
                    peer: actual,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                    ..
                },
            ) => peer == actual,
            (Self::Inline { message, .. }, Target::Inline { id }) => message == id,
            (Self::Unavailable { .. } | Self::SharedCopy, _) => true,
            _ => false,
        }
    }
    fn validate(&self, protocol: Protocol) -> Result<(), Error> {
        let (instance, kind) = match self {
            Self::Message {
                peer,
                message,
                chat_instance,
                chat_type,
            } => {
                if peer.bare_id() <= 0 || message.0 <= 0 {
                    return Err(Error);
                }
                (chat_instance, chat_type)
            }
            Self::Inline {
                message,
                chat_instance,
                chat_type,
            } => {
                if protocol.inline_id_payload(message).is_none() {
                    return Err(Error);
                }
                (chat_instance, chat_type)
            }
            Self::Unavailable {
                chat_instance,
                chat_type,
            } => (chat_instance, chat_type),
            Self::SharedCopy => return Ok(()),
        };
        if instance.is_empty()
            || instance.len() > 4096
            || kind.as_ref().is_some_and(|v| v.is_empty() || v.len() > 128)
        {
            return Err(Error);
        }
        Ok(())
    }
}

/// The user's presented wallet. Amounts remain exact decimal smallest-unit strings.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wallet {
    pub address: String,
    pub amount: String,
    pub public_key: Option<Bytes>,
    pub state_init: Option<Bytes>,
}
impl std::fmt::Debug for Wallet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Wallet(..)")
    }
}
impl Wallet {
    fn validate(&self) -> Result<(), Error> {
        if self.address.is_empty()
            || self.address.len() > 256
            || self.amount.is_empty()
            || self.amount.len() > 128
            || !self.amount.bytes().all(|b| b.is_ascii_digit())
            || self.public_key.is_some() != self.state_init.is_some()
            || self.public_key.as_ref().is_some_and(|v| v.len() != 32)
            || self
                .state_init
                .as_ref()
                .is_some_and(|v| v.is_empty() || v.len() > 64 * 1024)
        {
            return Err(Error);
        }
        Ok(())
    }
}

pub use crate::wallet::Card as WalletCard;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryKind {
    Data {
        /// Native supplies the flag. HTTP proves it only when a card is present;
        /// absence of the HTTP card leaves the flag unknown.
        with_wallet: Option<bool>,
    },
    /// Original JSON signed-data document; verification belongs to the application.
    SignData { wallet: Wallet, signed_data: String },
    /// Submission evidence only, never a confirmed or successful payment event.
    SentTransaction {
        wallet: Wallet,
        message_hash: String,
    },
}
impl std::fmt::Debug for QueryKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Data { .. } => "QueryKind::Data(..)",
            Self::SignData { .. } => "QueryKind::SignData(..)",
            Self::SentTransaction { .. } => "QueryKind::SentTransaction(..)",
        })
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Query {
    pub id: QueryId,
    pub from: UserId,
    pub origin: Origin,
    pub widget: Option<Id>,
    pub kind: QueryKind,
    /// Native requests may contain binary data; HTTP supplies UTF-8.
    pub data: Bytes,
    pub wallet_card: Option<WalletCard>,
}
impl std::fmt::Debug for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Query")
            .field("from", &self.from)
            .field("origin", &self.origin)
            .field("kind", &self.kind)
            .field("data_bytes", &self.data.len())
            .finish_non_exhaustive()
    }
}
impl Query {
    pub fn protocol(&self) -> Protocol {
        match self.id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        if !self.id.is_valid()
            || self.from.0 <= 0
            || self.data.is_empty()
            || self.data.len() > 64
            || (self.protocol() == Protocol::BotApi && std::str::from_utf8(&self.data).is_err())
        {
            return Err(Error);
        }
        self.origin.validate(self.protocol())?;
        if let Some(id) = &self.widget {
            id.validate()?;
            if id.protocol() != self.protocol() {
                return Err(Error);
            }
        } else if self.origin == Origin::SharedCopy {
            return Err(Error);
        }
        match &self.kind {
            QueryKind::Data { with_wallet } => {
                if self.wallet_card.is_some() && *with_wallet == Some(false) {
                    return Err(Error);
                }
            }
            QueryKind::SignData {
                wallet,
                signed_data,
            } => {
                wallet.validate()?;
                if signed_data.is_empty()
                    || signed_data.len() > 64 * 1024
                    || serde_json::from_str::<serde_json::Value>(signed_data).is_err()
                {
                    return Err(Error);
                }
            }
            QueryKind::SentTransaction {
                wallet,
                message_hash,
            } => {
                wallet.validate()?;
                if message_hash.is_empty() || message_hash.len() > 256 {
                    return Err(Error);
                }
            }
        }
        if let Some(card) = &self.wallet_card {
            card.validate().map_err(|_| Error)?;
            if card
                .details
                .as_ref()
                .is_some_and(|v| v.protocol() != self.protocol())
            {
                return Err(Error);
            }
        }
        Ok(())
    }
}

/// Native data patch. `None` means unchanged; an empty string explicitly clears.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataChanged {
    pub peer: Peer,
    pub message: MessageId,
    pub public_data: Option<String>,
    pub public_data_hash: Option<i64>,
    pub chat_data: Option<String>,
    pub pts: i32,
    pub pts_count: i32,
}
impl std::fmt::Debug for DataChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataChanged")
            .field("peer", &self.peer)
            .field("message", &self.message)
            .field("pts", &self.pts)
            .finish_non_exhaustive()
    }
}
impl DataChanged {
    pub fn validate(&self) -> Result<(), Error> {
        if !Self::valid_patch(
            self.peer,
            self.message,
            self.public_data.as_deref(),
            self.public_data_hash,
            self.chat_data.as_deref(),
            self.pts,
            self.pts_count,
        ) {
            return Err(Error);
        }
        Ok(())
    }

    pub(crate) fn valid_patch(
        peer: Peer,
        message: MessageId,
        public_data: Option<&str>,
        public_data_hash: Option<i64>,
        chat_data: Option<&str>,
        pts: i32,
        pts_count: i32,
    ) -> bool {
        peer.bare_id() > 0
            && message.0 > 0
            && (0..=pts).contains(&pts_count)
            && public_data.is_some() == public_data_hash.is_some()
            && [public_data, chat_data]
                .into_iter()
                .flatten()
                .all(|data| data.len() <= control::MAX_DATA_BYTES && !data.contains('\0'))
    }
}

pub(crate) fn chat_target(peer: Peer) -> Target {
    Target::Chat {
        peer,
        thread: None,
        business_connection: None,
        direct_topic: None,
        native_topic: None,
    }
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("invalid widget identity, context or data")]
pub struct Error;
