//! Fresh multipart story uploads and durable business-account mutations.
use crate::{
    bot_api::{Client, render},
    business::Account,
    event::RawFormat,
    model::BotId,
    operation::Transport,
    reaction::{CustomEmojiId, Reaction},
    receipt::{HttpObject, Protocol},
    story::{self, Action, Area, AreaKind, Command, Content, Outcome, invalid},
    transport::{RawResponse, TransportError},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn area(area: &Area) -> Result<Value, TransportError> {
    area.validate(Protocol::BotApi)?;
    let kind = match &area.kind {
        AreaKind::Location {
            latitude,
            longitude,
            address,
        } => {
            let mut v = json!({"type":"location","latitude":latitude,"longitude":longitude});
            if let Some(a) = address {
                let mut a_value = json!({"country_code":a.country_code});
                for (key, value) in [
                    ("state", &a.state),
                    ("city", &a.city),
                    ("street", &a.street),
                ] {
                    if let Some(value) = value {
                        a_value[key] = json!(value);
                    }
                }
                v["address"] = a_value;
            }
            v
        }
        AreaKind::SuggestedReaction {
            reaction,
            is_dark,
            is_flipped,
        } => {
            let reaction = match reaction {
                Reaction::Emoji(emoji) => json!({"type":"emoji","emoji":emoji}),
                Reaction::CustomEmoji(CustomEmojiId::BotApi(id)) => {
                    json!({"type":"custom_emoji","custom_emoji_id":id})
                }
                _ => return Err(invalid("invalid HTTP story reaction")),
            };
            json!({"type":"suggested_reaction","reaction_type":reaction,"is_dark":is_dark,"is_flipped":is_flipped})
        }
        AreaKind::Link { url } => json!({"type":"link","url":url}),
        AreaKind::Weather {
            temperature,
            emoji,
            background_color,
        } => {
            json!({"type":"weather","temperature":temperature,"emoji":emoji,"background_color":background_color})
        }
        AreaKind::UniqueGift { name } => json!({"type":"unique_gift","name":name}),
    };
    Ok(json!({"position":area.position,"type":kind}))
}
/// Inspectable parameters. Post/edit require a multipart `story_media` attachment.
pub fn request(bot: BotId, command: &Command) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    command.validate_at(crate::text::unix_now())?;
    let mut params = json!({"business_connection_id":command.account.connection.as_str()});
    if let Some(definition) = command.action.definition() {
        params["content"] = match &definition.content {
            Content::Photo { .. } => json!({"type":"photo","photo":"attach://story_media"}),
            Content::Video {
                duration,
                cover_frame_timestamp,
                is_animation,
                ..
            } => {
                let mut value = json!({"type":"video","video":"attach://story_media","is_animation":is_animation});
                if let Some(v) = duration {
                    value["duration"] = json!(v);
                }
                if let Some(v) = cover_frame_timestamp {
                    value["cover_frame_timestamp"] = json!(v);
                }
                value
            }
        };
        params["caption"] = json!(definition.caption.plain);
        params["caption_entities"] = render::entities(&definition.caption)?;
        params["areas"] = Value::Array(
            definition
                .areas
                .iter()
                .map(area)
                .collect::<Result<_, _>>()?,
        );
    }
    let (method, publication) = match &command.action {
        Action::Post { publication, .. } => ("postStory", Some(publication)),
        Action::Edit { id, .. } => {
            params["story_id"] = json!(id);
            ("editStory", None)
        }
        Action::Repost {
            from,
            id,
            publication,
        } => {
            params["from_chat_id"] = json!(from.owner.0);
            params["from_story_id"] = json!(id);
            ("repostStory", Some(publication))
        }
        Action::Delete { id } => {
            params["story_id"] = json!(id);
            ("deleteStory", None)
        }
    };
    if let Some(publication) = publication {
        params["active_period"] = json!(publication.lifetime.seconds());
        params["post_to_chat_page"] = json!(publication.post_to_chat_page);
        params["protect_content"] = json!(publication.protect_content);
    }
    Ok((method, params))
}
pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let id = story::http_response_id(command, &bytes)?;
    Ok(Outcome::confirmed(
        command,
        id,
        RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    ))
}
/// Check an exact getBusinessConnection response before any story mutation.
pub fn authorize(account: &Account, bytes: &[u8]) -> Result<(), TransportError> {
    account.validate(Protocol::BotApi)?;
    #[derive(Deserialize)]
    struct Connection<'a> {
        #[serde(borrow)]
        id: Cow<'a, str>,
        user: HttpObject<User>,
        #[serde(default)]
        is_enabled: bool,
        rights: Option<HttpObject<Rights>>,
    }
    #[derive(Deserialize)]
    struct User {
        id: i64,
    }
    #[derive(Deserialize)]
    struct Rights {
        #[serde(default)]
        can_manage_stories: bool,
    }
    let HttpObject(connection): HttpObject<Connection<'_>> =
        story::http_result(bytes).map_err(|_| invalid("malformed business connection response"))?;
    if connection.id != account.connection.as_str() || connection.user.0.id != account.owner.0 {
        return Err(invalid(
            "story business connection belongs to a different owner",
        ));
    }
    if !connection.is_enabled || !connection.rights.is_some_and(|r| r.0.can_manage_stories) {
        return Err(TransportError::Forbidden(
            "business story management is not permitted".into(),
        ));
    }
    Ok(())
}
fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("story preparation read was interrupted".into())
        }
        TransportError::NotFound | TransportError::NotModified => {
            invalid("story preparation returned no usable data")
        }
        other => other,
    }
}
async fn check(client: &Client, account: &Account) -> Result<(), TransportError> {
    let raw = client
        .request_raw(
            "getBusinessConnection",
            &json!({"business_connection_id":account.connection.as_str()}),
            vec![],
        )
        .await
        .map_err(|e| read_error(e.transport_error()))?;
    authorize(account, &raw)
}
async fn execute(
    client: &Client,
    command: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    let (method, params) = request(client.bot(), command)?;
    let prepared = if let Some(definition) = command.action.definition() {
        let work = crate::asset::upload::prepare(
            definition.content.source(),
            #[cfg(feature = "assets")]
            assets,
        );
        Some(tokio::select! {biased;
            _=cancel.cancelled()=>return Err(TransportError::Retryable("story preparation cancelled".into())),
            result=work=>result.map_err(read_error)?,
        })
    } else {
        None
    };
    let client = client
        .with_cancellation(cancel.clone())
        .with_upload_operation(Some(command.id));
    check(&client, &command.account).await?;
    if let Action::Repost { from, .. } = &command.action
        && from != &command.account
    {
        check(&client, from).await?;
    }
    let mut uploads = vec![];
    if let Some(prepared) = &prepared {
        let content = &command
            .action
            .definition()
            .expect("prepared story content")
            .content;
        let mime = if matches!(content, Content::Photo { .. }) {
            None
        } else {
            Some("video/mp4")
        };
        render::source(
            &prepared.source,
            "story_media",
            Some(content.source().filename()),
            mime,
            &mut uploads,
        )?;
    }
    match client.request_raw(method, &params, uploads).await {
        Ok(raw) => response(command, raw),
        Err(error)
            if matches!(command.action, Action::Edit { .. })
                && matches!(
                    error.bad_request_description(),
                    Some("STORY_NOT_MODIFIED" | "story is not modified")
                ) =>
        {
            story::unchanged(command)
        }
        Err(error) => Err(error.transport_error()),
    }
}

/// Story operations with optional content-addressed storage. Cloned Clients share
/// rate control, connection admission, cancellation and upload observations.
pub struct Adapter {
    client: Client,
    #[cfg(feature = "assets")]
    assets: Option<std::sync::Arc<crate::assets::Assets>>,
}
impl Adapter {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            #[cfg(feature = "assets")]
            assets: None,
        }
    }
    #[cfg(feature = "assets")]
    pub fn with_assets(mut self, assets: std::sync::Arc<crate::assets::Assets>) -> Self {
        self.assets = Some(assets);
        self
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Adapter {
    fn bot(&self) -> BotId {
        self.client.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            &self.client,
            command,
            cancel,
            #[cfg(feature = "assets")]
            self.assets.as_deref(),
        )
        .await
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            self,
            command,
            cancel,
            #[cfg(feature = "assets")]
            None,
        )
        .await
    }
}
