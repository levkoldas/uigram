//! Fresh HTTP profile uploads and explicit main/public current-photo removal.
use super::{Client, business_control, render};
use crate::{
    asset,
    business::{
        control::{self, Right},
        photo::{Action, Command, Outcome, Photo, invalid},
    },
    event::RawFormat,
    model::BotId,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub fn request(bot: BotId, command: &Command) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut v = json!({"business_connection_id":command.account.connection.as_str(),"is_public":command.public});
    let method = match &command.action {
        Action::Set(photo) => {
            v["photo"] = match photo {
                Photo::Static { .. } => json!({"type":"static","photo":"attach://profile_photo"}),
                Photo::Animated {
                    main_frame_timestamp,
                    ..
                } => {
                    let mut p = json!({"type":"animated","animation":"attach://profile_photo"});
                    if let Some(t) = main_frame_timestamp {
                        p["main_frame_timestamp"] = json!(t);
                    }
                    p
                }
            };
            "setBusinessAccountProfilePhoto"
        }
        Action::Remove => "removeBusinessAccountProfilePhoto",
        Action::SetArtwork(_) => {
            return Err(TransportError::Unsupported(
                "emoji/sticker profile artwork requires native Telegram".into(),
            ));
        }
    };
    Ok((method, v))
}
pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let result = Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    result.validate()?;
    Ok(result)
}
async fn execute(
    client: &Client,
    command: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    let (method, params) = request(client.bot(), command)?;
    let prepared = if let Some(photo) = command.action.photo() {
        let work = asset::upload::prepare(
            photo.source(),
            #[cfg(feature = "assets")]
            assets,
        );
        Some(tokio::select! {biased;
            _=cancel.cancelled()=>return Err(TransportError::Retryable("profile photo preparation cancelled".into())),
            result=work=>result.map_err(control::read_error)?,
        })
    } else {
        None
    };
    let client = client
        .with_cancellation(cancel.clone())
        .with_upload_operation(Some(command.id));
    business_control::check(&client, &command.account, Right::ProfilePhoto).await?;
    let mut uploads = vec![];
    if let Some(prepared) = &prepared {
        let photo = command
            .action
            .photo()
            .ok_or_else(|| invalid("profile upload lacks its immutable intent"))?;
        let mime = if matches!(photo, Photo::Static { .. }) {
            "image/jpeg"
        } else {
            "video/mp4"
        };
        render::source(
            &prepared.source,
            "profile_photo",
            Some(photo.source().filename()),
            Some(mime),
            &mut uploads,
        )?;
    }
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "profile mutation cancelled before dispatch".into(),
        ));
    }
    let bytes = client
        .request_raw(method, &params, uploads)
        .await
        .map_err(business_control::dispatch_error)?;
    response(command, bytes)
}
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
