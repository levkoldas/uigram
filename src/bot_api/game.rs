//! HTTP game publication evidence, launch answers, scores and partial leaderboards.
pub mod text;
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    game::{
        self, HighScore, HighScores, HighScoresQuery, HighScoresTransport, Launch, LaunchTransport,
        MessageTarget, Outcome, SetScore, evidence,
    },
    model::{BotId, UserId},
    operation::Transport,
    receipt::{BoundedSequence, HttpObject, Protocol},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Deserializer, de::DeserializeSeed};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const HIGH_SCORES_METHOD: &str = "getGameHighScores";
const SET_SCORE_METHOD: &str = "setGameScore";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    (method.eq_ignore_ascii_case(HIGH_SCORES_METHOD)
        || method.eq_ignore_ascii_case(SET_SCORE_METHOD))
    .then_some(game::MAX_RESPONSE_BYTES)
}

pub fn confirmed(message: &Value) -> Result<(), TransportError> {
    // HTTP Game omits short_name and native game identity. Do not pretend its
    // title proves which configured game was sent. The caller checks destination.
    if !message["game"]["title"].is_string()
        || !message["game"]["description"].is_string()
        || !message["game"]["photo"].is_array()
    {
        return Err(game::uncertain());
    }
    Ok(())
}
fn target(value: &MessageTarget, user: UserId) -> Result<Value, TransportError> {
    let mut params = match value {
        MessageTarget::Chat { peer, message } => {
            json!({"chat_id":evidence::http_chat_id(*peer)?,"message_id":message.0})
        }
        MessageTarget::Inline { id } => {
            json!({"inline_message_id":super::updates::decode_inline_id(id).map_err(|e| game::invalid(&e.to_string()))?})
        }
    };
    params["user_id"] = json!(user.0);
    Ok(params)
}
pub fn high_scores_request(bot: BotId, query: &HighScoresQuery) -> Result<Value, TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    target(&query.target, query.user)
}
pub fn score_request(bot: BotId, command: &SetScore) -> Result<Value, TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    let mut params = target(&command.target, command.user)?;
    params["score"] = json!(command.score);
    params["force"] = json!(command.force);
    params["disable_edit_message"] = json!(!command.edit_message);
    Ok(params)
}
pub fn score_response(command: &SetScore, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    let raw = RawResponse {
        format: RawFormat::BotApi,
        bytes,
    };
    Outcome::validate_response(command, &raw)?;
    Ok(Outcome {
        command: command.clone(),
        raw,
    })
}

// Deserialize only the score projection; unknown user metadata stays in the
// raw response. Bound the projection while consuming the array.
struct WireScores(Vec<HighScore>);

impl<'de> Deserialize<'de> for WireScores {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct User {
            id: UserId,
        }
        #[derive(Deserialize)]
        struct Row {
            position: i32,
            user: HttpObject<User>,
            score: i32,
        }
        BoundedSequence::new(game::MAX_HIGH_SCORES, |HttpObject(row): HttpObject<Row>| {
            HighScore {
                position: row.position,
                user: row.user.0.id,
                score: row.score,
            }
        })
        .deserialize(de)
        .map(Self)
    }
}

pub fn high_scores_response(
    query: &HighScoresQuery,
    bytes: bytes::Bytes,
) -> Result<HighScores, TransportError> {
    high_scores_response_with_result(query, bytes, None)
}

fn high_scores_limit() -> TransportError {
    game::invalid("high scores response exceeds resource bound")
}

fn high_scores_response_with_result(
    query: &HighScoresQuery,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<HighScores, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    if bytes.len() > game::MAX_RESPONSE_BYTES {
        return Err(high_scores_limit());
    }
    let WireScores(scores) = match result {
        Some(range) => serde_json::from_slice(&bytes[range]).ok(),
        None => crate::receipt::http_success(&bytes),
    }
    .ok_or_else(|| game::invalid("malformed high scores response"))?;
    HighScores::validate_rows(&scores)?;
    Ok(HighScores {
        query: query.clone(),
        scores,
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    })
}
pub fn launch_request(bot: BotId, launch: &Launch, url: &str) -> Result<Value, TransportError> {
    launch.validate(bot, Protocol::BotApi, url)?;
    Ok(json!({"callback_query_id":launch.query.as_bot_api(),"url":url,"cache_time":0}))
}
#[async_trait::async_trait]
impl Transport<SetScore> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        command: &SetScore,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        let params = score_request(self.bot(), command)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw(SET_SCORE_METHOD, &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        score_response(command, bytes)
    }
}
#[async_trait::async_trait]
impl HighScoresTransport for Client {
    async fn game_high_scores(
        &self,
        query: &HighScoresQuery,
        cancel: &CancellationToken,
    ) -> Result<HighScores, TransportError> {
        let params = high_scores_request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(HIGH_SCORES_METHOD, &params)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => high_scores_limit(),
                error => match error.transport_error() {
                    TransportError::Uncertain(_) => {
                        TransportError::Retryable("high score read interrupted".into())
                    }
                    other => other,
                },
            })?;
        high_scores_response_with_result(query, bytes, Some(result))
    }
}
#[async_trait::async_trait]
impl LaunchTransport for Client {
    async fn launch_game(
        &self,
        launch: &Launch,
        url: &str,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let params = launch_request(self.bot(), launch, url)?;
        let bytes = self
            .with_cancellation(cancel.clone())
            .request_raw("answerCallbackQuery", &params, vec![])
            .await
            .map_err(|e| e.transport_error())?;
        evidence::http_true(&bytes)
    }
}
