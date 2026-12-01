//! Published Grammers game constructors and bot methods.
pub mod text;
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    game::{
        self, HighScore, HighScores, HighScoresQuery, HighScoresTransport, Launch, LaunchTransport,
        MessageTarget, Outcome, Outgoing, SetScore,
    },
    model::{BotId, Peer, RemoteMessage, Scope, UserId},
    operation::Transport,
    receipt::{Protocol, TL_VECTOR},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

pub fn input(game: &Outgoing) -> Result<tl::types::InputMediaGame, TransportError> {
    game.validate().map_err(|e| game::invalid(&e.to_string()))?;
    Ok(tl::types::InputMediaGame {
        id: tl::types::InputGameShortName {
            bot_id: tl::enums::InputUser::UserSelf,
            short_name: game.short_name.clone(),
        }
        .into(),
    })
}
pub fn confirmed(
    scope: &Scope,
    remote: &RemoteMessage,
    expected: &Outgoing,
    response: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let Some(tl::enums::MessageMedia::Game(media)) =
        super::receipts::response_media(scope, remote, response)
    else {
        return Err(game::uncertain());
    };
    let tl::enums::Game::Game(value) = &media.game;
    if value.id == 0 || value.short_name != expected.short_name {
        return Err(game::uncertain());
    }
    Ok(())
}
fn raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    }
}
fn inline_id(id: &str) -> Result<(tl::enums::InputBotInlineMessageId, i32), TransportError> {
    let id = super::decode_inline_id(id)?;
    let dc = super::guest::inline_dc(&id)
        .ok_or_else(|| game::invalid("invalid native inline game identity"))?;
    Ok((id, dc))
}

pub(crate) fn validate_score_updates(bytes: &[u8]) -> Result<(), TransportError> {
    io::decode_canonical::<tl::enums::Updates>(bytes)
        .map(|_| ())
        .map_err(|_| game::uncertain())
}

pub enum ScoreRequest {
    Chat(tl::functions::messages::SetGameScore),
    Inline {
        dc: i32,
        request: tl::functions::messages::SetInlineGameScore,
    },
}
pub fn score_request(
    bot: BotId,
    command: &SetScore,
    peer: Option<tl::enums::InputPeer>,
    user: tl::enums::InputPeer,
) -> Result<ScoreRequest, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let user_id = mapping::input_user(user, command.user)?;
    Ok(match &command.target {
        MessageTarget::Chat {
            peer: expected,
            message,
        } => {
            let peer = peer
                .filter(|p| mapping::matches_peer(p, *expected))
                .ok_or_else(|| game::invalid("game score resolved a different peer"))?;
            ScoreRequest::Chat(tl::functions::messages::SetGameScore {
                edit_message: command.edit_message,
                force: command.force,
                peer,
                id: message.0,
                user_id,
                score: command.score,
            })
        }
        MessageTarget::Inline { id } => {
            if peer.is_some() {
                return Err(game::invalid("inline game score cannot specify a chat"));
            }
            let (id, dc) = inline_id(id)?;
            ScoreRequest::Inline {
                dc,
                request: tl::functions::messages::SetInlineGameScore {
                    edit_message: command.edit_message,
                    force: command.force,
                    id,
                    user_id,
                    score: command.score,
                },
            }
        }
    })
}
pub fn score_response(command: &SetScore, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    if !matches!(command.target, MessageTarget::Chat { .. }) {
        return Err(game::invalid("chat acknowledgement for inline game"));
    }
    // The RPC acknowledgement is authoritative; Telegram does not promise an
    // echoed scoreboard (especially with edit_message=false).
    score_outcome(command, bytes)
}
pub fn inline_score_response(
    command: &SetScore,
    bytes: bytes::Bytes,
) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    if !matches!(command.target, MessageTarget::Inline { .. }) {
        return Err(game::uncertain());
    }
    score_outcome(command, bytes)
}

fn score_outcome(command: &SetScore, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    let raw = raw(bytes);
    Outcome::validate_response(command, &raw)?;
    Ok(Outcome {
        command: command.clone(),
        raw,
    })
}
pub enum ScoresRequest {
    Chat(tl::functions::messages::GetGameHighScores),
    Inline {
        dc: i32,
        request: tl::functions::messages::GetInlineGameHighScores,
    },
}
pub fn high_scores_request(
    bot: BotId,
    query: &HighScoresQuery,
    peer: Option<tl::enums::InputPeer>,
    user: tl::enums::InputPeer,
) -> Result<ScoresRequest, TransportError> {
    query.validate(bot, Protocol::Native)?;
    let user_id = mapping::input_user(user, query.user)?;
    Ok(match &query.target {
        MessageTarget::Chat {
            peer: expected,
            message,
        } => {
            let peer = peer
                .filter(|p| mapping::matches_peer(p, *expected))
                .ok_or_else(|| game::invalid("game lookup resolved a different peer"))?;
            ScoresRequest::Chat(tl::functions::messages::GetGameHighScores {
                peer,
                id: message.0,
                user_id,
            })
        }
        MessageTarget::Inline { id } => {
            if peer.is_some() {
                return Err(game::invalid("inline high scores cannot specify a chat"));
            }
            let (id, dc) = inline_id(id)?;
            ScoresRequest::Inline {
                dc,
                request: tl::functions::messages::GetInlineGameHighScores { id, user_id },
            }
        }
    })
}
fn high_scores_limit() -> TransportError {
    game::invalid("native high scores response exceeds resource bound")
}

fn invalid_high_scores() -> TransportError {
    game::invalid("malformed or noncanonical native high scores response")
}

fn high_scores_vector(cursor: &mut tl::Cursor<'_>) -> Result<usize, TransportError> {
    if u32::deserialize(cursor).map_err(|_| invalid_high_scores())? != TL_VECTOR {
        return Err(invalid_high_scores());
    }
    u32::deserialize(cursor)
        .map(|len| len as usize)
        .map_err(|_| invalid_high_scores())
}

pub fn high_scores_response(
    query: &HighScoresQuery,
    bytes: bytes::Bytes,
) -> Result<HighScores, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > game::MAX_RESPONSE_BYTES {
        return Err(high_scores_limit());
    }
    let mut cursor = tl::Cursor::from_slice(&bytes);
    if u32::deserialize(&mut cursor).map_err(|_| invalid_high_scores())?
        != tl::types::messages::HighScores::CONSTRUCTOR_ID
    {
        return Err(invalid_high_scores());
    }
    let len = high_scores_vector(&mut cursor)?;
    if len > game::MAX_HIGH_SCORES {
        return Err(game::invalid("too many game high scores"));
    }
    // Boxed highScore is fixed-width (tag, position, user ID, score).
    // Leave room for the following users vector header as well.
    if len > (bytes.len() - cursor.pos()).saturating_sub(8) / 20 {
        return Err(invalid_high_scores());
    }
    let mut scores = Vec::with_capacity(len);
    for _ in 0..len {
        let tl::enums::HighScore::Score(row) =
            tl::enums::HighScore::deserialize(&mut cursor).map_err(|_| invalid_high_scores())?;
        scores.push(HighScore {
            position: row.pos,
            user: UserId(row.user_id),
            score: row.score,
        });
    }
    HighScores::validate_rows(&scores)?;

    let users = high_scores_vector(&mut cursor)?;
    // userEmpty, the smallest boxed User, has a tag and a long ID.
    if users > (bytes.len() - cursor.pos()) / 12 {
        return Err(invalid_high_scores());
    }
    for _ in 0..users {
        // Metadata belongs only in raw evidence; release each decoded user.
        io::decode_canonical_row::<tl::enums::User>(&bytes, &mut cursor)
            .map_err(|_| invalid_high_scores())?;
    }
    if cursor.pos() != bytes.len() {
        return Err(invalid_high_scores());
    }
    Ok(HighScores {
        query: query.clone(),
        scores,
        raw: raw(bytes),
    })
}
pub fn launch_request(
    bot: BotId,
    launch: &Launch,
    url: &str,
) -> Result<tl::functions::messages::SetBotCallbackAnswer, TransportError> {
    launch.validate(bot, Protocol::Native, url)?;
    Ok(tl::functions::messages::SetBotCallbackAnswer {
        alert: false,
        query_id: launch.query.as_mtproto().expect("validated"),
        message: None,
        url: Some(url.into()),
        cache_time: 0,
    })
}
impl GrammersTransport {
    async fn game_peers(
        &self,
        target: &MessageTarget,
        player: UserId,
        cancel: &CancellationToken,
    ) -> Result<(Option<tl::enums::InputPeer>, tl::enums::InputPeer), TransportError> {
        let player = Peer::User(player.0);
        let peer = match *target {
            MessageTarget::Chat { peer, .. } => {
                let resolved = io::resolve(self.resolver.as_ref(), peer, cancel).await?;
                if peer == player {
                    return Ok((Some(resolved.clone()), resolved));
                }
                Some(resolved)
            }
            _ => None,
        };
        let user = io::resolve(self.resolver.as_ref(), player, cancel).await?;
        Ok((peer, user))
    }
}
#[async_trait::async_trait]
impl Transport<SetScore> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &SetScore,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| game::invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let (peer, user) = self
            .game_peers(&command.target, command.user, cancel)
            .await?;
        match score_request(self.bot, command, peer, user)? {
            ScoreRequest::Chat(request) => {
                let response = io::mutate(
                    io::invoke_wire::<{ game::MAX_RESPONSE_BYTES }, _>(
                        &self.client,
                        &request,
                        None,
                    ),
                    cancel,
                )
                .await?;
                score_response(command, response.ok_or_else(game::uncertain)?)
            }
            ScoreRequest::Inline { dc, request } => {
                let response = io::mutate(
                    io::invoke_wire::<4, _>(&self.client, &request, Some(dc)),
                    cancel,
                )
                .await?;
                inline_score_response(command, response.ok_or_else(game::uncertain)?)
            }
        }
    }
}
#[async_trait::async_trait]
impl HighScoresTransport for GrammersTransport {
    async fn game_high_scores(
        &self,
        query: &HighScoresQuery,
        cancel: &CancellationToken,
    ) -> Result<HighScores, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| game::invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let (peer, user) = self.game_peers(&query.target, query.user, cancel).await?;
        let request = high_scores_request(self.bot, query, peer, user)?;
        let response = io::read(
            async {
                match request {
                    ScoresRequest::Chat(request) => {
                        io::invoke_wire_with_error::<{ game::MAX_RESPONSE_BYTES }, _>(
                            &self.client,
                            &request,
                            None,
                            io::map_read_invocation,
                        )
                        .await
                    }
                    ScoresRequest::Inline { dc, request } => {
                        io::invoke_wire_with_error::<{ game::MAX_RESPONSE_BYTES }, _>(
                            &self.client,
                            &request,
                            Some(dc),
                            io::map_read_invocation,
                        )
                        .await
                    }
                }
            },
            cancel,
        )
        .await?;
        high_scores_response(query, response.ok_or_else(high_scores_limit)?)
    }
}
#[async_trait::async_trait]
impl LaunchTransport for GrammersTransport {
    async fn launch_game(
        &self,
        launch: &Launch,
        url: &str,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let request = launch_request(self.bot, launch, url)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| game::invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        if !io::mutate_exact(&self.client, &request, cancel).await? {
            return Err(game::uncertain());
        }
        Ok(())
    }
}
