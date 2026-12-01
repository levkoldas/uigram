use super::{peer, text::text};
use crate::{
    game::{NativeIdentity, Received, ScoreChanged, ScoreParent},
    model::MessageId,
};
use grammers_client::tl;

pub(super) fn message(
    message: &tl::types::Message,
    media: &tl::types::MessageMediaGame,
) -> Option<Received> {
    let tl::enums::Game::Game(game) = &media.game;
    let text = text(
        &message.message,
        message.entities.as_deref().unwrap_or_default(),
    )?;
    Some(Received {
        native: Some(NativeIdentity {
            id: game.id,
            access_hash: game.access_hash,
            short_name: game.short_name.clone(),
        }),
        title: game.title.clone(),
        description: game.description.clone(),
        text,
        has_photo: matches!(game.photo, tl::enums::Photo::Photo(_)),
        has_animation: matches!(game.document, Some(tl::enums::Document::Document(_))),
    })
}
pub(super) fn service(message: &tl::types::MessageService) -> Option<ScoreChanged> {
    let tl::enums::MessageAction::GameScore(score) = &message.action else {
        return None;
    };
    let parent = match &message.reply_to {
        Some(tl::enums::MessageReplyHeader::Header(reply)) => {
            if reply.reply_to_scheduled || reply.reply_to_ephemeral {
                return None;
            }
            reply.reply_to_msg_id.map(|id| ScoreParent {
                peer: peer(reply.reply_to_peer_id.as_ref().unwrap_or(&message.peer_id)),
                message: MessageId(id),
            })
        }
        _ => None,
    };
    let changed = ScoreChanged {
        game_id: score.game_id,
        score: score.score,
        parent,
    };
    changed.validate().ok()?;
    Some(changed)
}
