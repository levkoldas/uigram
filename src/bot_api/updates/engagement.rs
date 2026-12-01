use super::{UpdateError, invalid, peer_from_chat};
use crate::{
    event::Event,
    model::{MessageId, Peer, Target, UserId},
    reaction::{self, Actor, Count, CustomEmojiId, MAX_REACTIONS, Protocol, Reaction},
    receipt::{BoundedSequence, HttpObject},
};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, Error as _},
};
use serde_json::value::RawValue;
use std::borrow::Cow;

struct Chat(Peer);

impl<'de> Deserialize<'de> for Chat {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields<'a> {
            id: i64,
            #[serde(borrow, rename = "type")]
            kind: Cow<'a, str>,
        }

        let HttpObject(fields) = HttpObject::<Fields<'_>>::deserialize(de)?;
        peer_from_chat(fields.id, &fields.kind)
            .map(Self)
            .map_err(D::Error::custom)
    }
}

struct WireReaction(Reaction);

impl<'de> Deserialize<'de> for WireReaction {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields<'a> {
            #[serde(borrow, rename = "type")]
            kind: Cow<'a, str>,
            // Only the selected type assigns meaning to these fields.
            #[serde(borrow)]
            emoji: Option<&'a RawValue>,
            #[serde(borrow)]
            custom_emoji_id: Option<&'a RawValue>,
        }

        fn text<E: serde::de::Error>(
            raw: Option<&RawValue>,
            name: &'static str,
        ) -> Result<String, E> {
            let raw = raw.ok_or_else(|| E::missing_field(name))?;
            serde_json::from_str(raw.get()).map_err(E::custom)
        }

        let HttpObject(fields) = HttpObject::<Fields<'_>>::deserialize(de)?;
        Ok(Self(match fields.kind.as_ref() {
            "emoji" => Reaction::Emoji(text::<D::Error>(fields.emoji, "emoji")?),
            "custom_emoji" => Reaction::CustomEmoji(CustomEmojiId::BotApi(text::<D::Error>(
                fields.custom_emoji_id,
                "custom_emoji_id",
            )?)),
            "paid" => Reaction::Paid,
            _ => Reaction::Unknown(fields.kind.into_owned()),
        }))
    }
}

fn reactions<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Reaction>, D::Error> {
    BoundedSequence::new(MAX_REACTIONS, |WireReaction(reaction)| reaction).deserialize(de)
}

fn reaction_counts<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Count>, D::Error> {
    #[derive(Deserialize)]
    struct Row {
        #[serde(rename = "type")]
        reaction: WireReaction,
        total_count: u64,
    }

    BoundedSequence::new(MAX_REACTIONS, |HttpObject(row): HttpObject<Row>| Count {
        reaction: row.reaction.0,
        total: row.total_count,
        chosen_order: None,
    })
    .deserialize(de)
}

#[derive(Deserialize)]
struct WireUser {
    id: UserId,
}

#[derive(Deserialize)]
struct Change {
    chat: Chat,
    message_id: MessageId,
    date: u64,
    user: Option<HttpObject<WireUser>>,
    actor_chat: Option<Chat>,
    #[serde(deserialize_with = "reactions")]
    old_reaction: Vec<Reaction>,
    #[serde(deserialize_with = "reactions")]
    new_reaction: Vec<Reaction>,
}

#[derive(Deserialize)]
struct Counts {
    chat: Chat,
    message_id: MessageId,
    date: u64,
    #[serde(deserialize_with = "reaction_counts")]
    reactions: Vec<Count>,
}

pub(super) fn update(
    name: &str,
    source: &RawValue,
) -> Result<(Option<Target>, Option<UserId>, Event), UpdateError> {
    fn read<'a, T: Deserialize<'a>>(raw: &'a RawValue) -> Result<T, UpdateError> {
        serde_json::from_str(raw.get()).map_err(|_| invalid("invalid engagement update fields"))
    }

    let (chat, actor, event) = match name {
        "message_reaction" => {
            let HttpObject(row): HttpObject<Change> = read(source)?;
            let actor = match (row.user, row.actor_chat) {
                (Some(_), Some(_)) => return Err(invalid("reaction has two actors")),
                (Some(HttpObject(user)), None) => Some(Actor::User(user.id)),
                (None, Some(Chat(chat))) => Some(Actor::Chat(chat)),
                (None, None) => None,
            };
            let change = reaction::Change {
                protocol: Protocol::BotApi,
                chat: row.chat.0,
                message: row.message_id,
                date: row.date,
                actor,
                before: row.old_reaction,
                after: row.new_reaction,
            };
            change
                .validate()
                .map_err(|_| invalid("invalid reaction change"))?;
            (
                change.chat,
                actor.and_then(Actor::user),
                Event::ReactionChanged {
                    change: Box::new(change),
                },
            )
        }
        "message_reaction_count" => {
            let HttpObject(row): HttpObject<Counts> = read(source)?;
            let counts = reaction::Counts {
                protocol: Protocol::BotApi,
                chat: row.chat.0,
                message: row.message_id,
                date: row.date,
                reactions: row.reactions,
            };
            counts
                .validate()
                .map_err(|_| invalid("invalid reaction counts"))?;
            (
                counts.chat,
                None,
                Event::ReactionCountsChanged {
                    counts: Box::new(counts),
                },
            )
        }
        "chat_boost" | "removed_chat_boost" => {
            #[derive(Deserialize)]
            struct Route {
                chat: Chat,
            }

            let HttpObject(Route { chat: Chat(chat) }) = read(source)?;
            let change =
                crate::bot_api::boost::observed(chat, source, name == "removed_chat_boost")
                    .map_err(|_| invalid("invalid boost change"))?;
            (
                chat,
                None,
                Event::BoostChanged {
                    change: Box::new(change),
                },
            )
        }
        _ => return Err(invalid("unexpected engagement update")),
    };
    Ok((
        Some(Target::Chat {
            peer: chat,
            thread: None,
            business_connection: None,
            direct_topic: None,
            native_topic: None,
        }),
        actor,
        event,
    ))
}
