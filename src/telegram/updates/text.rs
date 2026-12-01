use crate::{
    event::{RawFormat, RawUpdate},
    model::UserId,
    text::{Entity, EntityKind, MAX_ENTITIES, Received, Text},
};
use grammers_client::tl::{self, Serializable};

fn raw(value: &impl Serializable) -> RawUpdate {
    RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: value.to_bytes().into(),
    }
}

pub(super) fn formatted(value: &tl::enums::TextWithEntities) -> Option<Received> {
    let tl::enums::TextWithEntities::Entities(value) = value;
    text(&value.text, &value.entities)
}

pub(super) fn message(
    plain: &str,
    entities: &[tl::enums::MessageEntity],
) -> Option<(String, crate::text::ReceivedEntities)> {
    let observed = text(plain, entities)?;
    observed.validate_ranges().ok()?;
    Some(observed.into_parts())
}

pub(super) fn text(plain: &str, entities: &[tl::enums::MessageEntity]) -> Option<Received> {
    if entities.len() > MAX_ENTITIES {
        return None;
    }
    let mut result = Received {
        text: Text::plain(plain),
        unmapped_entities: Vec::new(),
    };
    let mut opaque_ranges = Vec::new();
    for value in entities {
        let offset = u32::try_from(value.offset()).ok()?;
        let length = u32::try_from(value.length()).ok()?;
        if let Some(kind) = entity_kind(value) {
            result.text.entities.push(Entity {
                offset,
                length,
                kind,
            });
        } else {
            opaque_ranges.push((offset, length));
            result.unmapped_entities.push(raw(value));
        }
    }
    crate::text::validate_opaque_ranges(plain, &opaque_ranges).ok()?;
    Some(result)
}

fn entity_kind(value: &tl::enums::MessageEntity) -> Option<EntityKind> {
    use tl::enums::MessageEntity as E;
    Some(match value {
        E::Bold(_) => EntityKind::Bold,
        E::Italic(_) => EntityKind::Italic,
        E::Underline(_) => EntityKind::Underline,
        E::Strike(_) => EntityKind::Strike,
        E::Spoiler(_) => EntityKind::Spoiler,
        E::Code(_) => EntityKind::Code,
        E::Mention(_) => EntityKind::Username,
        E::Hashtag(_) => EntityKind::Hashtag,
        E::Cashtag(_) => EntityKind::Cashtag,
        E::BotCommand(_) => EntityKind::BotCommand,
        E::Url(_) => EntityKind::Url,
        E::Email(_) => EntityKind::Email,
        E::Phone(_) => EntityKind::Phone,
        E::BankCard(_) => EntityKind::BankCard,
        E::TonAddress(_) => EntityKind::TonAddress,
        E::Pre(v) => EntityKind::Pre {
            language: v.language.clone(),
        },
        E::TextUrl(v) => EntityKind::Link { url: v.url.clone() },
        E::MentionName(v) => EntityKind::Mention {
            user: UserId(v.user_id),
        },
        E::CustomEmoji(v) => EntityKind::CustomEmoji {
            document_id: v.document_id,
        },
        E::Blockquote(v) => EntityKind::BlockQuote {
            expandable: v.collapsed,
        },
        E::FormattedDate(v) => {
            let mut format = String::new();
            if v.relative {
                format.push('r');
            }
            if v.day_of_week {
                format.push('w');
            }
            if v.short_date {
                format.push('d');
            }
            if v.long_date {
                format.push('D');
            }
            if v.short_time {
                format.push('t');
            }
            if v.long_time {
                format.push('T');
            }
            crate::text::date_format(&format).ok()?;
            EntityKind::DateTime {
                unix_time: v.date,
                format,
            }
        }
        _ => return None,
    })
}
