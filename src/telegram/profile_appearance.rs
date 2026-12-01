use crate::{
    profile::{appearance::*, theme::Colors},
    reaction::CustomEmojiId,
    transport::TransportError,
};
use grammers_client::tl;

fn number<T: TryFrom<i32>>(value: i32) -> Result<T, TransportError> {
    value.try_into().map_err(|_| invalid())
}
fn strip(values: &[i32]) -> Result<Vec<u32>, TransportError> {
    if !(1..=MAX_PALETTE_COLORS).contains(&values.len()) {
        return Err(invalid());
    }
    values.iter().map(|v| number(*v)).collect()
}
fn palette(value: &tl::enums::PeerColor) -> Result<Palette, TransportError> {
    Ok(match value {
        tl::enums::PeerColor::Color(v) => Palette::Standard {
            id: v.color.map(number).transpose()?,
            background_emoji: v.background_emoji_id.map(CustomEmojiId::Mtproto),
        },
        tl::enums::PeerColor::Collectible(v) => {
            Palette::Collectible(Box::new(CollectiblePalette {
                collectible_id: v.collectible_id,
                gift_emoji: CustomEmojiId::Mtproto(v.gift_emoji_id),
                background_emoji: CustomEmojiId::Mtproto(v.background_emoji_id),
                accent: number(v.accent_color)?,
                colors: strip(&v.colors)?,
                dark_accent: v.dark_accent_color.map(number).transpose()?,
                dark_colors: v.dark_colors.as_deref().map(strip).transpose()?,
            }))
        }
        tl::enums::PeerColor::InputPeerColorCollectible(_) => return Err(invalid()),
    })
}
fn status(value: &tl::enums::EmojiStatus) -> Result<EmojiStatus, TransportError> {
    Ok(match value {
        tl::enums::EmojiStatus::Empty => EmojiStatus::Empty,
        tl::enums::EmojiStatus::Status(v) => EmojiStatus::Emoji {
            emoji: CustomEmojiId::Mtproto(v.document_id),
            until: v.until.map(number).transpose()?,
        },
        tl::enums::EmojiStatus::Collectible(v) => {
            EmojiStatus::Collectible(Box::new(CollectibleStatus {
                collectible_id: v.collectible_id,
                emoji: CustomEmojiId::Mtproto(v.document_id),
                title: v.title.clone(),
                slug: v.slug.clone(),
                pattern_emoji: CustomEmojiId::Mtproto(v.pattern_document_id),
                colors: Colors {
                    center: number(v.center_color)?,
                    edge: number(v.edge_color)?,
                    pattern: number(v.pattern_color)?,
                    text: number(v.text_color)?,
                },
                until: v.until.map(number).transpose()?,
            }))
        }
        tl::enums::EmojiStatus::InputEmojiStatusCollectible(_) => return Err(invalid()),
    })
}
pub(super) fn appearance(user: &tl::types::User) -> Result<Option<Appearance>, TransportError> {
    let observed = Appearance {
        name_color: user.color.as_ref().map(palette).transpose()?,
        profile_color: user.profile_color.as_ref().map(palette).transpose()?,
        emoji_status: user.emoji_status.as_ref().map(status).transpose()?,
    };
    Ok(observed.observed())
}
