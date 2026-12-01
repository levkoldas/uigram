use super::*;

pub(crate) const MAX_TOPIC_ICONS: usize = 200;

/// Telegram's default custom emoji catalog for forum topic icons.
/// HTTP does not support conditional reads; native hashes belong to this bot/catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicIconsQuery {
    pub bot: BotId,
    pub protocol: Protocol,
    pub hash: Option<i32>,
}
impl TopicIconsQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || (protocol == Protocol::BotApi && self.hash.is_some())
        {
            return Err(invalid("invalid forum topic icon query"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TopicIconsResult {
    Full {
        query: TopicIconsQuery,
        hash: Option<i32>,
        stickers: Vec<Sticker>,
        raw: RawResponse,
    },
    NotModified {
        query: TopicIconsQuery,
        raw: RawResponse,
    },
}
impl TopicIconsResult {
    pub fn validate(&self) -> Result<(), TransportError> {
        let (query, raw) = match self {
            Self::Full { query, raw, .. } | Self::NotModified { query, raw } => (query, raw),
        };
        query.validate(query.bot, query.protocol)?;
        if !raw_valid(raw, query.protocol) {
            return Err(invalid("invalid forum topic icon response"));
        }
        match self {
            Self::NotModified { .. }
                if query.protocol != Protocol::Native || !conditional_hash(query.hash) =>
            {
                return Err(invalid("forum topic icon response lacks a cached query"));
            }
            Self::Full { hash, stickers, .. } => {
                if stickers.len() > MAX_TOPIC_ICONS
                    || hash.is_some() != (query.protocol == Protocol::Native)
                {
                    return Err(invalid("invalid forum topic icon catalog"));
                }
                let mut identities = StickerIdentities::default();
                for sticker in stickers {
                    sticker.validate(query.bot, query.protocol)?;
                    if sticker.kind != Kind::CustomEmoji || !identities.insert(sticker) {
                        return Err(invalid("invalid or duplicate forum topic icon"));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}
