use super::{Protocol, TransportError, invalid};
use crate::reaction::Reaction;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub x_percentage: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub y_percentage: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub width_percentage: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub height_percentage: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub rotation_angle: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub corner_radius_percentage: f64,
}
impl Position {
    pub fn validate(&self) -> Result<(), TransportError> {
        if [
            self.x_percentage,
            self.y_percentage,
            self.width_percentage,
            self.height_percentage,
            self.corner_radius_percentage,
        ]
        .iter()
        .any(|v| !v.is_finite() || !(0.0..=100.0).contains(v))
            || self.width_percentage == 0.0
            || self.height_percentage == 0.0
            || !self.rotation_angle.is_finite()
            || !(0.0..=360.0).contains(&self.rotation_angle)
        {
            return Err(invalid("invalid story area geometry"));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Address {
    pub country_code: String,
    pub state: Option<String>,
    pub city: Option<String>,
    pub street: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AreaKind {
    Location {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        latitude: f64,
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        longitude: f64,
        address: Option<Address>,
    },
    SuggestedReaction {
        reaction: Reaction,
        is_dark: bool,
        is_flipped: bool,
    },
    Link {
        url: String,
    },
    Weather {
        #[serde(serialize_with = "crate::codec::serialize_finite")]
        temperature: f64,
        emoji: String,
        background_color: u32,
    },
    UniqueGift {
        name: String,
    },
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Area {
    pub position: Position,
    pub kind: AreaKind,
}
fn bounded(value: &str, max: usize, empty: bool) -> bool {
    (empty || !value.is_empty()) && value.len() <= max && !value.contains('\0')
}
impl Area {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.position.validate()?;
        let valid = match &self.kind {
            AreaKind::Location {
                latitude,
                longitude,
                address,
            } => {
                latitude.is_finite()
                    && longitude.is_finite()
                    && (-90.0..=90.0).contains(latitude)
                    && (-180.0..=180.0).contains(longitude)
                    && address.as_ref().is_none_or(|a| {
                        a.country_code.len() == 2
                            && a.country_code.bytes().all(|c| c.is_ascii_alphabetic())
                            && [&a.state, &a.city, &a.street]
                                .iter()
                                .all(|v| v.as_ref().is_none_or(|v| bounded(v, 4096, true)))
                    })
            }
            AreaKind::SuggestedReaction { reaction, .. } => {
                matches!(reaction, Reaction::Emoji(_) | Reaction::CustomEmoji(_))
                    && reaction.validate(protocol).is_ok()
            }
            AreaKind::Link { url } => {
                url.len() <= 4096
                    && crate::text::validate_url(url, &["http", "https", "tg"]).is_ok()
            }
            AreaKind::Weather {
                temperature, emoji, ..
            } => temperature.is_finite() && bounded(emoji, 256, false),
            AreaKind::UniqueGift { name } => bounded(name, 4096, false),
        };
        if !valid {
            return Err(invalid("invalid story area content or protocol"));
        }
        Ok(())
    }
}
pub(super) fn validate(areas: &[Area], protocol: Protocol) -> Result<(), TransportError> {
    if areas.len() > 22 {
        return Err(invalid("too many story areas"));
    }
    let mut counts = [0; 5];
    for area in areas {
        area.validate(protocol)?;
        counts[match area.kind {
            AreaKind::Location { .. } => 0,
            AreaKind::SuggestedReaction { .. } => 1,
            AreaKind::Link { .. } => 2,
            AreaKind::Weather { .. } => 3,
            AreaKind::UniqueGift { .. } => 4,
        }] += 1;
    }
    if counts
        .iter()
        .zip([10, 5, 3, 3, 1])
        .any(|(count, max)| *count > max)
    {
        return Err(invalid("story area type limit exceeded"));
    }
    Ok(())
}
