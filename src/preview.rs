//! Link-preview preferences. Explicit sizing requires an explicit URL, as in the
//! Bot API. Telegram decides whether the selected page has a resizable preview.
use crate::model::ValidationError;
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreviewSize {
    Small,
    Large,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum LinkPreview {
    #[default]
    Disabled,
    /// Telegram selects the first eligible URL from the text/entities.
    Automatic { above_text: bool },
    /// Telegram fetches this URL; the application does not download it.
    Url {
        url: String,
        size: Option<PreviewSize>,
        above_text: bool,
    },
}

impl LinkPreview {
    pub const fn automatic() -> Self {
        Self::Automatic { above_text: false }
    }
    pub fn url(url: impl Into<String>) -> Self {
        Self::Url {
            url: url.into(),
            size: None,
            above_text: false,
        }
    }
    pub fn is_disabled(&self) -> bool {
        matches!(self, Self::Disabled)
    }
    pub fn above_text(&self) -> bool {
        match self {
            Self::Disabled => false,
            Self::Automatic { above_text } | Self::Url { above_text, .. } => *above_text,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Self::Url { url, .. } = self {
            crate::text::validate_url(url, &["http", "https", "tg"])?;
        }
        Ok(())
    }
}

impl From<bool> for LinkPreview {
    fn from(enabled: bool) -> Self {
        if enabled {
            Self::automatic()
        } else {
            Self::Disabled
        }
    }
}

impl<'de> Deserialize<'de> for LinkPreview {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
        enum Wire {
            // A tagged unit variant would discard extra fields.
            Disabled {},
            Automatic {
                above_text: bool,
            },
            Url {
                url: String,
                size: Option<PreviewSize>,
                above_text: bool,
            },
        }
        Ok(match crate::model::deserialize_tagged_map(deserializer)? {
            Wire::Disabled {} => Self::Disabled,
            Wire::Automatic { above_text } => Self::Automatic { above_text },
            Wire::Url {
                url,
                size,
                above_text,
            } => Self::Url {
                url,
                size,
                above_text,
            },
        })
    }
}
