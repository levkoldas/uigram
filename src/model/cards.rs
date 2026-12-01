//! Contact and venue payloads shared by chat rendering and inline results.
use super::{Content, ValidationError};
use serde::{Deserialize, Serialize};

fn field(value: &str, required: bool) -> Result<(), ValidationError> {
    if value.contains('\0') || (required && value.trim().is_empty()) {
        return Err(ValidationError::Card(
            "required fields must be nonempty and text must not contain NUL",
        ));
    }
    Ok(())
}
fn bounded<T: Serialize>(value: &T) -> Result<(), ValidationError> {
    // An application resource bound, not a claim about Telegram's name limits.
    crate::codec::check_size(value, 16 * 1024)
        .map_err(|_| ValidationError::Card("contact or venue exceeds the 16 KiB encoded bound"))
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contact {
    pub phone_number: String,
    pub first_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vcard: Option<String>,
}
impl Contact {
    pub fn new(phone_number: impl Into<String>, first_name: impl Into<String>) -> Self {
        Self {
            phone_number: phone_number.into(),
            first_name: first_name.into(),
            last_name: None,
            vcard: None,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        field(&self.phone_number, true)?;
        field(&self.first_name, true)?;
        for value in [&self.last_name, &self.vcard].into_iter().flatten() {
            field(value, false)?;
        }
        if self.vcard.as_ref().is_some_and(|value| value.len() > 2048) {
            return Err(ValidationError::Card("vCard exceeds 2048 bytes"));
        }
        bounded(self)
    }
}
impl std::fmt::Debug for Contact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Contact").finish_non_exhaustive()
    }
}

/// A provider's identifier and optional category for a venue.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueId {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}
impl VenueId {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            kind: None,
        }
    }
    fn validate(&self) -> Result<(), ValidationError> {
        field(&self.id, true)?;
        if let Some(kind) = &self.kind {
            field(kind, false)?;
        }
        Ok(())
    }
}
impl std::fmt::Debug for VenueId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VenueId").finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Venue {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub latitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub longitude: f64,
    pub title: String,
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foursquare: Option<VenueId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub google_place: Option<VenueId>,
}
impl Venue {
    pub fn new(
        latitude: f64,
        longitude: f64,
        title: impl Into<String>,
        address: impl Into<String>,
    ) -> Self {
        Self {
            latitude,
            longitude,
            title: title.into(),
            address: address.into(),
            foursquare: None,
            google_place: None,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        Content::Location {
            latitude: self.latitude,
            longitude: self.longitude,
        }
        .validate()?;
        field(&self.title, true)?;
        field(&self.address, true)?;
        for id in [&self.foursquare, &self.google_place].into_iter().flatten() {
            id.validate()?;
        }
        bounded(self)
    }
}
impl std::fmt::Debug for Venue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Venue").finish_non_exhaustive()
    }
}
