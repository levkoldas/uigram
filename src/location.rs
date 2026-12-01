//! Static and live geolocation intent. Live periods are relative to the original
//! send date; editing does not begin a new sharing period. Telegram checks expiry
//! and the 90-day extension horizon using its authoritative send timestamp.

use crate::model::{Content, ValidationError};
use serde::{Deserialize, Serialize};

pub const INDEFINITE_PERIOD: u32 = i32::MAX as u32;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Location {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub latitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub longitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub horizontal_accuracy: Option<f64>,
    pub live: Option<Live>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Live {
    Active {
        /// Total period from the original send date, or `INDEFINITE_PERIOD`.
        period: u32,
        /// None clears the direction on a subsequent location update.
        heading: Option<u16>,
        /// None disables proximity alerts on a subsequent location update.
        proximity_alert_radius: Option<u32>,
    },
    /// Retains the last point. A stopped location cannot be restarted in place.
    Stopped,
}

/// Wire observation, not a command to begin sharing. A received period is relative
/// to the outer message date and may already have elapsed when replayed.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Received {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub latitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub longitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub horizontal_accuracy: Option<f64>,
    pub live_period: Option<u32>,
    pub heading: Option<u16>,
    pub proximity_alert_radius: Option<u32>,
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedLocation").finish_non_exhaustive()
    }
}
impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        Location {
            latitude: self.latitude,
            longitude: self.longitude,
            horizontal_accuracy: self.horizontal_accuracy,
            live: None,
        }
        .validate()?;
        if self.live_period.is_some_and(|p| p > INDEFINITE_PERIOD)
            || self.heading.is_some_and(|h| h > 360)
            || self.proximity_alert_radius.is_some_and(|r| r > 100_000)
        {
            return Err(ValidationError::Geo("invalid received location metadata"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProximityAlert {
    pub traveler: crate::model::Peer,
    pub watcher: crate::model::Peer,
    pub distance: u32,
}
impl ProximityAlert {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.traveler.bare_id() <= 0 || self.watcher.bare_id() <= 0 {
            return Err(ValidationError::Geo("invalid proximity alert participants"));
        }
        Ok(())
    }
}

impl std::fmt::Debug for Location {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Location")
            .field("live", &self.live)
            .finish_non_exhaustive()
    }
}

impl Location {
    pub fn new(latitude: f64, longitude: f64) -> Self {
        Self {
            latitude,
            longitude,
            horizontal_accuracy: None,
            live: None,
        }
    }
    pub fn live(latitude: f64, longitude: f64, period: u32) -> Self {
        Self {
            live: Some(Live::Active {
                period,
                heading: None,
                proximity_alert_radius: None,
            }),
            ..Self::new(latitude, longitude)
        }
    }
    pub fn stopped(mut self) -> Result<Self, ValidationError> {
        if self.live.is_none() {
            return Err(ValidationError::Geo("a static location cannot be stopped"));
        }
        self.live = Some(Live::Stopped);
        Ok(self)
    }
    /// Validate persisted or edited state, including extended periods and stopped
    /// snapshots. New sends must additionally pass `validate_send`.
    pub fn validate(&self) -> Result<(), ValidationError> {
        Content::Location {
            latitude: self.latitude,
            longitude: self.longitude,
        }
        .validate()?;
        if self
            .horizontal_accuracy
            .is_some_and(|r| !r.is_finite() || !(0.0..=1500.0).contains(&r))
        {
            return Err(ValidationError::Geo(
                "accuracy must be finite and between 0 and 1500 metres",
            ));
        }
        if let Some(Live::Active {
            period,
            heading,
            proximity_alert_radius,
        }) = self.live
            && (!(1..=INDEFINITE_PERIOD).contains(&period)
                || heading.is_some_and(|h| !(1..=360).contains(&h))
                || proximity_alert_radius.is_some_and(|r| !(1..=100_000).contains(&r)))
        {
            return Err(ValidationError::Geo(
                "invalid live period, heading or proximity radius",
            ));
        }
        Ok(())
    }
    pub fn validate_send(&self) -> Result<(), ValidationError> {
        self.validate()?;
        match self.live {
            Some(Live::Stopped) => Err(ValidationError::Geo(
                "a stopped location is an edit, not a new send",
            )),
            Some(Live::Active { period, .. })
                if period != INDEFINITE_PERIOD && !(60..=86_400).contains(&period) =>
            {
                Err(ValidationError::Geo(
                    "an initial live period must be 60–86400 seconds or indefinite",
                ))
            }
            _ => Ok(()),
        }
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn validate_edit(&self) -> Result<(), ValidationError> {
        self.validate()?;
        if self.live.is_none() {
            return Err(ValidationError::Geo("static locations cannot be edited"));
        }
        Ok(())
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn confirm(
        &self,
        received: &Received,
    ) -> Result<(), crate::transport::TransportError> {
        use crate::transport::TransportError;
        let mismatch = || {
            TransportError::Uncertain(
                "location response does not confirm the requested point and live options".into(),
            )
        };
        self.validate().map_err(|_| mismatch())?;
        received.validate().map_err(|_| mismatch())?;
        // Telegram/TDLib quantizes coordinates and rounds uncertainty up to metres.
        let accuracy = self.horizontal_accuracy.unwrap_or(0.0);
        let actual_accuracy = received.horizontal_accuracy.unwrap_or(0.0);
        let longitude_delta = (self.longitude - received.longitude).abs();
        if (self.latitude - received.latitude).abs() > 1e-6
            || longitude_delta.min(360.0 - longitude_delta) > 1e-6
            || !(accuracy..=accuracy.ceil()).contains(&actual_accuracy)
        {
            return Err(mismatch());
        }
        match self.live {
            Some(Live::Active {
                period,
                heading,
                proximity_alert_radius,
            }) if received.live_period != Some(period)
                || received.heading.unwrap_or(0) != heading.unwrap_or(0)
                || received.proximity_alert_radius.unwrap_or(0)
                    != proximity_alert_radius.unwrap_or(0) =>
            {
                Err(mismatch())
            }
            None if received.live_period.is_some()
                || received.heading.unwrap_or(0) != 0
                || received.proximity_alert_radius.unwrap_or(0) != 0 =>
            {
                Err(mismatch())
            }
            _ => Ok(()),
        }
    }
    fn same_point(&self, next: &Self) -> bool {
        self.latitude == next.latitude
            && self.longitude == next.longitude
            && self.horizontal_accuracy == next.horizontal_accuracy
    }
    pub(crate) fn transition(&self, next: &Self) -> Result<(), ValidationError> {
        self.validate()?;
        next.validate()?;
        match (&self.live, &next.live) {
            (Some(Live::Active { period: old, .. }), Some(Live::Active { period: new, .. })) => {
                if *new != INDEFINITE_PERIOD
                    && *old != INDEFINITE_PERIOD
                    && *new > old.saturating_add(86_400)
                {
                    return Err(ValidationError::Geo(
                        "a live period cannot increase by more than one day per edit",
                    ));
                }
            }
            (Some(Live::Active { .. }), Some(Live::Stopped)) if self.same_point(next) => {}
            (Some(Live::Stopped), Some(Live::Stopped)) if self.same_point(next) => {}
            (None, _) => {} // A static point may be replaced through the ordinary planner.
            _ => {
                return Err(ValidationError::Geo(
                    "stopping must preserve the point; restarting requires a new message key",
                ));
            }
        }
        Ok(())
    }
    #[cfg(feature = "telegram")]
    pub(crate) fn validate_native(&self) -> Result<(), crate::transport::TransportError> {
        self.validate()
            .map_err(|e| crate::transport::TransportError::Invalid(e.to_string()))?;
        if self.horizontal_accuracy.is_some_and(|r| r.fract() != 0.0) {
            return Err(crate::transport::TransportError::Unsupported(
                "native accuracy uses whole metres; choose an explicit integer radius".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn is_live(content: &Content) -> bool {
    matches!(content, Content::Geo(value) if value.live.is_some())
}

pub(crate) fn transition(old: &Content, new: &Content) -> Result<(), ValidationError> {
    if let Content::Geo(old) = old {
        if let Content::Geo(new) = new {
            old.transition(new)?;
        } else if old.live.is_some() {
            return Err(ValidationError::Geo(
                "replacing a live location requires a new message key",
            ));
        }
    }
    Ok(())
}

/// Check a planned send against the original observation, even if a preceding
/// delete removes that observation from the latest projection.
pub(crate) fn validate_new_send(
    content: &Content,
    replaces_live_key: bool,
) -> Result<(), ValidationError> {
    if let Content::Geo(location) = content {
        location.validate_send()?;
    }
    if replaces_live_key {
        return Err(ValidationError::Geo(
            "existing live locations cannot be replaced or moved",
        ));
    }
    Ok(())
}

// Coordinate shorthand and a static point without accuracy represent the
// same Telegram pin, so switching between them needs no network call.
pub(crate) fn same_static_content(a: &Content, b: &Content) -> bool {
    match (a, b) {
        (
            Content::Location {
                latitude,
                longitude,
            },
            Content::Geo(point),
        )
        | (
            Content::Geo(point),
            Content::Location {
                latitude,
                longitude,
            },
        ) => {
            point.live.is_none()
                && point.horizontal_accuracy.is_none()
                && *latitude == point.latitude
                && *longitude == point.longitude
        }
        _ => false,
    }
}
