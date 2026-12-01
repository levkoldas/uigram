use crate::{
    location::{Live, Location, Received},
    receipt::HttpObject,
    transport::TransportError,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

pub(crate) fn fields(value: &Location) -> Result<Map<String, Value>, TransportError> {
    value
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if value.live == Some(Live::Stopped) {
        return Err(TransportError::Invalid(
            "stopped locations use stopMessageLiveLocation".into(),
        ));
    }
    let mut fields = Map::from_iter([
        ("latitude".into(), json!(value.latitude)),
        ("longitude".into(), json!(value.longitude)),
    ]);
    if let Some(accuracy) = value.horizontal_accuracy {
        fields.insert("horizontal_accuracy".into(), json!(accuracy));
    }
    if let Some(Live::Active {
        period,
        heading,
        proximity_alert_radius,
    }) = value.live
    {
        fields.insert("live_period".into(), json!(period));
        if let Some(heading) = heading {
            fields.insert("heading".into(), json!(heading));
        }
        if let Some(radius) = proximity_alert_radius {
            fields.insert("proximity_alert_radius".into(), json!(radius));
        }
    }
    Ok(fields)
}

fn decode(value: &Value) -> Result<Received, TransportError> {
    HttpObject::<Received>::deserialize(value)
        .map(|HttpObject(location)| location)
        .map_err(|_| TransportError::Invalid("invalid received location fields".into()))
}

/// Parse a Bot API Location without assuming that a historical live period is active.
pub fn received(value: &Value) -> Result<Received, TransportError> {
    let location = decode(value)?;
    location
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    Ok(location)
}

pub fn confirmed(expected: &Location, message: &Value) -> Result<(), TransportError> {
    let actual = decode(&message["location"]).map_err(|_| {
        TransportError::Uncertain("successful response lacks a valid location".into())
    })?;
    expected.confirm(&actual)?;
    // Unlike native historical GeoLive media, HTTP emits these fields only
    // while sharing is active. A stale active body cannot confirm a stop.
    if expected.live == Some(Live::Stopped)
        && (actual.live_period.is_some()
            || actual.heading.unwrap_or(0) != 0
            || actual.proximity_alert_radius.unwrap_or(0) != 0)
    {
        return Err(TransportError::Uncertain(
            "stop response still describes an active location".into(),
        ));
    }
    Ok(())
}
