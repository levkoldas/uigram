use crate::{
    location::{INDEFINITE_PERIOD, Live, Location},
    transport::TransportError,
};
use grammers_client::tl;

fn point(value: &Location) -> tl::enums::InputGeoPoint {
    tl::types::InputGeoPoint {
        lat: value.latitude,
        long: value.longitude,
        accuracy_radius: value.horizontal_accuracy.map(|r| r as i32),
    }
    .into()
}

pub fn input(value: &Location) -> Result<tl::enums::InputMedia, TransportError> {
    value.validate_native()?;
    Ok(match value.live {
        None => tl::types::InputMediaGeoPoint {
            geo_point: point(value),
        }
        .into(),
        Some(Live::Active {
            period,
            heading,
            proximity_alert_radius,
        }) => tl::types::InputMediaGeoLive {
            stopped: false,
            geo_point: point(value),
            period: Some(period as i32),
            heading: heading.map(i32::from),
            proximity_notification_radius: Some(proximity_alert_radius.unwrap_or(0) as i32),
        }
        .into(),
        Some(Live::Stopped) => tl::types::InputMediaGeoLive {
            stopped: true,
            geo_point: tl::enums::InputGeoPoint::Empty,
            period: None,
            heading: None,
            proximity_notification_radius: Some(0),
        }
        .into(),
    })
}

pub fn inline(
    value: &Location,
    markup: Option<tl::enums::ReplyMarkup>,
) -> Result<tl::enums::InputBotInlineMessage, TransportError> {
    value
        .validate_send()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    value.validate_native()?;
    let (period, heading, radius) = match value.live {
        Some(Live::Active {
            period,
            heading,
            proximity_alert_radius,
        }) => (
            Some(period as i32),
            heading.map(i32::from),
            Some(proximity_alert_radius.unwrap_or(0) as i32),
        ),
        _ => (None, None, None),
    };
    Ok(tl::types::InputBotInlineMessageMediaGeo {
        geo_point: point(value),
        period,
        heading,
        proximity_notification_radius: radius,
        reply_markup: markup,
    }
    .into())
}

/// Preserve native location metadata without inferring whether it is still live.
pub fn received(
    media: &tl::enums::MessageMedia,
) -> Result<Option<crate::location::Received>, TransportError> {
    let invalid = || TransportError::Invalid("invalid received native location".into());
    let (geo, period, heading, radius) = match media {
        tl::enums::MessageMedia::Geo(value) => (&value.geo, None, None, None),
        tl::enums::MessageMedia::GeoLive(value) => (
            &value.geo,
            Some(value.period.try_into().map_err(|_| invalid())?),
            value
                .heading
                .map(u16::try_from)
                .transpose()
                .map_err(|_| invalid())?,
            value
                .proximity_notification_radius
                .map(u32::try_from)
                .transpose()
                .map_err(|_| invalid())?,
        ),
        _ => return Ok(None),
    };
    let tl::enums::GeoPoint::Point(geo) = geo else {
        return Err(invalid());
    };
    let value = crate::location::Received {
        latitude: geo.lat,
        longitude: geo.long,
        horizontal_accuracy: geo.accuracy_radius.map(f64::from),
        live_period: period,
        heading,
        proximity_alert_radius: radius,
    };
    value.validate().map_err(|_| invalid())?;
    Ok(Some(value))
}

pub fn confirmed(
    scope: &crate::model::Scope,
    remote: &crate::model::RemoteMessage,
    expected: &Location,
    result: &tl::enums::Updates,
) -> Result<(), TransportError> {
    let invalid =
        || TransportError::Uncertain("successful response lacks the expected location".into());
    let mut youngest = None;
    let media = if expected.live == Some(Live::Stopped) {
        let date = match result {
            tl::enums::Updates::Updates(update) => update.date,
            tl::enums::Updates::Combined(update) => update.date,
            tl::enums::Updates::UpdateShort(update) => update.date,
            _ => 0,
        };
        super::receipts::response_media_with(scope, remote, result, |message| {
            // GeoLive has no stopped flag. Every matching full body must
            // prove expiry from its original date and the server timestamps.
            let age = if message.date > 0 {
                i64::from(date.max(message.edit_date.unwrap_or(0))) - i64::from(message.date)
            } else {
                0
            };
            youngest = Some(youngest.map_or(age, |previous: i64| previous.min(age)));
        })
    } else {
        super::receipts::response_media(scope, remote, result)
    }
    .ok_or_else(invalid)?;
    let actual = received(media)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    if expected.live == Some(Live::Stopped)
        && let Some(period) = actual.live_period
        && period != 0
        && (period == INDEFINITE_PERIOD || youngest.is_none_or(|age| age < i64::from(period)))
    {
        return Err(TransportError::Uncertain(
            "stop response does not confirm that sharing has ended".into(),
        ));
    }
    expected.confirm(&actual)
}
