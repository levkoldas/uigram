use std::sync::LazyLock;

pub use jiff::civil::{Time, Weekday};
use jiff::{
    Timestamp, ToSpan,
    civil::DateTime,
    tz::{AmbiguousOffset, Offset, TimeZone, TimeZoneDatabase},
};
use serde::{Deserialize, Serialize};

use crate::{store::StoreError, time::unix_timestamp_at_ms};

static TZDB: LazyLock<TimeZoneDatabase> = LazyLock::new(TimeZoneDatabase::bundled);
const EVERY_DAY: u8 = 0b0111_1111;

/// Wall-clock recurrence in an IANA time zone. Gaps are skipped; folds fire
/// once at the earlier instant. Time precision is at most one millisecond.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "StoredCalendar")]
pub struct Calendar {
    zone: String,
    time: Time,
    // ISO weekday mask: Monday is bit 0, Sunday is bit 6.
    weekdays: u8,
    // Resolved from the bundled database at construction, including on decode.
    #[serde(skip)]
    time_zone: TimeZone,
}

impl PartialEq for Calendar {
    fn eq(&self, other: &Self) -> bool {
        self.zone == other.zone && self.time == other.time && self.weekdays == other.weekdays
    }
}

impl Eq for Calendar {}

#[derive(Deserialize)]
#[serde(rename = "Calendar", deny_unknown_fields)]
struct StoredCalendar {
    zone: String,
    time: Time,
    weekdays: u8,
}

impl TryFrom<StoredCalendar> for Calendar {
    type Error = StoreError;

    fn try_from(value: StoredCalendar) -> Result<Self, Self::Error> {
        Self::new(value.zone, value.time, value.weekdays)
    }
}

impl Calendar {
    pub fn daily(zone: impl Into<String>, time: Time) -> Result<Self, StoreError> {
        Self::new(zone.into(), time, EVERY_DAY)
    }

    /// Run on the selected local weekdays. Duplicate weekdays are equivalent to
    /// selecting them once; an empty selection is invalid.
    pub fn weekly(
        zone: impl Into<String>,
        time: Time,
        weekdays: &[Weekday],
    ) -> Result<Self, StoreError> {
        let mask = weekdays
            .iter()
            .fold(0, |mask, &day| mask | weekday_bit(day));
        Self::new(zone.into(), time, mask)
    }

    fn new(zone: String, time: Time, weekdays: u8) -> Result<Self, StoreError> {
        if !(1..=EVERY_DAY).contains(&weekdays) || time.subsec_nanosecond() % 1_000_000 != 0 {
            return Err(StoreError::Invalid("invalid calendar recurrence".into()));
        }
        let time_zone = resolve_zone(&zone)?;
        Ok(Self {
            zone,
            time,
            weekdays,
            time_zone,
        })
    }

    pub(super) fn wire_fields(&self) -> (&str, u32, u8) {
        let seconds = u32::from(self.time.hour() as u8) * 3_600
            + u32::from(self.time.minute() as u8) * 60
            + u32::from(self.time.second() as u8);
        (
            &self.zone,
            seconds * 1_000 + self.time.millisecond() as u32,
            self.weekdays,
        )
    }

    pub(super) fn from_wire_fields(
        zone: String,
        millis: u32,
        weekdays: u8,
    ) -> Result<Self, StoreError> {
        if millis >= 86_400_000 {
            return Err(StoreError::Invalid(
                "calendar time is outside the civil day".into(),
            ));
        }
        let seconds = millis / 1_000;
        let time = Time::new(
            (seconds / 3_600) as i8,
            (seconds / 60 % 60) as i8,
            (seconds % 60) as i8,
            ((millis % 1_000) * 1_000_000) as i32,
        )
        .map_err(|error| StoreError::Invalid(error.to_string()))?;
        Self::new(zone, time, weekdays)
    }

    /// Validate a new submission's exact deadline, including fold disambiguation.
    pub(super) fn validate_due(&self, due_at_ms: u64) -> Result<(), StoreError> {
        if unix_timestamp_at_ms(u128::from(due_at_ms)).is_some_and(|due| {
            let offset = self.time_zone.to_offset(due);
            let local = offset.to_datetime(due);
            local.time() == self.time
                && (self.weekdays == EVERY_DAY
                    || self.weekdays & weekday_bit(local.date().weekday()) != 0)
                && occurrence_offset(&self.time_zone, local) == Some(offset)
        }) {
            return Ok(());
        }
        Err(StoreError::Invalid(
            "initial deadline is not an occurrence of the calendar rule".into(),
        ))
    }

    /// Validate stored data without reinterpreting a deadline under newer zone rules.
    pub(super) fn valid_retained_deadline(&self, due_at_ms: u64) -> bool {
        // IANA offsets are whole seconds, so a rule change cannot shift
        // the millisecond within the second.
        due_at_ms <= Timestamp::MAX.as_millisecond() as u64
            && due_at_ms % 1_000 == self.time.millisecond() as u64
    }

    /// First occurrence at or after the supplied UTC Unix millisecond. Returns
    /// `None` if there is no remaining occurrence in the supported date range.
    pub fn next_at_or_after(&self, not_before_ms: u64) -> Option<u64> {
        let start = unix_timestamp_at_ms(u128::from(not_before_ms))?;
        let local_start = self.time_zone.to_datetime(start);
        let mut date = local_start.date();
        // Duplicate the mask so searching past Sunday wraps into the next week.
        let mask = u16::from(self.weekdays);
        let weekdays = mask | (mask << 7);
        let mut weekday = if self.weekdays == EVERY_DAY {
            0
        } else {
            i32::from(date.weekday().to_monday_zero_offset())
        };
        // A rollback replays wall times that have already had their earlier
        // occurrence. An earlier wall time today need not be projected.
        let skip_today = i32::from(self.time < local_start.time());
        let mut advance = skip_today + (weekdays >> (weekday + skip_today)).trailing_zeros() as i32;
        loop {
            let Ok(next_date) = (match advance {
                0 => Ok(date),
                1 => date.tomorrow(),
                days => date.checked_add(days.days()),
            }) else {
                return None;
            };
            date = next_date;
            let local = self.time.to_datetime(date);
            if let Some(offset) = occurrence_offset(&self.time_zone, local) {
                // From a nonnegative floor, a civil candidate can fail to
                // project only at the upper end of Timestamp's range.
                let candidate = offset.to_timestamp(local).ok()?;
                // The floor may itself be in the second pass of a fold,
                // after the first instant of a later wall time.
                if candidate >= start {
                    return Some(candidate.as_millisecond() as u64);
                }
            }
            weekday = (weekday + advance) % 7;
            advance = 1 + (weekdays >> (weekday + 1)).trailing_zeros() as i32;
        }
    }
}

fn resolve_zone(name: &str) -> Result<TimeZone, StoreError> {
    if !(1..=128).contains(&name.len()) {
        return Err(StoreError::Invalid("invalid calendar recurrence".into()));
    }
    let zone = TZDB
        .get(name)
        .map_err(|e| StoreError::Invalid(format!("invalid calendar time zone: {e}")))?;
    if zone.is_unknown() {
        return Err(StoreError::Invalid("unknown calendar time zone".into()));
    }
    Ok(zone)
}

fn occurrence_offset(zone: &TimeZone, local: DateTime) -> Option<Offset> {
    match zone.to_ambiguous_timestamp(local).offset() {
        AmbiguousOffset::Unambiguous { offset } | AmbiguousOffset::Fold { before: offset, .. } => {
            Some(offset)
        }
        AmbiguousOffset::Gap { .. } => None,
    }
}

fn weekday_bit(day: Weekday) -> u8 {
    1 << day.to_monday_zero_offset()
}
