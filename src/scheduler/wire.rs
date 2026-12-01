//! Positional scheduler rows for binary persistence, separate from logical archive objects.
use std::{fmt, num::NonZeroU64, sync::Arc};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{Error as _, SeqAccess, Visitor, value::SeqAccessDeserializer},
};
use uuid::Uuid;

use super::{Calendar, JobId, Recurrence, Schedule};
use crate::codec::{binary::ArrayRow, json_value::Decoded};

pub(crate) struct WireSchedule<'a>(pub(crate) &'a Schedule);

impl Serialize for WireSchedule<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Schedule {
            id,
            token,
            name,
            due_at_ms,
            recurrence,
            payload,
        } = self.0;
        (
            id,
            token,
            name,
            due_at_ms,
            WireRecurrence(recurrence),
            payload,
        )
            .serialize(serializer)
    }
}

// Nil is one-off, a positive integer is a fixed rate, and a tuple is
// (IANA zone, millisecond of the civil day, ISO weekday mask).
struct WireRecurrence<'a>(&'a Recurrence);

impl Serialize for WireRecurrence<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Recurrence::Once => serializer.serialize_none(),
            Recurrence::FixedRate(interval) => serializer.serialize_u64(interval.get()),
            Recurrence::Calendar(rule) => rule.wire_fields().serialize(serializer),
        }
    }
}

struct StoredRecurrence(Recurrence);

impl<'de> Deserialize<'de> for StoredRecurrence {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct ReadRecurrence;

        impl<'de> Visitor<'de> for ReadRecurrence {
            type Value = Recurrence;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("nil, a nonzero interval, or a calendar tuple")
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<Recurrence, E> {
                Ok(Recurrence::Once)
            }

            fn visit_u64<E: serde::de::Error>(self, millis: u64) -> Result<Recurrence, E> {
                NonZeroU64::new(millis)
                    .map(Recurrence::FixedRate)
                    .ok_or_else(|| E::custom("fixed interval must be nonzero"))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Recurrence, A::Error> {
                let (zone, millis, weekdays) =
                    <(String, u32, u8)>::deserialize(SeqAccessDeserializer::new(seq))?;
                Calendar::from_wire_fields(zone, millis, weekdays)
                    .map(Recurrence::Calendar)
                    .map_err(A::Error::custom)
            }
        }

        de.deserialize_any(ReadRecurrence).map(Self)
    }
}

#[derive(Deserialize)]
struct ScheduleFields<I, N, P>(I, Uuid, N, u64, StoredRecurrence, P);

pub(crate) struct StoredSchedule(pub(crate) Schedule);

impl<'de> Deserialize<'de> for StoredSchedule {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let ArrayRow(ScheduleFields(id, token, name, due_at_ms, StoredRecurrence(recurrence), payload)) =
            ArrayRow::<ScheduleFields<JobId, String, Decoded<Arc<serde_json::Value>>>>::deserialize(de)?;
        Ok(Self(Schedule {
            id,
            token,
            name,
            payload: payload.into_inner(),
            due_at_ms,
            recurrence,
        }))
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use durable::{JobCompletion, ReadJobProjection, StoredJob, WireJob};

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
mod durable {
    use super::{
        ArrayRow, Deserialize, Deserializer, NonZeroU64, Serialize, Serializer, StoredRecurrence,
        StoredSchedule, WireSchedule,
    };
    use crate::{
        codec::binary,
        inbox::QueuePayloadRef,
        scheduler::{
            CompletionProgress, Job, JobProgress, JobSummary, Occurrence, Phase,
            validate_retained_identity,
        },
        store::INTERNAL_PAYLOAD_DEPTH,
    };
    use serde::de::Error as _;

    pub(crate) struct WireJob<'a>(pub(crate) &'a Job);

    impl Serialize for WireJob<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let Job {
                schedule,
                occurrence,
                phase,
                next_due_at_ms,
                last_error,
            } = self.0;
            let phase = phase_byte(*phase);
            // The first occurrence inherits the initial deadline. Advancing a
            // schedule is the only transition that replaces either value.
            let progress = NonZeroU64::new(*occurrence).map(|index| (index, *next_due_at_ms));
            if progress.is_none() && *next_due_at_ms != schedule.due_at_ms {
                return Err(serde::ser::Error::custom(
                    "first occurrence has a different deadline",
                ));
            }
            (phase, progress, last_error, WireSchedule(schedule)).serialize(serializer)
        }
    }

    fn phase_byte(phase: Phase) -> u8 {
        match phase {
            Phase::Scheduled => 0,
            Phase::Queued => 1,
            Phase::Complete => 2,
            Phase::Cancelled => 3,
            Phase::Rejected => 4,
        }
    }

    pub(crate) struct JobCompletion {
        pub(crate) phase: u8,
        pub(crate) progress: Option<(NonZeroU64, u64)>,
        pub(crate) next_due_at: Option<u64>,
    }

    #[derive(Deserialize)]
    struct StoredRow(
        StoredPhase,
        Option<ArrayRow<(NonZeroU64, u64)>>,
        Option<String>,
        StoredSchedule,
    );

    struct StoredPhase(Phase);

    impl<'de> Deserialize<'de> for StoredPhase {
        fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            let phase = match u8::deserialize(de)? {
                0 => Phase::Scheduled,
                1 => Phase::Queued,
                2 => Phase::Complete,
                3 => Phase::Cancelled,
                4 => Phase::Rejected,
                _ => return Err(D::Error::custom("unknown stored job phase")),
            };
            Ok(Self(phase))
        }
    }

    pub(crate) struct StoredJob(pub(crate) Job);

    impl<'de> Deserialize<'de> for StoredJob {
        fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            let ArrayRow(StoredRow(
                StoredPhase(phase),
                progress,
                last_error,
                StoredSchedule(schedule),
            )) = ArrayRow::<StoredRow>::deserialize(de)?;
            let (occurrence, next_due_at_ms) = progress_fields(progress, schedule.due_at_ms);
            Ok(Self(Job {
                schedule,
                occurrence,
                phase,
                next_due_at_ms,
                last_error,
            }))
        }
    }

    #[derive(Clone, Copy, Default)]
    pub(crate) struct ReadJobProjection<'a> {
        pub(crate) occurrences: [Option<Occurrence<'a>>; 2],
        pub(crate) complete_at: Option<u64>,
    }

    pub(crate) struct ProjectedJob<'a> {
        pub(crate) id: &'a str,
        pub(crate) summary: JobSummary,
        pub(crate) matched: Option<(usize, bool)>,
        pub(crate) completion: Option<(&'a [u8], JobCompletion)>,
    }

    impl ReadJobProjection<'_> {
        pub(crate) fn read<'de, C: binary::DecodeCheckpoint>(
            self,
            jobs: &mut binary::ArrayReader<'de, C>,
        ) -> Result<ProjectedJob<'de>, binary::Error> {
            use binary::Error::Invalid;

            jobs.next_tuple(4, |row| {
                let StoredPhase(phase) = row.required()?;
                let progress = row.required()?;
                // Only phase and progress change. Keep the exact suffix
                // from this cursor rather than reparsing the row to find it.
                let tail = row.remaining_bytes();
                let last_error: Option<&str> = row.required()?;
                row.next_tuple(6, |schedule| {
                    let id: &str = schedule.required()?;
                    let token = schedule.required()?;
                    let name: &str = schedule.required()?;
                    let initial = schedule.required()?;
                    let StoredRecurrence(recurrence) = schedule.required()?;
                    validate_retained_identity(id, name, token).map_err(|_| Invalid)?;
                    let (occurrence, next_due_at_ms) = progress_fields(progress, initial);
                    let progress = JobProgress {
                        initial_due_at_ms: initial,
                        recurrence: &recurrence,
                        occurrence,
                        phase,
                        next_due_at_ms,
                        last_error,
                    };
                    let summary = progress.validate().map_err(|_| Invalid)?;
                    let matched = self
                        .occurrences
                        .into_iter()
                        .enumerate()
                        .find_map(|(index, event)| {
                            event
                                .filter(|event| event.same_revision(id, token))
                                .map(|event| (index, event))
                        })
                        .map(|(index, event)| {
                            event
                                .validate_job(phase, occurrence, name, next_due_at_ms)
                                .map(|active| (index, event, active))
                        })
                        .transpose()
                        .map_err(|_| Invalid)?;
                    match matched.map(|(_, event, _)| event.payload()) {
                        Some(QueuePayloadRef::Wire(wire)) => schedule.compare_json(wire)?,
                        Some(QueuePayloadRef::Value(value)) => {
                            schedule.validate_json(INTERNAL_PAYLOAD_DEPTH, Some(value))?;
                        }
                        None => schedule.validate_json(INTERNAL_PAYLOAD_DEPTH, None)?,
                    }

                    let completion = if let (Some((0, event, true)), Some(now)) =
                        (matched, self.complete_at)
                    {
                        let update = match progress
                            .completed_at(event.received_at_ms, now)
                            .map_err(|_| Invalid)?
                        {
                            CompletionProgress::Scheduled { due, occurrence } => JobCompletion {
                                phase: phase_byte(Phase::Scheduled),
                                progress: NonZeroU64::new(occurrence).map(|index| (index, due)),
                                next_due_at: Some(due),
                            },
                            CompletionProgress::Complete => JobCompletion {
                                phase: phase_byte(Phase::Complete),
                                progress: NonZeroU64::new(occurrence)
                                    .map(|index| (index, next_due_at_ms)),
                                next_due_at: None,
                            },
                        };
                        Some((tail, update))
                    } else {
                        None
                    };
                    Ok(ProjectedJob {
                        id,
                        summary,
                        matched: matched.map(|(index, _, active)| (index, active)),
                        completion,
                    })
                })
            })
        }
    }

    fn progress_fields(progress: Option<ArrayRow<(NonZeroU64, u64)>>, initial: u64) -> (u64, u64) {
        progress.map_or((0, initial), |ArrayRow((index, due))| (index.get(), due))
    }
}
